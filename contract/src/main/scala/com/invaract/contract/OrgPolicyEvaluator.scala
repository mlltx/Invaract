// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.util.Locale
import java.time.LocalDate

/** One policy rule's violation against one dataset, or against the
  * contract as a whole for a `ContractPolicy` type like `RequireExtension`
  * with no single offending dataset — `dataset` is `None` in that case.
  * `policyId`/`ruleType` let a caller
  * attribute the failure to a specific, named policy rule; `mode` is
  * `rule.mode` at evaluation time, so a caller can decide what "Enforce" vs.
  * "Warn" means for it without re-consulting the originating `PolicyRule`.
  */
case class PolicyViolation(
  policyId: String,
  ruleType: String,
  mode: PolicyMode,
  dataset: Option[String],
  message: String,
  remediation: String
)

/** The result of evaluating an `OrgPolicy` against one `Contract`, already
  * split by `PolicyMode` — `enforceViolations` is what a caller should treat
  * as fatal (see `hasBlockingViolations`); `warnViolations` is everything
  * else, informational only.
  */
case class OrgPolicyEvaluation(enforceViolations: List[PolicyViolation], warnViolations: List[PolicyViolation]) {
  def hasBlockingViolations: Boolean = enforceViolations.nonEmpty
  def allViolations: List[PolicyViolation] = enforceViolations ++ warnViolations
}

/** Evaluates a `Contract` against an `OrgPolicy` — pure, no Spark, the same
  * engine-independence `ContractValidator`/`ContractCompatibility` have.
  * Safe to call on a policy that hasn't been run through
  * `OrgPolicyValidator` first (an unrecognized or malformed policy type
  * simply produces no violation, via `PolicyRule.interpret`'s own
  * total/safe design) — though a caller building a real enforcement path
  * should still validate first, so a malformed policy surfaces as a clear
  * error rather than a silent no-op. See docs/CONTRACT_MODEL.md's
  * "Organizational Policy" section for the full design, and its "Policy
  * layering" subsection for `evaluateLayers` — the `List[OrgPolicy]`
  * counterpart to `evaluate`'s single document, for a stricter
  * business-unit policy composing on top of a looser org-wide one.
  */
object OrgPolicyEvaluator {

  /** Evaluates every policy rule in `policy` against `contract`, skipping
    * any rule an unexpired `PolicyExemption` covers for `contract.id`, and
    * splits the resulting violations by `PolicyMode`. Every rule is
    * evaluated through the same `CustomPolicyEvaluator` interface —
    * `resolveEvaluator` picks a built-in `PolicyType`'s evaluator
    * (`builtinEvaluators`) first, falling back to `policy.customPolicyTypes`
    * only for a `ruleType` outside that set — so exemption coverage and
    * mode-splitting apply identically to a built-in and a custom type's
    * violations alike, since both happen here, before dispatch.
    */
  def evaluate(contract: Contract, policy: OrgPolicy, now: LocalDate = LocalDate.now()): OrgPolicyEvaluation = {
    val violations = policy.policies.flatMap(rule =>
      evaluateRule(contract, rule, policy.exemptions, policy.customPolicyTypes, policy.controlTables, now)
    )
    val (enforceViolations, warnViolations) = violations.partition(_.mode == PolicyMode.Enforce)
    OrgPolicyEvaluation(enforceViolations, warnViolations)
  }

  /** Evaluates `contract` against every policy in `layers` — ordered
    * loosest/most general first (typically an org-wide baseline) to
    * strictest/most specific last (e.g. a business unit's own overlay) —
    * and unions the resulting violations, the counterpart to `evaluate`
    * for policy layering/inheritance (see docs/CONTRACT_MODEL.md's
    * "Policy layering" section).
    *
    * Each layer is evaluated independently through the exact same
    * single-document `evaluate` above — this is the whole mechanism, not
    * a special case of it. That independence is what makes layering safe
    * rather than just convenient: a layer's own `exemptions` can only ever
    * suppress a violation produced by evaluating that *same* layer (since
    * `evaluate(contract, layers(i), now)` only ever consults
    * `layers(i).exemptions` against `layers(i).policies`), and
    * `OrgPolicyValidator.validate` already rejects (as an Error) an
    * exemption naming a policy id outside its own document's `policies`.
    * So a business-unit-owned overlay can add policies on top of an
    * org-wide baseline, but it is structurally incapable of exempting —
    * i.e. loosening — a rule the org-wide layer declared; only that
    * layer's own owner can. The same independence means each layer
    * resolves its own `customPolicyTypes` against only its own map, so two
    * layers naming the same `ruleType` for different `CustomPolicyEvaluator`
    * classes never collide.
    *
    * Unioning a set of independently-evaluated violation lists is also
    * why this composition is always at least as strict as any one layer
    * alone: adding another layer's rules can only ever add violations
    * (more constraints to satisfy), never remove ones an earlier layer
    * already produced - there is no cross-layer "override" or "replace"
    * mechanism for a rule's mode/properties, by design. A layer wanting a
    * stricter version of a check an earlier layer already declares
    * (e.g. tightening `warn` to `enforce`) simply adds its own additional
    * rule of that type; both layers' rules are then evaluated and unioned,
    * same as any other pair of unrelated rules.
    *
    * `layers.isEmpty` produces an `OrgPolicyEvaluation` with no violations
    * at all - the same no-op `evaluate` gives for an `OrgPolicy` with no
    * `policies`, and the same behavior a session with no org policy (nor
    * any layers) configured at all sees today.
    */
  def evaluateLayers(contract: Contract, layers: List[OrgPolicy], now: LocalDate = LocalDate.now()): OrgPolicyEvaluation = {
    val perLayer = layers.map(evaluate(contract, _, now))
    OrgPolicyEvaluation(perLayer.flatMap(_.enforceViolations), perLayer.flatMap(_.warnViolations))
  }

  /** `layers.foldLeft(contract)(applyInjectedRules)` - applies every
    * layer's `inject.rules` in turn, so a rule any layer injects (base or
    * overlay) ends up in the final `contract.rules` exactly once (the
    * per-call dedup `applyInjectedRules` already does covers a rule
    * repeated across layers too, not just within one). Exists purely so
    * `ContractEnforcementRule`/`OrgPolicyLintCli` don't each need to spell
    * out the same fold themselves.
    */
  def applyInjectedRulesFromLayers(contract: Contract, layers: List[OrgPolicy]): Contract =
    layers.foldLeft(contract)(applyInjectedRules)

  /** Merges `policy.inject.rules` into `contract.rules` — rules a governed
    * contract's author never has to declare themselves for `RuleVerifier`
    * to enforce them (e.g. an org-wide `forbid_unconditional_delete`).
    * Rules already present on `contract` (by `ruleType` + `properties`
    * equality) are not duplicated. A no-op, returning `contract` unchanged,
    * when `policy.inject.rules` is empty — so a policy with no injected
    * rules has zero effect on `contract.rules`, not an empty-but-different
    * list.
    */
  def applyInjectedRules(contract: Contract, policy: OrgPolicy): Contract =
    if (policy.inject.rules.isEmpty) contract
    else contract.copy(rules = contract.rules ++ policy.inject.rules.filterNot(contract.rules.contains))

  /** Every exemption in `policy` whose `reviewBy` falls within the next
    * `withinDays` days of `now` — still active (an already-expired one is
    * `OrgPolicyValidator`'s Warning to report, a different, past-tense
    * concern), but due to lapse soon. An exemption with no `reviewBy` at
    * all never appears here, since it never expires. Ordered by `reviewBy`
    * ascending, so the soonest-to-lapse exemption is always first — the
    * one a platform team most needs to act on.
    *
    * Meant for a proactive look-ahead (e.g. `OrgPolicyLintCli`'s
    * `--warn-expiring-within-days`), run *before* an exemption becomes
    * `OrgPolicyValidator`'s after-the-fact Warning — the difference
    * between a platform team choosing to renew or retire an exemption on
    * their own schedule, and finding out only once a job has already
    * started failing.
    */
  def expiringExemptions(policy: OrgPolicy, withinDays: Int, now: LocalDate = LocalDate.now()): List[PolicyExemption] = {
    val horizon = now.plusDays(withinDays.toLong)
    policy.exemptions
      .filter(_.reviewBy.exists(d => !d.isBefore(now) && !d.isAfter(horizon)))
      .sortBy(_.reviewBy.get.toEpochDay)
  }

  /** `require_control_registration` and `require_registered_control_type`
    * (its other direction) are special-cased here, ahead of the
    * ordinary `resolveEvaluator`/`CustomPolicyEvaluator` dispatch every
    * other `ruleType` goes through: evaluating them needs `controlTables`
    * (`OrgPolicy`'s own field), which the `CustomPolicyEvaluator` trait's
    * `evaluate(contract, rule)` signature has no way to receive — the same
    * reason `typeGuarantees` isn't a `PolicyRule` type at all, but a
    * separate document-level mechanism (`TypeGuaranteeValidator`). Unlike
    * `typeGuarantees`, these still fit the ordinary per-contract,
    * `PolicyMode`/`PolicyExemption`-covered rule shape closely enough to
    * stay real `PolicyType`s/`PolicyRule`s rather than growing their own
    * parallel subsystem — they just need one extra piece of `OrgPolicy`
    * threaded through to them.
    */
  private def evaluateRule(
      contract: Contract,
      rule: PolicyRule,
      exemptions: List[PolicyExemption],
      customPolicyTypes: Map[String, String],
      controlTables: List[ControlTableRegistration],
      now: LocalDate
  ): List[PolicyViolation] =
    if (exemptions.exists(_.covers(contract.id, rule.id, now))) Nil
    else if (rule.ruleType == PolicyType.RequireControlRegistration) {
      rule.interpret match {
        case Some(InterpretedPolicy.RequireControlRegistration(requireRegistration)) =>
          controlDatasetsInScope(contract, rule).flatMap(checkRequireControlRegistration(rule, _, controlTables, requireRegistration, now))
        case _ => Nil // malformed properties - OrgPolicyValidator's job to report, the same total/safe convention every other type follows
      }
    } else if (rule.ruleType == PolicyType.RequireRegisteredControlType) {
      // no properties, so nothing can be malformed: every dataset in scope is checked
      scopedDatasets(contract, rule).flatMap(checkRequireRegisteredControlType(rule, _, controlTables, now))
    } else resolveEvaluator(rule.ruleType, customPolicyTypes).map(_.evaluate(contract, rule)).getOrElse(Nil)

  /** Looks up the `CustomPolicyEvaluator` that evaluates `ruleType` — a
    * built-in `PolicyType` (`builtinEvaluators`, below) always wins when
    * present; `customPolicyTypes`'s reflective escape hatch is consulted
    * only when `ruleType` matches neither. This one-directional fallback
    * is why a `customPolicyTypes` entry colliding with a built-in
    * `ruleType` is dead — the built-in lookup succeeds first, so the
    * `customPolicyTypes` entry for it is never even reached (see
    * `OrgPolicyValidator`'s matching Warning). Deliberately total, never
    * throws: neither a `ruleType` matching neither set nor a
    * `customPolicyTypes` entry naming an unresolvable class is ours to
    * crash a real job over — `OrgPolicyValidator`'s job to flag either.
    */
  private def resolveEvaluator(ruleType: String, customPolicyTypes: Map[String, String]): Option[CustomPolicyEvaluator] =
    builtinEvaluators.get(ruleType).orElse {
      customPolicyTypes.get(ruleType).flatMap(className => CustomPolicyEvaluatorFactory.tryResolve(className).toOption)
    }

  /** Eleven of `PolicyType.All`'s thirteen built-in types, each an ordinary
    * `CustomPolicyEvaluator` — the identical trait a third party's own
    * policy type implements via `OrgPolicy.customPolicyTypes`. Nothing
    * about a built-in type's *evaluation* is privileged anymore; what
    * makes it "built-in" is only that it ships compiled into this module
    * and `resolveEvaluator` checks this map before `customPolicyTypes` is
    * ever consulted, not a separate dispatch mechanism the way an earlier
    * version of this method had (a hardcoded match on `InterpretedPolicy`,
    * split by `DatasetPolicy`/`ContractPolicy` — see that trait's own doc,
    * still accurate as a *classification* even though evaluation no
    * longer branches on it directly here). The other two,
    * `PolicyType.RequireControlRegistration` and `RequireRegisteredControlType`,
    * are the exceptions: `evaluateRule` special-cases them directly, ahead of
    * this map, since they need `OrgPolicy.controlTables` — data no `CustomPolicyEvaluator` can
    * receive through `evaluate(contract, rule)` alone. See that method's
    * own doc.
    *
    * Each entry is built via `interpreted` (below): every built-in
    * evaluator's real shape is "start from `rule.interpret`'s already
    * parsed/validated `InterpretedPolicy`, match this type's own case, and
    * produce no violations for anything else" — `interpreted` factors that
    * shared wrapper out once instead of repeating it seven times (the
    * `case Some(InterpretedPolicy.X(...)) => ...; case _ => Nil` shape
    * each entry would otherwise need is exactly what it replaces).
    * `interpret` returning `None` here (wrong `ruleType` for this
    * evaluator, or malformed properties for the right one) is the
    * identical total/safe behavior every built-in type always had.
    */
  private val builtinEvaluators: Map[String, CustomPolicyEvaluator] = Map(
    PolicyType.RequireCatalog -> interpreted { case (contract, rule, InterpretedPolicy.RequireCatalog(technology)) =>
      scopedDatasets(contract, rule).flatMap(checkRequireCatalog(rule, _, technology))
    },
    PolicyType.RequireField -> interpreted { case (contract, rule, InterpretedPolicy.RequireField(name, fieldType)) =>
      scopedDatasets(contract, rule).flatMap(checkRequireField(rule, _, name, fieldType))
    },
    PolicyType.FieldNamingConvention -> interpreted {
      case (contract, rule, InterpretedPolicy.FieldNamingConvention(pattern)) =>
        scopedDatasets(contract, rule).flatMap(checkFieldNamingConvention(rule, _, pattern))
    },
    PolicyType.RequireExtension -> interpreted { case (contract, rule, InterpretedPolicy.RequireExtension(key, value)) =>
      checkRequireExtension(rule, contract, key, value)
    },
    PolicyType.RequireFormat -> interpreted { case (contract, rule, InterpretedPolicy.RequireFormat(formats)) =>
      scopedDatasets(contract, rule).flatMap(checkRequireFormat(rule, _, formats))
    },
    PolicyType.RequireAbsoluteLocation -> interpreted {
      case (contract, rule, InterpretedPolicy.RequireAbsoluteLocation(catalogs)) =>
        scopedDatasets(contract, rule).flatMap(checkRequireAbsoluteLocation(rule, _, catalogs))
    },
    PolicyType.RequireDatasetDescription -> interpreted {
      case (contract, rule, InterpretedPolicy.RequireDatasetDescription) =>
        scopedDatasets(contract, rule).flatMap(checkRequireDatasetDescription(rule, _))
    },
    PolicyType.RequireDatasetType -> interpreted {
      case (contract, rule, InterpretedPolicy.RequireDatasetType(allowedTypes)) =>
        scopedDatasets(contract, rule).flatMap(checkRequireDatasetType(rule, _, allowedTypes))
    },
    PolicyType.RequireExtensionIf -> interpreted {
      case (contract, rule, InterpretedPolicy.RequireExtensionIf(ifKey, ifValue, thenKey, thenValue)) =>
        checkRequireExtensionIf(rule, contract, ifKey, ifValue, thenKey, thenValue)
    },
    PolicyType.RequireDataLocationPolicy -> interpreted { case (contract, rule, InterpretedPolicy.RequireDataLocationPolicy) =>
      checkRequireDataLocationPolicy(rule, contract)
    },
    PolicyType.ForbidControlSensitivityTags -> interpreted {
      case (contract, rule, InterpretedPolicy.ForbidControlSensitivityTags(tags)) =>
        controlDatasetsInScope(contract, rule).flatMap(checkForbidControlSensitivityTags(rule, _, tags))
    }
  )

  /** Builds a `CustomPolicyEvaluator` from `f`, a partial function over
    * `(contract, rule, rule.interpret's-unwrapped-value)` covering only
    * the one `InterpretedPolicy` case this built-in type matches —
    * `interpret` returning `None`, or `f` not being defined for the
    * `Some` it returns (both signal "not this evaluator's ruleType, or
    * malformed properties for it"), produce `Nil` rather than throwing,
    * the same total/safe contract every built-in evaluator has always had.
    * `contract`/`rule` ride along in the matched tuple (rather than `f`
    * closing over them) purely so every `builtinEvaluators` entry above
    * can stay a single `case` clause with no surrounding boilerplate.
    */
  private def interpreted(f: PartialFunction[(Contract, PolicyRule, InterpretedPolicy), List[PolicyViolation]]): CustomPolicyEvaluator =
    (contract, rule) => rule.interpret.flatMap(ip => f.lift((contract, rule, ip))).getOrElse(Nil)

  /** `datasetsInScope(contract, rule.scope)`, further narrowed by
    * `rule.when` — the identical "which datasets does this rule apply to"
    * computation every dataset-level built-in evaluator above needs, split
    * out once rather than repeated seven times.
    */
  private def scopedDatasets(contract: Contract, rule: PolicyRule): List[Dataset] =
    datasetsInScope(contract, rule.scope).filter(matchesCondition(_, rule.when))

  /** `scopedDatasets`, further narrowed to only `CONTROL`-declared datasets —
    * shared by `forbid_control_sensitivity_tags`/`require_control_registration`,
    * the two built-in types that only ever care about `CONTROL`-declared
    * datasets, so each `check*` function below can assume it's only ever
    * handed one rather than re-checking `datasetType` itself.
    */
  private def controlDatasetsInScope(contract: Contract, rule: PolicyRule): List[Dataset] =
    scopedDatasets(contract, rule).filter(_.datasetType.contains(DatasetType.Control))

  private def datasetsInScope(contract: Contract, scope: PolicyScope): List[Dataset] = scope match {
    case PolicyScope.Inputs  => contract.inputs
    case PolicyScope.Outputs => contract.outputs
    case PolicyScope.All     => contract.inputs ++ contract.outputs
  }

  private def matchesCondition(dataset: Dataset, when: Option[PolicyCondition]): Boolean = when match {
    case None                       => true
    case Some(PolicyCondition(tag)) => hasSensitivityTag(dataset.schema.fields, tag)
  }

  private def hasSensitivityTag(fields: List[Field], tag: String): Boolean =
    fields.exists(f => f.sensitivityTags.contains(tag) || hasSensitivityTag(f.properties, tag))

  private def checkRequireCatalog(rule: PolicyRule, dataset: Dataset, technology: Option[String]): List[PolicyViolation] = {
    val satisfies = dataset.catalog.exists(c => c.required && technology.forall(c.technology.contains))
    if (satisfies) Nil
    else {
      val technologySuffix = technology.map(t => s" with technology '$t'").getOrElse("")
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} requires dataset '${dataset.name}' to declare " +
            s"catalog.required=true$technologySuffix, but it does not.",
          s"Add a 'catalog: {required: true${technology.map(t => s", technology: $t").getOrElse("")}}' block to " +
            s"dataset '${dataset.name}' in the contract."
        )
      )
    }
  }

  private def checkRequireField(rule: PolicyRule, dataset: Dataset, name: String, fieldType: Option[String]): List[PolicyViolation] = {
    val found = dataset.schema.field(name)
    val satisfies = found.exists(f => fieldType.forall(_.equalsIgnoreCase(f.fieldType)))
    if (satisfies) Nil
    else {
      val typeSuffix = fieldType.map(t => s" of type '$t'").getOrElse("")
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} requires dataset '${dataset.name}' to declare a " +
            s"field named '$name'$typeSuffix, but it does not.",
          s"Add a '$name' field$typeSuffix to dataset '${dataset.name}''s schema."
        )
      )
    }
  }

  private def checkFieldNamingConvention(rule: PolicyRule, dataset: Dataset, pattern: String): List[PolicyViolation] = {
    val compiled = java.util.regex.Pattern.compile(pattern)
    def collectNonConforming(fields: List[Field]): List[String] =
      fields.flatMap { f =>
        val self = if (compiled.matcher(f.name).matches()) Nil else List(f.name)
        self ++ collectNonConforming(f.properties)
      }
    val nonConforming = collectNonConforming(dataset.schema.fields)
    if (nonConforming.isEmpty) Nil
    else {
      val plural = nonConforming.size > 1
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} requires every field name in dataset " +
            s"'${dataset.name}' to match '$pattern', but ${nonConforming.mkString(", ")} " +
            s"${if (plural) "do" else "does"} not.",
          s"Rename ${if (plural) "these fields" else "this field"} to match the pattern '$pattern', or adjust " +
            s"the policy (e.g. an exemption) if this is intentional."
        )
      )
    }
  }

  private def checkRequireFormat(rule: PolicyRule, dataset: Dataset, formats: List[String]): List[PolicyViolation] = {
    val satisfies = dataset.format.exists(f => formats.exists(_.equalsIgnoreCase(f)))
    if (satisfies) Nil
    else {
      val allowedList = formats.mkString(", ")
      val actualSuffix = dataset.format.map(f => s" (currently '$f')").getOrElse(" (no format declared at all)")
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} requires dataset '${dataset.name}' to declare " +
            s"a format of one of [$allowedList], but it does not$actualSuffix.",
          s"Set dataset '${dataset.name}''s format to one of: $allowedList."
        )
      )
    }
  }

  private def checkRequireAbsoluteLocation(rule: PolicyRule, dataset: Dataset, catalogs: List[String]): List[PolicyViolation] = {
    val location = Locations.canonical(dataset.location)
    val firstSegment = location.takeWhile(_ != '/')
    val inACatalog = location.contains('/') && catalogs.exists(_.equalsIgnoreCase(firstSegment))
    if (Locations.isAbsolute(location) || inACatalog) Nil
    else {
      val orTable = if (catalogs.isEmpty) "" else s", or a table named in full from its catalog (${catalogs.map(c => s"'$c/...'").mkString(", ")})"
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} requires dataset '${dataset.name}' to declare an absolute " +
            s"location (a URL such as 's3://bucket/orders', or a path from the root such as '/data/orders'$orTable), but " +
            s"'${dataset.location}' is relative: it matches any location that ends in it.",
          s"Write dataset '${dataset.name}''s location in full, as the URL or path it is stored at" +
            (if (catalogs.isEmpty) "." else s", or as '<catalog>/<namespace>/<table>' with one of: ${catalogs.mkString(", ")}.")
        )
      )
    }
  }

  private def checkRequireDatasetDescription(rule: PolicyRule, dataset: Dataset): List[PolicyViolation] = {
    val satisfies = dataset.description.exists(_.trim.nonEmpty)
    if (satisfies) Nil
    else {
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} requires dataset '${dataset.name}' to declare a " +
            s"non-blank description, but it does not.",
          s"Add a 'description' to dataset '${dataset.name}' explaining what it is/contains."
        )
      )
    }
  }

  private def checkRequireDatasetType(rule: PolicyRule, dataset: Dataset, allowedTypes: Option[List[DatasetType]]): List[PolicyViolation] = {
    val satisfies = dataset.datasetType.exists(t => allowedTypes.forall(_.contains(t)))
    if (satisfies) Nil
    else {
      val allowedSuffix = allowedTypes.map(ts => s" of one of [${ts.map(_.name).mkString(", ")}]").getOrElse("")
      val actualSuffix = dataset.datasetType.map(t => s" (currently '${t.name}')").getOrElse(" (no type declared at all)")
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} requires dataset '${dataset.name}' to declare " +
            s"a type$allowedSuffix, but it does not$actualSuffix.",
          s"Add a 'type: ${allowedTypes.flatMap(_.headOption).map(_.name).getOrElse("DATA_ASSET|SOURCE|CONTROL")}' " +
            s"declaration to dataset '${dataset.name}'."
        )
      )
    }
  }

  /** Only ever called with a `CONTROL`-declared dataset - `controlDatasetsInScope`
    * already filters on `datasetType` (a `DATA_ASSET`/`SOURCE`/undeclared
    * dataset carrying the same tags is unaffected, since this rule says
    * nothing about whether `CONTROL` is the *right* type to forbid these
    * tags on, only that a dataset already claiming `CONTROL` must not also
    * carry them - see `PolicyType.ForbidControlSensitivityTags`'s own doc).
    */
  private def checkForbidControlSensitivityTags(rule: PolicyRule, dataset: Dataset, tags: Set[String]): List[PolicyViolation] = {
    val matched = collectSensitivityTags(dataset.schema.fields).intersect(tags)
    if (matched.isEmpty) Nil
    else {
      val matchedList = matched.toList.sorted.mkString(", ")
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)} declares dataset '${dataset.name}' CONTROL, but " +
            s"its schema carries sensitivity tag(s) $matchedList - a control/watermark/reconciliation signal " +
            "should not carry sensitive business data.",
          s"Declare '${dataset.name}' DATA_ASSET instead if it genuinely carries this data, or remove the " +
            s"$matchedList sensitivity tag(s) from its schema if they were applied in error."
        )
      )
    }
  }

  /** Every distinct, lower-cased `sensitivityTags` entry anywhere in
    * `fields`, recursing into nested struct `properties` - the same
    * recursive reach `hasSensitivityTag`/`checkFieldNamingConvention` above
    * already give a schema, except collecting every tag found rather than
    * testing for one specific one.
    */
  private def collectSensitivityTags(fields: List[Field]): Set[String] =
    fields.flatMap(f => f.sensitivityTags.map(_.toLowerCase(Locale.ROOT)) ++ collectSensitivityTags(f.properties)).toSet

  /** Only ever called with a `CONTROL`-declared dataset (see
    * `controlDatasetsInScope`). `controlTables` is searched for the first
    * *active* (`isActive(now)`) entry whose `location` matches
    * `dataset.location` (`CrossContractValidator.normalize` — the identical
    * backslash-tolerant comparison the rest of this module already uses;
    * `dataset.location` is normalized once up front rather than once per
    * `controlTables` entry, since `sameLocation` would otherwise
    * re-normalize the invariant side of the comparison on every iteration),
    * exactly mirroring `PolicyExemption.covers`'s own "an expired one no
    * longer counts" treatment: a lapsed registration is indistinguishable
    * from no registration at all here, so a real control table has to be
    * periodically re-approved rather than registered once and forgotten.
    *
    * Two independent failure shapes, matching `PolicyType.RequireControlRegistration`'s
    * own doc:
    *   - no active match at all: a violation only when `requireRegistration`
    *     is `true` (the default) — the "CONTROL is the only thing allowed,
    *     and only once registered" strict mode. `false` means an
    *     unregistered `CONTROL` dataset is simply not checked at all here.
    *   - a match exists, but the dataset's schema is missing one of the
    *     matched entry's `requiredFields`: always a violation, regardless
    *     of `requireRegistration` — once an organization *has* approved a
    *     specific shape for this control table, drifting away from it is
    *     worth flagging whether or not registration itself is mandatory.
    */
  private def checkRequireControlRegistration(
      rule: PolicyRule,
      dataset: Dataset,
      controlTables: List[ControlTableRegistration],
      requireRegistration: Boolean,
      now: LocalDate
  ): List[PolicyViolation] = {
    activeRegistration(dataset, controlTables, now) match {
      case None =>
        if (!requireRegistration) Nil
        else
          List(
            PolicyViolation(
              rule.id,
              rule.ruleType,
              rule.mode,
              Some(dataset.name),
              s"organizational policy '${rule.id}'${describe(rule)} declares dataset '${dataset.name}' CONTROL, " +
                s"but '${dataset.location}' has no active entry in the org's controlTables registry.",
              s"Ask the org policy owner to register '${dataset.location}' in controlTables (with an owner and, " +
                "optionally, requiredFields), or declare this dataset DATA_ASSET/SOURCE instead if it isn't " +
                "genuinely a control table."
            )
          )
      case Some(registration) =>
        val missing = registration.requiredFields.filterNot(name => dataset.schema.field(name).isDefined)
        if (missing.isEmpty) Nil
        else {
          val missingList = missing.mkString(", ")
          List(
            PolicyViolation(
              rule.id,
              rule.ruleType,
              rule.mode,
              Some(dataset.name),
              s"organizational policy '${rule.id}'${describe(rule)}: dataset '${dataset.name}' is registered as a " +
                s"CONTROL table (owner: ${registration.owner}) at '${dataset.location}', but its schema is " +
                s"missing required field(s): $missingList.",
              s"Add $missingList to dataset '${dataset.name}''s schema, or update the controlTables registration " +
                s"for '${dataset.location}' if its expected shape has genuinely changed."
            )
          )
        }
    }
  }

  /** The active (`isActive(now)`) `controlTables` entry whose location is `dataset`'s, compared after
    * `CrossContractValidator.normalize` - what "registered" means to both `require_control_registration` and
    * `require_registered_control_type`, so the two rules never disagree about whether a location is in the catalogue. */
  private def activeRegistration(dataset: Dataset, controlTables: List[ControlTableRegistration], now: LocalDate): Option[ControlTableRegistration] = {
    val datasetLocation = CrossContractValidator.normalize(dataset.location)
    controlTables.find(r => r.isActive(now) && CrossContractValidator.normalize(r.location) == datasetLocation)
  }

  /** A dataset at a registered control-table location (`activeRegistration`) that is not declared `CONTROL` - declared
    * `DATA_ASSET` or `SOURCE`, or with no type at all. A dataset at a location the catalogue does not hold, and a `CONTROL`
    * one at a location it does, are fine (whether an unregistered `CONTROL` dataset is allowed is
    * `require_control_registration`'s question, not this one's). */
  private def checkRequireRegisteredControlType(
      rule: PolicyRule,
      dataset: Dataset,
      controlTables: List[ControlTableRegistration],
      now: LocalDate
  ): List[PolicyViolation] =
    activeRegistration(dataset, controlTables, now).filterNot(_ => dataset.datasetType.contains(DatasetType.Control)).toList.map {
      registration =>
        val declared = dataset.datasetType.fold("declares no type")(t => s"declares it ${t.name}")
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          Some(dataset.name),
          s"organizational policy '${rule.id}'${describe(rule)}: '${dataset.location}' is registered in the org's " +
            s"controlTables as a control table (owner: ${registration.owner}), so dataset '${dataset.name}' must be " +
            s"declared CONTROL, but the contract $declared.",
          s"Declare dataset '${dataset.name}' 'type: CONTROL', or ask the org policy owner to remove " +
            s"'${dataset.location}' from controlTables if it is no longer a control table."
        )
    }

  /** Whether `contract.extensions` declares `key` at all - and, if `value`
    * is set, that the declared value equals it exactly (case-sensitive:
    * extensions values are free-form, unlike `RequireField.fieldType`'s
    * closed type-name vocabulary, so no case-folding is applied). A key
    * present but mapped to YAML `null` (`extensions: { owner: }`) is
    * treated the same as the key being absent entirely - present-but-blank
    * isn't a real declaration. Shared by `checkRequireExtension` and
    * `checkRequireExtensionIf`, which both need this identical "is this
    * key/value satisfied" test - once for the rule's own outcome, once for
    * whether its `if` condition holds at all.
    */
  private def extensionSatisfies(contract: Contract, key: String, value: Option[String]): Boolean =
    contract.extensions.get(key).filter(_ != null).exists(v => value.forall(pinned => String.valueOf(v) == pinned))

  /** Checked once against `contract` as a whole - see
    * `InterpretedPolicy.ContractPolicy`'s doc for why this doesn't go
    * through `datasetsInScope` the way the dataset-level checks do.
    */
  private def checkRequireExtension(rule: PolicyRule, contract: Contract, key: String, value: Option[String]): List[PolicyViolation] = {
    if (extensionSatisfies(contract, key, value)) Nil
    else {
      val valueSuffix = value.map(v => s" with value '$v'").getOrElse("")
      val actualSuffix = contract.extensions.get(key).filter(_ != null).map(v => s" (currently '$v')").getOrElse("")
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          dataset = None,
          s"organizational policy '${rule.id}'${describe(rule)} requires contract '${contract.id}' to declare " +
            s"extensions.$key$valueSuffix, but it does not$actualSuffix.",
          s"Add 'extensions: { $key: ${value.getOrElse("<value>")} }' to the contract."
        )
      )
    }
  }

  private def checkRequireDataLocationPolicy(rule: PolicyRule, contract: Contract): List[PolicyViolation] =
    if (contract.dataLocationPolicy.isDefined) Nil
    else
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          dataset = None,
          s"organizational policy '${rule.id}'${describe(rule)} requires contract '${contract.id}' to name a data location " +
            "policy, saying where its job may run, but it names none.",
          "Add 'dataLocationPolicy: <id>@<version>' to the contract, naming one of the organizational policy's dataLocationPolicies."
        )
      )

  /** Only when `contract` already satisfies `ifKey`/`ifValue` (via
    * `extensionSatisfies`) does it *also* need to satisfy `thenKey`/
    * `thenValue` - a contract that doesn't meet the `if` condition at all
    * produces no violation, since this rule simply doesn't apply to it,
    * the same as a `DatasetPolicy` rule against a dataset outside its
    * `scope`.
    */
  private def checkRequireExtensionIf(
      rule: PolicyRule,
      contract: Contract,
      ifKey: String,
      ifValue: Option[String],
      thenKey: String,
      thenValue: Option[String]
  ): List[PolicyViolation] = {
    if (!extensionSatisfies(contract, ifKey, ifValue)) Nil
    else if (extensionSatisfies(contract, thenKey, thenValue)) Nil
    else {
      val ifValueSuffix = ifValue.map(v => s"='$v'").getOrElse("")
      val thenValueSuffix = thenValue.map(v => s" with value '$v'").getOrElse("")
      val actualSuffix = contract.extensions.get(thenKey).filter(_ != null).map(v => s" (currently '$v')").getOrElse("")
      List(
        PolicyViolation(
          rule.id,
          rule.ruleType,
          rule.mode,
          dataset = None,
          s"organizational policy '${rule.id}'${describe(rule)} requires contract '${contract.id}' to declare " +
            s"extensions.$thenKey$thenValueSuffix whenever extensions.$ifKey$ifValueSuffix, but it does not$actualSuffix.",
          s"Add 'extensions: { $thenKey: ${thenValue.getOrElse("<value>")} }' to the contract."
        )
      )
    }
  }

  private def describe(rule: PolicyRule): String = rule.description.map(d => s" ($d)").getOrElse("")
}
