// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{CatalogRequirement, Contract, Dataset, DatasetType}
import com.invaract.fingerprint.TransformationFingerprint
import com.invaract.ir.{Plan, Read, UnknownPlan, Write}

/** One structural rule a plan violated, relative to a contract. `column`,
  * `location`, `expected`, and `actual` are populated only where relevant
  * to `violationType` — see `ViolationType` for which fields each type
  * carries. `remediation` is always present: a concrete, actionable next
  * step, not just a restatement of `message` — see ROADMAP.md Phase 5's
  * requirement that a developer understand not only what and why, but how
  * to correct the transformation.
  */
case class Violation(
  violationType: String,
  message: String,
  remediation: String,
  column: Option[String] = None,
  location: Option[String] = None,
  expected: Option[String] = None,
  actual: Option[String] = None,
  rule: Option[String] = None
) {
  def toMap: Map[String, Any] =
    Map("type" -> violationType, "message" -> message, "remediation" -> remediation) ++
      column.map("column" -> _) ++
      location.map("location" -> _) ++
      expected.map("expected" -> _) ++
      actual.map("actual" -> _) ++
      rule.map("rule" -> _)
}

/** The violation type vocabulary `StructuralVerifier` produces. Plain
  * string constants rather than a sealed trait: violations cross a JSON
  * boundary (`demo/output/report.json`) as their final destination, so a
  * closed Scala ADT would just need converting straight back to these same
  * strings.
  */
object ViolationType {
  val MissingInput = "MISSING_INPUT"
  val UndeclaredInput = "UNDECLARED_INPUT"
  val MissingInputField = "MISSING_INPUT_FIELD"
  val UndeclaredInputColumn = "UNDECLARED_INPUT_COLUMN"
  val InputFieldTypeMismatch = "INPUT_FIELD_TYPE_MISMATCH"
  val InputFieldNullabilityMismatch = "INPUT_FIELD_NULLABILITY_MISMATCH"

  /** Produced by `InputChecker.formatFindings` - an input declares a format
    * and the job reads it in another (a contract saying `csv` for a folder the
    * job reads as Parquet). Checked only when the adapter reports the read's
    * format (`CheckedWrite.inputFormats`), the same both-sides-known rule as
    * `OutputFormatMismatch`.
    */
  val InputFormatMismatch = "INPUT_FORMAT_MISMATCH"

  val MissingOutput = "MISSING_OUTPUT"
  val OutputLocationMismatch = "OUTPUT_LOCATION_MISMATCH"
  val OutputFormatMismatch = "OUTPUT_FORMAT_MISMATCH"
  val OutputSaveModeMismatch = "OUTPUT_SAVE_MODE_MISMATCH"
  val MissingOutputField = "MISSING_OUTPUT_FIELD"
  val UndeclaredOutputColumn = "UNDECLARED_OUTPUT_COLUMN"
  val OutputFieldTypeMismatch = "OUTPUT_FIELD_TYPE_MISMATCH"
  val OutputFieldNullabilityMismatch = "OUTPUT_FIELD_NULLABILITY_MISMATCH"

  /** Only produced when a dataset's contract entry declares
    * `catalog: { required: true }` — see `Dataset.catalog`/
    * `CatalogRequirement`, docs/CONTRACT_MODEL.md. A dataset with no
    * `catalog` declared, or `required: false`, is never checked at all
    * (opt-in, per dataset). "Missing" here means the write/read has no
    * catalog registration at all (e.g. a bare `.parquet(path)`/`.save(path)`
    * with no `CatalogTable`) — distinct from `OutputCatalogMismatch` below,
    * which means a registration exists but disagrees with the contract's
    * declared technology/catalogName/location/namespace/table.
    */
  val MissingOutputCatalogRegistration = "MISSING_OUTPUT_CATALOG_REGISTRATION"
  val OutputCatalogMismatch = "OUTPUT_CATALOG_MISMATCH"

  /** Input-side mirrors of the two above — same opt-in-per-dataset
    * semantics, checked against `contract.inputs`' `catalog` field instead.
    */
  val MissingInputCatalogRegistration = "MISSING_INPUT_CATALOG_REGISTRATION"
  val InputCatalogMismatch = "INPUT_CATALOG_MISMATCH"

  /** Not produced by `StructuralVerifier` itself — an adapter's fail-closed
    * response (`VerificationPipeline.rejectUnverifiableWrite`) to an operation
    * that may write or otherwise change data but that it cannot check against
    * the contract: on Spark, a `Command`-shaped plan not on the known-safe list
    * that `SparkPlanAdapter` has no translation for (see
    * `ContractEnforcementRule`'s "Fail-closed on unverifiable writes" doc); on
    * Beam, a step that ends the pipeline without being a recognised write, or a
    * write that does not state what the contract asks of it.
    */
  val UnverifiableWrite = "UNVERIFIABLE_WRITE"

  /** The job's own code reads or writes data, or opens a connection, without going through Invaract, so the checks never
    * see it: one per call a code scan found that no `# invaract: allow` marker explains, when the scan is enforced
    * (`notification.CodeScanEvent`; the Python adapter's `INVARACT_LINT=enforce`). Raised when the run starts, or, for code
    * the job imported while it ran, when it finishes - before anything is published either way. */
  val UngovernedDataAccess = "UNGOVERNED_DATA_ACCESS"

  /** Not produced by `StructuralVerifier` itself — `ContractEnforcementRule`
    * produces this when `ContractValidator.validate` finds the contract
    * itself structurally unsound (e.g. no declared outputs) before any
    * plan is even checked against it. Found via a real crash: a contract
    * missing `outputs` entirely used to reach `StructuralVerifier.verify`
    * unvalidated and fail with an unguarded `NoSuchElementException` at
    * `contract.outputs.head` (the pre-multi-output-matching lookup this
    * module used before the "Multi-output contracts" behavior described on
    * `verify` below existed), rather than a clean, actionable rejection.
    */
  val InvalidContract = "INVALID_CONTRACT"

  /** Produced by `CapabilityCheck` (via `VerificationPipeline`) - the contract relies
    * on something the engine adapter's own capability declaration says it cannot
    * verify (`Support.Unsupported` on a capability that `enforcesContract`), so
    * passing the write would represent an unchecked requirement as checked. Fail
    * closed: the write is rejected and the message names the capability, why the
    * contract needs it, and the adapter's stated reason. `expected` is the
    * capability id; `actual` says which adapter declared it unsupported. See
    * docs/MULTI_ENGINE_ADAPTERS.md, Stage 3.
    */
  val UnsupportedContractFeature = "UNSUPPORTED_CONTRACT_FEATURE"

  /** Produced by `RuleVerifier`, not `StructuralVerifier` — a MERGE's `ON`
    * condition doesn't reference every column a `merge_condition` rule
    * declares.
    */
  val RuleMergeConditionViolation = "RULE_MERGE_CONDITION_VIOLATION"

  /** Produced by `RuleVerifier` — a DELETE (or DSv2 `DeleteFromTable`)
    * deletes every row it reaches, with no filtering predicate, under a
    * contract declaring `forbid_unconditional_delete`.
    */
  val RuleUnconditionalDelete = "RULE_UNCONDITIONAL_DELETE"

  /** Produced by `RuleVerifier` — a standalone UPDATE assigns a column
    * outside an `allowed_update_columns` rule's declared list.
    */
  val RuleDisallowedUpdateColumn = "RULE_DISALLOWED_UPDATE_COLUMN"

  /** Not produced by `StructuralVerifier`/`RuleVerifier` — `ContractEnforcementRule`
    * produces this when a `spark.invaract.orgPolicy`-configured organizational
    * policy (`com.invaract.contract.OrgPolicy`) rejects the contract itself,
    * independent of any transformation: the contract doesn't satisfy a
    * platform-wide rule (e.g. every output must be catalog-registered) that
    * applies regardless of who authored the contract. Checked once, eagerly,
    * at session-build time — before any plan is even analyzed — since a
    * policy rule depends only on the contract's own declared shape, never on
    * what a job actually writes. `message`/`remediation` name the specific
    * policy rule (by id) and dataset involved; there is deliberately no
    * further sub-vocabulary the way structural violations have one per
    * check, since a policy document's own `id`/`description` already carry
    * that specificity (see docs/CONTRACT_MODEL.md's "Organizational Policy"
    * section).
    */
  val OrgPolicyViolation = "ORG_POLICY_VIOLATION"

  /** Not produced by `RuleVerifier` — `ContractEnforcementRule`'s
    * fail-closed response when a plan is genuinely row-level DML of a
    * kind the active contract declares a rule for (`merge_condition`/
    * `forbid_unconditional_delete`/`allowed_update_columns`), but
    * `RowMutationSupport` couldn't extract the fact that rule needs to
    * check (`RowMutationSupport.Classification.Unverifiable`) — a future
    * Delta version renaming a reflected method, or Iceberg's
    * merge-on-read UPDATE, whose rewritten plan has no per-column
    * before/after pairing to compare. Mirrors `UnverifiableWrite`'s
    * "unverifiable, not passed" principle, scoped to DML rule checking
    * specifically rather than the write as a whole.
    */
  val RuleUnverifiableDml = "RULE_UNVERIFIABLE_DML"

  /** Produced by `PlanRuleVerifier` — no `Aggregate` node anywhere in the
    * plan groups by every column a `required_group_by` rule declares.
    */
  val RuleRequiredGroupByViolation = "RULE_REQUIRED_GROUP_BY_VIOLATION"

  /** Produced by `PlanRuleVerifier` — the plan contains a cartesian-product
    * join (a `CROSS JOIN`, or any join with no condition at all) under a
    * contract declaring `forbid_cross_join`.
    */
  val RuleCrossJoinViolation = "RULE_CROSS_JOIN_VIOLATION"

  /** Produced by `PlanRuleVerifier` — no `Join` node's condition anywhere
    * in the plan establishes an equality match on every column a
    * `required_join_columns` rule declares.
    */
  val RuleRequiredJoinColumnsViolation = "RULE_REQUIRED_JOIN_COLUMNS_VIOLATION"

  /** Produced by `PlanRuleVerifier` — no `Filter` node anywhere in the plan
    * references a column a `required_filter_columns` rule declares.
    */
  val RuleRequiredFilterColumnsViolation = "RULE_REQUIRED_FILTER_COLUMNS_VIOLATION"

  /** Produced by `StaticDataQualityVerifier` — the transformation's own
    * semantics *prove* an output field's declared `nullable`/`constraints`
    * property cannot hold (`DataQualityVerdict.Violated`), e.g. a filter's
    * negation guarantees a column excluded by an `equals`/`oneOf`
    * constraint can still reach the output. Only `Violated` ever becomes a
    * `Violation` — `NotGuaranteed`/`NotStaticallyVerifiable` are reported
    * (`VerificationResult.dataQuality`) but never block a write, since
    * static analysis proving nothing is not the same as static analysis
    * proving a violation (see docs/STATIC_DATA_QUALITY_VERIFICATION.md's
    * conservatism principle).
    */
  val DataQualityViolation = "DATA_QUALITY_VIOLATION"

  /** Produced by `StaticDataQualityVerifier` under `VerificationOptions.requireProvenConstraints`: a value constraint an
    * output declares could be neither proven nor disproven from the job's logic, and nothing checks the data. Unlike
    * `DataQualityViolation`, the job may well be producing valid values: Invaract cannot show that it does.
    */
  val DataQualityUnproven = "DATA_QUALITY_UNPROVEN"

  /** Produced by `RoleConsistencyVerifier` — a high-confidence contradiction
    * between a dataset's declared `DatasetType` and its observed role in the
    * transformation (see docs/CONTRACT_MODEL.md's "Input and Output Types"
    * section). Only `RoleConformanceVerdict.Contradicts` ever becomes a
    * `Violation`; `Conforms`/`CannotDetermine` are reported
    * (`VerificationResult.roleConformance`) but never block a write — the
    * same "only the verdict that proves a violation blocks, everything else
    * is informational" split `DataQualityViolation` already establishes for
    * static data-quality checks.
    */
  val RoleConsistencyViolation = "ROLE_CONSISTENCY_VIOLATION"

  /** Produced by `RuntimeDataQuality` - with `runtimeDataQuality` on, rows a
    * write put in an output hold a value its field's declared constraint
    * rules out (`total` below a `range`'s `gte`, a value outside a `oneOf`).
    * Unlike `DataQualityViolation`, which is a proof about every run, this is
    * what the data of this run held: `actual` says how many rows broke it,
    * with a few of their values.
    */
  val RuntimeDataQualityViolation = "RUNTIME_DATA_QUALITY_VIOLATION"

  /** Produced by `OutputChecker` - an output declares partition keys
    * (`Field.partitioned`) and the write partitions by other columns, in
    * another order, or not at all; or, for an `overwrite`, replaces
    * partitions in another way than its `partitionOverwriteMode` says
    * (`static`: every partition; `dynamic`: only those it writes). Checked
    * only when the adapter reports the write's partitioning
    * (`CheckedWrite.partitioning`).
    */
  val OutputPartitioningMismatch = "OUTPUT_PARTITIONING_MISMATCH"
  val InputCsvOptionsMismatch = "INPUT_CSV_OPTIONS_MISMATCH"
  val OutputCsvOptionsMismatch = "OUTPUT_CSV_OPTIONS_MISMATCH"
  /** A write (or another change) its check allowed, refused because its validation event could not be delivered, under
    * `requireEventDelivery` (`VerificationOptions.requireEventDelivery`). */
  val EventNotDelivered = "EVENT_NOT_DELIVERED"
  /** The job runs somewhere its contract's data location policy does not permit (`DataLocationCheck`): one for each attribute
    * of the environment that is not permitted. */
  val DataLocationMismatch = "DATA_LOCATION_MISMATCH"
  /** The contract names a data location policy and whether it is met cannot be established: no such policy is defined, or
    * where the job runs is not known. Refused as a mismatch is. */
  val DataLocationUnverifiable = "DATA_LOCATION_UNVERIFIABLE"
}

/** An operation an adapter cannot check against a contract, as
  * `VerificationPipeline.rejectUnverifiableWrite` refuses it
  * (`ViolationType.UnverifiableWrite`). Every part is the adapter's own,
  * since only the adapter knows its engine's names, settings and docs.
  *
  * @param name the engine's own name for the operation (Spark: the command's
  *   class; Beam: the step's name), reported as the violation's `actual`.
  * @param problem what the operation is and why it cannot be checked, as one
  *   sentence without its full stop ("'X' looks like it may write ..., but
  *   Invaract has no translation for it").
  * @param remediation what the job's owner can do about it, in the engine's
  *   own terms (the setting to change, the page to read).
  */
final case class UnverifiableOperation(name: String, problem: String, remediation: String)

/** The three-state verdict `RoleConsistencyVerifier` reaches for one
  * dataset's declared `com.invaract.contract.DatasetType` against its
  * observed role in the transformation — the spec's own vocabulary
  * (docs/CONTRACT_MODEL.md's "Input and Output Types" section, "Unknown /
  * Unprovable Cases"): "the important requirement is that validation
  * results can distinguish between Conforms, Contradicts, Cannot
  * determine." Mirrors `DataQualityVerdict`'s own three-or-four-state shape
  * and its reasoning for never collapsing to a plain pass/fail: an
  * unproven semantic property must never be represented as proven.
  */
sealed trait RoleConformanceVerdict
object RoleConformanceVerdict {

  /** The dataset's observed usage is consistent with its declared type —
    * e.g. a `CONTROL`-typed input referenced only in a `Filter`/`Join`
    * condition, never contributing to a produced output column.
    */
  case object Conforms extends RoleConformanceVerdict

  /** The dataset's observed usage directly contradicts its declared type —
    * becomes a `Violation` (`ViolationType.RoleConsistencyViolation`) and
    * blocks the write, the same as any other structural violation. Reserved
    * for the spec's own high-confidence example: a `CONTROL`-typed input
    * whose data reaches a produced output column, i.e. it is substantive
    * business data despite being declared pipeline-only.
    */
  case object Contradicts extends RoleConformanceVerdict

  /** The transformation's structure alone cannot establish whether the
    * declared type is correct — e.g. a `DATA_ASSET`/`SOURCE`-typed input
    * observed only in `Filter`/`Join` conditions, never in output-column
    * lineage: genuinely ambiguous (a join-only input can still gate which
    * rows survive without any column of its own deriving into the output),
    * so this is surfaced for a human to review, never asserted as a
    * violation — never blocks a write.
    */
  case object CannotDetermine extends RoleConformanceVerdict
}

/** One role-consistency check `RoleConsistencyVerifier` performed for a
  * single dataset against its declared `datasetType` — `detail` is a short,
  * human-readable rendering of what was observed, the same role
  * `DataQualityCheckResult.constraint` plays.
  */
case class RoleConformanceCheckResult(
  dataset: String,
  datasetType: DatasetType,
  verdict: RoleConformanceVerdict,
  detail: String
) {

  /** `verdict` rendered as its bare case-object name — the same
    * plain-string-across-a-JSON-boundary convention `DataQualityCheckResult.toMap`
    * already uses.
    */
  def toMap: Map[String, Any] =
    Map("dataset" -> dataset, "datasetType" -> datasetType.name, "verdict" -> verdict.toString, "detail" -> detail)
}

/** The verdict `StaticDataQualityVerifier` reaches for one output field against one of its declared rules (`nullable: false`, or a
  * `FieldConstraint`); docs/STATIC_DATA_QUALITY_VERIFICATION.md, "What holds today". Never collapsed to pass or fail: `NotGuaranteed` and
  * `NotStaticallyVerifiable` are not proofs that anything is wrong. Under `VerificationOptions.requireProvenConstraints`, the default, a
  * value constraint with either is refused all the same (`DATA_QUALITY_UNPROVEN`).
  */
sealed trait DataQualityVerdict
object DataQualityVerdict {

  /** Every value the job's code can write to the field meets the rule. */
  case object Guaranteed extends DataQualityVerdict

  /** The code neither guarantees the rule nor breaks it: whether it holds depends on the data. */
  case object NotGuaranteed extends DataQualityVerdict

  /** The code breaks the rule: it writes a constant the rule does not allow, or can write no value that meets it. A
    * `DATA_QUALITY_VIOLATION`, which refuses the write. */
  case object Violated extends DataQualityVerdict

  /** As `NotGuaranteed`, because the field comes from something the analysis does not look inside (a UDF, `lag`, an untranslated
    * node): no change of a filter or a constant would decide it. Also what a constraint of a type nothing checks gets. */
  case object NotStaticallyVerifiable extends DataQualityVerdict
}

/** One field-level static data-quality check `StaticDataQualityVerifier`
  * performed against an output's contract-declared `nullable`/`constraints`
  * — `constraint` is a short, human-readable rendering of what was checked
  * (e.g. `"NOT NULL"`, `"IN (ACTIVE, INACTIVE)"`, `">= 0"`), not a
  * machine-parseable encoding; a caller that needs the underlying shape
  * already has it via `Contract.output(...).schema.field(field)`.
  */
case class DataQualityCheckResult(
  field: String,
  constraint: String,
  verdict: DataQualityVerdict,
  /** Why, in words: what the job's code lets the field hold. `None` for a constraint nothing interprets. */
  reason: Option[String] = None,
  /** Of a `Guaranteed` result, whose guarantee it is: `job` (its code ensures it, whatever the inputs hold) or `input` (it holds only
    * because the contract declares a rule of an input, which Invaract trusts and does not check). */
  guaranteedBy: Option[String] = None,
  /** For `input`, the input columns whose declared rules it rests on, as the contract names them (`orders.amount`). */
  inputs: List[String] = Nil
) {

  /** `verdict` rendered as its bare case-object name (`"Guaranteed"`,
    * `"NotGuaranteed"`, `"Violated"`, `"NotStaticallyVerifiable"`) — the
    * same plain-string-across-a-JSON-boundary convention `Violation.toMap`
    * already uses for `violationType`, so a sink or `report.json` consumer
    * never needs to reflect on the Scala type itself.
    */
  def toMap: Map[String, Any] = Map("field" -> field, "constraint" -> constraint, "verdict" -> verdict.toString) ++
    reason.map("reason" -> _) ++ guaranteedBy.map("guaranteedBy" -> _) ++ (if (inputs.isEmpty) Nil else List("inputs" -> inputs))
}

object DataQualityCheckResult {
  val ByJob = "job"
  val ByInput = "input"
}

/** One declared input `StructuralVerifier.verify` could not confirm was
  * read, but also could not confidently report as `MissingInput` — the
  * checked plan still contains a lineage boundary (`.checkpoint()` or a
  * cached relation) that `SparkPlanAdapter` could not resolve back to the
  * plan it was made from (see `CheckpointRegistry`: an origin the check
  * rule never saw, an evicted one, or an ambiguous one), so a real read of
  * this input may be hidden behind it rather than genuinely absent.
  * Spark's own analyzed plan no longer retains the original source(s) read
  * before such a boundary, so `collectReads` can find no matching `Read`
  * node even though the input really was read.
  *
  * Only *unresolved* boundaries count: a checkpoint whose origin the
  * registry resolved has its real `Read` nodes spliced back into the plan,
  * so an input read through it is simply read, and one that isn't is a
  * plain `MissingInput` — an unrelated, fully-resolved checkpoint elsewhere
  * in the plan can never excuse a genuinely missing input. Any other
  * `UnknownPlan` (a node the translator merely has no case for) doesn't
  * count either: it is not evidence a *read* was hidden.
  *
  * Report-only, the same `Conforms`/`CannotDetermine`-style convention
  * `RoleConformanceCheckResult` already uses for "verification declined to
  * assert a fact it can't actually prove": an `UnverifiableInput` entry
  * never becomes a `Violation` and never affects `passed`. Blocking a write
  * on an absence this analysis cannot actually confirm would be a false
  * positive, not a caught defect — the same reasoning `ir.UnknownPlan`'s own
  * doc already establishes ("the rest of the tree stays inspectable... an
  * unsupported construct must always be visible in the model, never
  * silently dropped") applied one level up, to a *consumer* of the plan
  * rather than the plan itself.
  *
  * @param unknownNodeTypes the distinct `ir.UnknownPlan.sourceType` values
  *   of the unresolved boundary node(s) in the plan, in the order first
  *   encountered (e.g. `"LogicalRDD"`) — named directly rather than folded
  *   into a generic "something was unrecognized" message, so a person
  *   reading a report can immediately tell *why* this input's absence isn't
  *   proven.
  */
case class UnverifiableInput(inputName: String, inputLocation: String, unknownNodeTypes: List[String]) {
  def toMap: Map[String, Any] =
    Map("inputName" -> inputName, "inputLocation" -> inputLocation, "unknownNodeTypes" -> unknownNodeTypes)
}

/** The two "unexpected X can be rejected" toggles from the check list —
  * off by default, matching how most contract/schema tooling treats an
  * unlisted extra column: permitted unless a caller opts into strict mode.
  *
  * `computeFingerprint` is a third, independent opt-in (see
  * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §14.1): when true,
  * `ContractEnforcementRule.verifyOrThrow` computes a
  * `com.invaract.fingerprint.TransformationFingerprint` for the plan being
  * checked and attaches it to `VerificationResult.fingerprints`. Off by
  * default for the same reason as the other two — canonicalising and
  * hashing a whole plan on every check is real additional work this
  * module should not impose on every existing caller by default.
  *
  * `staticDataQuality` is a fourth, independent opt-in (see
  * docs/STATIC_DATA_QUALITY_VERIFICATION.md): when true,
  * `ContractEnforcementRule.verifyOrThrow` runs
  * `StaticDataQualityVerifier.verify` against the plan being checked,
  * populating `VerificationResult.dataQuality` and folding any
  * `DataQualityVerdict.Violated` result into `violations`. Off by default,
  * same reasoning as the other three: proving static data-quality
  * properties is real additional analysis work this module should not
  * impose on every existing caller by default.
  *
  * `roleConsistency` is a fifth, independent opt-in (see
  * docs/CONTRACT_MODEL.md's "Input and Output Types" section): when true,
  * `ContractEnforcementRule.verifyOrThrow` runs
  * `RoleConsistencyVerifier.verify` against the plan being checked,
  * populating `VerificationResult.roleConformance` and folding any
  * `RoleConformanceVerdict.Contradicts` result into `violations`. Off by
  * default, same reasoning as the other four — attachable via
  * `spark.invaract.roleConsistency` per the External Attachability
  * Requirement, exactly like `staticDataQuality`'s own
  * `spark.invaract.staticDataQuality`.
  *
  * `runtimeDataQuality` is a sixth: when true, the values each write puts in
  * an output are checked against its fields' declared `constraints`
  * (`RuntimeDataQuality`) - by an adapter that sees the data before it is
  * published, which hands the outcome over as `CheckedWrite.dataChecks`.
  * Where `staticDataQuality` proves a constraint from the transformation and
  * so holds for every run, this checks the rows of this run only, so it can
  * be on where the transformation is opaque. An adapter that cannot see the
  * data declares `check.runtimeDataQuality` unsupported, and a contract with
  * output constraints is then refused rather than passed unchecked.
  *
  * `fingerprintManifest` publishes the fingerprint's manifest with it
  * (`TransformationFingerprint.manifest`, docs/FINGERPRINT_CHANGE_REPORTS.md), so two
  * runs can be compared with `FingerprintDiff`; its value is the literal policy the
  * manifest shows values under. `None` (the default) publishes none. Set, a fingerprint is
  * computed whatever `computeFingerprint` says (`fingerprintRequested`).
  *
  * `fingerprintKey` keys every hash of the fingerprint (`FingerprintKey`: HMAC-SHA256), so a
  * hash cannot be matched against the hash of a guessed value without the key. `None` (the
  * default) hashes with plain SHA-256. It does not turn fingerprinting on.
  *
  * `guaranteedRules` reports the value rules the job's code guarantees that the contract does not declare
  * (`VerificationResult.undeclaredRules`), and has a dry run declare them in the contract it drafts. Off by default: a rule shows the
  * constants the job compares and writes, which can be personal data and a refusal hides. It refuses nothing.
  */
case class VerificationOptions(
  rejectUndeclaredInputs: Boolean = false,
  rejectUndeclaredFields: Boolean = false,
  computeFingerprint: Boolean = false,
  staticDataQuality: Boolean = false,
  roleConsistency: Boolean = false,
  runtimeDataQuality: Boolean = false,
  fingerprintManifest: Option[com.invaract.fingerprint.LiteralPolicy] = None,
  fingerprintKey: Option[com.invaract.fingerprint.FingerprintKey] = None,
  requireEventDelivery: Boolean = false,
  // Strict by default: an output's declared value constraint that is neither proven from the job's logic nor checked on
  // its data (`runtimeDataQuality`) refuses the write. `false` writes it anyway and logs what went unchecked.
  requireProvenConstraints: Boolean = true,
  // The write half of rejectUndeclaredFields: a column written that the contract does not declare is refused, while a
  // column of an input that is read is not. An engine that is strict about what jobs write by default sets it (Spark:
  // ContractEnforcementRule.DefaultOptions).
  rejectUndeclaredOutputFields: Boolean = false,
  guaranteedRules: Boolean = false
) {
  /** Whether an undeclared column of a written dataset is refused. */
  def refusesUndeclaredOutputColumns: Boolean = rejectUndeclaredFields || rejectUndeclaredOutputFields

  /** Whether value constraints must be proven: asked for, and not checked on the data instead. */
  def mustProveConstraints: Boolean = requireProvenConstraints && !runtimeDataQuality

  /** Whether a fingerprint is computed: asked for itself, or for its manifest. */
  def fingerprintRequested: Boolean = computeFingerprint || fingerprintManifest.isDefined
}

/** `fingerprints` is `None` unless the check that produced this result ran
  * with `VerificationOptions.computeFingerprint = true` *and* had a real
  * `ir.Plan` to fingerprint — see `ContractEnforcementRule`'s own doc for
  * exactly which branches populate it (only a real `ir.Write` check does;
  * a state-changing CALL or an invalid-contract rejection has no real
  * transformation plan behind the synthetic `UnknownPlan` `explain` renders
  * for those, so fingerprinting it would carry no real information — see
  * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §14.2).
  *
  * `dataQuality` is `Nil` unless the check that produced this result ran
  * with `VerificationOptions.staticDataQuality = true` — populated with
  * one `DataQualityCheckResult` per output field with a declared
  * `nullable: false`/`constraints` property, whatever the verdict (not
  * only `Violated`, which is instead folded into `violations` above — see
  * `ViolationType.DataQualityViolation`'s own doc). Report-only otherwise:
  * a `NotGuaranteed`/`NotStaticallyVerifiable` entry here never affects
  * `passed`.
  *
  * `roleConformance` is `Nil` unless the check that produced this result
  * ran with `VerificationOptions.roleConsistency = true` — populated with
  * one `RoleConformanceCheckResult` per dataset `RoleConsistencyVerifier`
  * could form a verdict for, whatever the verdict (not only `Contradicts`,
  * which is instead folded into `violations` above — see
  * `ViolationType.RoleConsistencyViolation`'s own doc). Report-only
  * otherwise: a `Conforms`/`CannotDetermine` entry here never affects
  * `passed`.
  *
  * `unverifiableInputs` is always populated when applicable — unlike
  * `dataQuality`/`roleConformance` above, there is no `VerificationOptions`
  * flag gating it, since this isn't new opt-in instrumentation: it's the
  * honest half of `MissingInput`'s own always-on check (see
  * `UnverifiableInput`'s own doc for why a declared input the checked plan
  * couldn't confirm reading sometimes can't be confidently reported as
  * missing either). Report-only: an entry here never becomes a `Violation`
  * and never affects `passed`.
  *
  * `undeclaredRules` is `Nil` unless the check ran with `VerificationOptions.guaranteedRules`: the rules the job's code guarantees of
  * the output's fields that the contract does not declare. Report-only.
  */
case class VerificationResult(
  status: String,
  contract: String,
  violations: List[Violation],
  fingerprints: Option[TransformationFingerprint] = None,
  dataQuality: List[DataQualityCheckResult] = Nil,
  roleConformance: List[RoleConformanceCheckResult] = Nil,
  unverifiableInputs: List[UnverifiableInput] = Nil,
  undeclaredRules: List[GuaranteedRule] = Nil
) {
  def passed: Boolean = status == "PASSED"
}

object VerificationResult {
  def of(
      contractRef: String,
      violations: List[Violation],
      fingerprints: Option[TransformationFingerprint] = None,
      dataQuality: List[DataQualityCheckResult] = Nil,
      roleConformance: List[RoleConformanceCheckResult] = Nil,
      unverifiableInputs: List[UnverifiableInput] = Nil,
      undeclaredRules: List[GuaranteedRule] = Nil
  ): VerificationResult =
    VerificationResult(
      if (violations.isEmpty) "PASSED" else "FAILED",
      contractRef,
      violations,
      fingerprints,
      dataQuality,
      roleConformance,
      unverifiableInputs,
      undeclaredRules
    )
}
