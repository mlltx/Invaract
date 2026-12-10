// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir.{Lineage, Plan, RowMutation}

/** One output column's fingerprints — see
  * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §3.
  *
  * `expression` and `lineage` answer different questions and can disagree
  * usefully: `expression` changes for any syntactic change to this
  * column's own (passthrough-resolved) declared computation; `lineage`,
  * built from `ir.Lineage`'s already-tested resolution, changes only when
  * the column's resolved source set, `DerivationKind`, or aggregation set
  * changes — so a literal changing (`amount * 1.20` → `amount * 1.25`)
  * moves `expression` but not `lineage` (same source, same `Computed`
  * derivation), while a `UDF` newly appearing in the chain moves both.
  * `combined` — `hash(expression ++ lineage)` — is the practical "did this
  * column change" signal a consumer should treat as primary.
  *
  * `nonDeterministic` is metadata only (see `NonDeterminism`'s own doc) —
  * never folded into `expression`/`lineage`/`combined`.
  *
  * `code` is `combined` with the code of every function the column's computation calls (`ir.UDF.code`): it moves
  * when the column's computation moves, and when the body of a function it calls was edited, which `combined` cannot
  * see (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 18). Equal to `combined` when the column calls no function
  * whose code was identified. Always `Some` from `TransformationFingerprinter`; `None` only in a value built by hand.
  */
final case class OutputFingerprint(
  expression: Fingerprint,
  lineage: Fingerprint,
  combined: Fingerprint,
  nonDeterministic: Option[Boolean],
  code: Option[Fingerprint] = None
) {
  def toMap: Map[String, Any] = Map(
    "expression" -> expression.toMap,
    "lineage" -> lineage.toMap,
    "combined" -> combined.toMap,
    "code" -> code.map(_.toMap),
    "nonDeterministic" -> nonDeterministic
  )
}

/** The code level (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 18): `logic` with the code of every function the
  * transformation calls - each UDF's, and each typed Dataset operation's or pandas function's - folded in, as the
  * adapter identified it (`ir.UDF.code`). It moves when `logic` moves, and when a function's body was edited with
  * nothing else changed, which `logic` cannot see: the same code fingerprints the same, whatever the session, machine
  * or the line the function sits on. Equal to `logic` when no function was identified.
  *
  * `functions` lists the functions identified, `unidentified` those whose code the adapter could not identify (a
  * Python function Spark broadcast because it was large, a database's pushed-down query, a function of an adapter that
  * identifies none): a change inside one of those moves no fingerprint, and this is where that is said. Each is
  * `name (engine type)` (`<anonymous>` when it has no name), and in `functions` its identity after it; sorted, each once.
  */
final case class CodeFingerprint(fingerprint: Fingerprint, functions: List[String], unidentified: List[String]) {
  def toMap: Map[String, Any] = fingerprint.toMap + ("functions" -> functions) + ("unidentified" -> unidentified)
}

/** The configuration a transformation's results depend on (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 17): the
  * settings the engine resolved into its expressions that change what they return, each `name=value`, sorted -
  * Spark's `evalMode=ANSI` (ANSI mode), `timeZoneId=Asia/Tokyo` (the session time zone, where an expression depends on
  * one), `legacySizeOfNull=false`. Only those the plan carries: a job with no expression a setting changes depends on
  * none, and its `settings` is empty. `fingerprint` hashes them; the same code run under another configuration has the
  * same `logic` and another `configuration`. */
final case class ConfigurationFingerprint(fingerprint: Fingerprint, settings: List[String]) {
  def toMap: Map[String, Any] = fingerprint.toMap + ("settings" -> settings)
}

/** The full fingerprint hierarchy for one transformation — see
  * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §3. `overall` covers the entire
  * plan (including, for a `Write`, its `format`/`saveMode`/`dataset`,
  * which never influence any individual `outputs` entry); `inputs` is
  * keyed `"<location>#<occurrenceIndex>"` so two occurrences of the same
  * physical dataset (a self-join) never collapse into one entry; `outputs`
  * is keyed by declared output column name.
  *
  * `rowMutation` is `None` for an ordinary INSERT/overwrite `Write` — the
  * common case — and `Some` only when `TransformationFingerprinter.
  * fingerprint` is called with an `ir.RowMutation` (a MERGE/UPDATE/DELETE's
  * `ON`/predicate/touched-columns facts, extracted separately from
  * `ir.Plan` by `spark-adapter`'s `RowMutationSupport` — see
  * `Canonicalizer.canonicalizeRowMutation`'s own doc for why `ir.Plan`
  * alone can never see these). When `Some`, `overall` also folds this
  * value in (wrapped together with the plan under a `"Transformation"`
  * tag), so a MERGE's `ON` condition changing moves `overall` even though
  * the `Write`'s own `input` plan is byte-identical; when `None`, `overall`
  * is exactly `hash(canonicalizePlan(plan))`, unchanged from before this
  * field existed.
  *
  * `logic` is `overall` without the datasets: each read is its place among the plan's reads (`src0`, `src1`, ...,
  * as `ColumnRef` qualifiers already are), the write names no location, and neither carries its catalog registration.
  * The same code run against other tables - a development and a production environment, a daily partition's path -
  * has the same `logic` and a different `overall`; reading one table instead of another moves `overall` alone. Always
  * `Some` from `TransformationFingerprinter`; `None` only in a value built by hand.
  *
  * `configuration` is the settings the results depend on (`ConfigurationFingerprint`), when the adapter reports them
  * (Spark does); `None` from an adapter that does not. It is not part of `overall` or `logic`: those describe the code.
  *
  * `code` is `logic` with the code of the functions it calls (`CodeFingerprint`). Always `Some` from
  * `TransformationFingerprinter`; `None` only in a value built by hand.
  *
  * `equivalent` is `logic` with the rewrites Spark itself treats as the same expression undone
  * (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 19): a condition's `AND`/`OR` operands in another order or grouping,
  * a comparison written the other way round (`b < a` for `a > b`) or negated (`a <= b` for `NOT (a > b)`). Two jobs
  * with the same `logic` have the same `equivalent`; a refactoring that only rewrote conditions so has another `logic`
  * and the same `equivalent`. Always `Some` from `TransformationFingerprinter`; `None` only in a value built by hand.
  */
final case class TransformationFingerprint(
  version: Int,
  overall: Fingerprint,
  inputs: Map[String, Fingerprint],
  outputs: Map[String, OutputFingerprint],
  rowMutation: Option[Fingerprint] = None,
  logic: Option[Fingerprint] = None,
  configuration: Option[ConfigurationFingerprint] = None,
  code: Option[CodeFingerprint] = None,
  equivalent: Option[Fingerprint] = None
) {
  def toMap: Map[String, Any] = Map(
    "version" -> version,
    "overall" -> overall.toMap,
    "logic" -> logic.map(_.toMap),
    "equivalent" -> equivalent.map(_.toMap),
    "code" -> code.map(_.toMap),
    "configuration" -> configuration.map(_.toMap),
    "inputs" -> inputs.map { case (k, v) => k -> v.toMap },
    "outputs" -> outputs.map { case (k, v) => k -> v.toMap },
    "rowMutation" -> rowMutation.map(_.toMap)
  )
}

/** The single entry point this module exists to provide: turn a real
  * `ir.Plan` into a `TransformationFingerprint`. Composes
  * `Canonicalizer`/`FingerprintHasher`/`ir.Lineage` — see each's own doc
  * for the underlying rules; this object only wires them together at the
  * granularities docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §3 specifies.
  */
object TransformationFingerprinter {

  /** @param rowMutation the MERGE/UPDATE/DELETE facts `spark-adapter`'s
    *   `RowMutationSupport.classify` extracted for this same `plan`, if
    *   any — `None` for an ordinary INSERT/overwrite `Write`. See
    *   `TransformationFingerprint.rowMutation`'s own doc for exactly how
    *   this affects `overall`.
    */
  def fingerprint(plan: Plan, rowMutation: Option[RowMutation] = None): TransformationFingerprint =
    fingerprint(plan, rowMutation, None)

  /** The same, with the configuration the plan's results depend on (`ConfigurationFingerprint`), as the adapter that
    * translated it reports it: each setting `name=value`. `None` when the adapter does not report it. */
  def fingerprint(plan: Plan, rowMutation: Option[RowMutation], configuration: Option[Set[String]]): TransformationFingerprint = {
    val scopeInfo = Canonicalizer.buildScopeInfo(plan)
    val substitution = scopeInfo.substitution

    // One canonicalisation and one set of hashes for the whole fingerprint: what the plan, its columns and the
    // combined hashes share is made and hashed once.
    val canon = new Canonicalizer.Canon(substitution)
    val hash = canon.digests.fingerprint _
    val planNode = canon.plan(plan)
    val rowMutationNode = rowMutation.map(Canonicalizer.canonicalizeRowMutationWith(_, canon.expr))
    val overall = rowMutationNode match {
      case Some(rmNode) => hash(CTag("Transformation", List(planNode, rmNode)))
      case None         => hash(planNode)
    }
    val rowMutationFingerprint = rowMutationNode.map(hash)
    val logical = new Canonicalizer.Canon(substitution, logical = true)
    val logicPlan = logical.plan(plan)
    val logic = logical.digests.fingerprint(rowMutationNode.fold(logicPlan)(rm => CTag("Transformation", List(logicPlan, rm))))

    // The equivalent level: canonicalised again, with the rewrites Spark treats as the same expression undone.
    val equivalence = new Canonicalizer.Canon(substitution, logical = true, equivalent = true)
    val equivalentPlan = equivalence.plan(plan)
    val equivalentFingerprint = equivalence.digests.fingerprint(rowMutation.map(Canonicalizer.canonicalizeRowMutationWith(_, equivalence.expr))
      .fold(equivalentPlan)(rm => CTag("Transformation", List(equivalentPlan, rm))))

    // The code level: canonicalised again, with each function's code, only when a function has any - otherwise it is
    // the canonical form already hashed, and `code` is `logic` (and each column's `combined`).
    val withCode = canon.functions.exists(_._3.isDefined)
    lazy val coded = new Canonicalizer.Canon(substitution, logical = true, withCode = true)

    val inputs = scopeInfo.reads
      .map(r => r.inputKey -> hash(CTag("Read", List(CanonicalNode.stringLeaf(r.location)))))
      .toMap

    val resolvedExprs = Canonicalizer.resolvedOutputs(plan)
    val lineages = Lineage.trace(plan)
    val nonDeterminism = new NonDeterminism.Classifier

    val outputs = lineages.map { columnLineage =>
      val name = columnLineage.output.name
      val resolvedExprOpt = resolvedExprs.get(name)
      val exprNode = resolvedExprOpt.map(canon.expr).getOrElse(CTag("NoExpression"))
      val lineageNode = Canonicalizer.canonicalizeLineage(columnLineage, substitution)

      val exprFingerprint = hash(exprNode)
      val lineageFingerprint = hash(lineageNode)
      val combinedFingerprint = hash(CTag("Combined", List(exprNode, lineageNode)))
      val nonDeterministic = resolvedExprOpt.flatMap(nonDeterminism.classify)
      val codeFingerprint =
        if (withCode) coded.digests.fingerprint(CTag("Combined", List(resolvedExprOpt.map(coded.expr).getOrElse(CTag("NoExpression")), lineageNode)))
        else combinedFingerprint

      name -> OutputFingerprint(exprFingerprint, lineageFingerprint, combinedFingerprint, nonDeterministic, Some(codeFingerprint))
    }.toMap

    val code = {
      val fingerprint =
        if (withCode) {
          val codedPlan = coded.plan(plan)
          coded.digests.fingerprint(rowMutation.map(Canonicalizer.canonicalizeRowMutationWith(_, coded.expr))
            .fold(codedPlan)(rm => CTag("Transformation", List(codedPlan, rm))))
        } else logic
      def label(name: Option[String], engineType: Option[String]) = name.getOrElse("<anonymous>") + engineType.fold("")(t => s" ($t)")
      val functions = canon.functions
      CodeFingerprint(
        fingerprint,
        functions.collect { case (name, engineType, Some(identity)) => s"${label(name, engineType)} $identity" }.distinct.sorted,
        functions.collect { case (name, engineType, None) => label(name, engineType) }.distinct.sorted
      )
    }

    val configurationFingerprint = configuration.map { settings =>
      val sorted = settings.toList.sorted
      ConfigurationFingerprint(hash(CTag("Configuration", sorted.map(CanonicalNode.stringLeaf))), sorted)
    }

    TransformationFingerprint(FingerprintHasher.CurrentVersion, overall, inputs, outputs, rowMutationFingerprint, Some(logic),
      configurationFingerprint, Some(code), Some(equivalentFingerprint))
  }
}
