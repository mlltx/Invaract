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
  *
  * `manifest` is the canonical trees all of the above were hashed from, with every node's hash
  * (`FingerprintManifest`), when one was asked for: what `FingerprintDiff` compares two runs with. `None` otherwise;
  * `toMap` then has no `manifest` key at all, so an event without one is as it was.
  *
  * `attestation` is a signature over the fingerprint, its manifest and the run it was published for, made with a key the
  * platform holds (`FingerprintAttestation`), when the deployment signs its fingerprints. `None` otherwise, and `toMap`
  * then has no `attestation` key.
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
  equivalent: Option[Fingerprint] = None,
  manifest: Option[FingerprintManifest] = None,
  attestation: Option[FingerprintAttestation] = None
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
  ) ++ manifest.map(m => "manifest" -> m.toMap) ++ attestation.map(a => "attestation" -> a.toMap)
}

/** A signature over a published fingerprint (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 20): `algorithm` is the
  * signature algorithm (`SHA256withECDSA`, `SHA256withRSA`, `Ed25519`), `signature` its value in base64. What is signed,
  * and how it is checked, is `verification-core`'s `FingerprintSigning`. */
final case class FingerprintAttestation(algorithm: String, signature: String) {
  def toMap: Map[String, Any] = Map("algorithm" -> algorithm, "signature" -> signature)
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
  def fingerprint(plan: Plan, rowMutation: Option[RowMutation], configuration: Option[Set[String]]): TransformationFingerprint =
    fingerprint(plan, rowMutation, configuration, None)

  /** The same, with the manifest of the trees it hashed (`TransformationFingerprint.manifest`) when `manifest` names
    * the literal policy to show its literals under. */
  def fingerprint(plan: Plan, rowMutation: Option[RowMutation], configuration: Option[Set[String]],
                  manifest: Option[LiteralPolicy]): TransformationFingerprint =
    fingerprint(plan, rowMutation, configuration, manifest, SensitiveColumns.None, None)

  /** The same, the manifest hiding every literal in an expression that reads one of `sensitive`'s columns, whatever
    * the literal policy (`SensitiveColumns`; the fingerprint's hashes do not depend on it), and every hash keyed by
    * `key` when there is one (`FingerprintKey`: HMAC-SHA256, each `algorithm` naming the key, each function's code
    * identity its MAC). */
  def fingerprint(plan: Plan, rowMutation: Option[RowMutation], configuration: Option[Set[String]],
                  manifest: Option[LiteralPolicy], sensitive: SensitiveColumns, key: Option[FingerprintKey]): TransformationFingerprint = {
    // Column references are marked only for a manifest: no fingerprint without one pays for it.
    val (classified, marks) =
      if (manifest.isDefined && (sensitive ne SensitiveColumns.None)) (sensitive, SensitiveMarks()) else (SensitiveColumns.None, SensitiveMarks.none)
    val builder = manifest.map(new FingerprintManifest.Builder(_, marks, classified.lowercaseOutputs))
    // by name: no root's name is built when no manifest is asked for. `classifiedOutput` for the roots of an output
    // column the contract classifies, whose every literal the manifest hides.
    def keep(name: => String, node: CanonicalNode, digests: Digests, classifiedOutput: Boolean = false): Unit =
      builder.foreach(_.add(name, node, digests, classifiedOutput))
    /** `node`'s fingerprint, its tree kept in the manifest as `name`. */
    def kept(name: String, node: CanonicalNode, digests: Digests, classifiedOutput: Boolean = false): Fingerprint = {
      keep(name, node, digests, classifiedOutput); digests.fingerprint(node)
    }
    /** A plan's tree with the row mutation's beside it, when the write has one. */
    def withMutation(planNode: CanonicalNode, rm: Option[CanonicalNode]): CanonicalNode =
      rm.fold(planNode)(m => CTag("Transformation", List(planNode, m)))
    val scopeInfo = Canonicalizer.buildScopeInfo(plan)
    val substitution = scopeInfo.substitution
    def canonOf(logical: Boolean = false, withCode: Boolean = false, equivalent: Boolean = false) =
      new Canonicalizer.Canon(substitution, logical, withCode, equivalent, classified, marks, key)

    // One canonicalisation and one set of hashes for the whole fingerprint: what the plan, its columns and the
    // combined hashes share is made and hashed once.
    val canon = canonOf()
    val planNode = canon.plan(plan)
    val rowMutationNode = rowMutation.map(Canonicalizer.canonicalizeRowMutationWith(_, canon.expr))
    val overall = kept("overall", withMutation(planNode, rowMutationNode), canon.digests)
    val rowMutationFingerprint = rowMutationNode.map(kept("rowMutation", _, canon.digests))
    val logical = canonOf(logical = true)
    val logicNode = withMutation(logical.plan(plan), rowMutationNode)
    val logic = kept("logic", logicNode, logical.digests)

    // The equivalent level: canonicalised again, with the rewrites Spark treats as the same expression undone.
    val equivalence = canonOf(logical = true, equivalent = true)
    val equivalentFingerprint = kept("equivalent",
      withMutation(equivalence.plan(plan), rowMutation.map(Canonicalizer.canonicalizeRowMutationWith(_, equivalence.expr))), equivalence.digests)

    // The code level: canonicalised again, with each function's code, only when a function has any - otherwise it is
    // the canonical form already hashed, and `code` is `logic` (and each column's `combined`).
    val withCode = canon.functions.exists(_._3.isDefined)
    lazy val coded = canonOf(logical = true, withCode = true)

    val inputs = scopeInfo.reads.map { r =>
      r.inputKey -> kept(s"input/${r.inputKey}", CTag("Read", List(CanonicalNode.stringLeaf(r.location))), canon.digests)
    }.toMap

    val resolvedExprs = Canonicalizer.resolvedOutputs(plan)
    val lineages = Lineage.trace(plan)
    val nonDeterminism = new NonDeterminism.Classifier

    val outputs = lineages.map { columnLineage =>
      val name = columnLineage.output.name
      val resolvedExprOpt = resolvedExprs.get(name)
      val exprNode = resolvedExprOpt.map(canon.expr).getOrElse(CTag("NoExpression"))
      val lineageNode = Canonicalizer.canonicalizeLineage(columnLineage, substitution)

      val classifiedColumn = classified.lowercaseOutputs(name.toLowerCase(java.util.Locale.ROOT))
      val exprFingerprint = kept(s"output/$name/expression", exprNode, canon.digests, classifiedColumn)
      val lineageFingerprint = kept(s"output/$name/lineage", lineageNode, canon.digests, classifiedColumn)
      val combinedNode = CTag("Combined", List(exprNode, lineageNode))
      val combinedFingerprint = kept(s"output/$name/combined", combinedNode, canon.digests, classifiedColumn)
      val nonDeterministic = resolvedExprOpt.flatMap(nonDeterminism.classify)
      val codeFingerprint =
        if (withCode) kept(s"output/$name/code",
          CTag("Combined", List(resolvedExprOpt.map(coded.expr).getOrElse(CTag("NoExpression")), lineageNode)), coded.digests, classifiedColumn)
        else { keep(s"output/$name/code", combinedNode, canon.digests, classifiedColumn); combinedFingerprint }

      name -> OutputFingerprint(exprFingerprint, lineageFingerprint, combinedFingerprint, nonDeterministic, Some(codeFingerprint))
    }.toMap

    val code = {
      val fingerprint =
        if (withCode)
          kept("code", withMutation(coded.plan(plan), rowMutation.map(Canonicalizer.canonicalizeRowMutationWith(_, coded.expr))), coded.digests)
        else {
          keep("code", logicNode, logical.digests)
          logic
        }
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
      ConfigurationFingerprint(kept("configuration", CTag("Configuration", sorted.map(CanonicalNode.stringLeaf)), canon.digests), sorted)
    }

    TransformationFingerprint(FingerprintHasher.CurrentVersion, overall, inputs, outputs, rowMutationFingerprint, Some(logic),
      configurationFingerprint, Some(code), Some(equivalentFingerprint),
      builder.map(_.result(scopeInfo.reads.map(r => r.positionalId -> r.location).toMap)))
  }

  /** A fingerprint read back from `toMap`'s shape, as a JSON or YAML reader gives it (an event's `fingerprints`): maps
    * and lists, Scala's or Java's, numbers of any `Number` type, absent and null alike for an absent level. `Left` with
    * what is wrong. What `FingerprintDiff` needs: a fingerprint published by an older Invaract without some level reads
    * with that level absent. */
  def fromMap(value: Any): Either[String, TransformationFingerprint] = {
    import Untyped._
    def fingerprintOf(m: Map[String, Any], what: String): Either[String, Fingerprint] =
      for {
        version <- int(m, "version", what)
        algorithm <- present(m, "algorithm").map(String.valueOf).toRight(s"$what has no algorithm")
        value <- present(m, "value").map(String.valueOf).toRight(s"$what has no value")
      } yield Fingerprint(version, algorithm, value)
    def fingerprint(v: Any, what: String): Either[String, Fingerprint] = obj(v, what).flatMap(fingerprintOf(_, what))
    /** `key`'s fingerprint, which `owner` must have; problems inside it are `label`'s. */
    def required(m: Map[String, Any], key: String, owner: String, label: String): Either[String, Fingerprint] =
      present(m, key).toRight(s"$owner has no $key").flatMap(fingerprint(_, label))
    def optional[A](m: Map[String, Any], key: String)(read: Any => Either[String, A]): Either[String, Option[A]] =
      present(m, key).fold[Either[String, Option[A]]](Right(None))(v => read(v).map(Some(_)))
    def each[A](m: Map[String, Any])(read: (String, Any) => Either[String, A]): Either[String, Map[String, A]] =
      m.foldLeft[Either[String, Map[String, A]]](Right(Map.empty)) { case (acc, (k, v)) => acc.flatMap(done => read(k, v).map(a => done + (k -> a))) }
    /** A level that carries lists beside its own fingerprint (`configuration`, `code`), read from one map. */
    def withLists[A](v: Any, what: String)(build: (Fingerprint, Map[String, Any]) => A): Either[String, A] =
      obj(v, what).flatMap(c => fingerprintOf(c, what).map(build(_, c)))
    for {
      m <- obj(value, "the fingerprint")
      version <- int(m, "version", "the fingerprint")
      overall <- required(m, "overall", "the fingerprint", "overall")
      rawInputs <- obj(m.getOrElse("inputs", Map.empty), "inputs")
      inputs <- each(rawInputs)((k, v) => fingerprint(v, s"input $k"))
      rawOutputs <- obj(m.getOrElse("outputs", Map.empty), "outputs")
      outputs <- each(rawOutputs) { (name, v) =>
        obj(v, s"column $name").flatMap { o =>
          for {
            expression <- required(o, "expression", s"column $name", s"column $name's expression")
            lineage <- required(o, "lineage", s"column $name", s"column $name's lineage")
            combined <- required(o, "combined", s"column $name", s"column $name's combined")
            code <- optional(o, "code")(fingerprint(_, s"column $name's code"))
          } yield OutputFingerprint(expression, lineage, combined, present(o, "nonDeterministic").collect { case b: java.lang.Boolean => b.booleanValue }, code)
        }
      }
      rowMutation <- optional(m, "rowMutation")(fingerprint(_, "rowMutation"))
      logic <- optional(m, "logic")(fingerprint(_, "logic"))
      equivalent <- optional(m, "equivalent")(fingerprint(_, "equivalent"))
      configuration <- optional(m, "configuration")(withLists(_, "configuration")((f, c) => ConfigurationFingerprint(f, texts(c.getOrElse("settings", Nil)))))
      code <- optional(m, "code")(withLists(_, "code")((f, c) => CodeFingerprint(f, texts(c.getOrElse("functions", Nil)), texts(c.getOrElse("unidentified", Nil)))))
      manifest <- optional(m, "manifest")(FingerprintManifest.fromMap)
      attestation <- optional(m, "attestation")(v => obj(v, "the attestation").flatMap { a =>
        for {
          algorithm <- present(a, "algorithm").map(String.valueOf).toRight("the attestation has no algorithm")
          signature <- present(a, "signature").map(String.valueOf).toRight("the attestation has no signature")
        } yield FingerprintAttestation(algorithm, signature)
      })
      read = TransformationFingerprint(version, overall, inputs, outputs, rowMutation, logic, configuration, code, equivalent, manifest, attestation)
      _ <- manifest.flatMap(mismatch(read, _)).toLeft(())
    } yield read
  }

  /** Where `manifest` does not describe `fingerprint`: a version of its own, or a root that is not the start of the hash
    * the fingerprint publishes for it. Never so for what Invaract writes; so for a manifest edited, or put together
    * from two events, which a comparison would otherwise read as the run's. */
  private[fingerprint] def mismatch(fingerprint: TransformationFingerprint, manifest: FingerprintManifest): Option[String] = {
    val published: List[(String, Fingerprint)] =
      List("overall" -> Some(fingerprint.overall), "logic" -> fingerprint.logic, "equivalent" -> fingerprint.equivalent,
        "code" -> fingerprint.code.map(_.fingerprint), "configuration" -> fingerprint.configuration.map(_.fingerprint),
        "rowMutation" -> fingerprint.rowMutation).collect { case (name, Some(f)) => name -> f } ++
        fingerprint.inputs.toList.map { case (key, f) => s"input/$key" -> f } ++
        fingerprint.outputs.toList.flatMap { case (column, o) =>
          List("expression" -> Some(o.expression), "lineage" -> Some(o.lineage), "combined" -> Some(o.combined), "code" -> o.code)
            .collect { case (level, Some(f)) => s"output/$column/$level" -> f }
        }
    if (manifest.version != fingerprint.version)
      Some(s"the manifest is of fingerprint version ${manifest.version}, but its fingerprint of version ${fingerprint.version}")
    else published.sortBy(_._1).collectFirst {
      case (name, f) if manifest.roots.get(name).exists(_ != FingerprintManifest.id(f.value)) =>
        s"the manifest's root $name is not the start of the fingerprint's $name hash: the manifest was edited, or comes from another event"
    }
  }
}
