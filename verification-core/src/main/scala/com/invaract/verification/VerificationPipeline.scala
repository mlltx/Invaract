// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import scala.util.control.NonFatal

import com.invaract.contract.{Contract, ContractValidator, LogicalSchema}
import com.invaract.fingerprint.{LiteralPolicy, SensitiveColumns, TransformationFingerprint, TransformationFingerprinter}
import com.invaract.ir
import com.invaract.ir.PlanPrinter
import com.invaract.verification.notification.{CatalogInfo, ContractValidationEvent, JobInfo, LineageDataset, NotificationSink, WriteLineage}

import org.slf4j.LoggerFactory

/** Everything an engine adapter hands the pipeline about one write it has
  * translated, so that what happens next - every check, the fingerprint, the
  * published event, the rejection - is the same for every engine.
  *
  * @param plan the translated plan; its root is the `ir.Write` being checked.
  * @param inputSchemas every recognized read the write depends on, as
  *   (location, schema), already mapped to `LogicalSchema` by the adapter.
  * @param outputSchema the schema of the data being written (not of the
  *   engine's command node).
  * @param caseSensitive whether the engine matches column names
  *   case-sensitively (Spark: `spark.sql.caseSensitive`).
  * @param rowMutation the adapter's row-level DML classification of this plan,
  *   `None` when it is not DML at all.
  * @param lineageBoundaryTypes the `ir.UnknownPlan.sourceType`s this engine
  *   treats as an unresolved lineage boundary (see `StructuralVerifier.verify`).
  * @param resolutionNotes the adapter's caveats about lineage it had to assume
  *   when resolving boundaries (Spark: the `CheckpointResolution` diagnostics);
  *   disclosed with the fingerprint, since the hash cannot reflect them.
  * @param partitioning how the write lays out its data, when the adapter
  *   knows it; checked against an output's declared partition keys
  *   (`check.partitioning`). `None` leaves it unchecked, the same
  *   both-sides-known rule as a write's format.
  * @param dataChecks what the adapter found evaluating the written output's
  *   `RuntimeDataQuality.checks` on this write's data, for an adapter that
  *   sees it before it is published; used only with
  *   `VerificationOptions.runtimeDataQuality` on.
  * @param formatOptions the format options each dataset was read or written
  *   with, by location, for an adapter that knows them (a CSV read's
  *   `delimiter`, `header`, ...: `CsvOptionsChecker.Names`); checked against
  *   the datasets' declared CSV options (`check.csvOptions`). An option not
  *   reported, and a location not in the map, are not checked.
  * @param inputFormats the format each read used, by its location (`parquet`,
  *   `csv`, `delta`, ...: `com.invaract.contract.Formats`), for an adapter
  *   that knows them; checked against the inputs' declared formats
  *   (`check.inputFormat`). A location not in the map is not checked.
  * @param lineagePlan the plan column lineage is traced through, when it is not `plan`: the same write, spelled as what
  *   it computes rather than as what is checked. Spark's is a Delta MERGE's, its clauses over the target joined to the
  *   source, where `plan` is the source the contract's inputs are checked against. Never verified, only traced.
  */
final case class CheckedWrite(
    plan: ir.Plan,
    inputSchemas: List[(String, LogicalSchema)],
    outputSchema: LogicalSchema,
    caseSensitive: Boolean,
    rowMutation: Option[MutationClassification],
    lineageBoundaryTypes: Set[String],
    resolutionNotes: List[String] = Nil,
    dataChecks: List[DataCheckResult] = Nil,
    partitioning: Option[WritePartitioning] = None,
    formatOptions: Map[String, Map[String, String]] = Map.empty,
    inputFormats: Map[String, String] = Map.empty,
    lineagePlan: Option[ir.Plan] = None,
    // false when another write the adapter checks names this one's output better, and publishes its lineage: Spark's
    // CREATE TABLE AS SELECT into a catalog that places the table, which Spark fills with an append that knows where
    publishLineage: Boolean = true,
    // the configuration the plan's results depend on, each setting `name=value` (`evalMode=ANSI`), as the adapter reports
    // it, for the configuration fingerprint (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 17); `None` when it does not
    configuration: Option[Set[String]] = None,
    // the write lays the target's own rows out again and adds none (Iceberg's rewrite_data_files): like a row-level
    // change, its read of the target is not an input, and there is no value in it to prove
    rewritesInPlace: Boolean = false,
    // the write adds only the rows its target does not have yet, and reads the target to tell (an insert-only MERGE, which Spark
    // runs as an append): that read is not an input either. Unlike `rewritesInPlace`, its rows are new, and their values checked
    comparesWithTarget: Boolean = false
)

/** How a write lays out its data: the columns it partitions by, in order (empty when it does not partition), and what an
  * overwrite replaces (`static` or `dynamic`, `com.invaract.contract.PartitionOverwriteModes`). */
final case class WritePartitioning(columns: List[String], overwriteMode: String)

/** The engine-neutral half of enforcement: given a contract and what an adapter
  * recognized about one operation, verify it, publish the outcome, and throw
  * `ContractViolationException` to abort it if it fails.
  *
  * An engine adapter is responsible for the engine-specific part only -
  * recognizing an operation, translating it into `ir.Plan`, mapping its schemas
  * into `LogicalSchema`, classifying DML - and then calls one of the three
  * entry points below. It does not re-implement validation, the verifier
  * ordering, fingerprinting, event publishing or the explanation text, so two
  * engines cannot drift apart on them. This is the code that used to live
  * inline in `spark-adapter`'s `ContractEnforcementRule.verifyOrThrow`.
  *
  *   - `verifyWrite` - a recognized write (`ir.Write`).
  *   - `verifyStateChange` - a state-changing, non-write operation that commits
  *     a schema change at a location (Spark: Iceberg `CALL` procedures).
  *   - `rejectUnverifiableWrite` - the fail-closed response to an operation
  *     that looks like it writes but the adapter could not translate.
  */
object VerificationPipeline {
  private val logger = LoggerFactory.getLogger(VerificationPipeline.getClass)

  /** Verifies `write` against `contract`, publishes a `ContractValidationEvent`
    * to `sink` when one is configured, and throws `ContractViolationException`
    * if any violation was found.
    *
    * `write` is by-name on purpose: the contract itself is validated *first*
    * (`requireValidContract`), and only then is the adapter asked to build the
    * `CheckedWrite`. Every check below assumes a structurally sound contract,
    * and building the write (gathering schemas, translating) can fail on a
    * plan the contract has no bearing on - an adapter must not be able to get
    * that order wrong by calling the two steps itself.
    *
    * `capabilities` is the adapter's own declaration of what it can verify (see
    * `AdapterCapabilities`). When given, a contract that relies on something the
    * adapter declares `Unsupported` is rejected with `UNSUPPORTED_CONTRACT_FEATURE`
    * rather than passing a requirement nothing verified (see `CapabilityCheck`);
    * `None` skips the check.
    *
    * `job` identifies the engine and job (see `JobInfo`) and rides on every event this publishes -
    * the validation event for a pass or a rejection alike. An adapter that publishes events supplies it;
    * `runId` remains for an adapter that knows only a run id, and is taken from `job` when not given.
    */
  /** Why no fingerprint is computed although `computeFingerprint` is on: the adapter declares it cannot compute one. `None`
    * when one is computed, or none was asked for. */
  private[verification] def fingerprintSkipped(options: VerificationOptions, capabilities: Option[AdapterCapabilities]): Option[String] =
    capabilities.filter(c => options.fingerprintRequested && c.supportOf(Capability.AnalysisFingerprint) == Support.Unsupported).map { c =>
      s"computeFingerprint is on, but the ${c.adapter} adapter does not compute fingerprints" +
        c.entryOf(Capability.AnalysisFingerprint).note.fold("")(n => s" ($n)") + ", so this check publishes none"
    }

  def verifyWrite(
      contract: Contract,
      write: => CheckedWrite,
      options: VerificationOptions,
      sink: Option[NotificationSink] = None,
      runId: Option[String] = None,
      capabilities: Option[AdapterCapabilities] = None,
      job: Option[JobInfo] = None
  ): Unit = verifyWrite(contract, write, options, sink, runId, capabilities, job, None)

  /** The same, for an adapter that may check one write more than once (Spark checks a `saveAsTable` and the insert it
    * runs inside it): `writeKey` names the write, and every check of it publishes the same key
    * (`ContractValidationEvent.writeKey`), so a consumer counts writes, not checks. */
  def verifyWrite(
      contract: Contract,
      write: => CheckedWrite,
      options: VerificationOptions,
      sink: Option[NotificationSink],
      runId: Option[String],
      capabilities: Option[AdapterCapabilities],
      job: Option[JobInfo],
      writeKey: Option[String]
  ): Unit = {
    requireValidContract(contract, sink, runId, job)
    val checked = write
    val result = evaluateWrite(contract, checked, options, capabilities)
    // a sink has them in the event (`undeclaredRules`); without one, the log is the only place they can be read, as a dry run's draft is
    if (sink.isEmpty)
      undeclaredRulesText(result, PlanRuleVerifier.writeLocation(PlanFacts.of(checked.plan))).filter(undeclaredRulesSaid.firstTime).foreach(logger.warn)
    recordValidation(contract, result, sink, runId, job, options, checked.plan, writeKey, lineageFor(contract, checked, sink, capabilities))
    if (!result.passed) {
      throw new ContractViolationException(result, explain(contract, checked.plan, result))
    }
  }

  /** `verifyWrite`'s verdict on `checked`, published nowhere and thrown by no one: for an adapter that judges a write more than
    * once (the Python I/O adapter checks a write's columns before its data is staged, and its empty values after) and publishes
    * only the verdict that counts. Assumes `contract` is valid (`requireValidContract`). */
  private[invaract] def evaluateWrite(
      contract: Contract,
      checked: CheckedWrite,
      options: VerificationOptions,
      capabilities: Option[AdapterCapabilities]
  ): VerificationResult = {
    // Not a contract requirement either (as a fingerprint is not), so an adapter that cannot say does not refuse the write.
    guaranteedRulesSkipped(options, capabilities).foreach(logger.warn)
    val capabilityViolations = capabilities.toList.flatMap(CapabilityCheck.violations(contract, options, _))

    // The plan's shape (reads, unknown nodes, aggregates, joins, filters) is
    // gathered once here and shared by every verifier below, instead of each
    // walking the plan itself - see `PlanFacts`.
    val planFacts = PlanFacts.of(checked.plan)
    // Every rule/data-quality finding below is about this write.
    val writeLocation = PlanRuleVerifier.writeLocation(planFacts)

    // A row-level change (DELETE / UPDATE / MERGE) or a compaction happens in place: the table it reads is the one it
    // changes.
    val inPlaceTarget = if (checked.rowMutation.isDefined || checked.rewritesInPlace || checked.comparesWithTarget) writeLocation else None
    val structuralResult =
      StructuralVerifier.verify(
        contract, planFacts, checked.inputSchemas, checked.outputSchema, options, checked.caseSensitive, checked.lineageBoundaryTypes, inPlaceTarget
      )

    // Checked alongside (never instead of) StructuralVerifier's own checks.
    val ruleFindings = ruleViolations(contract, planFacts, checked.rowMutation)

    // See docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 14.2: this is the
    // one branch with a real, complete ir.Plan in hand. The RowMutation (if
    // any) feeds the fingerprint too - a MERGE's ON condition, or a
    // conditional DELETE's predicate, is real transformation-defining
    // behavior that ir.Plan alone never captures. Only the Extracted case has
    // an actual RowMutation to pass.
    // A fingerprint is not a contract requirement, so an adapter that declares it unsupported does not refuse the write
    // (CapabilityCheck); it is not computed either, since that adapter's plan would give one that misleads (Beam's
    // graph cannot see inside the functions a step runs). Said once, at WARN, rather than left as a missing field.
    val skipped = fingerprintSkipped(options, capabilities)
    skipped.foreach(logger.warn)
    val fingerprints =
      if (options.fingerprintRequested && skipped.isEmpty) {
        val mutation = checked.rowMutation.collect { case MutationClassification.Extracted(_, m) => m }
        // Disclosed, not silently absorbed: a boundary that stayed unresolved
        // can only be fingerprinted as an opaque node, and a resolution that
        // had to pick the most recent of several same-source plans is an
        // assumption. Either way the hash is still fully stable and
        // deterministic for this exact plan - it just may not reflect what
        // happened upstream of the boundary - so it is logged once per check,
        // at WARN, rather than left for a reader of the hash alone to discover.
        fingerprintCaveat(unresolvedBoundaryTypes(planFacts.unknownPlans, checked.lineageBoundaryTypes), checked.resolutionNotes).foreach(logger.warn)
        // A manifest hides every literal next to a column the contract classifies, whatever its literal policy.
        fingerprintSafely(manifest => TransformationFingerprinter.fingerprint(checked.plan, mutation, checked.configuration, manifest,
          manifest.fold(SensitiveColumns.None)(_ => SensitivityLineage.sensitiveColumns(planFacts, contract)), options.fingerprintKey),
          options.fingerprintManifest)
      } else None

    // See VerificationOptions.staticDataQuality's own doc and
    // docs/STATIC_DATA_QUALITY_VERIFICATION.md: dataQualityResults is
    // report-only (every verdict, kept for VerificationResult.dataQuality),
    // while only its Violated entries become real Violations that can fail
    // this check and abort the write.
    // Under requireProvenConstraints (the default) the analysis runs whether or not it was asked for, and what it cannot
    // decide refuses the write too. An engine whose plans cannot be analysed is refused by CapabilityCheck above instead.
    val canProve = !capabilities.exists(_.supportOf(Capability.AnalysisStaticDataQuality) == Support.Unsupported)
    def unprovenIn(results: List[DataQualityCheckResult]) =
      writeLocation.toList.flatMap(StaticDataQualityVerifier.unproven(contract, _, results))
    val mustProve = options.mustProveConstraints && canProve && unprovenIn(Nil).nonEmpty
    val dataQualityResults = if (options.staticDataQuality || mustProve) StaticDataQualityVerifier.verifyWithEvidence(contract, planFacts) else Nil
    // A DELETE and a compaction add no values, so they have nothing to prove.
    val addsValues = !checked.rewritesInPlace && !checked.rowMutation.exists(_.kind == MutationKind.Delete)
    val unproven = if (addsValues && !options.runtimeDataQuality) unprovenIn(dataQualityResults) else Nil
    val unprovenViolations =
      if (options.requireProvenConstraints && canProve)
        unproven.map { case (field, constraint) =>
          Violations.dataQualityUnproven(field, constraint, writeLocation, dataQualityResults.find(r => r.field == field && r.constraint == constraint).flatMap(_.reason))
        }
      else Nil
    val dataQualityViolations = StaticDataQualityVerifier.violations(dataQualityResults, writeLocation) ++ unprovenViolations
    // See VerificationOptions.roleConsistency's own doc and
    // docs/CONTRACT_MODEL.md's "Input and Output Types" section: only
    // Contradicts entries become Violations; the rest are report-only.
    val roleConformanceResults = if (options.roleConsistency) RoleConsistencyVerifier.verify(contract, planFacts) else Nil
    val roleConsistencyViolations = RoleConsistencyVerifier.violations(contract, roleConformanceResults)
    // See VerificationOptions.runtimeDataQuality: what the adapter found in this write's data.
    val runtimeDataQualityViolations = if (options.runtimeDataQuality) RuntimeDataQuality.violations(checked.dataChecks, writeLocation) else Nil
    val partitioningViolations = OutputChecker.partitioningCheck(contract, checked.plan, checked.partitioning)
    val csvViolations = CsvOptionsChecker.check(contract, checked.plan, planFacts.reads, checked.formatOptions)
    val inputFormatViolations = InputChecker.formatFindings(contract, planFacts.reads, checked.inputFormats)

    // The plan is the rows the write adds: not a row-level change's, nor a compaction's.
    val writesItsRows = checked.rowMutation.isEmpty && !checked.rewritesInPlace && canProve
    val structuralViolations = if (writesItsRows) withoutProvenNullability(structuralResult.violations, contract, planFacts) else structuralResult.violations
    val undeclaredRules = if (options.guaranteedRules && writesItsRows) GuaranteedRules.undeclared(contract, planFacts) else Nil

    val result = VerificationResult.of(
      structuralResult.contract,
      capabilityViolations ++ structuralViolations ++ ruleFindings ++ dataQualityViolations ++ roleConsistencyViolations ++
        runtimeDataQualityViolations ++ partitioningViolations ++ csvViolations ++ inputFormatViolations,
      fingerprints,
      dataQualityResults,
      roleConformanceResults,
      structuralResult.unverifiableInputs,
      undeclaredRules
    )
    // it says the write goes ahead, which one refused for another reason does not
    if (result.passed) uncheckedWarning(options, unproven, writeLocation).foreach(warning => logger.warn(LogText.oneLine(warning)))
    result
  }

  /** `violations` without an output column's `OUTPUT_FIELD_NULLABILITY_MISMATCH` where the job's logic rules nulls out
    * (`WHERE id IS NOT NULL`, an inner join on `id`): an engine's schema goes on saying a column may be null after either. The
    * analysis runs only when there is such a violation. */
  private def withoutProvenNullability(violations: List[Violation], contract: Contract, facts: PlanFacts): List[Violation] = {
    lazy val proven = StaticDataQualityVerifier.neverNull(contract, facts)
    violations.filterNot(v => v.violationType == ViolationType.OutputFieldNullabilityMismatch && v.column.exists(proven))
  }

  /** Why no guaranteed rules are listed although `guaranteedRules` is on: the adapter's plans do not show how a column is computed. */
  private[invaract] def guaranteedRulesSkipped(options: VerificationOptions, capabilities: Option[AdapterCapabilities]): Option[String] =
    capabilities.filter(c => options.guaranteedRules && c.supportOf(Capability.AnalysisStaticDataQuality) == Support.Unsupported).map { c =>
      s"guaranteedRules is on, but the ${c.adapter} adapter cannot tell which rules a job's code guarantees, so none are listed"
    }

  /** What `contract.rules` find in a write: the row-level change's own rules, and the rules about the whole plan's shape.
    *
    * `Extracted` runs the normal rule check; `Unverifiable` (the adapter recognized the plan as DML of a given kind but could not
    * extract what a rule of that kind needs) fails closed instead of silently skipping the rule, but only when the contract
    * actually declares a rule that kind is relevant to - `RuleVerifier.anyRuleAppliesTo` decides that (built-in or custom rule
    * types alike), so a DML this adapter can't fully verify doesn't spuriously fail a contract that only declares a rule about
    * another kind. `PlanRuleVerifier` checks the other rule family (`RuleType.PlanShapeTypes` - grouping, join, filter shape)
    * against the whole translated plan, so it runs whether or not there is a `rowMutation`. */
  private[verification] def ruleViolations(contract: Contract, planFacts: PlanFacts, rowMutation: Option[MutationClassification]): List[Violation] = {
    val writeLocation = PlanRuleVerifier.writeLocation(planFacts)
    val changeViolations = rowMutation match {
      case Some(MutationClassification.Extracted(_, mutation)) =>
        RuleVerifier.verify(contract.rules, mutation, contract.customRuleTypes, writeLocation)
      case Some(MutationClassification.Unverifiable(kind)) =>
        if (RuleVerifier.anyRuleAppliesTo(contract.rules, kind, contract.customRuleTypes)) List(unverifiableDmlViolation(kind, writeLocation)) else Nil
      case None => Nil
    }
    changeViolations ++ PlanRuleVerifier.verify(contract.rules, planFacts)
  }

  /** What to warn about a write whose `unproven` constraints nothing checks: something only when
    * `requireProvenConstraints` is off (on, they are violations instead) and there are any. */
  private[invaract] def uncheckedWarning(options: VerificationOptions, unproven: List[(String, String)], location: Option[String]): Option[String] =
    if (!options.requireProvenConstraints && unproven.nonEmpty) Some(uncheckedConstraints(unproven, location)) else None

  /** One log line with the rules `guaranteedRules` found, each as the contract would declare it. */
  private[verification] def undeclaredRulesText(result: VerificationResult, location: => Option[String]): Option[String] =
    if (result.undeclaredRules.isEmpty) None
    else Some(LogText.oneLine(s"Invaract: the job's code guarantees rules that contract ${result.contract} does not declare for " +
      s"${location.getOrElse("an output")}: ${result.undeclaredRules.map(r => s"${r.field}: ${r.rule}").mkString("; ")}"))

  /** What this process has logged of them: one write is checked several times (`writeKey`), and a stream's every micro-batch. */
  private val undeclaredRulesSaid = new SaidOnce(1000)

  /** Lines already logged, the newest `most` of them. */
  private[verification] final class SaidOnce(most: Int) {
    private val said = scala.collection.mutable.LinkedHashSet.empty[Int]
    def firstTime(line: String): Boolean = said.synchronized {
      val isNew = said.add(line.hashCode)
      if (said.size > most) said.remove(said.head)
      isNew
    }
  }

  /** What is logged when a write goes ahead with constraints nothing checked (`requireProvenConstraints` off). */
  private[invaract] def uncheckedConstraints(unproven: List[(String, String)], location: Option[String]): String =
    s"Invaract: NOT CHECKED: the write to ${location.getOrElse("an output")} goes ahead although nothing shows it meets " +
      unproven.map { case (field, constraint) => s"$field ($constraint)" }.mkString(", ") +
      ", as requireProvenConstraints is false."

  /** The distinct `sourceType`s of `unknownPlans` the engine declared a lineage boundary, in
    * first-seen order - a plain unrecognized node is not a boundary and is not reported.
    */
  private[invaract] def unresolvedBoundaryTypes(unknownPlans: List[ir.UnknownPlan], boundaryTypes: Set[String]): List[String] =
    unknownPlans.map(_.sourceType).filter(boundaryTypes.contains).distinct

  /** The fingerprint `compute` gives with `manifest`; without the manifest when only building that fails; `None` when
    * computing it fails at all. A fingerprint is a report: whatever goes wrong computing it (a stack overflow included,
    * which a `Try` lets through) is said once at WARN and never fails the check it is reported with. */
  private[verification] def fingerprintSafely(
      compute: Option[LiteralPolicy] => TransformationFingerprint,
      manifest: Option[LiteralPolicy]
  ): Option[TransformationFingerprint] = {
    def attempt(m: Option[LiteralPolicy]): Either[Throwable, TransformationFingerprint] =
      try Right(compute(m))
      catch { case e @ (NonFatal(_) | _: StackOverflowError) => Left(e) }
    def why(e: Throwable): String = Option(e.getMessage).fold(e.getClass.getName)(m => s"${e.getClass.getName}: $m")
    def none(e: Throwable): Option[TransformationFingerprint] = {
      logger.warn(LogText.oneLine(s"Invaract could not compute this check's fingerprint (${why(e)}), so it publishes none. The check itself is " +
        "unaffected. Please report this, with the job's plan, so the fingerprint can cover it."))
      None
    }
    attempt(manifest) match {
      case Right(fingerprint) => Some(fingerprint)
      case Left(e) if manifest.isDefined =>
        logger.warn(LogText.oneLine(s"Invaract could not build this check's fingerprint manifest (${why(e)}), so the fingerprint is published " +
          "without one: ./dev/fingerprint-diff can say which columns changed, but not where. The check itself is unaffected."))
        attempt(None).fold(none, Some(_))
      case Left(e) => none(e)
    }
  }

  /** The WARN text disclosed alongside a fingerprint that cannot reflect everything
    * upstream of a lineage boundary, or `None` when there is nothing to disclose.
    * `unresolvedBoundaries` are the boundary node types that stayed opaque;
    * `resolutionNotes` the adapter's caveats about lineage it had to assume.
    */
  private[invaract] def fingerprintCaveat(unresolvedBoundaries: List[String], resolutionNotes: List[String]): Option[String] =
    if (unresolvedBoundaries.isEmpty && resolutionNotes.isEmpty) None
    else
      Some(
        "computeFingerprint: this transformation's fingerprint is stable and deterministic for this exact plan " +
          "but may not reflect everything upstream of a lineage boundary (checkpoint/cache)" +
          (if (unresolvedBoundaries.isEmpty) "" else s"; unresolved boundary: ${unresolvedBoundaries.mkString(", ")}") +
          (if (resolutionNotes.isEmpty) "" else s"; ${resolutionNotes.distinct.mkString(" / ")}")
      )

  /** The state-changing, non-write counterpart of `verifyWrite`: an operation
    * with no query to translate that still commits a schema change at
    * `location` (Spark: Iceberg's `rollback_to_snapshot`). Checked against the
    * contract's declared output only - location scopes it (an operation on a
    * table the contract doesn't declare is simply not this contract's concern,
    * and passes), then the resulting schema is checked.
    *
    * @param description what the explanation shows in place of a plan tree
    *   (e.g. `CALL rollback_to_snapshot(...) targeting 'db.t'`).
    */
  def verifyStateChange(
      contract: Contract,
      description: String,
      location: String,
      resultingSchema: LogicalSchema,
      caseSensitive: Boolean,
      options: VerificationOptions,
      sink: Option[NotificationSink] = None,
      runId: Option[String] = None,
      job: Option[JobInfo] = None
  ): Unit = verifyStateChange(contract, description, location, Nil, resultingSchema, caseSensitive, options, sink, runId, job)

  /** The same, for an operation on a catalog table that also answers to `tableNames` (`LocationMatching.tableName`): a
    * declared output naming the table governs it, as it governs a write to that table, whatever `location` the engine
    * reports for the operation. */
  def verifyStateChange(
      contract: Contract,
      description: String,
      location: String,
      tableNames: List[String],
      resultingSchema: LogicalSchema,
      caseSensitive: Boolean,
      options: VerificationOptions,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo]
  ): Unit = {
    // Same reasoning as verifyWrite: verifyStateChange assumes a structurally sound contract too.
    requireValidContract(contract, sink, runId, job)
    val result = StructuralVerifier.verifyStateChange(contract, location, tableNames, resultingSchema, options, caseSensitive)
    recordValidation(contract, result, sink, runId, job, options, ir.UnknownPlan(description))
    if (!result.passed) {
      // No ir.Plan translation exists for a state change (there's no query to
      // translate): a plain description stands in for the rendered plan tree.
      throw new ContractViolationException(result, explain(contract, ir.UnknownPlan(description), result))
    }
  }

  /** Refuses a whole job that never writes one of the contract's declared outputs (`MISSING_OUTPUT`, one per output; see
    * `OutputChecker.unwrittenOutputs`). For an adapter that sees every write of a job before any runs (Beam's pipeline):
    * call it once, with the location of every write the job makes, before checking the writes themselves, so a refused job
    * publishes one FAILED validation and nothing else. An adapter that checks one write at a time cannot know a write will
    * never come, and declares `check.outputsWritten` unsupported instead. Does nothing when every output is written.
    *
    * @param writeLocations where the job's writes land, as the adapter reports them
    * @param translatedPlan the job as the adapter translated it, rendered in the explanation
    */
  def requireOutputsWritten(
      contract: Contract,
      writeLocations: List[String],
      translatedPlan: ir.Plan,
      sink: Option[NotificationSink] = None,
      runId: Option[String] = None,
      job: Option[JobInfo] = None
  ): Unit = {
    requireValidContract(contract, sink, runId, job)
    val missing = OutputChecker.unwrittenOutputs(contract.outputs, writeLocations)
    if (missing.nonEmpty) reject(contract, VerificationResult.of(s"${contract.id}@${contract.version}", missing), translatedPlan, sink, runId, job)
  }

  /** Refuses `contract` before any write is judged when it relies on something `capabilities` declares unsupported (see
    * `CapabilityCheck`): one FAILED validation with `UNSUPPORTED_CONTRACT_FEATURE` for each such requirement. `verifyWrite`
    * makes the same check for each write; an adapter that sees the whole job before it runs calls this first, so a contract it
    * cannot check is refused for that reason, and not for whichever of its writes it happens to judge first (a write refused as
    * unverifiable would otherwise hide that the contract asks for something the adapter never checks). Does nothing when the
    * adapter supports everything the contract relies on.
    *
    * @param translatedPlan the job as the adapter translated it, rendered in the explanation
    */
  def requireSupported(
      contract: Contract,
      options: VerificationOptions,
      capabilities: AdapterCapabilities,
      translatedPlan: ir.Plan,
      sink: Option[NotificationSink] = None,
      runId: Option[String] = None,
      job: Option[JobInfo] = None
  ): Unit = {
    requireValidContract(contract, sink, runId, job)
    val unsupported = CapabilityCheck.violations(contract, options, capabilities)
    if (unsupported.nonEmpty) reject(contract, VerificationResult.of(s"${contract.id}@${contract.version}", unsupported), translatedPlan, sink, runId, job)
  }

  /** The fail-closed response: an operation that looks like it writes or
    * otherwise mutates data, but that the adapter has no translation for, so
    * it was never actually checked against the contract. Always throws -
    * `ViolationType.UnverifiableWrite`.
    *
    * @param operation the operation, in the adapter's own words: its name,
    *   why it cannot be checked, and what the job's owner can do about it.
    * @param translatedPlan what the adapter did produce for it (typically an
    *   `ir.UnknownPlan`), rendered in the explanation.
    */
  def rejectUnverifiableWrite(
      contract: Contract,
      operation: UnverifiableOperation,
      translatedPlan: ir.Plan,
      sink: Option[NotificationSink] = None,
      runId: Option[String] = None,
      job: Option[JobInfo] = None
  ): Nothing = {
    val violation = Violations.unverifiableWrite(operation, s"${contract.id}@${contract.version}")
    reject(contract, VerificationResult.of(s"${contract.id}@${contract.version}", List(violation)), translatedPlan, sink, runId, job)
  }

  /** The one way a check refuses: `result` published as a FAILED validation, then thrown with the standard explanation of
    * `plan`. Every rejection in this object ends here, and so does an adapter's own check of something the pipeline does not
    * judge (the Python I/O adapter's check of a read as it is made). */
  private[invaract] def reject(
      contract: Contract,
      result: VerificationResult,
      plan: ir.Plan,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo]
  ): Nothing = rejecting(contract, result, plan, sink, runId, job, None, None)

  /** `reject`, its FAILED validation carrying the write's key and lineage when they are known. */
  private def rejecting(
      contract: Contract,
      result: VerificationResult,
      plan: ir.Plan,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo],
      writeKey: Option[String],
      lineage: Option[WriteLineage]
  ): Nothing = {
    publishValidation(contract, result, sink, runId, job, writeKey, lineage)
    throw new ContractViolationException(result, explain(contract, plan, result))
  }

  /** `reject`, for a write refused before it runs whose `checked` form is known (an adapter that judges a write with
    * `evaluateWrite` first): its validation event carries the write's lineage, as `verifyWrite`'s does, so a refusal is not
    * missing from the lineage it concerns. */
  private[invaract] def rejectWrite(
      contract: Contract,
      result: VerificationResult,
      checked: CheckedWrite,
      sink: Option[NotificationSink],
      runId: Option[String],
      capabilities: Option[AdapterCapabilities],
      job: Option[JobInfo]
  ): Nothing = rejecting(contract, result, checked.plan, sink, runId, job, None, lineageFor(contract, checked, sink, capabilities))

  /** What a validation event of `checked` carries as its lineage: nothing without a sink, or for a write that publishes none. */
  private def lineageFor(
      contract: Contract,
      checked: CheckedWrite,
      sink: Option[NotificationSink],
      capabilities: Option[AdapterCapabilities]
  ): Option[WriteLineage] =
    if (sink.isEmpty || !checked.publishLineage) None else lineageOf(contract, checked, tracesColumns(capabilities))

  /** Throws if `contract` itself is structurally unsound per
    * `ContractValidator` (e.g. no declared outputs), or names a custom rule
    * type whose class cannot be resolved - the check every other rejection in
    * this object assumes has already passed.
    */
  private[invaract] def requireValidContract(
      contract: Contract,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo] = None
  ): Unit = {
    val validation = ContractValidator.validate(contract)
    // ContractValidator only checks customRuleTypes's shape (empty key/class
    // name, collision with a built-in RuleType) - it lives in `contract`, which
    // can't depend on CustomRuleVerifier, so it can never actually resolve a
    // named class. Resolving each entry here, once per write, fails the same
    // way an unresolvable NotificationSink class or CustomPolicyEvaluator class
    // does: loudly, at validation time, before any rule check runs - rather
    // than RuleVerifier silently treating every rule naming that class as
    // inapplicable.
    val unresolvableCustomRuleTypes = contract.customRuleTypes.toList.flatMap { case (ruleType, className) =>
      CustomRuleVerifierFactory.tryResolve(className).failed.toOption.map(e => (ruleType, className, e.getMessage))
    }
    if (!validation.isValid || unresolvableCustomRuleTypes.nonEmpty) {
      val contractRef = s"${contract.id}@${contract.version}"
      val validatorViolations = validation.errors.map(issue => Violations.invalidContract(contractRef, issue.path, issue.message))
      val customRuleTypeViolations = unresolvableCustomRuleTypes.map { case (ruleType, className, message) =>
        Violations.unresolvableCustomRuleType(contractRef, ruleType, className, message)
      }
      // Reads as a plain sentence rather than a parenthesized fragment:
      // PlanPrinter already wraps an UnknownPlan as "UnknownPlan(<description>)",
      // so an inner "(...)" too would render as a confusing doubled "((...))".
      val describedPlan =
        ir.UnknownPlan("no transformation plan exists yet - contract validation failed before any plan was checked")
      reject(contract, VerificationResult.of(contractRef, validatorViolations ++ customRuleTypeViolations), describedPlan, sink, runId, job)
    }
  }

  /** Publishes `result` as a `ContractValidationEvent` to `sink`, if one is configured. */
  private[invaract] def publishValidation(
      contract: Contract,
      result: VerificationResult,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo] = None
  ): Unit = publishValidation(contract, result, sink, runId, job, None)

  /** The same, for the check of the write `writeKey` names (`ContractValidationEvent.writeKey`). */
  private[invaract] def publishValidation(
      contract: Contract,
      result: VerificationResult,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo],
      writeKey: Option[String]
  ): Unit = publishValidation(contract, result, sink, runId, job, writeKey, None)

  /** `publishValidation`, for a check whose verdict decides whether the job goes on. A result that lets it go on (`passed`)
    * under `requireEventDelivery` is delivered (`NotificationSink.deliver`) rather than published; when it cannot be (the
    * sink fails, or there is none), the change is refused instead: `EVENT_NOT_DELIVERED`, published as well as the sink
    * still can, and thrown with `plan` explained (`reject`). Every other result is published as usual. */
  private[invaract] def recordValidation(
      contract: Contract,
      result: VerificationResult,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo],
      options: VerificationOptions,
      plan: => ir.Plan,
      writeKey: Option[String] = None,
      lineage: Option[WriteLineage] = None
  ): Unit =
    if (!options.requireEventDelivery || !result.passed) publishValidation(contract, result, sink, runId, job, writeKey, lineage)
    else {
      def refuse(why: String): Nothing =
        rejecting(contract, VerificationResult.of(result.contract, List(Violations.eventNotDelivered(why))), plan, sink, runId, job, writeKey, lineage)
      sink match {
        case None => refuse("no notification sink is configured")
        case Some(s) =>
          try s.deliver(validationEvent(contract, result, runId, job, writeKey, lineage))
          catch { case NonFatal(e) => refuse(Option(e.getMessage).getOrElse(e.getClass.getName)) }
      }
    }

  /** The same, carrying what the write read and wrote (`ContractValidationEvent.lineage`). */
  private[invaract] def publishValidation(
      contract: Contract,
      result: VerificationResult,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo],
      writeKey: Option[String],
      lineage: Option[WriteLineage]
  ): Unit =
    sink.foreach(_.publish(validationEvent(contract, result, runId, job, writeKey, lineage)))

  private def validationEvent(
      contract: Contract,
      result: VerificationResult,
      runId: Option[String],
      job: Option[JobInfo],
      writeKey: Option[String],
      lineage: Option[WriteLineage]
  ): ContractValidationEvent =
    ContractValidationEvent(
      contract = result.contract,
      status = result.status,
      violations = result.violations,
      timestamp = System.currentTimeMillis(),
      metadata = contract.extensions,
      // an adapter that knows the job but not a separate run id still reports the run
      runId = runId.orElse(job.flatMap(_.runId)),
      fingerprints = result.fingerprints,
      dataQuality = result.dataQuality,
      roleConformance = result.roleConformance,
      unverifiableInputs = result.unverifiableInputs,
      undeclaredRules = result.undeclaredRules,
      job = job,
      writeKey = writeKey,
      lineage = lineage
    )

  /** What `checked` read and wrote, from what the check already holds (`WriteLineage`): references, so it costs the job
    * nothing; column lineage is traced only if a sink asks. `None` for a plan with no write at its root. */
  /** Whether an adapter's events carry column-level lineage: exactly when it declares `lineage.columnLevel` supported or
    * partial (an adapter that declares nothing - a caller without capabilities - is taken at its plan). An adapter whose
    * plan is opaque declares it unsupported, and its events then claim nothing about columns. */
  private[invaract] def tracesColumns(capabilities: Option[AdapterCapabilities]): Boolean =
    capabilities.forall(c => c.supportOf(Capability.LineageColumnLevel) == Support.Supported || c.supportOf(Capability.LineageColumnLevel) == Support.Partial)

  private[invaract] def lineageOf(contract: Contract, checked: CheckedWrite, columns: Boolean = true): Option[WriteLineage] =
    checked.plan match {
      case w: ir.Write =>
        val facts = PlanFacts.of(w)
        def declared(datasets: List[com.invaract.contract.Dataset], location: String) =
          datasets.find(d => LocationMatching.matchesAny(d.location, facts.namesOf(location))).map(_.name)
        val schemas = checked.inputSchemas.toMap
        val inputs = facts.reads.groupBy(_.dataset.location).toList.sortBy(_._1).map { case (location, reads) =>
          LineageDataset(
            location,
            checked.inputFormats.get(location),
            schemas.get(location),
            reads.flatMap(_.catalog).headOption.map(CatalogInfo.from),
            declared(contract.inputs, location)
          )
        }
        val traced = checked.lineagePlan.collect { case l: ir.Write => l }.getOrElse(w)
        // the catalog as lineage sees it: a table the write creates, where it will be stored
        val output = LineageDataset(
          w.dataset.location,
          w.format,
          Some(checked.outputSchema),
          traced.catalog.map(CatalogInfo.from),
          declared(contract.outputs, w.dataset.location)
        )
        // a MERGE, UPDATE or DELETE reads the table it changes: its rows are the output's too, and read back it is the
        // same table, wherever lineage sees the output stored
        val mutated = checked.rowMutation.isDefined
        val read = inputs.map(i => if (mutated && i.location == output.location) i.copy(catalog = output.catalog.orElse(i.catalog)) else i)
        val target = if (mutated && !inputs.exists(_.location == output.location)) List(output) else Nil
        Some(WriteLineage(output, read ++ target, w.saveMode, checked.partitioning.toList.flatMap(_.columns), if (columns) Some(traced) else None))
      case _ => None
    }

  /** How the plan in a refusal shows a literal: `NULL`, a number or true/false as written, any other value (text, a date,
    * a time, bytes) as `<hidden TYPE>`, and every value in an expression that refers to a column the contract classifies
    * (`sensitivityTags`: an input's, one computed from it through any number of steps, or one named as a classified output:
    * `PlanFacts.computedFrom`), or is written as one, hidden too. A name shared with one of those is enough: hiding too much costs a clue, showing too much a secret.
    * A refusal reaches the driver's log, the Spark UI and whatever runs the job, and the values a job compares or computes
    * with can be personal data or a secret.
    */
  private[verification] def shownLiteral(sensitive: SensitiveColumns)(literal: ir.Literal, whole: ir.Expr): String = {
    val writtenAsClassified = whole match {
      case ir.Alias(name, _) => sensitive.classifiedOutput(name)
      case _                 => false
    }
    val classified = writtenAsClassified || whole.references.exists(r => sensitive.column(r) || sensitive.classifiedOutput(r.name))
    val shownType = ir.NumericLiterals.isNumeric(literal.literalType) || literal.literalType == "boolean"
    if (literal.value == null) "NULL"
    else if (!classified && shownType) String.valueOf(literal.value)
    else s"<hidden ${literal.literalType}>"
  }

  /** The complete, human-readable explanation a `ContractViolationException`
    * carries: what the contract expected, what the plan contains, why it
    * violates the contract, and how to correct it - a developer reading only
    * this text, with no other context, should be able to answer all four.
    */
  private[invaract] def explain(contract: Contract, plan: ir.Plan, result: VerificationResult): String =
    explain(contract, plan, result, s"Contract violation: '${result.contract}' rejected this transformation. Write aborted.")

  /** The same, with `headline` as its first line: for a refusal that is not of one write (an organizational policy
    * that refuses the contract refuses every query). */
  private[invaract] def explain(contract: Contract, plan: ir.Plan, result: VerificationResult, headline: String): String = {
    val sb = new StringBuilder

    sb.append(headline).append("\n")

    sb.append("\nWhat the contract expects:\n")
    contract.inputs.foreach { input =>
      sb.append(s"  input  '${input.name}' at ${input.location}: ${describeFields(input.schema.fields)}\n")
    }
    contract.outputs.foreach { output =>
      val lineage = output.derivedFrom match {
        case None                         => ""
        case Some(names) if names.isEmpty => " (derived from no declared input)"
        case Some(names)                  => s" (derived from ${names.mkString(", ")})"
      }
      sb.append(s"  output '${output.name}' at ${output.location}$lineage: ${describeFields(output.schema.fields)}\n")
    }

    sb.append("\nWhat the plan contains:\n")
    val facts = PlanFacts.of(plan)
    val tagged = SensitivityLineage.sensitiveColumns(facts, contract)
    val literal = shownLiteral(new SensitiveColumns(tagged.column, facts.computedFrom(tagged.column, tagged.outputs))) _
    PlanPrinter.render(plan, literal).linesIterator.foreach(line => sb.append("  ").append(line).append("\n"))

    sb.append(s"\nWhy it violates the contract (${result.violations.size} " + (if (result.violations.size == 1) "violation" else "violations") + "):\n")
    result.violations.zipWithIndex.foreach { case (v, i) =>
      sb.append(s"  ${i + 1}. [${v.violationType}] ${v.message}\n")
    }

    sb.append("\nHow to correct it:\n")
    result.violations.zipWithIndex.foreach { case (v, i) =>
      sb.append(s"  ${i + 1}. ${v.remediation}\n")
    }

    // Only present when VerificationOptions.computeFingerprint was true for
    // this check and a real plan existed to fingerprint - see
    // docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 14.4. Only each output's
    // combined hash is printed, and this never claims "changed"/"unchanged":
    // there is no prior fingerprint here to compare against.
    result.fingerprints.foreach(appendFingerprints(sb, _))

    sb.toString()
  }

  private def appendFingerprints(sb: StringBuilder, fingerprints: TransformationFingerprint): Unit = {
    sb.append(s"\nFingerprints (v${fingerprints.version}, ${fingerprints.overall.algorithm}):\n")
    sb.append(s"  overall: ${fingerprints.overall.value}\n")
    fingerprints.logic.foreach(l => sb.append(s"  logic: ${l.value}\n"))
    fingerprints.equivalent.foreach(e => sb.append(s"  equivalent: ${e.value}\n"))
    fingerprints.manifest.foreach { m =>
      sb.append(s"  manifest: published with the validation event (${m.nodes.size} nodes, literals shown: ${m.literals.name}); " +
        "compare two runs with dev/fingerprint-diff\n")
    }
    fingerprints.code.foreach { c =>
      sb.append(s"  code: ${c.fingerprint.value}\n")
      if (c.unidentified.nonEmpty) sb.append(s"    code not identified (a change inside moves no fingerprint): ${c.unidentified.mkString(", ")}\n")
    }
    fingerprints.configuration.foreach { c =>
      sb.append(s"  configuration: ${c.fingerprint.value}" + (if (c.settings.isEmpty) " (no setting)" else c.settings.mkString(" (", ", ", ")")) + "\n")
    }
    if (fingerprints.outputs.nonEmpty) {
      sb.append("  outputs:\n")
      fingerprints.outputs.toList.sortBy(_._1).foreach { case (name, output) =>
        sb.append(s"    $name: ${output.combined.value}\n")
      }
    }
  }

  private def describeFields(fields: List[com.invaract.contract.Field]): String =
    fields
      .map(f => s"${f.name}: ${f.fieldType}" + (if (f.required) "" else " (optional)"))
      .mkString(", ")

  private def unverifiableDmlViolation(kind: MutationKind, location: Option[String]): Violation = {
    val kindName = kind match {
      case MutationKind.Merge  => "MERGE"
      case MutationKind.Update => "UPDATE"
      case MutationKind.Delete => "DELETE"
    }
    Violations.unverifiableDml(kindName, location)
  }
}
