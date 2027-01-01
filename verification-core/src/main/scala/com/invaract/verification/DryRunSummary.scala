// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractDraftMerger, ContractParser, ContractValidator, LogicalSchema}
import com.invaract.ir.Plan
import com.invaract.verification.notification.{
  ContractInferenceEvent, DryRunSummaryEvent, InferenceStatus, JobInfo, MergeStatus, NotificationSink, SelfCheckStatus, WriteLineage
}
import org.slf4j.Logger

import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** The once-per-job dry-run summary every adapter publishes (`DryRunSummaryEvent`): how many writes landed in each
  * `InferenceStatus`, and every draft inferred merged (`ContractDraftMerger`) into one contract named after the job. Spark
  * builds it when the application ends; an adapter that sees the whole job before it runs (Beam) builds it straight away. */
private[invaract] object DryRunSummary {

  def event(statusCounts: Map[String, Long], drafts: List[Contract], job: JobInfo, timestamp: Long, metadata: Map[String, Any]): DryRunSummaryEvent = {
    val (mergeStatus, mergedYaml, conflicts) =
      if (drafts.isEmpty) (MergeStatus.NoDrafts, None, Nil)
      else
        Try(ContractDraftMerger.merge(drafts, mergedContractId(job), ContractInference.InferredVersion)) match {
          case Success(Right(merged))         => (MergeStatus.Merged, Some(ContractParser.write(merged)), Nil)
          case Success(Left(mergeConflicts)) => (MergeStatus.Conflict, None, mergeConflicts.map(_.message))
          case Failure(e)                     => (MergeStatus.Conflict, None, List(s"merge threw: $e"))
        }
    DryRunSummaryEvent(
      // a job that wrote nothing Invaract recognised reports it here, the only place that outcome is ever visible
      statusCounts = if (statusCounts.isEmpty) Map(InferenceStatus.NoWritesObserved -> 1L) else statusCounts,
      mergeStatus = mergeStatus,
      mergedContractYaml = mergedYaml,
      mergeConflicts = conflicts,
      job = job,
      timestamp = timestamp,
      metadata = metadata
    )
  }

  /** The merged contract's id: the job's stable identity, made safe for a contract id (`ContractValidator` wants a letter first,
    * then alphanumerics, `.`, `_` or `-`). */
  def mergedContractId(job: JobInfo): String = {
    val cleaned = job.jobId.orElse(job.name).map(_.replaceAll("[^A-Za-z0-9._-]", "_")).getOrElse("")
    if (cleaned.isEmpty) ContractInference.InferredId
    else if (cleaned.head.isLetter) cleaned
    else "job_" + cleaned
  }
}

/** A dry run's check of a draft against the very write it was inferred from (`ContractInferenceEvent.selfCheck`): a draft that
  * is not valid, or that its own write would not pass, describes the write wrongly, and says so rather than being published as
  * if it were sound. Every adapter runs it; the arguments are those the adapter's enforcement passes `StructuralVerifier`. The
  * organizational policy is held against the draft too (`DryRunPolicy`), with the rules it adds to every contract. */
private[invaract] object DryRunSelfCheck {

  /** `(status, violations, diagnostics)`: a `SelfCheckStatus`, the violations behind `FAILED` or `INVALID`, and what went wrong
    * for `ERROR` or what a `warn` policy found. A draft that would pass, had the configured policy been usable, is an `ERROR`:
    * nothing says enforcement would accept it. `outputSchema` is taken by name, so an adapter's conversion of the write's schema
    * that throws is an `ERROR` too. `refusal`, given the options enforcement would run under, is why the adapter would refuse this
    * write whatever its contract says: it takes the place of what the write itself breaks, as enforcement reports it. */
  def of(
      draft: Contract,
      plan: Plan,
      inputSchemas: List[(String, LogicalSchema)],
      outputSchema: => LogicalSchema,
      options: VerificationOptions,
      caseSensitive: Boolean,
      lineageBoundaryTypes: Set[String],
      dryRunPolicy: DryRunPolicy,
      rowMutation: Option[MutationClassification] = None,
      refusal: VerificationOptions => Option[UnverifiableOperation] = _ => None
  ): (String, List[Violation], List[String]) =
    try {
      val policy = dryRunPolicy.policy
      val governed = policy.govern(draft)
      val validation = ContractValidator.validate(governed)
      if (!validation.isValid) (SelfCheckStatus.Invalid, validation.errors.map(i => Violations.invalidInferredContract(i.path, i.message)), Nil)
      else {
        val (refused, warned) = policy.evaluate(governed)
        val enforced = policy.govern(options)
        val facts = PlanFacts.of(plan)
        val found = StructuralVerifier.verify(governed, facts, inputSchemas, outputSchema, enforced, caseSensitive, lineageBoundaryTypes).violations ++
          VerificationPipeline.ruleViolations(governed, facts, rowMutation)
        val violations = refused ++ refusal(enforced).fold(found)(op => List(Violations.unverifiableWrite(op, s"${draft.id}@${draft.version}")))
        val status =
          if (violations.nonEmpty) SelfCheckStatus.Failed else if (dryRunPolicy.problem.isDefined) SelfCheckStatus.Error else SelfCheckStatus.Passed
        (status, violations, dryRunPolicy.problem.toList ++ policyWarnings(warned))
      }
    } catch {
      case NonFatal(e) => (SelfCheckStatus.Error, Nil, List(s"self-check threw ${e.getClass.getSimpleName}: ${e.getMessage}"))
    }

  /** What a `warn` policy found, as notes. */
  def policyWarnings(warned: List[Violation]): List[String] = warned.map(v => s"organizational policy warning: ${v.message}")
}

/** How an adapter that sees each write as it is judged (Beam's pipeline, the Python I/O adapter's run) reports its dry run: each
  * write's draft (`ContractInferenceEvent`) and the job's summary (`DryRunSummaryEvent`) published to the sink, or, with none,
  * logged at INFO, in the same words for every such adapter. Spark reports through `DryRunReporter`, which publishes at the end of
  * the application. */
private[invaract] object DryRunReporting {

  /** `draft` carrying what the platform says of the contract (`VerificationSetup.contractMetadata`) in its `extensions`, a key
    * set there taking the place of the draft's own: done before the draft is written, self-checked or merged, so all three are
    * the same contract. */
  def tagged(draft: Contract, metadata: Map[String, String]): Contract =
    draft.copy(extensions = draft.extensions ++ metadata)

  /** One write's outcome: `status` an `InferenceStatus`, `yaml` the draft, `selfCheck` its `DryRunSelfCheck`, `metadata` the
    * contract metadata every dry-run event echoes. */
  def inference(
      sink: Option[NotificationSink],
      logger: Logger,
      job: JobInfo,
      status: String,
      reason: Option[String],
      location: Option[String],
      yaml: Option[String],
      selfCheck: Option[(String, List[Violation], List[String])],
      metadata: Map[String, String] = Map.empty,
      lineage: => Option[WriteLineage] = None
  ): Unit =
    sink match {
      case Some(s) =>
        s.publish(
          ContractInferenceEvent(
            status, reason, location, yaml, selfCheck.map(_._1), selfCheck.fold(List.empty[Violation])(_._2), selfCheck.fold(List.empty[String])(_._3),
            None, job, System.currentTimeMillis(), metadata, lineage
          )
        )
      case None =>
        // the draft takes several lines; everything said around it is one line each (`LogText`)
        logger.info(LogText.oneLine(s"Invaract dry run: $status ${location.getOrElse("")}") +
          yaml.map("\n" + _).getOrElse(reason.map(r => " - " + LogText.oneLine(r)).getOrElse("")) +
          selfCheck.fold("") { case (outcome, violations, notes) => findingsText(s"Enforcing this contract as it is: $outcome", violations, notes) })
    }

  /** `violations` and `notes` as a list under `heading`, one line each, to follow a draft in the log: nothing when there are
    * none. */
  def findingsText(heading: String, violations: List[Violation], notes: List[String]): String = {
    val found = violations.map(v => s"[${v.violationType}] ${v.message}") ++ notes
    if (found.isEmpty) "" else s"\n$heading" + found.map(f => "\n  - " + LogText.oneLine(f)).mkString
  }

  /** What a dry run's write read and wrote, for its `ContractInferenceEvent`: the lineage enforcement under `draft` would
    * publish for it. `None` for a plan that is not a write. */
  def lineage(draft: Contract, plan: Plan, inputs: List[(String, LogicalSchema)], output: LogicalSchema,
              rowMutation: Option[MutationClassification] = None, lineagePlan: Option[Plan] = None): Option[WriteLineage] =
    // lineage matches names ignoring case whatever `caseSensitive` says: its value here changes nothing (an equivalent mutant)
    VerificationPipeline.lineageOf(draft, CheckedWrite(plan, inputs, output, caseSensitive = true, rowMutation, Set.empty, lineagePlan = lineagePlan))

  /** The job's summary: `outcomes` is each write's status, with its draft when one was inferred; `metadata` as for `inference`. */
  def summary(
      sink: Option[NotificationSink],
      logger: Logger,
      job: JobInfo,
      outcomes: Seq[(String, Option[Contract])],
      metadata: Map[String, String] = Map.empty
  ): Unit = {
    val counts = outcomes.groupBy(_._1).map { case (status, all) => status -> all.size.toLong }
    val summary = DryRunSummary.event(counts, outcomes.flatMap(_._2).toList, job, System.currentTimeMillis(), metadata)
    sink match {
      case Some(s) => s.publish(summary)
      case None =>
        logger.info(s"Invaract dry run summary: ${summary.statusCounts.toList.sorted.map { case (k, v) => s"$k=$v" }.mkString(", ")}; " +
          s"merge ${summary.mergeStatus}${summary.mergedContractYaml.map("\n" + _).getOrElse(summary.mergeConflicts.map(c => "\n  " + LogText.oneLine(c)).mkString)}")
    }
  }

  /** Waits up to `timeoutMs` for the sink to deliver what it was given; a sink that cannot is logged, never thrown, so a run's
    * own outcome does not depend on its notifications. */
  def flush(sink: Option[NotificationSink], logger: Logger, timeoutMs: Long): Unit =
    sink.foreach { s =>
      try s.flush(timeoutMs)
      catch { case NonFatal(e) => logger.warn(LogText.oneLine(s"Invaract could not flush its notification sink: $e")) }
    }
}
