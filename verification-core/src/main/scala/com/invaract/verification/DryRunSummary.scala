// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractDraftMerger, ContractParser, LocationPattern, LogicalSchema}
import com.invaract.ir.Plan
import com.invaract.verification.notification.{
  ContractInferenceEvent, DryRunSummaryEvent, InferenceStatus, JobInfo, MergeStatus, NotificationSink, WriteLineage
}
import org.slf4j.Logger

import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** The once-per-job dry-run summary every adapter publishes (`DryRunSummaryEvent`): how many writes landed in each
  * `InferenceStatus`, and every draft inferred merged (`ContractDraftMerger`) into one contract named after the job. Spark
  * builds it when the application ends; an adapter that sees the whole job before it runs (Beam) builds it straight away. */
private[invaract] object DryRunSummary {

  /** What begins a note that says part of the contract is only known from the data of the run it was drafted from, which another day's may
    * not be like: `collect-drafts` wants a second run of such a job before it calls its contract ready. */
  val FromData = "known only from the data of one run: "

  /** `selfChecks` is how many drafts had each `SelfCheckStatus`; `notes` what the drafts do not say, or cannot be sure of, for a person to
    * know. */
  def event(statusCounts: Map[String, Long], drafts: List[Contract], job: JobInfo, timestamp: Long, metadata: Map[String, Any],
            selfChecks: Map[String, Long] = Map.empty, notes: Seq[String] = Nil): DryRunSummaryEvent = {
    val merged = merge(List(drafts), mergedContractId(job), namesDatasets(job.engine))
    DryRunSummaryEvent(
      // a job that wrote nothing Invaract recognised reports it here, the only place that outcome is ever visible
      statusCounts = if (statusCounts.isEmpty) Map(InferenceStatus.NoWritesObserved -> 1L) else statusCounts,
      mergeStatus = merged.status,
      mergedContractYaml = merged.yaml,
      mergeConflicts = merged.conflicts,
      job = job,
      timestamp = timestamp,
      metadata = metadata,
      mergeNotes = merged.yaml.toList.flatMap(yaml => ContractInference.stillUnknown((notes ++ merged.notes).distinct.toList, ContractParser.parse(yaml))),
      selfCheckCounts = selfChecks
    )
  }

  /** One contract for a job, from its drafts: `status` is a `MergeStatus`, `yaml` the contract, `conflicts` why there is none, and
    * `notes` what it leaves undeclared because the job's writes differ in it. */
  final case class Merged(status: String, yaml: Option[String], conflicts: List[String], notes: List[String])

  /** The drafts of each of a job's `runs` as one contract named `id`, which every one of their writes has been shown to pass
    * (`MergedProof`), as it reads once written and read back. `keepNames` as in `mergeRuns`. */
  def merge(runs: List[List[Contract]], id: String, keepNames: Boolean = false): Merged = {
    val drafts = runs.flatten.distinct
    def conflict(why: List[String]) = Merged(MergeStatus.Conflict, None, why, Nil)
    if (drafts.isEmpty) Merged(MergeStatus.NoDrafts, None, Nil, Nil)
    else
      Try {
        // an engine that reads and writes by name is one that converts to the contract's types (`namesDatasets`)
        val drafts = ContractDraftMerger.aligned(runs.filter(_.nonEmpty), keepNames)._1.flatten.distinct
        ContractDraftMerger.mergeRuns(runs, id, ContractInference.InferredVersion, keepNames).right.map { merged =>
          val yaml = ContractParser.write(merged.contract)
          val proof = new MergedProof(ContractParser.parse(yaml), ContractDraftMerger.tellsCaseApart(drafts.flatMap(d => d.inputs ++ d.outputs).map(_.schema)))
          (yaml, merged.notes, drafts.iterator.flatMap(proof.violations).map(_.message).toStream.distinct.take(MostRefusals).toList)
        }
      } match {
        case Success(Right((yaml, notes, Nil)))   => Merged(MergeStatus.Merged, Some(yaml), Nil, notes)
        case Success(Right((_, _, refusals)))     => conflict(refusals.map(r => s"no one contract describes every write of the job: $r"))
        case Success(Left(mergeConflicts))      => conflict(mergeConflicts.map(_.message))
        case Failure(e)                           => conflict(List(s"merge threw: $e"))
      }
  }

  /** Whether jobs on `engine` read and write datasets by the names their contract gives them (`invaract.read("orders")`): a contract
    * with other names would refuse the job. */
  def namesDatasets(engine: Option[String]): Boolean = engine.contains("pythonio")

  /** How many of a merged contract's refusals of its own job are listed. */
  private val MostRefusals = 20

  /** The merged contract's id: the job's stable identity, made safe for a contract id (`ContractValidator` wants a letter first,
    * then alphanumerics, `.`, `_` or `-`). A name many schedulers give each run its own of (`orders-2026-12-31`) loses what is the
    * run's, so every run drafts the same contract; a `jobId` is taken as it is. */
  def mergedContractId(job: JobInfo): String = {
    val cleaned = job.jobId.orElse(job.name.map(stableName)).map(_.replaceAll("[^A-Za-z0-9._-]", "_")).getOrElse("")
    if (cleaned.isEmpty) ContractInference.InferredId
    else if (cleaned.head.isLetter) cleaned
    else "job_" + cleaned
  }

  private def stableName(name: String): String = {
    val general = LocationPattern.generalize(name.replace('/', '_'))
    if (!LocationPattern.isPattern(general)) name else LocationPattern.withoutPlaceholders(general).replaceAll("^[^A-Za-z0-9]+|[^A-Za-z0-9]+$", "")
  }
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

  /** The job's summary: `outcomes` is each write's status, with its draft when one was inferred; `metadata` as for `inference`;
    * `selfChecks` the `SelfCheckStatus` of each draft; `notes` as for `DryRunSummary.event`; `alsoRead` a draft with no outputs, of what the job read that none of its writes
    * did. */
  def summary(
      sink: Option[NotificationSink],
      logger: Logger,
      job: JobInfo,
      outcomes: Seq[(String, Option[Contract])],
      metadata: Map[String, String] = Map.empty,
      selfChecks: Seq[String] = Nil,
      alsoRead: Option[Contract] = None,
      notes: Seq[String] = Nil
  ): Unit = {
    def counted(all: Seq[String]) = all.groupBy(identity).map { case (status, same) => status -> same.size.toLong }
    val drafts = outcomes.flatMap(_._2).toList
    val summary = DryRunSummary.event(counted(outcomes.map(_._1)), if (drafts.isEmpty) Nil else drafts ++ alsoRead, job, System.currentTimeMillis(), metadata, counted(selfChecks), notes)
    sink match {
      case Some(s) => s.publish(summary)
      case None =>
        logger.info(summaryText(summary))
    }
  }

  /** A job's summary for the log: the counts, then the one contract that covers the job, with what it leaves undeclared and why, or why
    * there is none. */
  def summaryText(summary: DryRunSummaryEvent): String = {
    def counts(of: Map[String, Long]) = of.toList.sorted.map { case (k, v) => s"$k=$v" }.mkString(", ")
    def listed(lines: List[String]) = lines.map(l => "\n  - " + LogText.oneLine(l)).mkString
    s"Invaract dry run summary: ${counts(summary.statusCounts)}; " +
      (if (summary.selfCheckCounts.isEmpty) "" else s"self-checks ${counts(summary.selfCheckCounts)}; ") +
      s"merge ${summary.mergeStatus}" +
      summary.mergedContractYaml.fold(listed(summary.mergeConflicts)) { yaml =>
        "\nOne contract for the whole job:\n" + yaml +
          (if (summary.mergeNotes.isEmpty) "" else "Notes:" + listed(summary.mergeNotes))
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
