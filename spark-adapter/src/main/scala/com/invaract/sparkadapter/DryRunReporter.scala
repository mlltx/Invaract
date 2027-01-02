// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.LogText
import com.invaract.verification.{
  ConfigSource, ContractInference, DryRunPolicy, DryRunReporting, DryRunSelfCheck, DryRunSummary, InferredWrite, StructuralVerifier, VerificationOptions, VerificationSetup, Violation
}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

import com.invaract.contract.{Contract, ContractParser}
import com.invaract.fingerprint.{TransformationFingerprint, TransformationFingerprinter}
import com.invaract.sparkadapter.ContractEnforcementRule.InferenceOutcome
import com.invaract.verification.notification.{
  ContractInferenceEvent,
  MergeStatus,
  InferenceStatus,
  SelfCheckStatus,
  JobInfo,
  NotificationEvent,
  NotificationSink,
  WriteLineage
}

import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.slf4j.LoggerFactory

/** Dry-run mode's reporting half: where `ContractEnforcementRule.dryRun` hands a
  * caller-supplied callback each inferred contract and stays silent about
  * everything else, this publishes a `ContractInferenceEvent` to a
  * `NotificationSink` for *every* write-shaped plan dry-run mode met - the
  * ones it could infer a contract from and the ones it could not - and one
  * `DryRunSummaryEvent` when the application ends.
  *
  * The purpose is migration: the `INFERRED` events are raw material for a
  * contract repository, and the rest tell a platform team how much they can
  * trust turning enforcement on for this job (see `InferenceStatus`). Two
  * mechanisms carry that second purpose:
  *
  *  - Each inferred draft is verified against the plan it came from, under
  *    the options enforcement would use (`ContractInferenceEvent.selfCheck`).
  *  - The summary counts every status and so makes "this job ran and Invaract
  *    saw no write at all" visible - a state with no per-write event to carry it.
  *
  * Never throws into the job: inference, self-check, fingerprinting and
  * publishing are each failure-isolated. A broken sink or an unexpected plan
  * shape costs a log line, not a query.
  *
  * Identical drafts and identical skips are reported once per reporter
  * (`injectCheckRule` fires on every analyzed plan, so one logical write can
  * arrive several times - see `ContractEnforcementRule.dryRun`).
  *
  * @param options what the self-check verifies under: the job's own
  *   `spark.invaract.*` conf, so "PASSED" means "would pass as configured".
  * @param contractMetadata user-defined metadata about the *contract*
  *   (`spark.invaract.contract.metadata.<key>`): put in every inferred draft's
  *   `extensions` - the same bag a hand-written contract keeps its owner/team/
  *   source system in - and echoed as every event's `metadata`. Because
  *   enforcement copies `Contract.extensions` into `ContractValidationEvent`/
  *   `WriteEvent.metadata`, the same keys then appear on the enforcement
  *   events once a draft is promoted: one set of keys links a dry-run event to
  *   the events of the real runs that follow. (Facts about one *run* belong in
  *   `job.attributes` instead: they must not persist in a contract.)
  * @param policy the organizational policy enforcement would apply, which each
  *   draft is held to as part of its self-check.
  */
private[sparkadapter] final class DryRunReporter(
    sink: NotificationSink,
    job: JobInfo,
    options: VerificationOptions,
    clock: () => Long = () => System.currentTimeMillis(),
    // A seam, not a feature: lets a test make inference throw, which no real plan reliably does.
    infer: Option[(LogicalPlan, CheckpointRegistry) => Option[InferenceOutcome]] = None,
    contractMetadata: Map[String, String] = Map.empty,
    policy: DryRunPolicy = DryRunPolicy.Unset
) {
  import DryRunReporter._

  private val inferOf = infer.getOrElse((plan: LogicalPlan, registry: CheckpointRegistry) =>
    ContractEnforcementRule.inferOutcome(plan, Some(registry), options.guaranteedRules))

  private val lock = new Object
  // a hash of each: the whole text of every draft would be kept for as long as the application runs
  private val reported = mutable.Set.empty[java.util.UUID]
  private val counts = mutable.LinkedHashMap.empty[String, Long]
  private val drafts = mutable.ListBuffer.empty[Contract]
  private val selfChecks = mutable.LinkedHashMap.empty[String, Long]
  // The names of every table a statement removed data from (DROP TABLE, TRUNCATE, DROP PARTITION).
  private val removed = mutable.LinkedHashSet.empty[String]
  // What the drafts do not say or cannot be sure of (`DryRunSummary.event`'s notes).
  private val notes = mutable.LinkedHashSet.empty[String]
  private val finished = new AtomicBoolean(false)

  /** The check rule body: offered every analyzed plan the session produces. Everything
    * past this point - inference, classification, self-check, fingerprinting, rendering -
    * is inside one failure boundary, so no bug in any of it can reach the job.
    */
  def check(plan: LogicalPlan): Unit = check(plan, new CheckpointRegistry)

  /** The same, for a plan of the session whose rule `checkpoints` belongs to. */
  def check(plan: LogicalPlan, checkpoints: CheckpointRegistry): Unit =
    try {
      inferOf(plan, checkpoints).foreach {
        case inferred: InferenceOutcome.Inferred => reportInferred(inferred)
        case InferenceOutcome.Skipped(status, reason) =>
          record(s"$status:$reason", status, None)(eventOf(status, Some(reason), None, None, None, Nil, Nil, None))
        case removal @ InferenceOutcome.SkippedRemoval(reason, removes) =>
          lock.synchronized(removed ++= removes)
          record(s"${removal.status}:$reason", removal.status, None)(eventOf(removal.status, Some(reason), None, None, None, Nil, Nil, None))
      }
    } catch {
      case NonFatal(e)           => reportFailure(e)
      case e: StackOverflowError => reportFailure(e)
    }

  private def reportFailure(e: Throwable): Unit = {
    val reason = s"${e.getClass.getSimpleName}: ${e.getMessage}"
    record(s"${InferenceStatus.InferenceError}:$reason", InferenceStatus.InferenceError, None)(
      eventOf(InferenceStatus.InferenceError, Some(reason), None, None, None, Nil, Nil, None)
    )
  }

  private def reportInferred(untagged: InferenceOutcome.Inferred): Unit = {
    // Tagged before anything else looks at the draft, so the YAML that is published, the draft that
    // is self-checked and the draft that is merged at the end are all the same contract.
    val inferred = untagged.copy(contract = untagged.contract.copy(extensions = untagged.contract.extensions ++ contractMetadata))
    val yaml = ContractParser.write(inferred.contract)
    val rowMutation = RowMutationSupport.classify(inferred.plan)
    val degradation = degradationOf(inferred, rowMutation)
    val status = if (degradation.isEmpty) InferenceStatus.Inferred else InferenceStatus.InferredDegraded
    // like the rest of the event, only worked out for a draft not seen before
    lazy val (selfCheck, selfCheckViolations, selfCheckNote) = selfCheckOf(inferred, yaml)
    // where this run wrote, which the draft may give as every run's (`LocationPattern`)
    val location = Some(StructuralVerifier.normalizeLocation(inferred.writeInfo.location))
    val toKnow = ContractInference.unknownColumns(
      InferredWrite(inferred.writeInfo.location, None, None, SparkSchemas.toLogicalSchema(inferred.writeInfo.outputSchema)), inferred.inputSchemas
    ) ++ SchemasFromData.notes(inferred.plan, inferred.writeInfo)
    lock.synchronized(notes ++= toKnow)
    lazy val diagnostics = degradation ++ selfCheckNote
    record(s"draft:$yaml", status, Some(inferred.contract))(
      eventOf(
        status,
        degradation.headOption,
        location,
        Some(yaml),
        Some(selfCheck),
        selfCheckViolations,
        diagnostics,
        fingerprintOf(inferred, rowMutation),
        lineageOf(inferred, rowMutation)
      ),
      Some(selfCheck)
    )
  }

  /** Why this draft is a weaker description of the write than a plain `INFERRED` one.
    *
    * Deliberately narrow. A draft's inputs and schemas come from the Catalyst plan
    * itself, not from the translated IR, so an IR node Invaract merely has no
    * translation for (`Range`, a UDF, ...) does not make them less trustworthy - flagging
    * it would mark nearly every real job degraded and make `INFERRED` unreachable.
    * What does: a lineage boundary the plan cannot be seen through, a resolution that
    * had to guess, a write shape that recorded a caveat, and row-level DML.
    */
  private def degradationOf(inferred: InferenceOutcome.Inferred, rowMutation: Option[RowMutationSupport.Classification]): List[String] = {
    val assumedResolution =
      inferred.translated.diagnostics.filter(_.nodeType == CheckpointRegistry.ResolutionDiagnosticType).map(_.message)
    val unresolved = StructuralVerifier.collectUnknownPlans(inferred.translated.plan).map(_.sourceType)
      .filter(CheckpointRegistry.BoundarySourceTypes.contains).distinct
      .map(source => s"an unresolved .checkpoint()/cache boundary ($source): inputs behind it are not in this draft")
    val writeShape = inferred.writeInfo.diagnostic.map(d => s"${d.nodeType}: ${d.message}").toList
    val dml =
      if (rowMutation.isDefined)
        List(
          "row-level DML (MERGE/UPDATE/DELETE): the draft describes the target's current schema; " +
            "the operation's own logic is not inferred"
        )
      else Nil
    (unresolved ++ assumedResolution ++ writeShape ++ dml).distinct
  }

  /** `(verdict, violations, note)`: verdict is `PASSED`, `FAILED`, `INVALID` or `ERROR`. The write is checked as the rule
    * enforcing the published draft would check it: translated again for the draft's own locations, and refused for what
    * enforcement refuses whatever its contract says (`ContractEnforcementRule.refusalUnder`).
    */
  private def selfCheckOf(inferred: InferenceOutcome.Inferred, yaml: String): (String, List[Violation], List[String]) =
    DryRunSelfCheck.of(
      yaml,
      ContractEnforcementRule.writeUnder(_, inferred.plan),
      options,
      SparkCapabilities.declared,
      policy,
      (contract, enforced) => inferred.translated.plan match {
        case write: com.invaract.ir.Write => ContractEnforcementRule.refusalUnder(contract, inferred.plan, write, enforced)
        case _                            => None
      }
    )

  /** What the write read and wrote, as enforcement under the draft would publish it (an OpenLineage sink publishes it). */
  private def lineageOf(inferred: InferenceOutcome.Inferred, rowMutation: Option[RowMutationSupport.Classification]): Option[WriteLineage] =
    Try(DryRunReporting.lineage(inferred.contract, inferred.translated.plan, inferred.inputSchemas,
      SparkSchemas.toLogicalSchema(inferred.writeInfo.outputSchema), rowMutation,
      ContractEnforcementRule.lineagePlanOf(inferred.writeInfo, inferred.translated.plan, Nil, Some(inferred.plan)))).toOption.flatten

  private def fingerprintOf(inferred: InferenceOutcome.Inferred, rowMutation: Option[RowMutationSupport.Classification]): Option[TransformationFingerprint] =
    Try {
      val mutation = rowMutation.collect {
        case RowMutationSupport.Classification.Extracted(_, m) => m
      }
      // no contract yet, so nothing classified: only the literal policy hides values
      TransformationFingerprinter.fingerprint(inferred.translated.plan, mutation, Some(ExpressionParameters.configurationOf(inferred.plan)),
        options.fingerprintManifest, com.invaract.fingerprint.SensitiveColumns.None, options.fingerprintKey)
    }.toOption

  private def eventOf(
      status: String,
      reason: Option[String],
      writeLocation: Option[String],
      contractYaml: Option[String],
      selfCheck: Option[String],
      selfCheckViolations: List[Violation],
      diagnostics: List[String],
      fingerprints: Option[TransformationFingerprint],
      lineage: Option[WriteLineage] = None
  ): ContractInferenceEvent =
    ContractInferenceEvent(
      status = status,
      reason = reason,
      writeLocation = writeLocation,
      contractYaml = contractYaml,
      selfCheck = selfCheck,
      selfCheckViolations = selfCheckViolations,
      diagnostics = diagnostics,
      fingerprints = fingerprints,
      job = job,
      timestamp = clock(),
      metadata = contractMetadata,
      lineage = lineage
    )

  /** Counts, de-duplicates and publishes one event. `draft` is kept for the
    * end-of-job merge only when this is a first sighting.
    */
  private def record(key: String, status: String, draft: Option[Contract])(event: => ContractInferenceEvent, selfCheck: => Option[String] = None): Unit = {
    val firstSighting = lock.synchronized {
      val isNew = reported.add(java.util.UUID.nameUUIDFromBytes(key.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
      if (isNew) {
        counts(status) = counts.getOrElse(status, 0L) + 1L
        draft.foreach(drafts += _)
      }
      isNew
    }
    if (firstSighting) {
      selfCheck.foreach(verdict => lock.synchronized(selfChecks(verdict) = selfChecks.getOrElse(verdict, 0L) + 1L))
      emit(event)
    }
  }

  private def emit(event: => NotificationEvent): Unit =
    try sink.publish(event)
    catch { case NonFatal(e) => logger.warn(LogText.oneLine(s"Dry-run reporting could not publish an event: $e")) }

  /** Publishes the once-per-job summary, then gives the sink a bounded chance
    * to finish in-flight delivery - a short job can otherwise exit before an
    * asynchronous sink's last request completes. Idempotent.
    */
  def finish(): Unit =
    if (finished.compareAndSet(false, true)) {
      val (statusCounts, mergeable, removedNames, checked, toKnow) = lock.synchronized((counts.toMap, drafts.toList, removed.toList, selfChecks.toMap, notes.toList))
      emit(DryRunSummary.event(statusCounts, mergeable.map(DryRunReporter.withoutSaveModeOf(removedNames)), job, clock(), contractMetadata, checked, toKnow))
      try sink.flush(FlushTimeoutMs)
      catch { case NonFatal(e) => logger.warn(LogText.oneLine(s"Dry-run reporting could not flush its sink: $e")) }
    }
}

private[sparkadapter] object DryRunReporter {
  private val logger = LoggerFactory.getLogger(classOf[DryRunReporter])

  /** `draft` with no `saveMode` on an output the job also removed data from (one of `removedNames`). The commonest way
    * to rebuild a table, `DROP TABLE IF EXISTS t` and then `saveAsTable(t)`, writes with the default mode `error`; a
    * draft declaring that would refuse the drop it came with (an output with a save mode other than `overwrite` may not
    * lose its data), so enforcing a job's own draft would fail. With no save mode declared, both pass. */
  private[sparkadapter] def withoutSaveModeOf(removedNames: List[String])(draft: Contract): Contract =
    if (removedNames.isEmpty) draft
    else
      draft.copy(outputs = draft.outputs.map { output =>
        if (com.invaract.verification.LocationMatching.matchesAny(output.location, removedNames)) output.copy(saveMode = None) else output
      })

  val SelfCheckPassed: String = SelfCheckStatus.Passed
  val SelfCheckFailed: String = SelfCheckStatus.Failed
  val SelfCheckInvalid: String = SelfCheckStatus.Invalid
  val SelfCheckError: String = SelfCheckStatus.Error

  val MergeMerged: String = MergeStatus.Merged
  val MergeConflict: String = MergeStatus.Conflict
  val MergeNoDrafts: String = MergeStatus.NoDrafts

  /** How long `finish` lets an asynchronous sink drain. Bounded: this runs on Spark's
    * listener thread during shutdown, and must never be able to hang it.
    */
  val FlushTimeoutMs = 10000L

  /** `spark.invaract.jobId` - the stable identity of this job across runs. Unlike
    * `spark.app.name`, which many schedulers vary per run, it lets a consumer
    * recognize "this is the same job as last night". It is Spark's spelling of the
    * engine-neutral `jobId` (`InvaractConf.JobId`), read by `VerificationSetup.identify`.
    */
  val JobIdConfKey = "spark.invaract.jobId"

  /** `spark.invaract.job.metadata.<key>=<value>` entries ride along on every event as
    * `job.attributes`, prefix stripped (DAG id, orchestrator run id, trigger, ...): facts about
    * *this run*, which is why they are not put in the contract (see `ContractMetadataConfPrefix`).
    * The engine-neutral `spark.invaract.jobAttributes=<key>=<value>,...` (`InvaractConf.JobAttributes`)
    * adds the same kind of fact; for a key set both ways, this per-key setting wins.
    */
  val JobMetadataConfPrefix = "spark.invaract.job.metadata."

  /** `spark.invaract.contract.metadata.<key>=<value>` entries become the inferred draft's
    * `extensions` (and every event's `metadata`), prefix stripped: owner, team, source system,
    * a ticket - anything that describes the contract rather than one run of the job.
    * The engine-neutral `spark.invaract.contractMetadata=<key>=<value>,...` (`InvaractConf.ContractMetadata`)
    * adds the same kind of fact, as on every engine; for a key set both ways, this per-key setting wins.
    */
  val ContractMetadataConfPrefix = "spark.invaract.contract.metadata."

  /** Every conf entry under `prefix` with something after it, prefix stripped. */
  private def withPrefix(conf: Map[String, String], prefix: String): Map[String, String] =
    conf.collect {
      case (key, value) if key.startsWith(prefix) && key.length > prefix.length => key.stripPrefix(prefix) -> value
    }

  def contractMetadataOf(session: SparkSession): Map[String, String] =
    VerificationSetup.contractMetadata(SparkConfigSource(session)) ++ withPrefix(session.conf.getAll, ContractMetadataConfPrefix)

  def jobInfoOf(session: SparkSession): JobInfo = jobInfoOf(session, SparkJobs.clientOf(session))

  /** The job `session` is part of: the application or, for a Spark Connect client, that client (`SparkJobs`), under the name and user
    * it connected with. */
  def jobInfoOf(session: SparkSession, client: Option[ConnectClient]): JobInfo = {
    val sc = session.sparkContext
    val application = jobInfoOf(sc, session.conf.getAll, SparkConfigSource(session))
    client.fold(application) { c =>
      application.copy(
        runId = Some(s"${sc.applicationId}/${c.session}"),
        name = session.conf.getOption("spark.app.name").orElse(application.name),
        engineDetails = application.engineDetails + ("connectServer" -> sc.appName),
        user = Some(c.user).filter(_.nonEmpty).orElse(application.user),
        startTimeMs = Some(c.startedMs)
      )
    }
  }

  /** The application, also before it has a session. It has no id until its cluster has given it one. */
  def jobInfoOf(sc: SparkContext, conf: Map[String, String], config: ConfigSource): JobInfo =
    VerificationSetup.identify(
      JobInfo(
        runId = Option(sc.applicationId),
        name = Some(sc.appName),
        engine = Some("spark"),
        engineVersion = Some(sc.version),
        engineDetails = Map("master" -> sc.master, "deployMode" -> sc.deployMode),
        user = Some(sc.sparkUser),
        startTimeMs = Some(sc.startTime),
        attributes = withPrefix(conf, JobMetadataConfPrefix)
      ),
      config
    )

  /** The reporters of the applications still running: one for each client and set of Invaract settings, shared by the sessions
    * that have both. A server or a notebook starts a session for every user or query; with a reporter each, every one would stay
    * in memory until the application ends, and each would then publish a "job" summary of its own. */
  private val byJob = new java.util.concurrent.ConcurrentHashMap[(SparkContext, Option[ConnectClient], Map[String, String]), DryRunReporter]()

  /** What `session`'s check rule does with each plan: hands it to the reporter of the job the session is part of, which is made
    * on first use. The reporter's summary is published when the job ends (`SparkJobs.onEnd`): the application, normally. Spark
    * delivers `SparkListenerApplicationEnd` from `SparkContext.stop`, which its own shutdown hook calls for a job that never
    * stops the session itself.
    */
  def installFor(session: SparkSession, sink: NotificationSink): LogicalPlan => Unit = {
    VersionCompatibilityGuard.check(session)
    val sc = session.sparkContext
    val client = SparkJobs.clientOf(session)
    val key = (sc, client, withPrefix(session.conf.getAll, SparkConfigSource.Prefix))
    def made = new DryRunReporter(
      sink,
      jobInfoOf(session),
      ContractEnforcementRule.resolveVerificationOptions(ContractEnforcementRule.DefaultOptions, session),
      contractMetadata = contractMetadataOf(session),
      policy = DryRunPolicy.of(SparkConfigSource(session))
    )
    val reporter =
      if (sc.isStopped) made
      else byJob.computeIfAbsent(key, _ => {
        val reporter = made
        SparkJobs.onEnd(session, client) { () =>
          try reporter.finish()
          finally byJob.remove(key)
        }
        reporter
      })
    // the session's own, held by its rule alone: a session that is over goes, whatever the reporter still has to do
    val checkpoints = CheckpointRegistry.forSession(session)
    plan => reporter.check(plan, checkpoints)
  }

  /** How many reporters `sc`'s sessions share (for tests). */
  private[sparkadapter] def reportersOf(sc: SparkContext): Int = byJob.keySet.stream.filter(_._1 eq sc).count.toInt
}
