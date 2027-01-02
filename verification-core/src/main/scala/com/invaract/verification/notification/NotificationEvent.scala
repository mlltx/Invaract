// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import com.invaract.contract.DatasetType
import com.invaract.fingerprint.TransformationFingerprint
import com.invaract.verification.{DataQualityCheckResult, GuaranteedRule, RoleConformanceCheckResult, UnverifiableInput, Violation}

/** One thing worth telling an external system about, published through a
  * `NotificationSink` when one is configured and enabled (see
  * `NotificationConfig`/`NotificationSinkFactory`). Three kinds exist:
  *
  *   - `ContractValidationEvent` — a write (or state-changing CALL) was
  *     checked against a contract. Published by `ContractEnforcementRule`
  *     for every check it performs, PASS or FAIL — this is "the contract was
  *     evaluated," not "the write happened."
  *   - `WriteEvent` — a write actually completed. Published by
  *     `SparkAdapterListener`, which (unlike the check rule) only observes
  *     Spark after real execution succeeds — see that class's doc for why
  *     that's a structurally different moment.
  *   - `JobSummaryEvent` — an aggregate over however many of the two events
  *     above a job produced, published once, on demand, by
  *     `SummarizingNotificationSink` (see its own doc for why this is a
  *     sink decorator rather than something `ContractEnforcementRule`/
  *     `SparkAdapterListener` publish themselves).
  *   - `ContractInferenceEvent` / `DryRunSummaryEvent` — dry-run mode's
  *     counterparts (see `DryRunReporter`): one per write dry-run mode
  *     tried to infer a contract for, and one per job at application end.
  *
  * Plain case classes crossing a JSON boundary to an external system, the
  * same "closed vocabulary, not an open trait hierarchy a sink must
  * pattern-match exhaustively" reasoning `ViolationType` already uses for
  * violations.
  */
sealed trait NotificationEvent {
  def eventType: String
  def timestamp: Long

  /** Copied verbatim from the active contract's own `extensions` bag (see
    * `com.invaract.contract.Contract.extensions`) at the moment the event is
    * published. Whatever a contract author already recorded there — owner,
    * team, upstream system, anything ODCS or this project doesn't itself
    * interpret — rides along on every event this contract's enforcement
    * produces, without Invaract needing a separate, parallel metadata
    * vocabulary of its own.
    */
  def metadata: Map[String, Any]
}

/** A contract check `ContractEnforcementRule` performed — `status` is
  * `"PASSED"` or `"FAILED"`, matching `VerificationResult.status` exactly
  * (this event is built directly from one). Published *before* a FAILED
  * result's `ContractViolationException` is thrown, so a subscriber sees
  * the rejection at the same moment the writing job does, not only once
  * some later retry succeeds.
  *
  * `runId` is the checking session's `SparkContext.runId`
  * — always present for a real, running Spark session (`Option` here only
  * because `verifyOrThrow` is also exercised directly in tests without a
  * session in scope).
  *
  * `fingerprints` is `result.fingerprints` carried straight through from
  * the `VerificationResult` this event is built from — `None` unless the
  * check ran with `VerificationOptions.computeFingerprint = true` and had
  * a real plan to fingerprint (see that field's own doc). Reaches every
  * configured sink, PASS or FAILED alike, the same as every other field
  * here — see docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §14.5.
  *
  * `dataQuality` is `result.dataQuality` carried through the same way —
  * `Nil` unless the check ran with `VerificationOptions.staticDataQuality =
  * true` (see that field's own doc and
  * docs/STATIC_DATA_QUALITY_VERIFICATION.md). Every entry rides along
  * regardless of verdict, the same as `VerificationResult.dataQuality`
  * itself — a subscriber sees `Guaranteed`/`NotGuaranteed`/
  * `NotStaticallyVerifiable` results here too, not only the `Violated`
  * ones already implied by `violations` above. This is the one channel
  * that reaches a subscriber on a *passing* check, where there is no
  * `ContractViolationException` to carry `result.dataQuality` instead.
  *
  * `roleConformance` is `result.roleConformance` carried through the same
  * way — `Nil` unless the check ran with `VerificationOptions.roleConsistency
  * = true` (see that field's own doc and docs/CONTRACT_MODEL.md's "Input
  * and Output Types" section). Every entry rides along regardless of
  * verdict, the same as `dataQuality` above — a subscriber sees
  * `Conforms`/`CannotDetermine` results here too, not only the
  * `Contradicts` ones already implied by `violations`.
  *
  * `unverifiableInputs` is `result.unverifiableInputs` carried through the
  * same way — always populated when applicable, with no
  * `VerificationOptions` flag gating it (see
  * `VerificationResult.unverifiableInputs`'s own doc for why). A subscriber
  * sees a declared input this check couldn't confirm was read but also
  * couldn't confidently report as missing — most commonly a `.checkpoint()`
  * call sitting upstream of it (see `StructuralVerifier`'s "Inputs hidden
  * behind a lineage boundary" section for why a bare `.cache()`/`.persist()`
  * alone doesn't reach here) — on both a passing and a failing check alike,
  * the same as `dataQuality`/`roleConformance` above.
  *
  * `job` says which engine and which job produced the event (`JobInfo`: engine
  * and version, the job's stable `jobId`, the run, the platform's attributes) -
  * the same shape `ContractInferenceEvent` and `DryRunSummaryEvent` already carry,
  * so a consumer receiving events from more than one engine can tell them apart
  * and group one job's events across runs. Supplied by the adapter; `None` only
  * when an adapter supplies none (the conformance kit requires every adapter that
  * publishes events to name its engine).
  *
  * `writeKey` names the write this check was of, when the adapter can tell. An engine may check one write more than
  * once: Spark analyzes a `saveAsTable` and then the insert it runs inside it, and each is a write of the same output,
  * so one statement can publish two or three `PASSED` events. Their `writeKey` is the same, so a consumer counts writes
  * by `writeKey`, not by event. `None` from an adapter that checks each write once, and for an event that is not a
  * write's check (a refused statement, a state-changing CALL).
  *
  * `lineage` is what the checked write read and wrote (`WriteLineage`), for a sink that publishes lineage
  * (OpenLineage, docs/OPENLINEAGE.md). References to what the check already built, so it costs nothing to carry; not part
  * of this event's JSON. `None` for an event that is not a write's check.
  *
  * `undeclaredRules` is `VerificationResult.undeclaredRules`: what the job's code guarantees and the contract does not declare,
  * listed only when `guaranteedRules` is on.
  */
case class ContractValidationEvent(
  contract: String,
  status: String,
  violations: List[Violation],
  timestamp: Long,
  metadata: Map[String, Any],
  runId: Option[String] = None,
  fingerprints: Option[TransformationFingerprint] = None,
  dataQuality: List[DataQualityCheckResult] = Nil,
  roleConformance: List[RoleConformanceCheckResult] = Nil,
  unverifiableInputs: List[UnverifiableInput] = Nil,
  job: Option[JobInfo] = None,
  writeKey: Option[String] = None,
  lineage: Option[WriteLineage] = None,
  undeclaredRules: List[GuaranteedRule] = Nil
) extends NotificationEvent {
  val eventType: String = "CONTRACT_VALIDATION"
}

/** One field of a `WriteEvent`'s schema — a deliberately minimal projection
  * of Spark's `StructField` (name/type-name/nullable only), so this package
  * (and any external sink deserializing its JSON) never needs a Spark
  * dependency to represent a `WriteEvent`.
  */
case class WriteFieldInfo(name: String, dataType: String, nullable: Boolean)

/** A write's actual catalog registration, if any — a deliberately minimal
  * mirror of `ir.CatalogIdentity`'s shape (same five fields, same
  * meaning), kept as its own package-local case class the same way
  * `WriteFieldInfo` mirrors `StructField`: this is a notification-package
  * type in its own right, with a stable JSON shape a `NotificationSink`
  * can rely on independent of whatever internal shape `ir.CatalogIdentity`
  * evolves into, not merely a type alias for it.
  *
  * `None` on `WriteEvent.catalog` (not an absent field) means "this write
  * has no catalog entry" — an explicit, honest signal a downstream
  * consumer can act on directly (e.g. "flag this job's output as
  * undiscoverable"), not something indistinguishable from "catalog
  * identity wasn't checked at all." See docs/CONTRACT_MODEL.md's
  * `catalog` field and ROADMAP.md's catalog-registration addendum for the
  * org-wide policy this supports.
  */
case class CatalogInfo(
  technology: Option[String] = None,
  catalogName: Option[String] = None,
  location: Option[String] = None,
  namespace: List[String] = Nil,
  table: Option[String] = None,
  warehouse: Option[String] = None
) {
  def toMap: Map[String, Any] =
    Map("namespace" -> namespace) ++
      technology.map("technology" -> _) ++
      catalogName.map("catalogName" -> _) ++
      location.map("location" -> _) ++
      table.map("table" -> _) ++
      warehouse.map("warehouse" -> _)
}

object CatalogInfo {
  def from(identity: com.invaract.ir.CatalogIdentity): CatalogInfo =
    CatalogInfo(identity.technology, identity.catalogName, identity.location, identity.namespace, identity.table, identity.warehouse)
}

/** A write Spark actually executed successfully — `contract` is `None` only
  * when the session that captured this write was never given a contract at
  * all (dry-run mode); a write rejected by `ContractEnforcementRule` never
  * reaches this event, since Spark never executes it.
  *
  * `durationMs` is `SparkAdapterListener.onSuccess`'s own `durationNs`
  * parameter, converted — always present. `rowCount`/`bytesWritten`/
  * `fileCount` come from Spark's own `SQLMetric`s
  * (`qe.executedPlan.metrics`) and are populated only when that specific
  * executed-plan node actually carries them — confirmed empirically (not
  * assumed) present for a plain V1 write (`InsertIntoHadoopFsRelationCommand`,
  * i.e. ordinary Parquet/CSV/JSON/ORC/Hive), and confirmed *absent* for
  * every Delta/Iceberg write shape probed (`SaveIntoDataSourceCommand`,
  * `AppendDataExecV1`, DSv2 `AppendDataExec`) — the physical node Spark
  * executes for those never populates `numOutputRows`/`numOutputBytes`/
  * `numFiles` at all. `None` there is an honest "not available through
  * this mechanism," not a bug — Delta and Iceberg both track equivalent
  * counts through their own connector-specific commit metadata instead
  * (Delta's `CommitInfo.operationMetrics`, Iceberg's
  * `Table.currentSnapshot().summary()`/`MetricsReporter`) — row/byte/file
  * counts through that route remain unattempted, but the commit identity
  * itself (which `deltaVersion`/`icebergSnapshotId` below capture) does
  * not need it. `runId` is
  * `qe.sparkSession.sparkContext.applicationId` — always present for a
  * real write.
  *
  * `deltaVersion`/`icebergSnapshotId` are the connector's own identifier
  * for the commit this write just produced — `Some` only for a write of
  * that connector's format, `None` otherwise (including for each other:
  * a Delta write never populates `icebergSnapshotId`, and vice versa).
  * `SparkAdapterListener.onSuccess` reaches these via reflection (this
  * module has no compile-time dependency on Delta or Iceberg — see
  * `WriteCommandSupport`'s existing `deltaRowLevelDml`/Hive cases for the
  * same convention): `DeltaLog.forTable(session, path).snapshot.version`
  * for Delta, and — for Iceberg — a *fresh*
  * `TableCatalog.loadTable(identifier)` call followed by
  * `SparkTable.table().refresh().currentSnapshot().snapshotId()`.
  *
  * Both are deliberately fresh lookups (by path for Delta, by catalog
  * identifier for Iceberg), never a reflective read on some previously-
  * captured `Table`/`DeltaLog` object from earlier in the write's analyzed
  * plan. Confirmed empirically, the hard way, via a real cross-suite test
  * failure: a `Table` object captured at analysis time can fail to see a
  * just-committed Iceberg snapshot even after an explicit `.refresh()`
  * call on it, specifically once a prior suite in the same JVM has already
  * exercised Iceberg's own catalog/table caching — while a plain SQL query
  * against the same table, and a fresh `loadTable` call, both see it
  * correctly. Delta's `.snapshot.version` read was never affected by the
  * same class of problem for exactly this reason: `DeltaLog.forTable` was
  * already a fresh-by-path lookup, not a captured object, before this was
  * even a known risk for Iceberg.
  *
  * `operation` distinguishes which row-level DML this write actually was —
  * `"merge"`/`"update"`/`"delete"` — for the three write shapes where
  * `saveMode` is `None` because in-place mutation isn't append/overwrite/
  * ignore/error. `None` for a plain append/overwrite/create, where
  * `saveMode` already conveys the operation and this would only duplicate
  * it.
  *
  * `partitionColumns` is which column(s) (or, for a DSv2 catalog table,
  * partition transform(s) — `"bucket(4, id)"`/`"days(ts)"`, rendered the
  * same way `SHOW CREATE TABLE`/a connector's own `PARTITIONED BY (...)`
  * clause would) the write's target is partitioned by, when that's a
  * knowable, static property of the target — `WriteCommandInfo
  * .partitionColumns`'s own doc has the full per-write-shape source
  * (`InsertIntoHadoopFsRelationCommand.partitionColumns`,
  * `CatalogTable.partitionColumnNames`, a DSv2 `Table.partitioning()`,
  * ...). `Nil` for a genuinely unpartitioned target *and* for a write
  * shape this hasn't been wired up for — the same "no further distinction
  * needed" convention `schema` already uses over `Option[List[...]]`.
  * This reports the target's partitioning *schema*, not which specific
  * partition *values* this write's own rows happened to touch — Spark
  * exposes no such per-write metric (no `SQLMetric` the way
  * `rowCount`/`bytesWritten`/`fileCount` above have one), so a dynamically
  * partitioned INSERT's actual touched partition values aren't
  * knowable through this mechanism; a *static*-partition write (Hive's
  * `INSERT ... PARTITION(dt = '2024-01-01')`) does supply a concrete
  * value, but that value isn't carried by this field either — see
  * `WriteCommandInfo.partitionColumns`'s own doc.
  *
  * `datasetType` is the contract's own declared `DatasetType`
  * (`DATA_ASSET`/`SOURCE`/`CONTROL`) for whichever *output* dataset
  * `location` matches — resolved once, here, at the moment this event is
  * built, by matching `location` against `contract`'s declared outputs the
  * same way `StructuralVerifier.locationsMatch` already matches a
  * contract-declared location against a real plan's actual one (a
  * `SparkAdapterListener` never re-runs `StructuralVerifier` itself; it
  * only reuses that one predicate). Two outputs declaring the same
  * location resolve to whichever is declared *first* — the identical
  * resolution `StructuralVerifier`'s own output-matching already uses for
  * this exact ambiguity (see `ContractValidator`'s own Warning for that
  * case), not a second, different answer invented here. `None` — never a
  * guess — whenever there is no contract at all (dry-run mode), the
  * matching output has no declared `type:` (declaring one is only
  * mandatory under an `Enforce`-mode `require_dataset_type` org policy —
  * see docs/CONTRACT_MODEL.md's "Input and Output Types" section), or no
  * output matches this write's location at all. This is the
  * write-observation counterpart to `ContractValidationEvent
  * .roleConformance` above: that field reports what
  * `RoleConsistencyVerifier` proved about a declared input's *usage* in
  * the plan, opt-in and only at check time; `datasetType` here is a plain,
  * always-on lookup of what a completed write's own *output* was declared
  * as, needing no `VerificationOptions` flag since it consults only the
  * contract's static declarations, not a runtime plan-analysis check.
  *
  * `job` says which engine and which job wrote it - see
  * `ContractValidationEvent.job`.
  */
case class WriteEvent(
  contract: Option[String],
  location: String,
  format: Option[String],
  saveMode: Option[String],
  schema: List[WriteFieldInfo],
  timestamp: Long,
  metadata: Map[String, Any],
  durationMs: Long = 0L,
  rowCount: Option[Long] = None,
  bytesWritten: Option[Long] = None,
  fileCount: Option[Long] = None,
  runId: Option[String] = None,
  deltaVersion: Option[Long] = None,
  icebergSnapshotId: Option[Long] = None,
  operation: Option[String] = None,
  catalog: Option[CatalogInfo] = None,
  partitionColumns: List[String] = Nil,
  datasetType: Option[DatasetType] = None,
  job: Option[JobInfo] = None
) extends NotificationEvent {
  val eventType: String = "WRITE"
}

/** An aggregate over every `ContractValidationEvent`/`WriteEvent` a
  * `SummarizingNotificationSink` observed since it was constructed (or
  * since the last `publishSummary()` call — see that class's doc for
  * exactly when this is built and published, since nothing publishes it
  * automatically). `checksPassed`/`checksFailed` and `totalViolations`
  * count `ContractValidationEvent`s; `totalWrites` counts `WriteEvent`s;
  * `durationMs` is wall-clock time since the sink was constructed, not a
  * sum of individual write durations (those can overlap under
  * concurrent writes, wall-clock time can't).
  *
  * Exists for exactly the case `WriteEvent`/`ContractValidationEvent`
  * don't cover well: a job with many writes produces many events, useful
  * for a stream processor but noisy for a human — one `JobSummaryEvent`
  * gives a single Slack message or email per run instead.
  *
  * `job` is the most recent `job` any event it summarizes carried, the same way
  * `runId` and `metadata` are - see `ContractValidationEvent.job`.
  */
case class JobSummaryEvent(
  totalWrites: Long,
  checksPassed: Long,
  checksFailed: Long,
  totalViolations: Long,
  durationMs: Long,
  timestamp: Long,
  metadata: Map[String, Any],
  runId: Option[String] = None,
  job: Option[JobInfo] = None
) extends NotificationEvent {
  val eventType: String = "JOB_SUMMARY"
}

/** Where an event came from - enough to tell one job's runs apart
  * from another's, and to group one job's events together across runs.
  * Engine-neutral: nothing here names an engine, so the same event shape
  * serves any adapter.
  *
  * `runId` is the engine's own identifier for this run (Spark: the
  * application id; another engine: its job id). `jobId` is the stable,
  * caller-chosen identity (Spark: `spark.invaract.jobId`); `name` is the
  * engine's own name for the application, which many schedulers make unique
  * per run and so cannot serve as that identity on its own. `engine` and
  * `engineVersion` say which adapter produced the event ("spark", "3.5.7").
  * `engineDetails` is whatever else the adapter finds worth recording about
  * where it ran (Spark: `master`, `deployMode`) - free-form and
  * engine-specific by design, so the fixed fields stay neutral.
  * `attributes` is whatever the platform attached through the engine's own
  * configuration (Spark: `spark.invaract.job.metadata.<key>=<value>`)
  * - team, DAG id, orchestrator run id, ... - prefix stripped. Deliberately
  * an allowlist-by-prefix, never a dump of the whole engine configuration:
  * that holds credentials.
  */
case class JobInfo(
  runId: Option[String] = None,
  name: Option[String] = None,
  jobId: Option[String] = None,
  engine: Option[String] = None,
  engineVersion: Option[String] = None,
  engineDetails: Map[String, String] = Map.empty,
  user: Option[String] = None,
  startTimeMs: Option[Long] = None,
  attributes: Map[String, String] = Map.empty
) {
  def toMap: Map[String, Any] =
    Map("attributes" -> attributes) ++
      (if (engineDetails.isEmpty) Map.empty[String, Any] else Map("engineDetails" -> engineDetails)) ++
      runId.map("runId" -> _) ++
      name.map("name" -> _) ++
      jobId.map("jobId" -> _) ++
      engine.map("engine" -> _) ++
      engineVersion.map("engineVersion" -> _) ++
      user.map("user" -> _) ++
      startTimeMs.map("startTimeMs" -> _)
}

/** `ContractInferenceEvent.status` / `DryRunSummaryEvent.statusCounts` keys.
  * Plain strings, the same convention `ContractValidationEvent.status` uses,
  * so a sink on the far side of a JSON boundary needs no Scala types.
  */
object InferenceStatus {

  /** A contract was inferred and nothing about the inference was degraded. */
  val Inferred = "INFERRED"

  /** A contract was inferred, but from a plan Invaract could only partly see
    * (translation diagnostics, an unresolved `.checkpoint()`, row-level DML):
    * treat it as a draft to review harder, not as a faithful description.
    */
  val InferredDegraded = "INFERRED_DEGRADED"

  /** A write-like operation Invaract recognizes but deliberately does not infer
    * from (a state-changing procedure CALL).
    */
  val SkippedUnsupported = "SKIPPED_UNSUPPORTED"

  /** A `Command` that may write data but that Invaract has no translation for -
    * the same plans real enforcement would fail closed on.
    */
  val SkippedUnrecognized = "SKIPPED_UNRECOGNIZED"

  /** Inference itself threw. */
  val InferenceError = "INFERENCE_ERROR"

  /** Summary only: the application ended without a single write being seen. */
  val NoWritesObserved = "NO_WRITES_OBSERVED"
}

/** Dry-run mode tried to infer a contract for one write (or met a write it
  * could not infer from). Published by `DryRunReporter` as each is observed.
  *
  * `contractYaml` is `ContractParser.write`'s rendering of the inferred
  * draft - present for `INFERRED`/`INFERRED_DEGRADED`, absent otherwise.
  * `selfCheck` is the result of verifying that draft against the very plan
  * it came from, under the options enforcement would use: `"PASSED"` means
  * turning enforcement on with this contract would not have blocked this
  * write; `"FAILED"` (with `selfCheckViolations`) or `"INVALID"` means the
  * draft is not usable as-is. `None` when there was no draft to check.
  * `reason`/`diagnostics` say why a status is not plain `INFERRED`.
  * `fingerprints` identifies the transformation, so a consumer can recognize
  * the same job's nightly runs as one transformation. `lineage` is what the
  * write read and wrote, as `ContractValidationEvent.lineage` is for a checked
  * one, so a dry run publishes the same lineage enforcement would (an
  * OpenLineage sink); it is not part of the event's own JSON.
  */
case class ContractInferenceEvent(
  status: String,
  reason: Option[String],
  writeLocation: Option[String],
  contractYaml: Option[String],
  selfCheck: Option[String],
  selfCheckViolations: List[Violation],
  diagnostics: List[String],
  fingerprints: Option[TransformationFingerprint],
  job: JobInfo,
  timestamp: Long,
  metadata: Map[String, Any],
  lineage: Option[WriteLineage] = None
) extends NotificationEvent {
  val eventType: String = "CONTRACT_INFERENCE"
}

/** `ContractInferenceEvent.selfCheck`: whether a draft passes against the write it was inferred from. */
object SelfCheckStatus {
  val Passed = "PASSED"
  val Failed = "FAILED"
  val Invalid = "INVALID"
  val Error = "ERROR"
}

/** `DryRunSummaryEvent.mergeStatus`: whether the job's drafts merged into one contract. */
object MergeStatus {
  val Merged = "MERGED"
  val Conflict = "CONFLICT"
  val NoDrafts = "NO_DRAFTS"
}

/** Published once per application, at application end, by `DryRunReporter`:
  * how many writes landed in each `InferenceStatus`, plus every draft inferred
  * during the run merged (`ContractDraftMerger`) into one contract.
  *
  * `mergeStatus` is `"MERGED"` (`mergedContractYaml` present), `"CONFLICT"`
  * (two drafts give one column of a location different types - `mergeConflicts` says
  * which, and no contract is guessed at) or `"NO_DRAFTS"`. A job that wrote
  * nothing Invaract recognized reports `NoWritesObserved` here, which is the
  * only way that outcome is ever visible: no per-write event exists for it.
  *
  * `mergeNotes` is what the merged contract leaves undeclared because the job's writes differ in it (an output overwritten once and
  * then appended to declares no `saveMode`), a line each. `selfCheckCounts` is how many drafts had each `SelfCheckStatus`: a job is
  * ready to enforce when they are all `PASSED` and every write was `INFERRED`.
  */
case class DryRunSummaryEvent(
  statusCounts: Map[String, Long],
  mergeStatus: String,
  mergedContractYaml: Option[String],
  mergeConflicts: List[String],
  job: JobInfo,
  timestamp: Long,
  metadata: Map[String, Any],
  mergeNotes: List[String] = Nil,
  selfCheckCounts: Map[String, Long] = Map.empty
) extends NotificationEvent {
  val eventType: String = "DRY_RUN_SUMMARY"
}

/** A code scan of the job: what a scanner found in the job's own source code that reads or writes data, or opens a connection,
  * without going through Invaract - the reads and writes the checks never see. The Python adapter publishes one when a run
  * starts with `INVARACT_LINT` on (the scanner is `invaract-lint`), and another when it finishes if the job imported more of
  * its own code while it ran (`phase`).
  *
  * `status` sums the scan up (`CodeScanStatus`): `FINDINGS` when a call is not explained; else `NOT_SCANNED` when a file of
  * the job could not be read, or none was, so nothing more can be claimed; else `EXCEPTIONS` when a call is kept by the job's
  * own marker (`# invaract: allow`, with the reason it gives), else `CLEAN`. `mode` is `REPORT` or `ENFORCE`, and `refused` says whether this scan
  * refused the run (enforcing, with a call not explained, or nothing scanned): the run's `ContractValidationEvent` then
  * carries one `UNGOVERNED_DATA_ACCESS` violation per such call.
  *
  * `counts` covers every finding, by category (`read`, `write`, `connect`, `sql`), split into `findings` (not explained) and
  * `exceptions`. `findings` lists each one (`CodeFinding`) - at most `CodeScan.MaxFindings`, the calls not explained first;
  * `findingsOmitted` says how many more there were. `files` are the files scanned, and `errors` the ones that could not be
  * read or parsed. It is a scan of the source, not a trace of what ran: a call reached by a name built at run time is not seen.
  */
case class CodeScanEvent(
  status: String,
  phase: String,
  mode: String,
  refused: Boolean,
  scanner: String,
  files: List[String],
  counts: Map[String, Map[String, Long]],
  findings: List[CodeFinding],
  findingsOmitted: Long,
  errors: List[CodeScanError],
  durationMs: Long,
  timestamp: Long,
  contract: Option[String],
  metadata: Map[String, Any],
  runId: Option[String] = None,
  job: Option[JobInfo] = None
) extends NotificationEvent {
  val eventType: String = "CODE_SCAN"
}

/** One call a code scan found: where it starts and ends (`path`, 1-based `line`/`column`, and `endColumn` just after its
  * last character), what it is (`call` as written, `resolved` through the file's imports, the function or class it is in as
  * `scope`, the whole call as `snippet`, the place it names as `target` when the source spells one out), which rule matched
  * (`code` such as `IVR002`, `category`, `rule`, and `detail` when the name alone does not say why), and whether the job's own
  * marker keeps it (`allowed`, with its `reason`). `id` identifies the call across runs: it does not change when lines above
  * it move. A password in a URL is never in `snippet` or `target`.
  */
final case class CodeFinding(
  id: String,
  code: String,
  category: String,
  rule: String,
  path: String,
  line: Long,
  column: Long,
  endLine: Long,
  endColumn: Long,
  call: String,
  resolved: Option[String],
  scope: String,
  snippet: String,
  target: Option[String],
  detail: Option[String],
  allowed: Boolean,
  reason: Option[String],
  message: String
) {
  def location: String = s"$path:$line:$column"

  def toMap: Map[String, Any] =
    Map(
      "id" -> id,
      "code" -> code,
      "category" -> category,
      "rule" -> rule,
      "path" -> path,
      "line" -> line,
      "column" -> column,
      "endLine" -> endLine,
      "endColumn" -> endColumn,
      "call" -> call,
      "resolved" -> resolved,
      "scope" -> scope,
      "snippet" -> snippet,
      "target" -> target,
      "detail" -> detail,
      "allowed" -> allowed,
      "reason" -> reason,
      "message" -> message
    )
}

/** A file a code scan could not read or parse, and why. */
final case class CodeScanError(path: String, message: String) {
  def toMap: Map[String, Any] = Map("path" -> path, "message" -> message)
}

/** `CodeScanEvent.phase`: a scan of the job's source when the run starts, and of what it imported since when it finishes;
  * and what was seen of the job's writes while it ran. */
object CodeScanPhase {
  val Start = "START"
  val Finish = "FINISH"
  val Runtime = "RUNTIME"
}

/** `CodeScanEvent.status`. */
object CodeScanStatus {
  val Clean = "CLEAN"
  val Exceptions = "EXCEPTIONS"
  val Findings = "FINDINGS"
  val NotScanned = "NOT_SCANNED"
}

/** What a code scan's findings add up to, the same way whichever adapter scanned. */
object CodeScan {

  /** The categories a finding can have, in the order `counts` lists them. */
  val Categories: List[String] = List("read", "write", "connect", "sql", "process", "dynamic")

  /** The most findings a `CodeScanEvent` lists; the rest are counted, in `counts` and `findingsOmitted`. */
  val MaxFindings = 1000

  /** `CodeScanStatus` for a scan that read `filesScanned` files, could not read `unreadable` more, and found `findings`: a call
    * not explained is `FINDINGS` whatever else is true; otherwise `CLEAN` or `EXCEPTIONS` is claimed only for a scan that read
    * every file and at least one, and anything less is `NOT_SCANNED`. */
  def status(filesScanned: Int, unreadable: Int, findings: List[CodeFinding]): String =
    watched(if (filesScanned == 0) unreadable + 1 else unreadable, findings)

  /** `CodeScanStatus` for what was seen while the job ran, `unwatched` being how many times the watching itself failed (no
    * file is read, so reading none is no fault): `FINDINGS` for a call not explained; else `NOT_SCANNED` when some of the run
    * went unwatched; else `EXCEPTIONS` when a marker keeps a call, else `CLEAN`. */
  def watched(unwatched: Int, findings: List[CodeFinding]): String =
    if (findings.exists(!_.allowed)) CodeScanStatus.Findings
    else if (unwatched > 0) CodeScanStatus.NotScanned
    else if (findings.nonEmpty) CodeScanStatus.Exceptions
    else CodeScanStatus.Clean

  /** Every category, with how many findings in it are not explained (`findings`) and how many a marker keeps (`exceptions`). */
  def counts(findings: List[CodeFinding]): Map[String, Map[String, Long]] =
    Categories.map { category =>
      val in = findings.filter(_.category == category)
      category -> Map("findings" -> in.count(!_.allowed).toLong, "exceptions" -> in.count(_.allowed).toLong)
    }.toMap

  /** The findings an event lists: the calls not explained first, then the ones a marker keeps, at most `MaxFindings`. */
  def listed(findings: List[CodeFinding]): List[CodeFinding] = {
    val (unexplained, kept) = findings.partition(!_.allowed)
    (unexplained ++ kept).take(MaxFindings)
  }
}
