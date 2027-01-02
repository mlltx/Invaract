// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import scala.collection.JavaConverters._

/** Renders a `NotificationEvent` as JSON for the built-in sinks
  * (`LoggingNotificationSink`/`FileNotificationSink`/`HttpNotificationSink`)
  * — a small, dependency-free encoder in the same hand-rolled style
  * `runner.DemoJobHarness.reportToJson`/`anyToJson` already use for
  * `demo/output/report.json`, rather than pulling in a JSON library this
  * module has never otherwise needed (see CLAUDE.md's dependency
  * discipline). Public, not `private[invaract]`: a custom
  * `NotificationSink` — including one living in a separate module/jar,
  * like `invaract-notification-kafka`'s `KafkaNotificationSink` — is free
  * to reuse this rather than reinventing an event's JSON rendering, or to
  * ignore it entirely and serialize `NotificationEvent` however its own
  * destination expects.
  */
object NotificationJson {

  /** The version of the JSON shape every event below renders. A receiver can branch on
    * it instead of guessing from which fields are present. Additive changes (a new
    * field, a new `status` value) do NOT bump it - a receiver must ignore fields it
    * does not know; only a change that could break such a receiver (a removed or
    * renamed field, a changed type) does. The published JSON Schema
    * (`docs-site/public/schemas/notification/v1/`) is versioned the same way.
    */
  val SchemaVersion = 1

  /** Each event type's own fixed field order — deliberately not routed
    * through a generic case-class-to-map reflection, so the JSON shape is
    * an explicit, reviewable contract rather than whatever field order the
    * compiler happens to produce.
    *
    * Every event also carries `schemaVersion` and `eventId`. `eventId` is the SHA-256
    * of the event's own content (keys sorted, so it does not depend on map ordering),
    * which makes it deterministic: re-sending the same event - a retry, a replay from
    * a dead-letter file - yields the same id, so a receiver can deduplicate on it.
    * Two different events never share one in practice, because `timestamp` is part of
    * the content.
    */
  def toJson(event: NotificationEvent): String = {
    val content = fields(event)
    // Published: a credential a location carries is taken out of every string as it is written (`Locations.scrub`), and
    // `eventId` is the hash of the content so written. `anyToJson` leaves text as it is, for what is not published (the
    // Python checker's replies, which a job acts on).
    render(content + ("schemaVersion" -> SchemaVersion, "eventId" -> eventIdOfFields(content)), sortKeys = false, scrub = true)
  }

  /** `eventId` for `event`, exactly as `toJson` embeds it. */
  def eventIdOf(event: NotificationEvent): String = eventIdOfFields(fields(event))

  private def eventIdOfFields(content: Map[String, Any]): String = sha256Hex(render(content, sortKeys = true, scrub = true))

  private[invaract] def sha256Hex(text: String): String =
    java.security.MessageDigest.getInstance("SHA-256").digest(text.getBytes("UTF-8")).map("%02x".format(_)).mkString

  private[invaract] def fields(event: NotificationEvent): Map[String, Any] = event match {
    case e: ContractValidationEvent =>
      Map(
        "eventType" -> e.eventType,
        "timestamp" -> e.timestamp,
        "contract" -> e.contract,
        "status" -> e.status,
        "violations" -> e.violations.map(_.toMap),
        "metadata" -> e.metadata,
        "runId" -> e.runId,
        "fingerprints" -> e.fingerprints.map(_.toMap),
        "dataQuality" -> e.dataQuality.map(_.toMap),
        "roleConformance" -> e.roleConformance.map(_.toMap),
        "unverifiableInputs" -> e.unverifiableInputs.map(_.toMap),
        "job" -> e.job.map(_.toMap),
        "writeKey" -> e.writeKey,
        "undeclaredRules" -> e.undeclaredRules.map(_.toMap)
      )
    case e: WriteEvent =>
      Map(
        "eventType" -> e.eventType,
        "timestamp" -> e.timestamp,
        "contract" -> e.contract,
        "location" -> e.location,
        "format" -> e.format,
        "saveMode" -> e.saveMode,
        "schema" -> e.schema.map(f => Map("name" -> f.name, "type" -> f.dataType, "nullable" -> f.nullable)),
        "metadata" -> e.metadata,
        "durationMs" -> e.durationMs,
        "rowCount" -> e.rowCount,
        "bytesWritten" -> e.bytesWritten,
        "fileCount" -> e.fileCount,
        "runId" -> e.runId,
        "deltaVersion" -> e.deltaVersion,
        "icebergSnapshotId" -> e.icebergSnapshotId,
        "operation" -> e.operation,
        "catalog" -> e.catalog.map(_.toMap),
        "partitionColumns" -> e.partitionColumns,
        "datasetType" -> e.datasetType.map(_.name),
        "job" -> e.job.map(_.toMap)
      )
    case e: JobSummaryEvent =>
      Map(
        "eventType" -> e.eventType,
        "timestamp" -> e.timestamp,
        "totalWrites" -> e.totalWrites,
        "checksPassed" -> e.checksPassed,
        "checksFailed" -> e.checksFailed,
        "totalViolations" -> e.totalViolations,
        "durationMs" -> e.durationMs,
        "metadata" -> e.metadata,
        "runId" -> e.runId,
        "job" -> e.job.map(_.toMap)
      )
    case e: ContractInferenceEvent =>
      Map(
        "eventType" -> e.eventType,
        "timestamp" -> e.timestamp,
        "status" -> e.status,
        "reason" -> e.reason,
        "writeLocation" -> e.writeLocation,
        "contractYaml" -> e.contractYaml,
        "contractDigest" -> e.contractYaml.map(sha256Hex),
        "selfCheck" -> e.selfCheck,
        "selfCheckViolations" -> e.selfCheckViolations.map(_.toMap),
        "diagnostics" -> e.diagnostics,
        "fingerprints" -> e.fingerprints.map(_.toMap),
        "job" -> e.job.toMap,
        "metadata" -> e.metadata
      )
    case e: CodeScanEvent =>
      Map(
        "eventType" -> e.eventType,
        "timestamp" -> e.timestamp,
        "status" -> e.status,
        "phase" -> e.phase,
        "mode" -> e.mode,
        "refused" -> e.refused,
        "scanner" -> e.scanner,
        "files" -> e.files,
        "counts" -> e.counts,
        "findings" -> e.findings.map(_.toMap),
        "findingsOmitted" -> e.findingsOmitted,
        "errors" -> e.errors.map(_.toMap),
        "durationMs" -> e.durationMs,
        "contract" -> e.contract,
        "metadata" -> e.metadata,
        "runId" -> e.runId,
        "job" -> e.job.map(_.toMap)
      )
    case e: DryRunSummaryEvent =>
      Map(
        "eventType" -> e.eventType,
        "timestamp" -> e.timestamp,
        "statusCounts" -> e.statusCounts,
        "mergeStatus" -> e.mergeStatus,
        "mergedContractYaml" -> e.mergedContractYaml,
        "mergedContractDigest" -> e.mergedContractYaml.map(sha256Hex),
        "mergeConflicts" -> e.mergeConflicts,
        "mergeNotes" -> e.mergeNotes,
        "selfCheckCounts" -> e.selfCheckCounts,
        "job" -> e.job.toMap,
        "metadata" -> e.metadata
      )
  }

  /** Recursively renders any value `fields` above can produce — `Map`/`List`/
    * `Option`/`String`/`Number`/`Boolean`/`null`, and the `java.util.Map`/
    * `java.util.List` SnakeYAML leaves below the first level of
    * `Contract.extensions` — the value shapes `Violation.toMap` and a
    * contract's extensions ever carry.
    */
  def anyToJson(obj: Any): String = render(obj, sortKeys = false, scrub = false)

  /** `obj` rendered; with `sortKeys`, every object's keys sorted, so equal content renders to equal text regardless of
    * how a `Map` happened to be built (what `eventId` hashes); with `scrub`, every string as published. */
  private def render(obj: Any, sortKeys: Boolean, scrub: Boolean): String = obj match {
    case m: Map[_, _] => renderObject(m.toList, sortKeys, scrub)
    // a contract's extensions hold SnakeYAML's own collections below their first level (a YAML mapping
    // under `description:` is a java.util.Map), so they render as JSON too, not as their toString
    case m: java.util.Map[_, _] => renderObject(m.asScala.toList, sortKeys, scrub)
    case it: Iterable[_] => renderArray(it, sortKeys, scrub)
    case it: java.lang.Iterable[_] => renderArray(it.asScala, sortKeys, scrub)
    case Some(v) => render(v, sortKeys, scrub)
    case None => "null"
    case s: String => quote(published(s, scrub))
    // JSON has no NaN or Infinity: a non-finite double is null, as JsonText writes it
    case d: java.lang.Double if d.isNaN || d.isInfinite => "null"
    case f: java.lang.Float if f.isNaN || f.isInfinite => "null"
    case n: Number => n.toString
    case b: Boolean => b.toString
    case null => "null"
    case other => quote(published(other.toString, scrub))
  }

  private def published(s: String, scrub: Boolean): String = if (scrub) com.invaract.contract.Locations.scrub(s) else s

  private def renderObject(entries: List[(Any, Any)], sortKeys: Boolean, scrub: Boolean): String = {
    val keyed = entries.map { case (k, v) => published(k.toString, scrub) -> v }
    val ordered = if (sortKeys) keyed.sortBy(_._1) else keyed
    "{" + ordered.map { case (k, v) => s""""${escape(k)}": ${render(v, sortKeys, scrub)}""" }.mkString(", ") + "}"
  }

  private def renderArray(items: Iterable[_], sortKeys: Boolean, scrub: Boolean): String =
    "[" + items.map(render(_, sortKeys, scrub)).mkString(", ") + "]"

  // JsonText's escaping: every control character, not only \n, \r and \t, so a job's text (a column name, a message)
  // never makes an event that is not JSON. Text with none of them renders exactly as before, so eventIds are unchanged.
  private def quote(s: String): String = JsonText.quote(s)

  private def escape(s: String): String = { val q = JsonText.quote(s); q.substring(1, q.length - 1) }
}
