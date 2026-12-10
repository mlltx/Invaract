// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.fingerprint.{LiteralPolicy, Severity, TransformationFingerprinter}
import com.invaract.ir._
import com.invaract.verification.notification.{ContractValidationEvent, NotificationJson}
import org.scalatest.funsuite.AnyFunSuite

/** `dev/fingerprint-diff`: two runs' published events in, a change report out (docs/FINGERPRINT_CHANGE_REPORTS.md). */
class FingerprintDiffCommandSpec extends AnyFunSuite {

  private val q = "s3://lake/orders"
  private def job(rate: String) = Write(DatasetRef("s3://lake/gold/daily"), Project(Read(DatasetRef(q)), List(
    NamedExpr("id", ColumnReference(ColumnRef("id", Some(q)))),
    NamedExpr("revenue", Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some(q))), Literal(BigDecimal(rate), "decimal")))))))

  private def event(rate: String, contract: String = "orders_daily@1.0.0", manifest: Boolean = true): String =
    NotificationJson.toJson(ContractValidationEvent(contract, "PASSED", Nil, 1L, Map.empty, None,
      Some(TransformationFingerprinter.fingerprint(job(rate), None, Some(Set("evalMode=LEGACY")), if (manifest) Some(LiteralPolicy.Numeric) else None))))

  private def files(entries: (String, String)*): String => Either[String, String] = {
    val m = entries.toMap
    p => m.get(p).toRight(s"cannot read $p")
  }

  test("two event files: the report of the last fingerprinted event in each") {
    val before = Seq(event("0.8", "other@1"), event("0.9")).mkString("\n")
    val after = Seq(event("0.95"), """{"eventType":"WRITE"}""").mkString("\n")
    val (text, status) = FingerprintDiffCommand.run(List("--title", "orders_daily", "before.jsonl", "after.jsonl"), files("before.jsonl" -> before, "after.jsonl" -> after))
    assert(status == 0)
    assert(text.startsWith("orders_daily: CHANGED - 1 column\n"))
    assert(text.contains("orders.amount * 0.9\n        -> orders.amount * 0.95"))
  }

  test("--select: the last event containing the text") {
    val before = Seq(event("0.9"), event("0.7", "other@1")).mkString("\n")
    val after = Seq(event("0.9"), event("0.5", "other@1")).mkString("\n")
    val (same, _) = FingerprintDiffCommand.run(List("--select", "orders_daily", "b", "a"), files("b" -> before, "a" -> after))
    assert(same.startsWith("orders_daily: UNCHANGED"), "the title is the selection")
    val (other, _) = FingerprintDiffCommand.run(List("--select", "other@1", "b", "a"), files("b" -> before, "a" -> after))
    assert(other.contains("orders.amount * 0.7"))
  }

  test("the title: --title, else the AFTER run's contract id, else --select's text, else 'the job'") {
    val fp = NotificationJson.anyToJson(TransformationFingerprinter.fingerprint(job("0.9"), None, None, None).toMap)
    val read = files("b" -> event("0.9", "orders_daily@1.0.0"), "a" -> event("0.9", "orders_daily@2.0.0"), "v" -> event("0.9", "plain"),
      "e" -> event("0.9", ""), "fp" -> fp)
    assert(FingerprintDiffCommand.run(List("b", "a"), read)._1.startsWith("orders_daily: UNCHANGED"))
    assert(FingerprintDiffCommand.run(List("--title", "nightly", "b", "a"), read)._1.startsWith("nightly: UNCHANGED"))
    assert(FingerprintDiffCommand.run(List("a", "v"), read)._1.startsWith("plain: "), "a contract without a version is its own id")
    assert(FingerprintDiffCommand.run(List("a", "e"), read)._1.startsWith("the job: "), "an empty contract names nothing")
    assert(FingerprintDiffCommand.run(List("b", "fp"), read)._1.startsWith("the job: "), "a bare fingerprint names no contract")
    assert(FingerprintDiffCommand.run(List("--select", "0", "b", "fp"), read)._1.startsWith("0: "))
    assert(FingerprintDiffCommand.runIn(event("0.9", "x@1"), Some("nothing-matches")).isLeft)
    assert(FingerprintDiffCommand.runIn(event("0.9", "x@1"), None).map(_.contract) == Right(Some("x")))
  }

  test("--select matches an event's own fields, never what its fingerprint's manifest mentions") {
    // "amount" is a column the manifest names; no field of the event holds it
    val read = files("b" -> event("0.9"), "a" -> event("0.95"))
    val (text, status) = FingerprintDiffCommand.run(List("--select", "amount", "b", "a"), read)
    assert(status == 2 && text == "BEFORE: no event containing 'amount' carries a fingerprint (is computeFingerprint or fingerprintManifest on?)", text)
    assert(FingerprintDiffCommand.run(List("--select", "orders_daily@1", "b", "a"), read)._1.startsWith("orders_daily: CHANGED"))
  }

  test("a file is lines of events only when every line is one; a map is a fingerprint only with both its version and overall") {
    assert(FingerprintDiffCommand.runIn(Seq(event("0.9"), "and then some text").mkString("\n"), None).isLeft, "not a file of events")
    assert(FingerprintDiffCommand.runIn("""{"overall": {"value": "x"}}""", None) ==
      Left("no event carries a fingerprint (is computeFingerprint or fingerprintManifest on?)"))
    assert(FingerprintDiffCommand.runIn("""{"version": 6}""", None) ==
      Left("no event carries a fingerprint (is computeFingerprint or fingerprintManifest on?)"))
  }

  test("events are read last first, and the first that matches is the run: earlier lines need not even be events") {
    val after = Seq("{not json at all", """{"eventType": "WRITE", "fingerprints": "nonsense"}""", event("0.95")).mkString("\n")
    assert(FingerprintDiffCommand.runIn(after, None).map(_.fingerprint.outputs.keySet) == Right(Set("id", "revenue")))
  }

  test("one event, or a fingerprint on its own, is read too") {
    val fp = TransformationFingerprinter.fingerprint(job("0.9"), None, None, Some(LiteralPolicy.Numeric))
    val (text, status) = FingerprintDiffCommand.run(List("b", "a"), files("b" -> event("0.9"), "a" -> NotificationJson.anyToJson(fp.toMap)))
    assert(status == 0 && text.contains("CHANGED"), text)
    assert(text.contains("configuration"), "only one side reports configuration")
  }

  test("--fail-on: status 1 at that kind of change or a more serious one, 0 below it") {
    val read = files("b" -> event("0.9"), "a" -> event("0.95"), "same" -> event("0.9"))
    assert(FingerprintDiffCommand.run(List("--fail-on", "value", "b", "a"), read)._2 == 1)
    assert(FingerprintDiffCommand.run(List("--fail-on", "any", "b", "a"), read)._2 == 1)
    assert(FingerprintDiffCommand.run(List("--fail-on", "any", "b", "same"), read)._2 == 0)
    assert(FingerprintDiffCommand.run(List("b", "a"), read)._2 == 0, "no --fail-on: a report, never a failure")
    FingerprintDiffCommand.FailOn.values.foreach(level => assert(level.rank < Severity.Unchanged.rank))
  }

  test("--json: the report as data") {
    val (text, _) = FingerprintDiffCommand.run(List("--json", "b", "a"), files("b" -> event("0.9"), "a" -> event("0.95")))
    assert(text.startsWith("{") && text.contains("\"severity\": \"column values changed\""), text)
  }

  test("what cannot be read: status 2 and why") {
    val (missing, s1) = FingerprintDiffCommand.run(List("b", "nope"), files("b" -> event("0.9")))
    assert(s1 == 2 && missing.contains("cannot read nope"))
    val (none, s2) = FingerprintDiffCommand.run(List("b", "a"), files("b" -> event("0.9"), "a" -> """{"eventType":"WRITE"}"""))
    assert(s2 == 2 && none.startsWith("AFTER: no event carries a fingerprint"))
    val (selected, _) = FingerprintDiffCommand.run(List("--select", "zzz", "b", "a"), files("b" -> event("0.9"), "a" -> event("0.9")))
    assert(selected.startsWith("BEFORE: no event containing 'zzz' carries a fingerprint"))
    val (broken, s3) = FingerprintDiffCommand.run(List("b", "a"), files("b" -> event("0.9"), "a" -> """{"fingerprints": {"version": 6}}"""))
    assert(s3 == 2 && broken.contains("AFTER: the fingerprint has no overall"), broken)
  }

  test("arguments: options anywhere, two files, nothing unknown") {
    assert(FingerprintDiffCommand.parse(List("a", "--json", "b")).map(_.json) == Right(true))
    assert(FingerprintDiffCommand.parse(List("a")).left.exists(_.contains("got 1")))
    assert(FingerprintDiffCommand.parse(List("a", "b", "c")).left.exists(_.contains("got 3")))
    assert(FingerprintDiffCommand.parse(List("--frobnicate", "a", "b")).left.exists(_.contains("unknown option --frobnicate")))
    assert(FingerprintDiffCommand.parse(List("--fail-on", "sometimes", "a", "b")).left.exists(_.contains("unknown level 'sometimes'")))
    assert(FingerprintDiffCommand.parse(List("--fail-on", "ROWS", "a", "b")).map(_.failOn) == Right(Some(Severity.RowsChanged)))
    assert(FingerprintDiffCommand.parse(List("a", "b")).map(_.title) == Right(None))
    val (usage, status) = FingerprintDiffCommand.run(List("a"), _ => Right(""))
    assert(status == 2 && usage.contains("usage: fingerprint-diff"))
  }

  test("an event without a manifest: which columns changed, and a note that says how to see where") {
    val (text, _) = FingerprintDiffCommand.run(List("b", "a"), files("b" -> event("0.9", manifest = false), "a" -> event("0.95", manifest = false)))
    assert(text.contains("Column revenue: its values are computed differently"))
    assert(text.contains("without a manifest (spark.invaract.fingerprintManifest)"))
  }
}
