// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import com.invaract.fingerprint.{LiteralPolicy, Severity, TransformationFingerprinter}
import com.invaract.ir._
import com.invaract.verification.FingerprintDiffCommand.{Arguments, Outcome}
import com.invaract.verification.notification.{ContractValidationEvent, NotificationJson}
import org.scalatest.funsuite.AnyFunSuite

/** `dev/fingerprint-diff`: two runs' published events in, a change report out (docs/FINGERPRINT_CHANGE_REPORTS.md). */
class FingerprintDiffCommandSpec extends AnyFunSuite {

  private val q = "s3://lake/orders"
  private def job(rate: String) = Write(DatasetRef("s3://lake/gold/daily"), Project(Read(DatasetRef(q)), List(
    NamedExpr("id", ColumnReference(ColumnRef("id", Some(q)))),
    NamedExpr("revenue", Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some(q))), Literal(BigDecimal(rate), "decimal")))))))

  private def event(rate: String, contract: String = "orders_daily@1.0.0", manifest: Boolean = true, at: Long = 1L): String =
    NotificationJson.toJson(ContractValidationEvent(contract, "PASSED", Nil, at, Map.empty, None,
      Some(TransformationFingerprinter.fingerprint(job(rate), None, Some(Set("evalMode=LEGACY")), if (manifest) Some(LiteralPolicy.Numeric) else None))))

  private def unfingerprinted(contract: String): String =
    NotificationJson.toJson(ContractValidationEvent(contract, "PASSED", Nil, 1L, Map.empty))

  private def files(entries: (String, String)*): String => Either[String, String] = {
    val m = entries.toMap
    p => m.get(p).toRight("there is no such file.")
  }

  private def run(args: String*)(read: String => Either[String, String]): Outcome = FingerprintDiffCommand.run(args.toList, read)

  test("two event files: the report of the last fingerprinted event in each") {
    val before = Seq(event("0.8", "other@1"), event("0.9")).mkString("\n")
    val after = Seq(event("0.95"), """{"eventType":"WRITE"}""").mkString("\n")
    val o = run("--title", "orders_daily", "before.jsonl", "after.jsonl")(files("before.jsonl" -> before, "after.jsonl" -> after))
    assert(o.status == 0 && o.err == "", o)
    assert(o.out.startsWith("orders_daily: CHANGED - 1 column\n"))
    assert(o.out.contains("orders.amount * 0.9\n        -> orders.amount * 0.95"))
  }

  test("--literals: the report shows no more values than the policy would, never more than the runs published") {
    val read = files("b" -> event("0.9"), "a" -> event("0.95"))
    val hidden = run("--literals", "hidden", "b", "a")(read)
    assert(hidden.status == 0 && hidden.out.startsWith("orders_daily: CHANGED - 1 column\n"), hidden)
    assert(!hidden.out.contains("0.9"), "no value at all")
    assert(hidden.out.contains("a value here changed; the manifest does not show it (literal policy: hidden)\n"))
    val json = run("--json", "--literals", "HIDDEN", "b", "a")(read)
    assert(json.status == 0 && !json.out.contains("0.9") && json.out.contains("\"orders.amount * <decimal>\""), json)
    val numeric = run("--literals", "numeric", "b", "a")(read)
    assert(numeric.out.contains("orders.amount * 0.9\n        -> orders.amount * 0.95"))
    assert(run("--literals", "all", "b", "a")(read).out == run("b", "a")(read).out, "the runs published numeric: all shows no more")
    assert(FingerprintDiffCommand.parse(List("--literals", "all", "a", "b")).map(_.literals) == Right(Some(LiteralPolicy.All)))
    assert(FingerprintDiffCommand.parse(List("a", "b")).map(_.literals) == Right(None))
  }

  test("runs hashed differently - one keyed, one not, or two keys - are not compared") {
    import com.invaract.fingerprint.FingerprintKey
    val (k1, k2) = (FingerprintKey("1" * 32).toOption.get, FingerprintKey("2" * 32).toOption.get)
    def keyed(rate: String, key: Option[FingerprintKey]) = NotificationJson.anyToJson(
      TransformationFingerprinter.fingerprint(job(rate), None, None, Some(LiteralPolicy.Numeric), com.invaract.fingerprint.SensitiveColumns.None, key).toMap)
    val read = files("plain" -> keyed("0.9", None), "one" -> keyed("0.95", Some(k1)), "one2" -> keyed("0.9", Some(k1)), "two" -> keyed("0.9", Some(k2)))
    val mixed = run("plain", "one")(read)
    assert(mixed == Outcome("", s"BEFORE's hashes are not keyed (SHA-256) and AFTER's are keyed with the key ${k1.id}, so every hash differs " +
      "whatever changed: nothing was compared.\n  Compare two runs fingerprinted the same way: both with the same key (the fingerprintKeyEnv " +
      "setting), or both without one.", 2))
    assert(run("one", "two")(read).err.startsWith(s"BEFORE's hashes are keyed with the key ${k1.id} and AFTER's are keyed with the key ${k2.id}"))
    val same = run("one2", "one")(read)
    assert(same.status == 0 && same.out.contains("orders.amount * 0.9\n        -> orders.amount * 0.95"), same)
  }

  test("--literals: a policy it doesn't know, or none, says which it knows") {
    assert(FingerprintDiffCommand.parse(List("--literals", "hiden", "a", "b")) ==
      Left("--literals doesn't know the policy 'hiden'. Did you mean hidden?\n  The policies: numeric, all, hidden."))
    assert(FingerprintDiffCommand.parse(List("--literals", "secret", "a", "b")) ==
      Left("--literals doesn't know the policy 'secret'.\n  The policies: numeric, all, hidden."))
    assert(FingerprintDiffCommand.parse(List("a", "b", "--literals")) ==
      Left("--literals needs a policy, as in: --literals hidden\n  The policies: numeric, all, hidden."))
    assert(FingerprintDiffCommand.parse(List("--literals", "--json", "a", "b")).left.exists(_.startsWith("--literals needs")))
    assert(FingerprintDiffCommand.parse(List("--literal", "hidden", "a", "b")) == Left("There is no option --literal. Did you mean --literals?"))
    assert(FingerprintDiffCommand.Usage.contains("--literals POLICY"))
  }

  test("--select: the last event containing the text") {
    val before = Seq(event("0.9"), event("0.7", "other@1")).mkString("\n")
    val after = Seq(event("0.9"), event("0.5", "other@1")).mkString("\n")
    assert(run("--select", "orders_daily", "b", "a")(files("b" -> before, "a" -> after)).out.startsWith("orders_daily: UNCHANGED"),
      "the title is the selection")
    assert(run("--select", "other@1", "b", "a")(files("b" -> before, "a" -> after)).out.contains("orders.amount * 0.7"))
  }

  test("the title: --title, else the AFTER run's contract id, else --select's text, else 'the job'") {
    val fp = NotificationJson.anyToJson(TransformationFingerprinter.fingerprint(job("0.9"), None, None, None).toMap)
    val read = files("b" -> event("0.9", "orders_daily@1.0.0"), "a" -> event("0.9", "orders_daily@2.0.0"), "v" -> event("0.9", "plain"),
      "e" -> event("0.9", ""), "fp" -> fp)
    assert(run("b", "a")(read).out.startsWith("orders_daily: UNCHANGED"))
    assert(run("--title", "nightly", "b", "a")(read).out.startsWith("nightly: UNCHANGED"))
    assert(run("a", "v")(read).out.startsWith("plain: "), "a contract without a version is its own id")
    assert(run("a", "e")(read).out.startsWith("the job: "), "an empty contract names nothing")
    assert(run("b", "fp")(read).out.startsWith("the job: "), "a bare fingerprint names no contract")
    assert(run("--select", "0", "b", "fp")(read).out.startsWith("0: "))
    assert(FingerprintDiffCommand.runIn(event("0.9", "x@1"), None).map(_.contract) == Right(Some("x")))
  }

  test("--select matches an event's own fields, never what its fingerprint's manifest mentions") {
    // "amount" is a column the manifest names; no field of the event holds it
    val read = files("b" -> event("0.9"), "a" -> event("0.95"))
    val o = run("--select", "amount", "b", "a")(read)
    assert(o.status == 2 && o.out == "")
    assert(o.err ==
      """BEFORE (b): none of its 1 event with a fingerprint contains 'amount'.
        |  Their contracts: orders_daily@1.0.0.
        |  --select looks for the text in an event's fields, such as its contract, its job or where it wrote.""".stripMargin, o.err)
    assert(run("--select", "orders_daily@1", "b", "a")(read).out.startsWith("orders_daily: CHANGED"))
  }

  test("a file of events with --select matching none: how many there are, and their contracts, five at most") {
    def holding(n: Int) = (1 to n).map(i => event("0.9", s"c$i@1")).mkString("\n")
    assert(FingerprintDiffCommand.runIn(holding(2), Some("zzz")) == Left(
      """none of its 2 events with a fingerprint contains 'zzz'.
        |  Their contracts: c1@1, c2@1.
        |  --select looks for the text in an event's fields, such as its contract, its job or where it wrote.""".stripMargin))
    assert(FingerprintDiffCommand.runIn(holding(5), Some("zzz")).left.exists(_.contains("Their contracts: c1@1, c2@1, c3@1, c4@1, c5@1.\n")))
    assert(FingerprintDiffCommand.runIn(holding(7), Some("zzz")).left.exists(_.contains("Their contracts: c1@1, c2@1, c3@1, c4@1, c5@1 and 2 more.\n")))
    val nameless = Seq(event("0.9", ""), event("0.9", "")).mkString("\n")
    assert(FingerprintDiffCommand.runIn(nameless, Some("zzz")) == Left(
      "none of its 2 events with a fingerprint contains 'zzz'.\n" +
        "  --select looks for the text in an event's fields, such as its contract, its job or where it wrote."), "no contract to list")
  }

  test("a file that holds no run says what it holds instead") {
    assert(FingerprintDiffCommand.runIn(" \n\n", None) == Left(
      "the file is empty.\n  Check that the run finished, and that its notification sink writes to this file (sink.property.path)."))
    assert(FingerprintDiffCommand.runIn("sink.enabled=true\nsink.class=x", None) == Left(
      "it holds no JSON event.\n  Give the file a notification sink writes (one JSON event a line), one event, or a fingerprint saved on its own."))
    assert(FingerprintDiffCommand.runIn(Seq(event("0.9"), "and then some text").mkString("\n"), None) == Left(
      "line 2 isn't a JSON event: and then some text\n" +
        "  In a file of events, every line must be one JSON event, as the file sink writes them."))
    assert(FingerprintDiffCommand.runIn(Seq("starts with text", "x" * 100, event("0.9")).mkString("\n"), None)
      .left.exists(_.startsWith("line 1 isn't a JSON event: starts with text\n")))
    assert(FingerprintDiffCommand.runIn("x:\n  {y: 1}", None).left.exists(_.startsWith("it holds 1 event, but none carries a fingerprint.")),
      "a file that reads as one document is that document, whatever its lines start with")
    assert(FingerprintDiffCommand.runIn(Seq("plain text", "more text").mkString("\n"), None).left.exists(_.startsWith("it holds no JSON event.")),
      "no line looks like an event: not a file of events at all")
    assert(FingerprintDiffCommand.runIn(Seq("x", "{" + "y" * 100).mkString("\n"), None) == Left(
      "line 1 isn't a JSON event: x\n  In a file of events, every line must be one JSON event, as the file sink writes them."))
    assert(FingerprintDiffCommand.runIn(Seq("{" + "y" * 100, "x").mkString("\n"), None)
      .left.exists(_.startsWith(s"line 2 isn't a JSON event: x\n")), "the first line that isn't one")
    assert(FingerprintDiffCommand.runIn(Seq("{a", "b" * 70).mkString("\n"), None)
      .left.exists(_.startsWith(s"line 2 isn't a JSON event: ${"b" * 60}\n")), "a long line is shortened")
  }

  test("events without a fingerprint: how many, and what to turn on") {
    val explanation = ", but none carries a fingerprint.\n" +
      "  Fingerprinting was off for the run: set spark.invaract.fingerprintManifest=true and compare runs made after that.\n" +
      "  (Beam pipelines and plain Python jobs publish no fingerprint.)"
    assert(FingerprintDiffCommand.runIn(unfingerprinted("x@1"), None) == Left("it holds 1 event" + explanation))
    assert(FingerprintDiffCommand.runIn(Seq(unfingerprinted("x@1"), unfingerprinted("y@1")).mkString("\n"), None) ==
      Left("it holds 2 events" + explanation))
    assert(FingerprintDiffCommand.runIn("""{"overall": {"value": "x"}}""", None) == Left("it holds 1 event" + explanation),
      "a map is a fingerprint only with both its version and overall")
    assert(FingerprintDiffCommand.runIn("""{"version": 6}""", None) == Left("it holds 1 event" + explanation))
  }

  test("events are read last first, and the first that matches is the run: earlier lines need not even be events") {
    val after = Seq("""{"eventType": "WRITE", "fingerprints": "nonsense"}""", """{"fingerprints": null}""", event("0.95")).mkString("\n")
    assert(FingerprintDiffCommand.runIn(after, None).map(_.fingerprint.outputs.keySet) == Right(Set("id", "revenue")))
    assert(FingerprintDiffCommand.runIn(Seq(event("0.9"), """{"fingerprints": null}""").mkString("\n"), None).isRight,
      "an event whose fingerprints are null is skipped")
  }

  test("a run's time comes from its event; a fingerprint on its own has none") {
    assert(FingerprintDiffCommand.runIn(event("0.9", at = 1796914508036L), None).map(_.timestamp) == Right(Some(1796914508036L)))
    val fp = NotificationJson.anyToJson(TransformationFingerprinter.fingerprint(job("0.9"), None, None, None).toMap)
    assert(FingerprintDiffCommand.runIn(fp, None).map(_.timestamp) == Right(None))
    val noTime = event("0.9").replace("\"timestamp\": 1,", "\"timestamp\": \"later\",")
    assert(noTime != event("0.9"), "the replacement applies")
    assert(FingerprintDiffCommand.runIn(noTime, None).map(_.timestamp) == Right(None), "a timestamp that is not a number")
  }

  test("one event, or a fingerprint on its own, is read too") {
    val fp = TransformationFingerprinter.fingerprint(job("0.9"), None, None, Some(LiteralPolicy.Numeric))
    val o = run("b", "a")(files("b" -> event("0.9"), "a" -> NotificationJson.anyToJson(fp.toMap)))
    assert(o.status == 0 && o.out.contains("CHANGED"), o)
    assert(o.out.contains("configuration"), "only one side reports configuration")
  }

  test("--fail-on: status 1 at that kind of change or a more serious one, 0 below it") {
    val read = files("b" -> event("0.9"), "a" -> event("0.95"), "same" -> event("0.9"))
    assert(run("--fail-on", "value", "b", "a")(read).status == 1, "the level itself")
    assert(run("--fail-on", "any", "b", "a")(read).status == 1)
    assert(run("--fail-on", "any", "b", "same")(read).status == 0)
    assert(run("b", "a")(read).status == 0, "no --fail-on: a report, never a failure")
    FingerprintDiffCommand.FailOn.values.foreach(level => assert(level.rank < Severity.Unchanged.rank))
  }

  test("--json: the report as data, on stdout only") {
    val o = run("--json", "b", "a")(files("b" -> event("0.9", "x@1"), "a" -> event("0.95", "y@1")))
    assert(o.out.startsWith("{") && o.out.contains("\"severity\": \"column values changed\""), o.out)
    assert(!o.out.contains("Note:") && o.err.startsWith("Note: BEFORE was checked against"), "notes go to stderr")
  }

  test("a side that cannot be read: status 2, which side, which file and why") {
    val missing = run("b", "nope")(files("b" -> event("0.9")))
    assert(missing == Outcome("", "AFTER (nope): there is no such file.", 2))
    val none = run("b", "a")(files("b" -> event("0.9"), "a" -> """{"eventType":"WRITE"}"""))
    assert(none.status == 2 && none.err.startsWith("AFTER (a): it holds 1 event, but none carries a fingerprint."))
    val first = run("b", "a")(files())
    assert(first.err == "BEFORE (b): there is no such file.", "BEFORE is read first")
    val broken = run("b", "a")(files("b" -> event("0.9"), "a" -> """{"fingerprints": {"version": 6}}"""))
    assert(broken == Outcome("", "AFTER (a): its fingerprint can't be read: the fingerprint has no overall.\n" +
      "  The file may have been cut short or edited; compare a file as the run wrote it.", 2))
  }

  test("reading a file: its text, or what is wrong and where it was looked for") {
    val dir = Files.createTempDirectory("fingerprint-diff")
    val file = dir.resolve("events.jsonl")
    Files.write(file, "{\"a\": \"é\"}".getBytes(UTF_8))
    assert(FingerprintDiffCommand.readFile(file.toString) == Right("{\"a\": \"é\"}"))
    val absent = dir.resolve("sub/../missing.jsonl")
    assert(FingerprintDiffCommand.readFile(absent.toString) == Left(
      s"there is no such file.\n  Looked for ${dir.resolve("missing.jsonl")}; a relative path starts from the directory you run the command in."))
    assert(FingerprintDiffCommand.readFile(dir.toString) == Left(
      "it is a directory.\n  Give the events file in it: the file your notification sink's sink.property.path names."))
    val real = run(file.toString, file.toString)(FingerprintDiffCommand.readFile)
    assert(real.status == 2 && real.err.startsWith(s"BEFORE ($file): it holds 1 event"), "run reads files with readFile by default")
  }

  test("notes: a comparison that ran but may not be the one meant") {
    def r(contract: Option[String], at: Option[Long]) =
      FingerprintDiffCommand.Run(TransformationFingerprinter.fingerprint(job("0.9"), None, None, None),
        Some(contract.map("contract" -> _).toMap ++ at.map("timestamp" -> _)))
    val args = Arguments("b", "a", None, json = false, None, None)
    assert(FingerprintDiffCommand.notes(args, r(Some("x"), Some(1L)), r(Some("x"), Some(2L))) == Nil, "nothing to note")
    assert(FingerprintDiffCommand.notes(args.copy(after = "b"), r(None, None), r(None, None)) ==
      List("Note: BEFORE and AFTER are the same file, so this compares a run with itself."))
    assert(FingerprintDiffCommand.notes(args, r(Some("orders"), None), r(Some("customers"), None)) == List(
      "Note: BEFORE was checked against the contract 'orders' and AFTER against 'customers'. Are these runs of the same job?\n" +
        "  If a file holds several jobs' events, --select picks one job's."))
    assert(FingerprintDiffCommand.notes(args, r(Some("orders"), None), r(None, None)) == Nil, "only one side names a contract")
    assert(FingerprintDiffCommand.notes(args, r(None, None), r(Some("orders"), None)) == Nil)
    assert(FingerprintDiffCommand.notes(args, r(None, Some(1796914508036L)), r(None, Some(1796910908036L))) == List(
      "Note: the AFTER run (2026-12-10 13:55:08 UTC) is older than the BEFORE run (2026-12-10 14:55:08 UTC).\n" +
        "  The report reads BEFORE -> AFTER; if you meant the other order, swap the two files."))
    assert(FingerprintDiffCommand.notes(args, r(None, Some(5L)), r(None, Some(4L))).size == 1, "a millisecond earlier")
    assert(FingerprintDiffCommand.notes(args, r(None, Some(5L)), r(None, Some(5L))) == Nil, "at the same time")
    assert(FingerprintDiffCommand.notes(args, r(None, Some(5L)), r(None, None)) == Nil, "only one side says when")
    assert(FingerprintDiffCommand.notes(args, r(None, None), r(None, Some(5L))) == Nil)
    val all = FingerprintDiffCommand.notes(args.copy(after = "b"), r(Some("x"), Some(2L)), r(Some("y"), Some(1L)))
    assert(all.map(_.take(14)) == List("Note: BEFORE a", "Note: BEFORE w", "Note: the AFTE"), "every note, in order")
  }

  test("a run prints its notes on stderr, the report on stdout") {
    val o = run("b", "a")(files("b" -> event("0.9", at = 9L), "a" -> event("0.95", at = 3L)))
    assert(o.status == 0 && o.out.startsWith("orders_daily: CHANGED"))
    assert(o.err.startsWith("Note: the AFTER run (1970-01-01 00:00:00 UTC) is older"), o.err)
    assert(run("b", "b")(files("b" -> event("0.9"))).err == "Note: BEFORE and AFTER are the same file, so this compares a run with itself.")
  }

  test("arguments: options anywhere, two files, nothing unknown") {
    assert(FingerprintDiffCommand.parse(List("a", "--json", "b")).map(_.json) == Right(true))
    assert(FingerprintDiffCommand.parse(List("a", "b")).map(_.json) == Right(false))
    assert(FingerprintDiffCommand.parse(List("--fail-on", "ROWS", "a", "b")).map(_.failOn) == Right(Some(Severity.RowsChanged)))
    assert(FingerprintDiffCommand.parse(List("a", "b")) == Right(Arguments("a", "b", None, json = false, None, None)))
    assert(FingerprintDiffCommand.parse(List("--select", "x", "--title", "t", "a", "b")) ==
      Right(Arguments("a", "b", Some("x"), json = false, None, Some("t"))))
    assert(FingerprintDiffCommand.parse(List("-", "b")).map(_.before) == Right("-"), "a lone dash is a file's name")
    assert(FingerprintDiffCommand.parse(List("a")) == Left("Give two files to compare, BEFORE and AFTER; only one was given: a"))
    assert(FingerprintDiffCommand.parse(List("a", "b", "c")) == Left(
      "Give two files to compare, BEFORE and AFTER; 3 were given: a, b, c\n  A value with spaces, such as a --title, needs quotes."))
    assert(FingerprintDiffCommand.parse(Nil) == Left(""), "no arguments: the usage")
  }

  test("arguments: a mistake says what is wrong, and suggests what was probably meant") {
    assert(FingerprintDiffCommand.parse(List("--jsno", "a", "b")) == Left("There is no option --jsno. Did you mean --json?"))
    assert(FingerprintDiffCommand.parse(List("--frobnicate", "a", "b")) == Left("There is no option --frobnicate."))
    assert(FingerprintDiffCommand.parse(List("-x", "a", "b")) == Left("There is no option -x."))
    assert(FingerprintDiffCommand.parse(List("--fail-on", "valeu", "a", "b")) == Left(
      "--fail-on doesn't know the level 'valeu'. Did you mean value?\n" +
        "  The levels, least serious first: any, datasets, configuration, dependencies, function, rows, value."))
    assert(FingerprintDiffCommand.parse(List("--fail-on", "big", "a", "b")).left.exists(_.startsWith("--fail-on doesn't know the level 'big'.\n")))
    assert(FingerprintDiffCommand.parse(List("a", "b", "--select")) == Left("--select needs the text to look for, as in: --select orders_daily"))
    assert(FingerprintDiffCommand.parse(List("--select", "--json", "a", "b")).left.exists(_.startsWith("--select needs")),
      "an option is not the text")
    assert(FingerprintDiffCommand.parse(List("a", "b", "--title")) == Left("--title needs the report's name, as in: --title nightly"))
    assert(FingerprintDiffCommand.parse(List("--title", "--json", "a", "b")).left.exists(_.startsWith("--title needs")))
    assert(FingerprintDiffCommand.parse(List("a", "b", "--fail-on")) == Left(
      "--fail-on needs a level, as in: --fail-on rows\n" +
        "  The levels, least serious first: any, datasets, configuration, dependencies, function, rows, value."))
    assert(FingerprintDiffCommand.parse(List("--fail-on", "--json", "a", "b")).left.exists(_.startsWith("--fail-on needs")))
  }

  test("the usage: --help prints it on stdout with status 0; no arguments, on stderr with 2; a mistake points to it") {
    val help = run("--help")(files())
    assert(help.status == 0 && help.out == FingerprintDiffCommand.Usage && help.err == "")
    assert(run("a", "-h")(files()) == help)
    assert(FingerprintDiffCommand.Usage.contains("usage: fingerprint-diff [options] BEFORE AFTER"))
    assert(run()(files()) == Outcome("", FingerprintDiffCommand.Usage, 2))
    assert(run("--json")(files()) == Outcome("", FingerprintDiffCommand.Usage, 2), "options, but no files: the usage, as a mistake")
    assert(run("a")(files()) == Outcome("", "Give two files to compare, BEFORE and AFTER; only one was given: a\n" +
      "Run fingerprint-diff --help to see the options.", 2))
  }

  test("suggestions: the closest candidate, one edit from a short word and two from a longer one") {
    assert(FingerprintDiffCommand.distance("kitten", "sitting") == 3)
    assert(FingerprintDiffCommand.distance("", "abc") == 3)
    assert(FingerprintDiffCommand.distance("abc", "") == 3)
    assert(FingerprintDiffCommand.distance("rows", "rows") == 0)
    assert(FingerprintDiffCommand.distance("rows", "rowz") == 1)
    assert(FingerprintDiffCommand.distance("rows", "rowss") == 1)
    assert(FingerprintDiffCommand.distance("rows", "ros") == 1)
    assert(FingerprintDiffCommand.distance("rows", "orws") == 2)
    assert(FingerprintDiffCommand.distance("ab", "ba") == 2)
    val levels = List("any", "rows", "value")
    assert(FingerprintDiffCommand.closest("anx", levels) == Some("any"), "one edit from a three-letter word")
    assert(FingerprintDiffCommand.closest("axx", levels) == None, "two edits from a three-letter word are another word")
    assert(FingerprintDiffCommand.closest("rxxs", levels) == Some("rows"), "two edits from a four-letter word")
    assert(FingerprintDiffCommand.closest("rxxx", levels) == None)
    assert(FingerprintDiffCommand.closest("VALUE", levels) == Some("value"), "case doesn't count")
    assert(FingerprintDiffCommand.closest("ay", List("ab")) == Some("ab"), "one edit from a two-letter word")
    assert(FingerprintDiffCommand.closest("xy", List("ab")) == None, "two edits from a two-letter word are another word")
    assert(FingerprintDiffCommand.closest("abcd", List("abcx", "abcy", "abxx")) == Some("abcx"), "the first of the closest")
    assert(FingerprintDiffCommand.closest("abxx", List("abyy", "abxy")) == Some("abxy"), "the closest, not the first")
  }

  test("an event without a manifest: which columns changed, and a note that says how to see where") {
    val o = run("b", "a")(files("b" -> event("0.9", manifest = false), "a" -> event("0.95", manifest = false)))
    assert(o.out.contains("Column revenue: its values are computed differently"))
    assert(o.out.contains("without a manifest (spark.invaract.fingerprintManifest)"))
  }

  test("a comparison that fails is status 2 with what went wrong, never 1: a CI step must not read a crash as a change") {
    val before = FingerprintDiffCommand.runIn(event("0.9"), None).toOption.get
    val args = Arguments("b", "a", None, json = false, Some(Severity.Rewritten), None)
    val crash = FingerprintDiffCommand.compare(args, before, before, (_, _) => throw new IllegalStateException("walked off the end"))
    assert(crash == Outcome("", "The comparison failed: java.lang.IllegalStateException: walked off the end\n" +
      "  Nothing was compared. This is a bug in Invaract: please report it, with the two files if you can share them.", 2))
    val overflow = FingerprintDiffCommand.compare(args, before, before, (_, _) => throw new StackOverflowError())
    assert(overflow == Outcome("", "The comparison failed: java.lang.StackOverflowError\n" +
      "  Nothing was compared. This is a bug in Invaract: please report it, with the two files if you can share them.", 2))
    assert(FingerprintDiffCommand.compare(args, before, before).status == 0, "and the real comparison by default")
  }

  test("a manifest that is structurally broken, or not its fingerprint's, is refused when read: status 2, saying why") {
    val good = event("0.9")
    val fp = TransformationFingerprinter.fingerprint(job("0.9"), None, None, Some(LiteralPolicy.Numeric))
    val m = fp.manifest.get
    val (someId, someNode) = m.nodes.find(_._2.children.nonEmpty).get
    def withNodes(nodes: Map[String, com.invaract.fingerprint.ManifestNode]) =
      NotificationJson.anyToJson(fp.copy(manifest = Some(m.copy(nodes = nodes))).toMap)
    val selfLoop = withNodes(m.nodes + (someId -> someNode.copy(children = List(someId))))
    val hint = ".\n  The file may have been cut short or edited; compare a file as the run wrote it."
    assert(FingerprintDiffCommand.runIn(selfLoop, None) == Left(s"its fingerprint can't be read: node $someId is its own descendant: the manifest has a cycle$hint"))
    val dangling = withNodes(m.nodes + (someId -> someNode.copy(children = List("0123456789abcdef"))))
    assert(FingerprintDiffCommand.runIn(dangling, None) == Left(s"its fingerprint can't be read: node $someId names a child that is no node (0123456789abcdef)$hint"))
    val other = TransformationFingerprinter.fingerprint(job("0.95"), None, None, Some(LiteralPolicy.Numeric))
    val swapped = NotificationJson.anyToJson(fp.copy(manifest = other.manifest).toMap)
    val o = run("b", "a")(files("b" -> good, "a" -> swapped))
    assert(o.status == 2 && o.err.startsWith("AFTER (a): its fingerprint can't be read: the manifest's root "), o.err)
  }

  test("fuzzed files: cut short anywhere, or with any byte changed, a file is compared or refused, never a crash") {
    val good = Seq(event("0.9"), event("0.95", "other@1")).mkString("\n")
    val random = new scala.util.Random(20261211L)
    val cuts = Seq.fill(150)(random.nextInt(good.length)).map(good.take)
    val flips = Seq.fill(150) {
      val chars = good.toCharArray
      val alphabet = "{}[]\":,0aZ\n \\"
      (1 to 1 + random.nextInt(4)).foreach(_ => chars(random.nextInt(chars.length)) = alphabet.charAt(random.nextInt(alphabet.length)))
      new String(chars)
    }
    (cuts ++ flips).zipWithIndex.foreach { case (text, i) =>
      val o = run("b", "a")(files("b" -> text, "a" -> event("0.9")))
      assert(Set(0, 1, 2)(o.status), i)
      if (o.status == 2) assert(o.err.startsWith("BEFORE (b): ") && o.out.isEmpty, o.err)
    }
  }

  test("a YAML bomb (an alias expanded a billion times) is refused at once, not expanded") {
    val bomb = (1 to 9).foldLeft("a: &a0 [x, x, x, x, x, x, x, x, x, x]\n") { (doc, i) =>
      doc + s"a$i: &a$i [" + Seq.fill(10)(s"*a${i - 1}").mkString(", ") + "]\n"
    }
    val started = System.nanoTime()
    val o = run("b", "a")(files("b" -> bomb, "a" -> event("0.9")))
    assert((System.nanoTime() - started) / 1e9 < 5)
    assert(o.status == 2 && o.err.startsWith("BEFORE (b): it holds no JSON event."), o.err)
  }

  test("runMain: the report on stdout, everything else on stderr, in UTF-8; any throwable but running out of memory is 2") {
    def main(args: List[String], read: String => Either[String, String]): (Int, String, String) = {
      val (out, err) = (new java.io.ByteArrayOutputStream, new java.io.ByteArrayOutputStream)
      val status = FingerprintDiffCommand.runMain(args, read, out, err)
      (status, out.toString("UTF-8"), err.toString("UTF-8"))
    }
    val read = files("b" -> event("0.9"), "a" -> event("0.95"))
    val (changed, report, quiet) = main(List("--fail-on", "value", "b", "a"), read)
    assert(changed == 1 && report.startsWith("orders_daily: CHANGED") && report.endsWith("\n") && quiet == "")
    assert(!report.contains("\r"), "the same line ends on every platform")
    assert(report.contains("\u2026") || report.contains("->"), "UTF-8 text, written as such")
    val (missing, nothing, why) = main(List("b", "gone"), read)
    assert(missing == 2 && nothing == "" && why == "AFTER (gone): there is no such file.\n")
    val (broken, _, crash) = main(List("b", "a"), _ => throw new NoClassDefFoundError("org/yaml/snakeyaml/Yaml"))
    assert(broken == 2 && crash == "fingerprint-diff failed: java.lang.NoClassDefFoundError: org/yaml/snakeyaml/Yaml\n" +
      "  Nothing was compared. This is a bug in Invaract: please report it.\n")
    val (silent, _, bare) = main(List("b", "a"), _ => throw new IllegalStateException())
    assert(silent == 2 && bare.startsWith("fingerprint-diff failed: java.lang.IllegalStateException\n"))
    intercept[OutOfMemoryError](main(List("b", "a"), _ => throw new OutOfMemoryError("test")))
  }
}
