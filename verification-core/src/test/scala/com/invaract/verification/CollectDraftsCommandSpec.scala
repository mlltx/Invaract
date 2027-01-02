// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.JavaConverters._
import java.nio.file.{Files, Path}

import com.invaract.contract.{Contract, ContractParser, ContractVersion, Dataset, Field, Schema}
import com.invaract.verification.notification.{ContractInferenceEvent, DryRunSummaryEvent, JobInfo, JobSummaryEvent, NotificationEvent, NotificationJson}
import org.scalatest.funsuite.AnyFunSuite

/** What `dev/collect-drafts` makes of the events dry runs publish: every event here is one the product's own code renders. */
class CollectDraftsCommandSpec extends AnyFunSuite {
  import CollectDraftsCommand.{run => collect, _}

  private val root = Files.createTempDirectory("collect")
  private def folder(): Path = Files.createTempDirectory(root, "case")

  private def draft(out: String, mode: String = "overwrite", in: String = "/in", columns: List[String] = List("id"), columnType: String = "long") = {
    val schema = Schema(columns.map(Field(_, columnType, required = true, nullable = true)))
    Contract("inferred_contract", ContractVersion(0, 1, 0), "draft", List(Dataset("input", in, Some("csv"), schema)),
      List(Dataset("output", out, Some("parquet"), schema, saveMode = Some(mode), derivedFrom = Some(List("input")))), Nil, Map.empty)
  }

  private def job(name: String, runId: String = "r1", jobId: Option[String] = None, engine: String = "spark") =
    JobInfo(runId = Some(runId), name = Some(name), jobId = jobId, engine = Some(engine))

  private def write(job: JobInfo, draft: Option[Contract], status: String = "INFERRED", selfCheck: Option[String] = Some("PASSED"), reason: Option[String] = None,
                    violations: List[Violation] = Nil, diagnostics: List[String] = Nil, at: Long = 1L) =
    ContractInferenceEvent(status, reason, draft.map(_.outputs.head.location), draft.map(ContractParser.write), selfCheck.filter(_ => draft.isDefined), violations, diagnostics,
      None, job, at, Map.empty)

  /** A whole run's events, its summary the one a dry run publishes. */
  private def whole(job: JobInfo, drafts: Contract*): List[NotificationEvent] = {
    val n = drafts.size.toLong
    drafts.toList.map(d => write(job, Some(d))) :+
      DryRunSummary.event(if (n == 0) Map.empty else Map("INFERRED" -> n), drafts.toList, job, 9L, Map.empty, if (n == 0) Map.empty else Map("PASSED" -> n))
  }

  private def lines(events: Seq[NotificationEvent]) = events.map(NotificationJson.toJson).mkString("", "\n", "\n")
  private def file(dir: Path, name: String, text: String): Path = { Files.createDirectories(dir); Files.write(dir.resolve(name), text.getBytes(UTF_8)) }
  private def collected(events: NotificationEvent*): Outcome = collect(List(file(folder(), "events.jsonl", lines(events)).toString))
  private def read(file: Path) = new String(Files.readAllBytes(file), UTF_8)

  test("the arguments: what is missing or not an option is said, and help is not an error") {
    assert(parse(List("a", "--json", "--out", "d", "--overwrite", "b")) == Right(Arguments(List("a", "b"), Some("d"), overwrite = true, json = true)))
    assert(parse(List("--help")) == Left("") && parse(List("a", "-h")) == Left("") && parse(Nil) == Left(""))
    assert(parse(List("--json")).left.get.startsWith("Give the events") && parse(List("a", "--out")).left.get.startsWith("--out needs") && parse(List("a", "--out", "--json")).left.get.startsWith("--out needs"))
    assert(parse(List("a", "--nope")) == Left("There is no option --nope.") && parse(List("a", "--overwrite")).left.get.startsWith("--overwrite says"))
    assert(collect(List("--help")) == Outcome(Usage + "\n", "", 0) && collect(Nil) == Outcome(Usage + "\n", "", 2))
    val wrong = collect(List("--nope", "x"))
    assert(wrong.status == 2 && wrong.out.isEmpty && wrong.err.startsWith("collect-drafts: There is no option --nope."))
    val missing = collect(List("/no/such", root.toString))
    assert(missing.status == 2 && missing.err.contains("no such file or folder: /no/such\n"))
  }

  test("a job whose runs all passed is READY: one contract for all of them, that parses") {
    val dir = folder()
    val out = dir.resolve("contracts")
    file(dir.resolve("in/a"), "1.jsonl", lines(whole(job("orders-2026-12-30"), draft("/out/orders"))))
    file(dir.resolve("in/b"), "2.jsonl", lines(whole(job("orders-2026-12-31", "r2"), draft("/out/orders"), draft("/out/log", "append"))))
    val done = collect(List("--out", out.toString, dir.resolve("in").toString))
    assert((done.status, done.err) == ((0, "")))
    assert(done.out == s"READY     orders-{yyyy-MM-dd}  (2 runs)  $out/orders.yaml\n" +
      "    notes:\n    - output '/out/log' is not required: 1 of 2 runs wrote it\n1 job: 1 READY\n")
    val contract = ContractParser.parseFile(out.resolve("orders.yaml").toString)
    assert(contract.id == "orders" && contract.outputs.map(o => o.location -> o.required) == List("/out/orders" -> true, "/out/log" -> false))
    // again: nothing has changed, so nothing is kept back
    assert(collect(List("--out", out.toString, dir.resolve("in").toString)).status == 0)
    Files.write(out.resolve("orders.yaml"), "mine".getBytes(UTF_8))
    val kept = collect(List("--out", out.toString, dir.resolve("in").toString))
    assert(kept.status == 1 && kept.out.contains(s"kept $out/orders.yaml, which says something else (--overwrite replaces it)") && read(out.resolve("orders.yaml")) == "mine")
    assert(collect(List("--overwrite", "--out", out.toString, dir.resolve("in").toString)).status == 0 && read(out.resolve("orders.yaml")).startsWith("id: orders"))
  }

  test("one job that is not ready is enough for status 1, and one run that is not for a job") {
    val good = whole(job("good"), draft("/good"))
    val skips = job("bad", "r2")
    val bad = List(write(skips, Some(draft("/o"))), write(skips, None, "SKIPPED_UNRECOGNIZED", reason = Some("MERGE of X")),
      DryRunSummary.event(Map("INFERRED" -> 1L, "SKIPPED_UNRECOGNIZED" -> 1L), List(draft("/o")), skips, 9L, Map.empty, Map("PASSED" -> 1L)))
    val both = collected(good ++ whole(job("bad"), draft("/o")) ++ bad: _*)
    assert(both.status == 1 && both.out == "BLOCKED   bad  (2 runs)\n    - MERGE of X\nREADY     good  (1 run)\n2 jobs: 1 READY, 1 BLOCKED\n")
    val failed = DryRunSummary.event(Map("INFERRED" -> 1L), List(draft("/o")), skips, 9L, Map.empty, Map("FAILED" -> 1L))
    assert(jobs(events(whole(job("bad"), draft("/o")) :+ failed)).map(_.verdict) == List(Blocked))
  }

  test("an event with no id is counted, one with no type is none of a dry run's") {
    val dir = folder()
    val anonymous = lines(whole(job("j"), draft("/o"))).replaceAll("\"eventId\": ?\"[^\"]*\"", "\"eventId\": null")
    assert(!anonymous.contains("\"eventId\": \"") && collect(List(file(dir, "a.jsonl", anonymous).toString)).out == "READY     j  (1 run)\n1 job: 1 READY\n")
    assert(eventsIn("""{"about": "DRY_RUN_SUMMARY"}""") == ((Nil, 0)))
  }

  test("what only one run's data says waits for another day's run; what its drafts leave out is a note") {
    val note = DryRunSummary.FromData + "the columns of input '/in'"
    def run(id: String) = { val j = job("j", id); List(write(j, Some(draft("/o"))), DryRunSummary.event(Map("INFERRED" -> 1L), List(draft("/o")), j, 9L, Map.empty, Map("PASSED" -> 1L), List(note, "plain"))) }
    val one = collected(run("r1"): _*)
    assert(one.status == 1 && one.out == s"REVIEW    j  (1 run)\n    - $note; collect another day's run to see what changes\n    notes:\n    - plain\n1 job: 1 REVIEW\n")
    // one that has no contract at all says only why
    def blocked(runs: List[String]*) = collected(runs.toList.zipWithIndex.flatMap { case (types, i) =>
      val (j, drafts) = (job("j", s"b$i"), types.map(t => draft("/o", columnType = t)))
      drafts.map(d => write(j, Some(d))) :+ DryRunSummary.event(Map("INFERRED" -> 1L), drafts, j, 9L, Map.empty, Map("PASSED" -> 1L), Nil).copy(mergeNotes = List(note, "plain"))
    }: _*).out
    List(blocked(List("long", "string")) -> "(1 run)", blocked(List("long"), List("string")) -> "(2 runs)").foreach { case (out, runs) =>
      assert(out.startsWith(s"BLOCKED   j  $runs\n") && !out.contains("plain") && !out.contains("notes:") && !out.contains(note), out)
    }
    val two = collected(run("r1") ++ run("r2"): _*)
    assert(two.status == 0 && two.out == "READY     j  (2 runs)\n    notes:\n    - plain\n1 job: 1 READY\n")
  }

  test("a column one run could not tell the type of is no note once another run could") {
    def run(id: String, yaml: Contract) = { val j = job("j", id); List(write(j, Some(yaml)), DryRunSummary.event(Map("INFERRED" -> 1L), List(yaml), j, 9L, Map.empty, Map("PASSED" -> 1L),
      List("output '/o' does not declare 'late': with no value in a run, its type is not known"))) }
    assert(collected(run("r1", draft("/o")): _*).out.contains("'late'"))
    val typed = draft("/o", columns = List("id", "late"))
    assert(!collected(run("r1", draft("/o")) ++ run("r2", typed): _*).out.contains("does not declare 'late'"))
  }

  test("runs of one name that wrote nothing in common may be several jobs") {
    def runs(outs: List[String]*) = collected(outs.toList.zipWithIndex.flatMap { case (o, i) => whole(job("ingest", s"r$i"), o.map(draft(_)): _*) }: _*)
    val apart = runs(List("/a"), List("/b"), Nil)
    assert(apart.status == 1 && apart.out.startsWith("REVIEW    ingest  (3 runs)\n    - no two of its 3 runs wrote the same dataset: if they are different jobs under one name, give each a jobId of its own\n"))
    List(runs(List("/a", "/b"), List("/b")), runs(List("/a")), runs(List("/a"), Nil), runs(List("/a/v1"), List("/a/v2")), runs(List("/a/t=x"), List("/a/t=y")))
      .foreach(o => assert(o.status == 0 && !o.out.contains("no two"), o.out))
  }

  test("a folder of events given as a link is read") {
    val dir = folder()
    file(dir.resolve("mounted"), "e.jsonl", lines(whole(job("j"), draft("/o"))))
    assert(collect(List(Files.createSymbolicLink(dir.resolve("events"), dir.resolve("mounted")).toString)).status == 0)
  }

  test("a job named like a path outside the folder is written inside it") {
    val dir = folder()
    val in = file(dir, "e.jsonl", lines(whole(job("../../evil"), draft("/o")) ++ whole(job("/tmp/evil", "r2"), draft("/o"))))
    assert(collect(List("--out", dir.resolve("a/b").toString, in.toString)).status == 0)
    val written = Files.walk(dir)
    try assert(written.iterator.asScala.filter(_.toString.endsWith(".yaml")).map(f => dir.relativize(f.getParent).toString).toList == List("a/b", "a/b")) finally written.close()
  }

  test("what one run's writes differ in stays undeclared, whatever another run's do") {
    val done = jobs(events(whole(job("j"), draft("/o", "overwrite"), draft("/o", "append")) ++ whole(job("j", "r2"), draft("/o", "append")))).head
    assert(done.verdict == Ready && ContractParser.parse(done.yaml.get).outputs.head.saveMode.isEmpty)
    assert(done.notes == List("output '/o' declares no saveMode: it differs (overwrite, append)", "output '/o' declares no saveMode: it is not known of every read or write of it"))
  }

  private def events(all: Seq[NotificationEvent]) = eventsIn(lines(all))._1

  test("each reason a job is not ready, and the verdict it gives") {
    def verdict(events: NotificationEvent*) = { val j = jobs(this.events(events)).head; (j.verdict, j.reasons) }
    val j = job("j")
    val d = Some(draft("/o"))
    def summary(counts: (String, Long)*) = DryRunSummary.event(counts.toMap, d.toList, j, 9L, Map.empty, Map("PASSED" -> 1L))
    val refused = Violations.invalidInferredContract("x", "is wrong")
    assert(verdict(whole(j, d.get): _*) == ((Ready, Nil)))
    assert(verdict(whole(j): _*) == ((NoWrites, Nil)))
    assert(verdict(write(j, d), write(j, None, "SKIPPED_UNRECOGNIZED", reason = Some("MERGE of X")), summary("INFERRED" -> 1L, "SKIPPED_UNRECOGNIZED" -> 1L)) == ((Blocked, List("MERGE of X"))))
    assert(verdict(summary("INFERRED" -> 1L, "SKIPPED_UNRECOGNIZED" -> 1L))._2 == List("a statement that may write data is one Invaract cannot check"))
    assert(verdict(write(j, None, "INFERENCE_ERROR", reason = Some("E: boom")), summary("INFERENCE_ERROR" -> 1L)) == ((Blocked, List("E: boom"))))
    assert(verdict(summary("INFERENCE_ERROR" -> 1L)) == ((Blocked, List("a write could not be described"))))
    for (bad <- List("FAILED", "INVALID")) {
      assert(verdict(write(j, d, selfCheck = Some(bad), violations = List(refused)), summary("INFERRED" -> 1L).copy(selfCheckCounts = Map(bad -> 1L))) == ((Blocked, List(s"write to '/o': ${refused.message}"))))
      val days = List("/o/2026-12-30", "/o/2026-12-31").map(at => write(j, d, selfCheck = Some(bad), violations = List(refused)).copy(writeLocation = Some(at)))
      assert(verdict(days :+ summary("INFERRED" -> 2L).copy(selfCheckCounts = Map(bad -> 2L)): _*)._2 == List(s"write to '/o/{yyyy-MM-dd}': ${refused.message}"))
      assert(verdict(summary("INFERRED" -> 1L).copy(selfCheckCounts = Map(bad -> 1L))) == ((Blocked, List("a write was refused by its own draft"))))
    }
    assert(verdict(write(j, d, "INFERRED_DEGRADED", reason = Some("a boundary")), summary("INFERRED_DEGRADED" -> 1L)) == ((Review, List("a boundary"))))
    assert(verdict(summary("INFERRED_DEGRADED" -> 1L)) == ((Review, List("a write could be described only in part"))))
    assert(verdict(write(j, d), write(j, None, "SKIPPED_UNSUPPORTED", reason = Some("DROP TABLE t")), summary("SKIPPED_UNSUPPORTED" -> 1L)) == ((Review, List("DROP TABLE t"))))
    assert(verdict(summary("SKIPPED_UNSUPPORTED" -> 1L)) == ((Review, List("a statement is checked by enforcement but drafted by no dry run"))))
    val noDraft = summary("SKIPPED_UNSUPPORTED" -> 1L).copy(mergeStatus = "NO_DRAFTS", mergedContractYaml = None)
    assert(verdict(noDraft)._1 == Review)
    assert(verdict(write(j, d, selfCheck = Some("ERROR"), diagnostics = List("no policy")), summary("INFERRED" -> 1L).copy(selfCheckCounts = Map("ERROR" -> 1L))) == ((Review, List("no policy"))))
    assert(verdict(summary("INFERRED" -> 1L).copy(selfCheckCounts = Map("ERROR" -> 1L))) == ((Review, List("a draft could not be checked"))))
  }

  test("a run with no summary is for review, from its writes' own drafts") {
    val done = jobs(events(List(write(job("j"), Some(draft("/o", "append"))), write(job("j"), Some(draft("/o", "overwrite")))) ++ whole(job("j", "r2"), draft("/o", "append")))).head
    assert(done.verdict == Review && done.reasons == List("1 of 2 runs published no summary: it did not finish, or its last events were lost, so it may write more than was seen"))
    assert(ContractParser.parse(done.yaml.get).outputs.head.saveMode.isEmpty)
    val failed = jobs(events(List(write(job("j"), Some(draft("/o")), selfCheck = Some("FAILED"))))).head
    assert(failed.verdict == Blocked && failed.reasons.head == "a write was refused by its own draft")
  }

  test("what no contract can say blocks, within a run and between runs, and no file is written") {
    val dir = folder()
    val types = List(draft("/o"), draft("/o", columnType = "string"))
    val between = collect(List("--out", dir.resolve("c").toString, file(dir, "e.jsonl", lines(whole(job("j"), types(0)) ++ whole(job("j", "r2"), types(1)))).toString))
    assert(between.status == 1 && between.out.startsWith("BLOCKED   j  (2 runs)\n") && between.out.contains("output '/o' was written with different types of column 'id' (long and string)"))
    assert(!Files.exists(dir.resolve("c")))
    val within = jobs(events(whole(job("j"), types: _*))).head
    assert(within.verdict == Blocked && within.yaml.isEmpty && within.notes.isEmpty && within.reasons.exists(_.contains("long and string")))
    val told = jobs(events(whole(job("j"), types: _*).takeRight(1))).head
    assert(told.verdict == Blocked && told.reasons.exists(_.contains("long and string")), "only the summary arrived")
  }

  test("a draft that cannot be read blocks its job alone") {
    val torn = write(job("torn"), Some(draft("/o"))).copy(contractYaml = Some("id: ["))
    val found = jobs(events(torn :: whole(job("whole"), draft("/o"))))
    assert(found.map(j => j.name -> j.verdict) == List("torn" -> Blocked, "whole" -> Ready) && found.head.reasons.head.startsWith("a draft cannot be read: "))
  }

  test("a draft that names one run's folders is every run's") {
    val found = jobs(events(whole(job("j"), draft("/o/dt=2026-12-30")) ++ List(write(job("j", "r2"), Some(draft("/o/dt=2026-12-31", in = "/in/20261231")))))).head
    assert(ContractParser.parse(found.yaml.get).outputs.map(_.location) == List("/o/dt={yyyy-MM-dd}"))
    assert(ContractParser.parse(found.yaml.get).inputs.map(i => i.location -> i.required) == List("/in" -> false, "/in/{yyyyMMdd}" -> false))
  }

  test("jobs are told apart by id, then by name, and by engine; the worst come first, each with a file of its own") {
    val found = jobs(events(
      whole(job("a"), draft("/a")) ++ whole(job("A", engine = "beam"), draft("/b")) ++ whole(job("a", engine = "beam"), draft("/c")) ++
        whole(job("anything", jobId = Some("z-1")), draft("/d")) ++ whole(job("other", "r2", jobId = Some("z-1")), draft("/d")) ++
        whole(job("none")) ++ List(write(job("x"), Some(draft("/x")), selfCheck = Some("FAILED"))) ++ whole(JobInfo(), draft("/e"))))
    assert(found.map(j => (j.name, j.contractId, j.verdict, j.runs)) == List(
      ("x", "x", Blocked, 1), ("(a job with no name)", "inferred_contract", Ready, 1), ("A", "A", Ready, 1), ("a", "a_2", Ready, 1), ("a", "a_3", Ready, 1), ("z-1", "z-1", Ready, 2),
      ("none", "none", NoWrites, 1)))
  }

  test("events are read one a line, one a file, compressed or not, once each; what is not one is left out, and said when it was cut short") {
    val dir = folder()
    val all = whole(job("j"), draft("/o"))
    val pretty = NotificationJson.toJson(all.head).replaceFirst("\\{", "{\n ").replace("\", \"", "\",\n \"")
    file(dir, "pretty.json", pretty)
    val gz = new java.util.zip.GZIPOutputStream(Files.newOutputStream(dir.resolve("rest.jsonl.gz")))
    gz.write(lines(all).getBytes(UTF_8)); gz.close()
    file(dir, ".rest.crc", "CONTRACT_INFERENCE"); file(dir, "_SUCCESS", "CONTRACT_INFERENCE"); file(dir, "notes.txt", "a CONTRACT_INFERENCE is an event")
    file(dir, "other.jsonl", lines(List(JobSummaryEvent(1L, 1L, 0L, 0L, 1L, 1L, Map.empty))) + "\n")
    file(dir, "cut.jsonl", lines(all.take(1)) + NotificationJson.toJson(all.last).take(200) + "\n")
    val done = collect(List(dir.toString, dir.resolve("pretty.json").toString))
    assert(done.out == "READY     j  (1 run)\n1 job: 1 READY\n" && done.status == 0)
    assert(done.err == s"Note: 1 event(s) in ${dir.resolve("cut.jsonl")} cannot be read, and are left out: a line cut short, or not JSON.\n" +
      s"Note: 1 event(s) in ${dir.resolve("notes.txt")} cannot be read, and are left out: a line cut short, or not JSON.\n" ||
      done.err == s"Note: 1 event(s) in ${dir.resolve("cut.jsonl")} cannot be read, and are left out: a line cut short, or not JSON.\n", done.err)
    file(dir, "bad.gz", "CONTRACT_INFERENCE")
    assert(collect(List(dir.toString)).err.contains(s"Note: ${dir.resolve("bad.gz")} cannot be read, and is left out: "))
    val none = collect(List(dir.resolve("other.jsonl").toString))
    assert(none.status == 2 && none.out.isEmpty && none.err.startsWith("collect-drafts: no dry run's events were found.\n"))
  }

  test("text JSON leaves as it is and YAML would not read is read") {
    val odd = "a\u0085b\u007fc\uFEFFd\uD83D\uDE00" + "x" * 1020 + "\uD83D\uDE00"
    val (found, unreadable) = eventsIn(NotificationJson.toJson(write(job(odd), None, "SKIPPED_UNSUPPORTED", reason = Some(odd))))
    assert(unreadable == 0 && found.head("reason") == odd)
  }

  test("as JSON: every job, with its contract") {
    val dir = folder()
    val out = dir.resolve("c")
    val in = file(dir, "e.jsonl", lines(whole(job("j"), draft("/o")) ++ whole(job("none"))))
    val done = collect(List("--json", "--out", out.toString, in.toString))
    val yaml = ContractParser.write(draft("/o").copy(id = "j", inputs = draft("/o").inputs.map(_.copy(name = "in")), outputs = draft("/o").outputs.map(_.copy(name = "o", derivedFrom = Some(List("in"))))))
    assert(read(out.resolve("j.yaml")) == yaml)
    import com.invaract.verification.notification.JsonText
    assert(done.out == s"""{"jobs": [{"job": "j", "verdict": "READY", "runs": 1, "contractId": "j", "reasons": [], "notes": [], "file": "$out/j.yaml", "kept": false, """ +
      s""""contractYaml": ${JsonText.quote(yaml)}}, {"job": "none", "verdict": "NO_WRITES", "runs": 1, "contractId": "none", "reasons": [], "notes": []}]}""" + "\n" ||
      done.out.replace(" ", "") == (s"""{"jobs":[{"job":"j","verdict":"READY","runs":1,"contractId":"j","reasons":[],"notes":[],"file":"$out/j.yaml","kept":false,""" +
        s""""contractYaml":${JsonText.quote(yaml)}},{"job":"none","verdict":"NO_WRITES","runs":1,"contractId":"none","reasons":[],"notes":[]}]}""" + "\n").replace(" ", ""))
  }

  test("a summary's own fields, as published, are what is read back") {
    val e = DryRunSummaryEvent(Map("INFERRED" -> 1L), "MERGED", Some("x"), Nil, job("j"), 1L, Map.empty, List("a note"), Map("PASSED" -> 1L))
    val (List(found), 0) = eventsIn(NotificationJson.toJson(e))
    assert(found("mergeNotes") == java.util.Arrays.asList("a note") && found("selfCheckCounts") == java.util.Collections.singletonMap("PASSED", 1))
  }

  test("it runs in plain Java, with no logging library beside it: the jar leaves that to the engine") {
    val dir = folder()
    file(dir, "e.jsonl", lines(whole(job("j"), draft("/out/a"), draft("/out/a", "append"))))
    val jars = System.getProperty("java.class.path").split(java.io.File.pathSeparator).filterNot(_.contains("slf4j")).map(p => new java.io.File(p).toURI.toURL)
    val plain = new java.net.URLClassLoader(jars, ClassLoader.getSystemClassLoader.getParent)
    try {
      intercept[ClassNotFoundException](plain.loadClass("org.slf4j.LoggerFactory"))
      val command = plain.loadClass("com.invaract.verification.CollectDraftsCommand")
      val arguments = plain.loadClass("scala.collection.immutable.List")
      val nil = plain.loadClass("scala.collection.immutable.Nil$").getField("MODULE$").get(null)
      val one = arguments.getMethod("$colon$colon", classOf[Object]).invoke(nil, dir.toString)
      val outcome = command.getMethod("run", arguments).invoke(null, one)
      assert(outcome.toString.contains("READY     j"), outcome)
    } finally plain.close()
  }
}
