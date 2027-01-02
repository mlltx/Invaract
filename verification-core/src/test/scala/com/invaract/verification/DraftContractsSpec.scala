// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractDraftMerger, ContractParser, ContractValidator, ContractVersion, CsvOptions, Dataset, Field, FieldConstraint, LogicalField, LogicalSchema, LogicalType, Schema}
import com.invaract.ir.{ColumnRef, ColumnReference, Comparison, DatasetRef, Filter, Join, JoinType, Literal, NamedExpr, Project, Read, Union, Write}
import com.invaract.verification.notification.{JobInfo, MergeStatus, SelfCheckStatus}
import org.scalatest.funsuite.AnyFunSuite

import scala.util.Random

/** What a dry run's drafts say, and that the contract made from them accepts what they were made from, and tomorrow's run. */
class DraftContractsSpec extends AnyFunSuite {
  import LogicalType._

  private def columns(fields: (String, LogicalType)*) = LogicalSchema(fields.toList.map { case (n, t) => LogicalField(n, t, nullable = true) })
  private val id = columns("id" -> LongType)

  private def checked(out: String, outputSchema: LogicalSchema, reads: List[(String, LogicalSchema)], mode: Option[String] = None,
                      partitioning: Option[WritePartitioning] = None, options: Map[String, Map[String, String]] = Map.empty, formats: Map[String, String] = Map.empty) =
    CheckedWrite(Write(DatasetRef(out), Union(reads.map(r => Read(DatasetRef(r._1)))), Some("parquet"), mode), reads, outputSchema, caseSensitive = false, None, Set.empty,
      partitioning = partitioning, formatOptions = options, inputFormats = formats)

  private def draftOf(w: CheckedWrite): Contract = {
    val write = w.plan.asInstanceOf[Write]
    ContractInference.infer(
      InferredWrite(write.dataset.location, write.format, write.saveMode, w.outputSchema, w.partitioning, w.formatOptions, w.inputFormats), w.inputSchemas, w.plan)
  }
  private val strict = VerificationOptions(rejectUndeclaredInputs = true, rejectUndeclaredFields = true)
  private def refusals(c: Contract, w: CheckedWrite) = VerificationPipeline.evaluateWrite(c, w, strict, None).violations.map(_.violationType)

  // --- locations

  test("a draft names where the data is every run, and passes the next day's") {
    def day(d: String) = checked(s"s3://lake/out/dt=$d", id, List(s"s3://lake/landing/$d" -> id, "/ref/rates" -> id))
    val draft = draftOf(day("2026-12-31"))
    assert(draft.outputs.head.location == "s3://lake/out/dt={yyyy-MM-dd}")
    assert(draft.inputs.map(i => i.name -> i.location) == List("input_1" -> "s3://lake/landing/{yyyy-MM-dd}", "input_2" -> "/ref/rates"))
    assert(refusals(draft, day("2026-12-31")).isEmpty && refusals(draft, day("2027-01-01")).isEmpty)
    assert(refusals(draft, day("latest")) == List(ViolationType.MissingInput, ViolationType.UndeclaredInput, ViolationType.OutputLocationMismatch))
  }

  test("two days read by one write are one input, named as one, with what holds of both") {
    val older = columns("id" -> LongType)
    val newer = LogicalSchema(List(LogicalField("id", LongType, nullable = false), LogicalField("region", StringType, nullable = false)))
    val w = checked("/out", id, List("/in/2026-12-30" -> older, "/in/2026-12-31" -> newer), formats = Map("/in/2026-12-30" -> "json", "/in/2026-12-31" -> "json"))
    val List(input) = draftOf(w).inputs
    assert((input.name, input.location, input.format) == (("input", "/in/{yyyy-MM-dd}", Some("json"))))
    assert(input.schema.fields == List(Field("id", "long", required = true, nullable = true), Field("region", "string", required = false, nullable = true)))
    assert(draftOf(w).outputs.head.derivedFrom == Some(List("input")))
    // region is not in every day's folder, which only a draft that requires no undeclared column of them can say
    assert(VerificationPipeline.evaluateWrite(draftOf(w), w, VerificationOptions(rejectUndeclaredInputs = true), None).passed)
  }

  test("a job that names its datasets has them named so; two places it calls by one name are told apart") {
    def named(names: (String, String)*) = {
      val w = checked("/out", id, names.toList.map(_._1 -> id))
      ContractInference.infer(InferredWrite("/out", None, None, id, outputName = Some("report"), inputNames = names.filter(_._2.nonEmpty).toMap), w.inputSchemas, w.plan)
    }
    assert(named("/a" -> "orders", "/b" -> "rates").inputs.map(_.name) == List("orders", "rates"))
    assert(named("/a" -> "orders", "/b" -> "orders", "/c" -> "").inputs.map(_.name) == List("orders", "input_2", "input_3"))
    assert(named("/a" -> "orders").outputs.map(_.name) == List("report"))
  }

  test("an input's description says what the job was seen to do with it, and nothing when it was not seen") {
    def column(of: String) = ColumnReference(ColumnRef("id", Some(of)))
    val joined = Filter(Join(Read(DatasetRef("/a")), Read(DatasetRef("/b")), JoinType.Inner), Comparison("=", column("/b"), Literal(1L, "long")))
    val plan = Write(DatasetRef("/out"), Project(joined, List(NamedExpr("id", column("/a")))), None, None)
    def descriptions(reads: String*) = ContractInference.infer(InferredWrite("/out", None, None, id), reads.toList.map(_ -> id), plan).inputs.map(_.description.map(_.takeWhile(_ != ';')))
    assert(descriptions("/a", "/b") == List(Some("Observed: contributes to at least one produced output column."),
      Some("Observed: referenced only in a Filter/Join condition")))
    assert(descriptions("/elsewhere") == List(None))
  }

  test("a column with no value this run is not declared, whatever it is inside, with a note: its type is made up, and would refuse the first value") {
    val none = OtherType("null", "null")
    val schema = columns("id" -> LongType, "note" -> none, "tags" -> ArrayType(none), "at" -> StructType(List(LogicalField("x", none), LogicalField("y", LongType))),
      "m" -> MapType(StringType, none), "udt" -> OtherType("void", "void"), "names" -> ArrayType(StringType))
    val w = checked("/out/2026-12-31", schema, List("/in" -> columns("a" -> none)))
    val draft = draftOf(w)
    assert(draft.outputs.head.schema.fields.map(_.name) == List("id", "udt", "names") && draft.inputs.head.schema.fields.isEmpty)
    val full = columns("id" -> LongType, "note" -> StringType, "tags" -> ArrayType(StringType), "udt" -> OtherType("void", "void"), "names" -> ArrayType(StringType))
    assert(VerificationPipeline.evaluateWrite(draft, checked("/out/2027-01-01", full, List("/in" -> columns("a" -> StringType))), VerificationOptions(rejectUndeclaredInputs = true), None).passed)
    def unknown(w: CheckedWrite) = ContractInference.unknownColumns(InferredWrite("/out/2026-12-31", None, None, w.outputSchema), w.inputSchemas)
    assert(unknown(w) == List("input '/in' does not declare 'a': with no value in a run, its type is not known",
      "output '/out/{yyyy-MM-dd}' does not declare 'note', 'tags', 'at', 'm': with no value in a run, its type is not known"))
    assert(unknown(checked("/out", id, List("/in" -> id))).isEmpty)
  }

  test("a note that a column is not declared goes once another write gives it a type, for that dataset and that column alone") {
    def unknown(columns: String, role: String = "output", at: String = "/o") = s"$role '$at' does not declare $columns: with no value in a run, its type is not known"
    val contract = draftOf(checked("/o", columns("a" -> LongType, "b, c" -> LongType), List("/in" -> columns("x" -> LongType))))
    def left(notes: String*) = ContractInference.stillUnknown(notes.toList, contract)
    assert(left(unknown("'a'"), "other", unknown("'a', 'z', 'b, c'"), unknown("'x'", "input", "/in")) == List("other", unknown("'z'")))
    val others = List(unknown("'x'"), unknown("'a'", "input", "/in"), unknown("'a'", at = "/other"))
    assert(left(others: _*) == others)
    val dated = draftOf(checked("/o/2026-12-31", columns("a" -> LongType), Nil))
    assert(ContractInference.stillUnknown(List(unknown("'a'", at = "/o/{yyyy-MM-dd}"), unknown("'a'", at = "/o/2026-12-30")), dated).isEmpty)
    val job = JobInfo(name = Some("j"))
    def drafts(types: LogicalType*) = types.toList.map(t => draftOf(checked("/o", columns("a" -> t, "id" -> LongType), Nil)))
    val note = unknown("'a'")
    def summary(types: LogicalType*) = DryRunSummary.event(Map.empty, drafts(types: _*), job, 1L, Map.empty, Map.empty, List(note)).mergeNotes
    assert(summary(OtherType("null", "null"), StringType) == List("output '/o' does not require 'a': not every read or write of it has it"))
    assert(summary(OtherType("null", "null")) == List(note))
  }

  test("a contract that takes several places as one is proved against the writes it was made of") {
    def tenant(t: String, day: String) = draftOf(checked(s"/out/dt=$day/tenant=$t", id, List("/in" -> id)))
    val merged = DryRunSummary.merge(List(List("a", "b").map(tenant(_, "2026-12-31")), List("a", "c").map(tenant(_, "2027-01-01"))), "j")
    assert(merged.status == MergeStatus.Merged, merged.conflicts)
    val contract = ContractParser.parse(merged.yaml.get)
    assert(contract.outputs.map(_.location) == List("/out/dt={yyyy-MM-dd}/tenant={any}"))
    assert(refusals(contract, checked("/out/dt=2027-02-01/tenant=new", id, List("/in" -> id))).isEmpty)
    val numbered = DryRunSummary.merge(List(List(draftOf(checked("/s/v1", id, List("/in" -> id)))), List(draftOf(checked("/s/v2", id, List("/in" -> id, "/s/v1" -> id))))), "j")
    assert(refusals(ContractParser.parse(numbered.yaml.get), checked("/s/v3", id, List("/in" -> id, "/s/v2" -> id))).isEmpty)
    val widened = DryRunSummary.merge(List(List(draftOf(checked("/o", id, Nil))), List(draftOf(checked("/o", columns("id" -> DoubleType), Nil)))), "j", keepNames = true)
    assert(widened.status == MergeStatus.Merged && widened.yaml.get.contains("type: double"), widened)
  }

  test("two days whose columns differ in type stay two inputs; one place read two ways declares no columns") {
    val text = columns("id" -> StringType)
    val apart = draftOf(checked("/out", id, List("/in/2026-12-30" -> id, "/in/2026-12-31" -> text)))
    assert(apart.inputs.map(i => i.name -> i.location) == List("input_1" -> "/in/2026-12-30", "input_2" -> "/in/2026-12-31"))
    assert(apart.inputs.map(_.schema.fields.map(_.fieldType)) == List(List("long"), List("string")))
    val twice = draftOf(checked("/out", id, List("/in/x" -> id, "/in/x" -> text)))
    assert(twice.inputs.map(i => (i.name, i.location, i.schema)) == List(("input", "/in/x", Schema(Nil))))
  }

  test("a column two reads of one place spell in different cases is declared by neither, unless one read has both spellings") {
    val upper = columns("ID" -> LongType)
    assert(draftOf(checked("/out", id, List("/in/x" -> id, "/in/x" -> upper))).inputs.map(_.schema.fields) == List(Nil))
    val both = columns("ID" -> LongType, "id" -> LongType)
    assert(draftOf(checked("/out", id, List("/in/x" -> id, "/in/x" -> both))).inputs.map(_.schema.fields.map(_.name).toSet) == List(Set("id", "ID")))
  }

  test("one table read twice is one input") {
    val w = checked("/out", id, List("/in/x" -> id, "/in/y" -> id, "/in/x" -> id))
    assert(draftOf(w).inputs.map(i => i.name -> i.location) == List("input_1" -> "/in/x", "input_2" -> "/in/y"))
  }

  // --- CSV

  test("a quote turned off is drafted as an empty one, an option no contract can declare is not, and both are what the job used") {
    val used = Map("delimiter" -> "||", "header" -> " TRUE ", "quote" -> "\u0000", "escape" -> "", "dateFormat" -> "{bad", "other" -> "x")
    val w = checked("/out", id, List("/in" -> id), options = Map("/out" -> used, "/in" -> Map("other" -> "x")))
    val draft = draftOf(w)
    assert(draft.outputs.head.csv == Some(CsvOptions(Some("||"), Some(true), None, Some(""), Some(""))) && draft.inputs.head.csv.isEmpty)
    assert(ContractValidator.validate(draft).isValid && refusals(draft, w).isEmpty)
    assert(CsvOptionsChecker.same("quote", "", "\u0000") && !CsvOptionsChecker.same("quote", "", "\"") && !CsvOptionsChecker.same("nullValue", "", "\u0000"))
    val off = CsvOptionsChecker.findings(draft.outputs.head, used + ("quote" -> "'") + ("escape" -> "\t"), SchemaChecker.Side.Output, "/out").get
    assert(off.message.contains("quote ''', escape '\\t'"), off.message)
    val on = CsvOptionsChecker.findings(draft.outputs.head.copy(csv = Some(CsvOptions(quote = Some("'")))), used, SchemaChecker.Side.Output, "/out").get
    assert(on.message.contains("quote ''") && !on.message.contains("\u0000"))
  }

  // --- what a contract does not require

  private def dataset(name: String, location: String, required: Boolean = true) =
    Dataset(name, location, None, Schema(List(Field("id", "long", required = true, nullable = true))), required = required)

  test("an input that is not required may be left unread, and is checked when it is read; an output may be left unwritten") {
    val c = Contract("c", ContractVersion(1, 0, 0), "active", List(dataset("us", "/in/us", required = false), dataset("de", "/in/de")),
      List(dataset("daily", "/out/daily"), dataset("monthly", "/out/monthly", required = false)), Nil, Map.empty)
    assert(refusals(c, checked("/out/daily", id, List("/in/de" -> id))).isEmpty)
    assert(refusals(c, checked("/out/daily", id, List("/in/us" -> id))) == List(ViolationType.MissingInput))
    assert(refusals(c, checked("/out/daily", id, List("/in/de" -> id, "/in/us" -> columns("id" -> StringType)))) == List(ViolationType.InputFieldTypeMismatch))
    def missing(written: String*) = OutputChecker.unwrittenOutputs(c.outputs, written.toList).map(_.message)
    assert(missing("/out/daily").isEmpty && missing("/out/monthly").size == 1 && missing().size == 1)
    assert(OutputChecker.missingOutputs(c.outputs).size == 1)
    assert(OutputChecker.unwrittenOutputs(c.outputs.drop(1), Nil).isEmpty)
  }

  // --- locations with placeholders, in the checkers

  test("the index and the one-off rule agree about placeholders, in the order declared") {
    val declared = Vector("/in/{yyyy-MM-dd}", "/in/2026-12-31", "in/{any}", "{uuid}", "/in/x", "x")
    val index = LocationIndex(declared.map(d => d -> d))
    for (actual <- List("/in/2026-12-31", "/in/2026-13-31", "/in/x", "/in/{yyyy-MM-dd}", "s3://b/in/x", "/a/123e4567-e89b-12d3-a456-426614174000", "/other", "x"))
      assert(index.matching(actual) == declared.filter(LocationMatching.matches(_, actual)).toList, actual)
    assert(index.matching("/in/2026-12-31") == List("/in/{yyyy-MM-dd}", "/in/2026-12-31", "in/{any}"))
  }

  test("every dataset a location with placeholders stands for is checked, each fault once") {
    val c = Contract("c", ContractVersion(1, 0, 0), "active", List(dataset("in", "/in/{yyyy-MM-dd}")), List(dataset("out", "/out")), Nil, Map.empty)
    val text = columns("id" -> StringType)
    val w = checked("/out", id, List("/in/2026-12-29" -> id, "/in/2026-12-30" -> text, "/in/2026-12-31" -> text))
    assert(refusals(c, w) == List(ViolationType.InputFieldTypeMismatch))
    assert(refusals(c, checked("/out", id, List("/in/2026-12-29" -> id))).isEmpty)
  }

  // --- the merged contract

  private def merge(drafts: Contract*) = DryRunSummary.merge(List(drafts.toList), "job")

  test("whatever a job's writes are, its merged contract reads back, is valid, and accepts each of them, or says why there is none") {
    val random = new Random(20270101)
    def pick[A](of: A*): A = of(random.nextInt(of.size))
    val types = Vector(LongType, LongType, LongType, StringType)
    def schema() = LogicalSchema(random.shuffle(List("id", "day", "ID", "name", "we: ird\n\u0001")).take(1 + random.nextInt(4))
      .groupBy(_.toLowerCase).values.map(_.head).toList.map(n => LogicalField(n, if (random.nextInt(12) == 0) types(3) else LongType, random.nextBoolean())))
    def location(in: String) = pick(s"/$in/a", s"/$in/b", s"/$in/a/b", s"/$in/a/2026-12-${10 + random.nextInt(20)}", s"db.$in", s"s3://k/$in/run=${1000000000L + random.nextInt(9)}")
    var merged = 0
    for (round <- 1 to 2000) {
      val writes = List.fill(1 + random.nextInt(4)) {
        val out = schema()
        val reads = List.fill(random.nextInt(4))(location("in") -> schema())
        val keys = if (random.nextInt(3) == 0) out.fields.take(1 + random.nextInt(2)).map(_.name) else Nil
        val places = location("out") :: reads.map(_._1)
        checked(places.head, out, reads, pick(None, Some("append"), Some("overwrite")), pick(None, Some(WritePartitioning(keys, pick("static", "dynamic")))),
          places.distinct.filter(_ => random.nextInt(3) == 0).map(_ -> Map("header" -> pick("true", "false"), "quote" -> pick("\u0000", "'"))).toMap,
          reads.map(_._1).distinct.map(_ -> pick("json", "csv")).toMap)
      }
      val result = DryRunSummary.merge(List(writes.map(draftOf)), "job")
      assert(!result.conflicts.exists(_.startsWith("merge threw")), result.conflicts)
      result.yaml.foreach { yaml =>
        merged += 1
        val contract = ContractParser.parse(yaml)
        assert(ContractValidator.validate(contract).isValid)
        writes.foreach { w =>
          val found = VerificationPipeline.evaluateWrite(contract, w, VerificationOptions(rejectUndeclaredInputs = true, rejectUndeclaredOutputFields = true), None)
          assert(found.passed, s"round $round: ${found.violations.map(_.message)}\n$yaml\n$w")
        }
      }
    }
    assert(merged > 700, s"$merged merged")
  }

  test("two outputs the contract cannot tell apart are a conflict that says so, not a contract that refuses the job") {
    val any = draftOf(checked("/out/a", id, Nil))
    val inside = any.copy(outputs = any.outputs.map(_.copy(location = "a", saveMode = Some("append"), format = Some("json"))))
    val result = merge(inside, any)
    assert(result.status == MergeStatus.Conflict && result.yaml.isEmpty && result.notes.isEmpty)
    assert(result.conflicts.nonEmpty && result.conflicts.forall(_.startsWith("no one contract describes every write of the job: ")))
  }

  test("columns that differ in case alone are one column, and a conflict when their types differ") {
    def written(name: String, t: LogicalType) = draftOf(checked("/out/a", columns(name -> t), Nil))
    assert(merge(written("ID", LongType), written("id", LongType)).status == MergeStatus.Merged)
    assert(merge(written("ID", LongType), written("id", StringType)).status == MergeStatus.Conflict)
  }

  test("a job that appends each of thousands of inputs to one table merges in seconds") {
    val drafts = (1 to 3000).toList.map(i => draftOf(checked("/out/all", id, List(s"/in/x$i" -> id, "/ref/rates" -> id), Some("append"))))
    val started = System.nanoTime
    val result = DryRunSummary.merge(List(drafts), "job")
    assert(result.status == MergeStatus.Merged && (System.nanoTime - started) / 1000000000L < 30)
    assert(result.notes.size == 3000 && ContractParser.parse(result.yaml.get).inputs.count(_.required) == 1)
  }

  test("the notes of a merge, and the self-checks, are on the summary") {
    def event(drafts: Contract*) = DryRunSummary.event(Map("INFERRED" -> 2L), drafts.toList, JobInfo(name = Some("j")), 1L, Map.empty, Map(SelfCheckStatus.Passed -> 2L))
    val append = draftOf(checked("/out/a", id, Nil, Some("append")))
    val overwrite = draftOf(checked("/out/a", id, Nil, Some("overwrite")))
    val e = event(append, overwrite)
    assert(e.mergeNotes == List("output '/out/a' declares no saveMode: it differs (append, overwrite)") && e.selfCheckCounts == Map("PASSED" -> 2L))
    assert(DryRunReporting.summaryText(e) ==
      s"Invaract dry run summary: INFERRED=2; self-checks PASSED=2; merge MERGED\nOne contract for the whole job:\n${e.mergedContractYaml.get}" +
        "Notes:\n  - output '/out/a' declares no saveMode: it differs (append, overwrite)")
    val alone = event(append).copy(selfCheckCounts = Map.empty)
    assert(DryRunReporting.summaryText(alone) == s"Invaract dry run summary: INFERRED=2; merge MERGED\nOne contract for the whole job:\n${alone.mergedContractYaml.get}")
    assert(DryRunReporting.summaryText(event()).endsWith("merge NO_DRAFTS"))
  }

  test("a name that is the run's own gives every run's contract one id") {
    def idOf(name: String) = DryRunSummary.mergedContractId(JobInfo(name = Some(name)))
    assert(idOf("orders-2026-12-31") == "orders" && idOf("orders_20261231T101112 daily") == "orders_daily" && idOf("2026-12-31 orders") == "orders")
    assert(idOf("2026-12-31") == "inferred_contract" && idOf("orders 7") == "orders_7" && idOf("team/orders") == "team_orders")
    assert(DryRunSummary.mergedContractId(JobInfo(jobId = Some("orders-2026-12-31"))) == "orders-2026-12-31")
  }

  // --- the self-check

  test("the self-check reads the draft from its text: one that cannot be read is INVALID, one that reads as another contract FAILED") {
    val w = checked("/out", id, List("/in" -> id))
    def check(yaml: String, capabilities: Option[AdapterCapabilities] = None) = DryRunSelfCheck.of(yaml, _ => w, strict, capabilities, DryRunPolicy.Unset)
    val yaml = ContractParser.write(draftOf(w))
    assert(check(yaml) == ((SelfCheckStatus.Passed, Nil, Nil)))
    val (status, found, _) = check("id: [")
    assert(status == SelfCheckStatus.Invalid && found.map(_.violationType) == List(ViolationType.InvalidContract) && found.head.message.contains("not valid YAML"))
    assert(check(yaml.replace("name: id", "name: other"))._1 == SelfCheckStatus.Failed)
    assert(check(yaml.replace("/out", "s3://u:p@b/out"))._2.map(_.violationType) == List(ViolationType.OutputLocationMismatch))
  }

  test("the self-check is enforcement: nulls the code rules out are not held against the draft, a value rule nothing proves is") {
    val w = checked("/out", id, List("/in" -> id))
    val notNull = w.copy(plan = w.plan.asInstanceOf[Write].copy(input = com.invaract.ir.Filter(Read(DatasetRef("/in")), com.invaract.ir.Function("ISNOTNULL", List(com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("id")))))))
    def draft(change: Field => Field) = { val d = draftOf(w); ContractParser.write(d.copy(outputs = d.outputs.map(o => o.copy(schema = Schema(o.schema.fields.map(change)))))) }
    def check(yaml: String, on: CheckedWrite) = DryRunSelfCheck.of(yaml, _ => on, VerificationOptions(computeFingerprint = true, guaranteedRules = true), None, DryRunPolicy.Unset)
    assert(check(draft(_.copy(nullable = false)), w)._2.map(_.violationType) == List(ViolationType.OutputFieldNullabilityMismatch))
    assert(check(draft(_.copy(nullable = false)), notNull)._1 == SelfCheckStatus.Passed)
    assert(check(draft(_.copy(constraints = List(FieldConstraint("range", Map("gte" -> 0))))), w)._1 == SelfCheckStatus.Failed)
  }
}
