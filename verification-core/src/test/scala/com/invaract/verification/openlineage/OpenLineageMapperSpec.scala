// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.openlineage

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.invaract.contract.{Contract, ContractParser, LogicalSchema}
import com.invaract.contract.LogicalType.{IntegerType, LongType, StringType, StructType}
import com.invaract.contract.LogicalField
import com.invaract.ir._
import com.invaract.verification.{CheckedWrite, ContractViolationException, DataQualityCheckResult, DataQualityVerdict, GuaranteedRule, VerificationOptions, VerificationPipeline}
import com.invaract.verification.notification._
import com.invaract.verification.notification.JsonText.Obj

import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import scala.collection.JavaConverters._

/** What each Invaract event is published as (docs/OPENLINEAGE.md, section 2), every event held to the OpenLineage schema. */
class OpenLineageMapperSpec extends AnyFunSuite {
  import OpenLineageMapperSpec._

  private val json = new ObjectMapper()
  private val settings = OpenLineageSettings(TransportSettings.Console, namespace = "ns")

  private def mapper(s: OpenLineageSettings = settings) = new OpenLineageMapper(s, () => Instant.parse("2026-11-25T10:00:00Z"), "/work")

  /** The events, each validated against the OpenLineage schema, as JSON trees. */
  private def published(m: OpenLineageMapper, events: NotificationEvent*): List[JsonNode] =
    events.toList.flatMap(m.map).map { e =>
      val text = JsonText.render(e)
      val errors = OpenLineageSchema.errors(text)
      assert(errors.isEmpty, errors.mkString("\n") + "\n" + text)
      json.readTree(text)
    }

  private def closed(m: OpenLineageMapper): List[JsonNode] = m.closeAll().map(e => json.readTree(JsonText.render(e)))

  private def types(events: List[JsonNode]) = events.map(_.get("eventType").asText())
  private def facetNames(node: JsonNode): Set[String] = Option(node).toList.flatMap(_.fieldNames().asScala).toSet

  test("a passing check: START, then RUNNING with its inputs and output; the run's end COMPLETE") {
    val m = mapper()
    val events = published(m, check())
    assert(types(events) == List("START", "RUNNING"))
    val List(start, running) = events
    assert(start.get("inputs").size == 0 && start.get("outputs").size == 0)
    assert(start.path("run").get("runId") == running.path("run").get("runId"))
    assert(running.path("job").get("namespace").asText() == "ns" && running.path("job").get("name").asText() == "orders_daily")
    val input = running.get("inputs").get(0)
    assert((input.get("namespace").asText(), input.get("name").asText()) == (("file", "/work/in/orders")))
    val output = running.get("outputs").get(0)
    assert((output.get("namespace").asText(), output.get("name").asText()) == (("file", "/work/out/report")))
    assert(facetNames(output.get("facets")) == Set("schema", "storage", "columnLineage", "lifecycleStateChange", "invaract_contract"))
    assert(facetNames(output.get("outputFacets")) == Set("dataQualityAssertions"))
    assert(facetNames(running.path("run").get("facets")) == Set("processing_engine", "invaract_run"))
    assert(facetNames(running.path("job").get("facets")) == Set("jobType"))
    assert(m.openRuns == 1)
    val List(end) = closed(m)
    assert(end.get("eventType").asText() == "COMPLETE" && end.path("run").get("runId") == start.path("run").get("runId"))
    val totals = end.path("run").path("facets").get("invaract_run")
    assert((totals.get("checksPassed").asLong, totals.get("checksFailed").asLong, totals.get("violations").asLong, totals.get("writes").asLong) == ((1L, 0L, 0L, 0L)))
    assert(running.path("run").path("facets").get("invaract_run").get("checksPassed") == null, "totals only on the terminal event")
    assert(m.openRuns == 0)
  }

  test("the output's facets: schema with nested fields, storage, contract verdict, assertions, lifecycle") {
    val output = published(mapper(), check(outputSchema = nestedOutput))(1).get("outputs").get(0)
    val fields = output.path("facets").path("schema").get("fields")
    assert(fields.size == 3)
    assert(fields.get(0).get("name").asText() == "id" && fields.get(0).get("type").asText() == "bigint" && fields.get(0).get("ordinal_position").asInt == 1)
    val nested = fields.get(2)
    assert(nested.get("type").asText() == "struct<city:string>" && nested.get("fields").get(0).get("name").asText() == "city")
    assert(fields.get(0).get("fields") == null, "a scalar has no nested fields")
    assert(output.path("facets").path("storage").get("storageLayer").asText() == "default" && output.path("facets").path("storage").get("fileFormat").asText() == "parquet")
    val contract = output.path("facets").get("invaract_contract")
    assert(contract.get("contract").asText() == "pipe@1.0.0" && contract.get("status").asText() == "PASSED" && contract.get("dataset").asText() == "out")
    assert(contract.get("violations").size == 0)
    val assertions = output.path("outputFacets").path("dataQualityAssertions").get("assertions")
    assert(assertions.size == 1 && assertions.get(0).get("assertion").asText() == "invaract_contract" && assertions.get(0).get("success").asBoolean)
    assert(output.path("facets").path("lifecycleStateChange").get("lifecycleStateChange").asText() == "OVERWRITE")
  }

  test("the contract facet's fingerprint: overall, logic, version and the configuration, settings and all") {
    val validated: ContractValidationEvent = check(fingerprinting = true, configuration = Some(Set("timeZoneId=UTC", "evalMode=ANSI")))
    val fp = validated.fingerprints.get
    val facet = published(mapper(), validated)(1).get("outputs").get(0).path("facets").get("invaract_contract").get("fingerprint")
    assert(facet.get("value").asText() == fp.overall.value && facet.get("logic").asText() == fp.logic.get.value && facet.get("version").asInt == fp.version)
    val configuration = facet.get("configuration")
    assert(configuration.get("value").asText() == fp.configuration.get.fingerprint.value)
    assert(configuration.get("settings").elements().asScala.map(_.asText()).toList == List("evalMode=ANSI", "timeZoneId=UTC"))
    val unreported = published(mapper(), check(fingerprinting = true))(1).get("outputs").get(0).path("facets").get("invaract_contract").get("fingerprint")
    assert(unreported.get("configuration") == null, "an adapter that reports no configuration: none in the facet")
    val none = published(mapper(), check(fingerprinting = true, configuration = Some(Set.empty)))(1).get("outputs").get(0)
      .path("facets").get("invaract_contract").get("fingerprint").get("configuration")
    assert(none.get("settings").size == 0 && none.get("value").asText().nonEmpty, "a job no setting changes: an empty list, hashed")
    assert(facet.get("equivalent").asText() == fp.equivalent.get.value)
    val code = facet.get("code")
    assert(code.get("value").asText() == fp.code.get.fingerprint.value)
    assert(code.get("functions").elements().asScala.map(_.asText()).toList == fp.code.get.functions)
    assert(code.get("unidentified").elements().asScala.map(_.asText()).toList == fp.code.get.unidentified)
  }

  test("column lineage: each output column's source column in its input dataset, how it is derived") {
    val output = published(mapper(), check())(1).get("outputs").get(0)
    val fields = output.path("facets").path("columnLineage").get("fields")
    assert(fields.fieldNames().asScala.toList == List("id", "total"))
    val id = fields.get("id").get("inputFields").get(0)
    assert((id.get("namespace").asText(), id.get("name").asText(), id.get("field").asText()) == (("file", "/work/in/orders", "id")))
    assert(id.get("transformations").get(0).get("type").asText() == "DIRECT" && id.get("transformations").get(0).get("subtype").asText() == "IDENTITY")
    val total = fields.get("total").get("inputFields").get(0)
    assert(total.get("field").asText() == "amount" && total.get("transformations").get(0).get("subtype").asText() == "TRANSFORMATION")
  }

  test("column lineage of a filter, a join and a grouping: INDIRECT on the whole dataset") {
    val l = WriteLineage(LineageDataset("out/x"), Nil, plan = Some(groupedJoinPlan))
    val edges = l.columnLineage
    assert(edges.exists(e => e.field.isEmpty && e.transformation == LineageTransformation("INDIRECT", "FILTER") && e.source == LineageSource("in/a", "flag")))
    assert(edges.exists(e => e.field.isEmpty && e.transformation == LineageTransformation("INDIRECT", "JOIN") && e.source == LineageSource("in/b", "k")))
    assert(edges.exists(e => e.field.isEmpty && e.transformation == LineageTransformation("INDIRECT", "GROUP_BY") && e.source == LineageSource("in/a", "region")))
    val summed = edges.filter(_.field.contains("total"))
    assert(summed.map(_.transformation).distinct == List(LineageTransformation("DIRECT", "AGGREGATION", Some("SUM"))))
    assert(edges == edges.distinct, "no edge twice")
  }

  test("column lineage leaves out a source it cannot place, and is empty for a plan it cannot see into") {
    // two reads, an unqualified column: the IR attributes it to every read it could come from (ir.Lineage's own rule), each placed
    val ambiguous = Write(DatasetRef("out/x"), Project(Join(Read(DatasetRef("in/a")), Read(DatasetRef("in/b")), JoinType.Inner), List(NamedExpr("v", ColumnReference(ColumnRef("v"))))))
    assert(WriteLineage(LineageDataset("out/x"), Nil, plan = Some(ambiguous)).columnLineage.map(_.source) == List(LineageSource("in/a", "v"), LineageSource("in/b", "v")))
    val single = Write(DatasetRef("out/x"), Project(Read(DatasetRef("in/a")), List(NamedExpr("v", ColumnReference(ColumnRef("v"))))))
    assert(WriteLineage(LineageDataset("out/x"), Nil, plan = Some(single)).columnLineage.map(_.source) == List(LineageSource("in/a", "v")), "one read: an unqualified column is its")
    val unknownScope = Write(DatasetRef("out/x"), Project(Read(DatasetRef("in/a")), List(NamedExpr("v", ColumnReference(ColumnRef("v", Some("elsewhere")))))))
    assert(WriteLineage(LineageDataset("out/x"), Nil, plan = Some(unknownScope)).columnLineage.isEmpty, "a qualifier that is no read's")
    val opaque = Write(DatasetRef("out/x"), UnknownPlan("job code", "Python", List(Read(DatasetRef("in/a")))))
    assert(WriteLineage(LineageDataset("out/x"), Nil, plan = Some(opaque)).columnLineage.isEmpty)
    assert(WriteLineage(LineageDataset("out/x"), Nil).columnLineage.isEmpty)
    val output = published(mapper(), check(plan = Write(DatasetRef("out/report"), UnknownPlan("job code", "Python", List(Read(DatasetRef(orders)))), Some("parquet"), Some("overwrite"))))(1).get("outputs").get(0)
    assert(!facetNames(output.get("facets")).contains("columnLineage"), "no column lineage is published rather than an empty one")
  }

  test("columnLineage.nestedFields: a field read out of a struct is named by its path, copied; off, the struct, computed") {
    val nested = Write(DatasetRef("out/report"), Project(Read(DatasetRef(orders)), List(NamedExpr("id", col("id")),
      NamedExpr("total", StructField(StructField(col("amount"), "money"), "cents")))), Some("parquet"), Some("overwrite"))
    def total(s: OpenLineageSettings) = {
      val input = published(mapper(s), check(plan = nested))(1).get("outputs").get(0).path("facets").path("columnLineage").get("fields").get("total").get("inputFields").get(0)
      (input.get("field").asText(), input.get("transformations").get(0).get("subtype").asText())
    }
    assert(total(settings.copy(columnLineageNestedFields = true)) == (("amount.money.cents", "IDENTITY")))
    assert(total(settings) == (("amount", "TRANSFORMATION")))
    val lineage = WriteLineage(LineageDataset("out/x"), Nil, plan = Some(nested))
    assert(lineage.columnLineage(nestedFields = false) == lineage.columnLineage)
    assert(lineage.columnLineage(nestedFields = true).map(_.source.field) == List("id", "amount.money.cents"))
    assert(WriteLineage(LineageDataset("out/x"), Nil).columnLineage(nestedFields = true).isEmpty, "no plan, no lineage")
  }

  private def schemaOf(names: String*) = Some(LogicalSchema(names.toList.map(n => LogicalField(n, StringType))))

  test("a read whose columns the adapter reported gives a column only a name it has; one without a schema, any") {
    val ambiguous = Write(DatasetRef("out/x"), Project(Join(Read(DatasetRef("in/a")), Read(DatasetRef("in/b")), JoinType.Inner), List(NamedExpr("v", ColumnReference(ColumnRef("v"))))))
    def sources(inputs: List[LineageDataset]) = WriteLineage(LineageDataset("out/x"), inputs, plan = Some(ambiguous)).columnLineage.map(_.source)
    assert(sources(List(LineageDataset("in/a", schema = schemaOf("k")), LineageDataset("in/b", schema = schemaOf("v")))) == List(LineageSource("in/b", "v")))
    assert(sources(List(LineageDataset("in/a", schema = schemaOf("k")), LineageDataset("in/b"))) == List(LineageSource("in/b", "v")), "b's columns unknown: it may have v")
    assert(sources(List(LineageDataset("in/a"), LineageDataset("in/b"))) == List(LineageSource("in/a", "v"), LineageSource("in/b", "v")))
  }

  test("only the columns the write has get lineage, when its columns are known (a MERGE's source has others), ignoring case") {
    val plan = Write(DatasetRef("out/x"), Project(Read(DatasetRef("in/a")), List(
      NamedExpr("id", ColumnReference(ColumnRef("id", Some("in/a")))), NamedExpr("extra", ColumnReference(ColumnRef("extra", Some("in/a")))))))
    def fields(written: Option[LogicalSchema]) = WriteLineage(LineageDataset("out/x", schema = written), Nil, plan = Some(plan)).columnLineage.flatMap(_.field).distinct
    assert(fields(schemaOf("ID")) == List("id"))
    assert(fields(None) == List("id", "extra"), "columns unknown: every column the plan names")
    assert(fields(schemaOf("id", "extra")) == List("id", "extra"))
  }

  test("a MERGE, UPDATE or DELETE lists the table it changes among its inputs; any other write does not; never twice") {
    val merge = Some(com.invaract.verification.MutationClassification.Unverifiable(com.invaract.verification.MutationKind.Merge))
    def inputsOf(plan: Plan, rowMutation: Option[com.invaract.verification.MutationClassification]) =
      VerificationPipeline.lineageOf(contract, CheckedWrite(plan, List(orders -> inputSchema), goodOutput, caseSensitive = false, rowMutation, Set.empty)).get.inputs
    assert(inputsOf(goodPlan, merge).map(_.location) == List(orders, "out/report"))
    assert(inputsOf(goodPlan, merge).last.schema.contains(goodOutput), "the table as it is written")
    assert(inputsOf(goodPlan, None).map(_.location) == List(orders))
    val selfRead = Write(DatasetRef("out/report"), Project(Read(DatasetRef("out/report")), List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("out/report")))))))
    assert(inputsOf(selfRead, merge).map(_.location) == List("out/report"))
  }

  test("column lineage follows the write's lineage plan when it has one (a MERGE's clauses); its inputs stay the checked plan's") {
    val merge = Some(com.invaract.verification.MutationClassification.Unverifiable(com.invaract.verification.MutationKind.Merge))
    val clauses = Write(DatasetRef("out/report"), Project(Join(Read(DatasetRef("out/report")), Read(DatasetRef(orders)), JoinType.FullOuter),
      List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("out/report")))))))
    def lineage(lineagePlan: Option[Plan]) = VerificationPipeline.lineageOf(contract,
      CheckedWrite(goodPlan, List(orders -> inputSchema), goodOutput, caseSensitive = false, merge, Set.empty, lineagePlan = lineagePlan)).get
    assert(lineage(Some(clauses)).columnLineage.map(_.source) == List(LineageSource("out/report", "id")))
    assert(lineage(Some(clauses)).inputs.map(_.location) == List(orders, "out/report"), "the inputs: the checked plan's, and the table changed")
    assert(lineage(None).columnLineage.map(_.source.location).distinct == List(orders), "no lineage plan: the checked plan's")
    assert(lineage(Some(Project(Read(DatasetRef("x")), Nil))).columnLineage.map(_.source.location).distinct == List(orders),
      "a lineage plan that is not a write is not used")
    val created = CatalogIdentity(Some("iceberg"), Some("ice"), Some("/wh/db/report"), List("db"), Some("report"))
    assert(lineage(Some(goodPlan.copy(catalog = Some(created)))).output.catalog.flatMap(_.location).contains("/wh/db/report"),
      "the output's catalog is the lineage plan's: where a table the write creates is stored")
    assert(lineage(None).output.catalog.isEmpty)
  }

  test("the table a MERGE, UPDATE or DELETE changes, read back, is where lineage sees the output stored; any other read keeps its own") {
    val mutation = Some(com.invaract.verification.MutationClassification.Unverifiable(com.invaract.verification.MutationKind.Update))
    val stored = CatalogIdentity(Some("iceberg"), Some("ice"), Some("/wh/db/report"), List("db"), Some("report"))
    val byName = CatalogIdentity(Some("iceberg"), Some("ice"), None, List("db"), Some("report"))
    val selfRead = Write(DatasetRef("out/report"), Project(Join(Read(DatasetRef("out/report"), None, Some(byName)), Read(DatasetRef(orders)), JoinType.Inner),
      List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("out/report")))))), catalog = Some(byName))
    def inputs(rowMutation: Option[com.invaract.verification.MutationClassification], lineagePlan: Option[Plan]) =
      VerificationPipeline.lineageOf(contract, CheckedWrite(selfRead, List(orders -> inputSchema), goodOutput, caseSensitive = false, rowMutation, Set.empty,
        lineagePlan = lineagePlan)).get.inputs.map(i => i.location -> i.catalog.flatMap(_.location)).toMap
    val withStorage = Some(selfRead.copy(catalog = Some(stored)))
    assert(inputs(mutation, withStorage) == Map("out/report" -> Some("/wh/db/report"), orders -> None), "the table read back; another read untouched")
    assert(inputs(None, withStorage)("out/report").isEmpty, "a write that changes no rows: a read of its target is a read like any other")
    assert(inputs(mutation, None)("out/report").isEmpty, "no storage known: the read keeps its own catalog")
  }

  private val a = Read(DatasetRef("in/a"))
  private def av(name: String) = ColumnReference(ColumnRef(name, Some("in/a")))
  private def edgesOf(plan: Plan) = WriteLineage(LineageDataset("out/x"), Nil, plan = Some(Write(DatasetRef("out/x"), plan))).columnLineage

  test("a CASE WHEN's value is DIRECT, its test INDIRECT CONDITIONAL on that field; a window's spec INDIRECT WINDOW on its") {
    val cw = Conditional(List(Comparison(">", av("amount"), Literal(1, "int")) -> av("status")), None)
    val edges = edgesOf(Project(a, List(NamedExpr("size", cw))))
    assert(edges == List(
      ColumnLineageEdge(Some("size"), LineageSource("in/a", "status"), LineageTransformation("DIRECT", "TRANSFORMATION")),
      ColumnLineageEdge(Some("size"), LineageSource("in/a", "amount"), LineageTransformation("INDIRECT", "CONDITIONAL"))
    ))
    val w = Window(a, List(NamedExpr("rank", Function("row_number", Nil))), List(av("region")), List(SortOrder(av("amount"))))
    assert(edgesOf(Project(w, List(NamedExpr("rank", ColumnReference(ColumnRef("rank")))))) == List(
      ColumnLineageEdge(Some("rank"), LineageSource("in/a", "amount"), LineageTransformation("INDIRECT", "WINDOW")),
      ColumnLineageEdge(Some("rank"), LineageSource("in/a", "region"), LineageTransformation("INDIRECT", "WINDOW"))
    ))
  }

  test("a sort is INDIRECT SORT on the whole output; a filter on a computed column is on what it was computed from") {
    val doubled = Project(a, List(NamedExpr("x", Arithmetic("*", List(av("amount"), Literal(2, "int")))), NamedExpr("id", av("id"))))
    val edges = edgesOf(Project(Sort(Filter(doubled, Comparison(">", ColumnReference(ColumnRef("x")), Literal(1, "int"))), List(SortOrder(av("id")))), List(NamedExpr("id", ColumnReference(ColumnRef("id"))))))
    assert(edges.filter(_.field.isEmpty) == List(
      ColumnLineageEdge(None, LineageSource("in/a", "id"), LineageTransformation("INDIRECT", "SORT")),
      ColumnLineageEdge(None, LineageSource("in/a", "amount"), LineageTransformation("INDIRECT", "FILTER"))
    ))
  }

  test("each source is typed as it reaches the column: a union copying one and computing another, or one both ways") {
    val b = Read(DatasetRef("in/b"))
    def bv(name: String) = ColumnReference(ColumnRef(name, Some("in/b")))
    def typesOf(branches: Plan*) = edgesOf(Project(Union(branches.toList), List(NamedExpr("v", ColumnReference(ColumnRef("v"))))))
      .map(e => s"${e.source.location}.${e.source.field} ${e.transformation.subtype}").toSet
    val copied = Project(a, List(NamedExpr("v", av("x"))))
    assert(typesOf(copied, Project(b, List(NamedExpr("v", Arithmetic("+", List(bv("y"), Literal(1, "int"))))))) ==
      Set("in/a.x IDENTITY", "in/b.y TRANSFORMATION"))
    assert(typesOf(copied, Project(a, List(NamedExpr("v", Arithmetic("*", List(av("x"), Literal(2, "int"))))))) ==
      Set("in/a.x IDENTITY", "in/a.x TRANSFORMATION"), "copied by one branch, computed by the other: both")
    assert(typesOf(copied, Project(b, List(NamedExpr("v", AggregateCall("sum", bv("y"), distinct = false))))) ==
      Set("in/a.x IDENTITY", "in/b.y AGGREGATION"), "an aggregated branch: AGGREGATION for its source")
    assert(typesOf(copied, Project(b, List(NamedExpr("v", bv("y"))))) == Set("in/a.x IDENTITY", "in/b.y IDENTITY"))
  }

  test("a hash of a column is masking; the same column also passed in the clear is not") {
    val hashed = Function("sha2", List(av("email"), Literal(256, "int")))
    assert(edgesOf(Project(a, List(NamedExpr("h", hashed)))).map(_.transformation) == List(LineageTransformation("DIRECT", "TRANSFORMATION", masking = true)))
    assert(edgesOf(Project(a, List(NamedExpr("h", Function("concat", List(hashed, av("email"))))))).map(_.transformation.masking) == List(false))
    // the read's reported columns are id and amount (the fixture's input schema)
    val output = published(mapper(), check(plan = Write(DatasetRef("out/report"), Project(Read(DatasetRef(orders)), List(
      NamedExpr("h", Function("md5", List(ColumnReference(ColumnRef("amount", Some(orders)))))),
      NamedExpr("e", ColumnReference(ColumnRef("amount", Some(orders))))
    )), Some("parquet"), Some("overwrite")), outputSchema = Cols(("h", StringType, true), ("e", IntegerType, true))))(1).get("outputs").get(0)
    val fields = output.path("facets").path("columnLineage").get("fields")
    assert(fields.get("h").get("inputFields").get(0).get("transformations").get(0).get("masking").asBoolean)
    assert(!fields.get("e").get("inputFields").get(0).get("transformations").get(0).get("masking").asBoolean)
  }

  test("one input field per source column, carrying every way it reaches the field, in dataset then field order") {
    val cw = Conditional(List(Comparison("=", ColumnReference(ColumnRef("amount", Some(orders))), Literal(1, "int")) -> ColumnReference(ColumnRef("amount", Some(orders)))),
      Some(ColumnReference(ColumnRef("id", Some(orders)))))
    val output = published(mapper(), check(plan = Write(DatasetRef("out/report"), Project(Read(DatasetRef(orders)), List(NamedExpr("s", cw))), Some("parquet"), Some("overwrite")),
      outputSchema = Cols(("s", IntegerType, true))))(1).get("outputs").get(0)
    val inputs = output.path("facets").path("columnLineage").get("fields").get("s").get("inputFields")
    assert(inputs.size == 2)
    assert(inputs.get(0).get("field").asText() == "amount" && inputs.get(1).get("field").asText() == "id")
    val amount = inputs.get(0).get("transformations").elements().asScala.map(t => s"${t.get("type").asText()}/${t.get("subtype").asText()}").toList
    assert(amount == List("DIRECT/TRANSFORMATION", "INDIRECT/CONDITIONAL"))
    assert(inputs.get(1).get("transformations").size == 1)
  }

  test("a UDF's output is a TRANSFORMATION said to be opaque") {
    val udf = Write(DatasetRef("out/x"), Project(Read(DatasetRef("in/a")), List(NamedExpr("h", UDF(Some("hash"), List(ColumnReference(ColumnRef("v", Some("in/a")))))))))
    assert(WriteLineage(LineageDataset("out/x"), Nil, plan = Some(udf)).columnLineage.map(_.transformation) ==
      List(LineageTransformation("DIRECT", "TRANSFORMATION", Some("opaque: a function Invaract cannot see into"))))
  }

  test("a refused check: RUNNING with the violation and errorMessage, and the run FAILs") {
    val m = mapper()
    val events = published(m, check(outputSchema = Cols(("id", LongType, false))))
    val running = events(1)
    val output = running.get("outputs").get(0)
    val contract = output.path("facets").get("invaract_contract")
    assert(contract.get("status").asText() == "FAILED" && contract.get("violations").size >= 1)
    val violation = contract.get("violations").get(0)
    assert(violation.get("type").asText() == "MISSING_OUTPUT_FIELD" && violation.get("column").asText() == "total" && violation.has("remediation"))
    val assertions = output.path("outputFacets").path("dataQualityAssertions").get("assertions").elements().asScala.toList
    assert(assertions.head.get("success").asBoolean == false)
    assert(assertions.exists(a => a.get("assertion").asText() == "missing_output_field" && a.get("column").asText() == "total" && !a.get("success").asBoolean))
    val error = running.path("run").path("facets").get("errorMessage")
    assert(error.get("message").asText().startsWith("contract pipe@1.0.0 refused the write: [MISSING_OUTPUT_FIELD]") && error.get("programmingLanguage").asText() == "Scala")
    val List(end) = closed(m)
    assert(end.get("eventType").asText() == "FAIL")
    assert(end.path("run").path("facets").get("invaract_run").get("checksFailed").asLong == 1)
  }

  test("an assertion succeeds only for what is shown: a guaranteed rule, never an unproven one, and a broken one is an error") {
    import com.invaract.verification.DataQualityVerdict._
    def assertion(result: DataQualityCheckResult) = {
      val output = published(mapper(), check().copy(dataQuality = List(result)))(1).get("outputs").get(0)
      val List(_, one) = output.path("outputFacets").path("dataQualityAssertions").get("assertions").elements().asScala.toList
      assert(one.get("assertion").asText() == ">= 0" && one.get("column").asText() == "total" && !one.has("name"))
      (one.get("success").asBoolean, one.get("severity").asText(), one.get("description").asText())
    }
    val rule = DataQualityCheckResult("total", ">= 0", Guaranteed)
    assert(assertion(rule.copy(reason = Some("why"), guaranteedBy = Some("job"))) == ((true, "error", "statically Guaranteed by the job's code: why")))
    assert(assertion(rule.copy(reason = Some("why"), guaranteedBy = Some("input"), inputs = List("orders.a", "orders.b"))) ==
      ((true, "error", "statically Guaranteed by what the contract declares of orders.a, orders.b, which is trusted: why")))
    assert(assertion(rule.copy(verdict = NotGuaranteed, reason = Some("why"))) ==
      ((false, "warn", "statically NotGuaranteed, so not shown to hold or to be broken: why")))
    assert(assertion(rule.copy(verdict = NotStaticallyVerifiable)) == ((false, "warn", "statically NotStaticallyVerifiable, so not shown to hold or to be broken")))
    assert(assertion(rule.copy(verdict = Violated, reason = Some("why"))) == ((false, "error", "statically Violated: why")))
  }

  test("a rule the job's code guarantees and the contract does not declare is an assertion of its own, named as one") {
    val event = check().copy(
      dataQuality = List(DataQualityCheckResult("id", "NOT NULL", DataQualityVerdict.Guaranteed)),
      undeclaredRules = List(GuaranteedRule("total", "{ type: range, gte: 1 }"), GuaranteedRule("total", "nullable: false"))
    )
    val m = mapper()
    def undeclared(e: JsonNode) = e.get("outputs").get(0).path("outputFacets").path("dataQualityAssertions").get("assertions").elements().asScala.toList
      .filter(a => a.has("name") && a.get("name").asText() == "invaract_undeclared_rule")
    val running = published(m, event)(1)
    assert(undeclared(running).map(a => (a.get("assertion").asText(), a.get("column").asText(), a.get("success").asBoolean, a.get("severity").asText())) ==
      List(("{ type: range, gte: 1 }", "total", true, "warn"), ("nullable: false", "total", true, "warn")))
    assert(undeclared(running).head.get("description").asText() == "the job's code guarantees it; contract pipe@1.0.0 does not declare it")
    assert(undeclared(closed(m).head).size == 2, "the run's last event keeps them")
    assert(undeclared(published(mapper(), check())(1)).isEmpty)
  }

  test("a JobSummaryEvent ends the run it summarizes, FAIL when it counts a failed check; a summary of an unknown run is nothing") {
    val m = mapper()
    published(m, check())
    assert(published(m, JobSummaryEvent(1, 1, 0, 0, 10, 2L, Map.empty, job = Some(job.copy(runId = Some("other"))))).isEmpty)
    assert(m.openRuns == 1)
    val ended = published(m, JobSummaryEvent(1, 1, 1, 1, 10, 2L, Map.empty, job = Some(job)))
    assert(types(ended) == List("FAIL") && m.openRuns == 0)
    assert(published(mapper(), JobSummaryEvent(0, 0, 0, 0, 0, 1L, Map.empty, job = Some(job))).isEmpty)
  }

  test("a completed write: RUNNING with its statistics, version and lifecycle") {
    val write = WriteEvent(Some("pipe@1.0.0"), "s3a://bucket/out/report", Some("delta"), Some("overwrite"),
      List(WriteFieldInfo("id", "bigint", nullable = false)), 3L, Map.empty, rowCount = Some(10), bytesWritten = Some(2048), fileCount = Some(2),
      deltaVersion = Some(7), job = Some(job))
    val running = published(mapper(), write)(1)
    val output = running.get("outputs").get(0)
    assert((output.get("namespace").asText(), output.get("name").asText()) == (("s3://bucket", "out/report")))
    val stats = output.path("outputFacets").get("outputStatistics")
    assert((stats.get("rowCount").asLong, stats.get("size").asLong, stats.get("fileCount").asLong) == ((10L, 2048L, 2L)))
    assert(output.path("facets").path("version").get("datasetVersion").asText() == "7")
    assert(output.path("facets").path("storage").get("storageLayer").asText() == "delta")
    assert(output.path("facets").path("schema").get("fields").get(0).get("type").asText() == "bigint")
    val iceberg = published(mapper(), write.copy(format = Some("iceberg"), deltaVersion = None, icebergSnapshotId = Some(99L), rowCount = None, bytesWritten = None, fileCount = None, saveMode = Some("append")))(1)
    val out = iceberg.get("outputs").get(0)
    assert(out.path("facets").path("version").get("datasetVersion").asText() == "99" && !facetNames(out.get("outputFacets")).contains("outputStatistics"))
    assert(!facetNames(out.get("facets")).contains("lifecycleStateChange"), "an append changes no lifecycle state")
    val totals = closed({ val m = mapper(); published(m, write); m }).head.path("run").path("facets").get("invaract_run")
    assert(totals.get("writes").asLong == 1)
  }

  test("lifecycle: overwrite is OVERWRITE; create, error and errorIfExists are CREATE; others none") {
    def lifecycle(mode: String) = {
      val o = published(mapper(), check(plan = goodPlan.copy(saveMode = Some(mode))))(1).get("outputs").get(0)
      Option(o.path("facets").get("lifecycleStateChange")).map(_.get("lifecycleStateChange").asText())
    }
    assert(lifecycle("Overwrite").contains("OVERWRITE"))
    assert(List("create", "error", "errorIfExists").forall(lifecycle(_).contains("CREATE")))
    assert(lifecycle("append").isEmpty && lifecycle("ignore").isEmpty)
  }

  test("catalog tables: symlinks and catalog facets") {
    val catalog = CatalogIdentity(Some("iceberg"), Some("prod"), Some("s3://wh/db/t"), List("db"), Some("t"))
    val plan = goodPlan.copy(dataset = DatasetRef("s3://wh/db/t/data"), catalog = Some(catalog))
    val output = published(mapper(), check(plan = plan))(1).get("outputs").get(0)
    val link = output.path("facets").path("symlinks").get("identifiers").get(0)
    assert((link.get("namespace").asText(), link.get("name").asText(), link.get("type").asText()) == (("s3://wh", "db.t", "TABLE")))
    val c = output.path("facets").get("catalog")
    assert((c.get("framework").asText(), c.get("name").asText()) == (("iceberg", "prod")))
    assert(!c.has("warehouseUri") && !c.has("metadataUri"), "a table's own location is neither the catalog's warehouse nor its service")
    val inWarehouse = published(mapper(), check(plan = plan.copy(catalog = Some(catalog.copy(warehouse = Some("s3://wh/"))))))(1).get("outputs").get(0)
    assert(inWarehouse.path("facets").path("catalog").get("warehouseUri").asText() == "s3://wh/")
    val viaMetastore = published(mapper(), check(plan = plan.copy(catalog = Some(catalog.copy(technology = Some("hive"),
      location = Some("thrift://meta:9083"), warehouse = Some("s3://wh"))))))(1).get("outputs").get(0)
    assert(viaMetastore.path("facets").path("catalog").get("metadataUri").asText() == "thrift://meta:9083")
    assert(viaMetastore.path("facets").path("symlinks").get("identifiers").get(0).get("namespace").asText() == "hive://meta:9083",
      "a metastore names the table before the warehouse does")
    val bare = published(mapper(), check(plan = goodPlan.copy(dataset = DatasetRef("db.t"), catalog = Some(catalog.copy(location = None)))))(1).get("outputs").get(0)
    assert(bare.get("name").asText() == "db.t" && !facetNames(bare.get("facets")).contains("symlinks"), "a dataset named by its table needs no symlink to itself")
    val stored = published(mapper(), check(plan = goodPlan.copy(dataset = DatasetRef("db.t"), catalog = Some(catalog))))(1).get("outputs").get(0)
    assert((stored.get("namespace").asText(), stored.get("name").asText()) == (("s3://wh", "db/t")), "a table whose catalog says where it is stored: named by that")
    assert(stored.path("facets").path("symlinks").get("identifiers").get(0).get("name").asText() == "db.t", "its table, as a symlink")
  }

  test("run and job identity: a deterministic UUID per engine and run, the job's name from jobName, jobId, name or contract") {
    val a = published(mapper(), check())(0).path("run").get("runId").asText()
    assert(a == published(mapper(), check())(0).path("run").get("runId").asText(), "the same run is the same id, from any process")
    assert(a == OpenLineageMapper.runUuid("spark", "app-1"))
    assert(OpenLineageMapper.runUuid("spark", "app-2") != a && OpenLineageMapper.runUuid("beam", "app-1") != a)
    assert(java.util.UUID.fromString(a).version == 5 && java.util.UUID.fromString(a).variant == 2)
    // RFC 4122 version 5 of "invaract:<engine>:<run>" in the URL namespace, as Python's uuid.uuid5 computes it
    assert(OpenLineageMapper.runUuid("x", "y") == "c3cef2ba-db3b-5736-bfcc-1ec79ef4f4d7")
    assert(a == "a619078b-3773-5341-bab8-a20551d8b136")
    def name(s: OpenLineageSettings, j: Option[JobInfo]) = published(mapper(s), check(jobInfo = j))(0).path("job").get("name").asText()
    assert(name(settings.copy(jobName = Some("configured")), Some(job)) == "configured")
    assert(name(settings, Some(job)) == "orders_daily")
    assert(name(settings, Some(job.copy(jobId = None))) == "spark-app-name")
    assert(name(settings, Some(job.copy(jobId = None, name = None))) == "pipe@1.0.0")
    assert(name(settings, None) == "pipe@1.0.0")
  }

  test("processing_engine, invaract_run and parent run facets") {
    val parent = ParentRun("airflow", "dag.task", "01890b4c-bb6b-7a8c-8f5b-2a6c35dd2a0e")
    val facets = published(mapper(settings.copy(parent = Some(parent))), check())(0).path("run").get("facets")
    val engine = facets.get("processing_engine")
    assert((engine.get("name").asText(), engine.get("version").asText(), engine.get("openlineageAdapterVersion").asText()) == (("spark", "3.5.9", OpenLineageMapper.InvaractVersion)))
    val p = facets.get("parent")
    assert(p.path("run").get("runId").asText() == parent.runId && p.path("job").get("namespace").asText() == "airflow" && p.path("job").get("name").asText() == "dag.task")
    assert(!p.has("root"), "no root run known: none published")
    val withRoot = parent.copy(root = Some(ParentRun("airflow", "dag", "01890b4c-bb6b-7a8c-8f5b-2a6c35dd2a0f")))
    val rootFacet = published(mapper(settings.copy(parent = Some(withRoot))), check())(0).path("run").path("facets").path("parent").get("root")
    assert(rootFacet.path("run").get("runId").asText() == "01890b4c-bb6b-7a8c-8f5b-2a6c35dd2a0f")
    assert(rootFacet.path("job").get("namespace").asText() == "airflow" && rootFacet.path("job").get("name").asText() == "dag")
    val run = facets.get("invaract_run")
    assert(run.get("mode").asText() == "enforce" && run.get("invaractRunId").asText() == "app-1" && run.get("jobId").asText() == "orders_daily")
    assert(run.get("attributes").get("team").asText() == "orders")
    val bare = published(mapper(), check(jobInfo = None))(0).path("run").get("facets")
    assert(bare.get("processing_engine").get("name").asText() == "invaract" && bare.get("processing_engine").get("version").asText() == "unknown")
    assert(!bare.get("invaract_run").has("attributes") && !bare.get("invaract_run").has("jobId") && !bare.get("invaract_run").has("invaractRunId"))
  }

  test("the run's totals are on its terminal event only: checks passed and failed, violations, writes") {
    val m = mapper()
    val events = published(m, check(), check(outputSchema = Cols(("id", LongType, false))))
    assert(events.forall(e => !e.path("run").path("facets").get("invaract_run").has("checksPassed")), "START and RUNNING carry no totals")
    val totals = closed(m).head.path("run").path("facets").get("invaract_run")
    assert((totals.get("checksPassed").asLong, totals.get("checksFailed").asLong, totals.get("writes").asLong) == ((1L, 1L, 0L)))
    assert(totals.get("violations").asLong >= 1)
  }

  test("the contract assertion says whether the write kept to the contract or broke it") {
    def assertion(e: ContractValidationEvent) = published(mapper(), e)(1).get("outputs").get(0).path("outputFacets").path("dataQualityAssertions").get("assertions").get(0)
    val kept = assertion(check())
    assert(kept.get("success").asBoolean && kept.get("description").asText().contains("keeps to"))
    val broken = assertion(check(outputSchema = Cols(("id", LongType, false))))
    assert(!broken.get("success").asBoolean && broken.get("description").asText().contains("breaks"))
  }

  test("a Kafka topic and a Pub/Sub topic are named as the conventions name them, in every place a dataset is named") {
    val topic = "broker:9092/orders"
    val plan = Write(DatasetRef("projects/p/topics/out"), Project(Read(DatasetRef(topic)), List(NamedExpr("id", ColumnReference(ColumnRef("id", Some(topic)))))))
    val lineage = WriteLineage(LineageDataset("projects/p/topics/out", Some("pubsub")), List(LineageDataset(topic, Some("kafka"))), plan = Some(plan))
    val running = published(mapper(), check().copy(lineage = Some(lineage)))(1)
    def id(n: JsonNode) = (n.get("namespace").asText(), n.get("name").asText())
    assert(id(running.get("inputs").get(0)) == (("kafka://broker:9092", "orders")))
    val output = running.get("outputs").get(0)
    assert(id(output) == (("pubsub", "topic:p:out")), output.toString)
    assert(!output.path("facets").path("columnLineage").isMissingNode, output.toString)
    assert(id(output.path("facets").path("columnLineage").path("fields").path("id").path("inputFields").get(0)) == (("kafka://broker:9092", "orders")))
    val written = published(mapper(), WriteEvent(None, topic, Some("kafka"), None, Nil, 1L, Map.empty, job = Some(job)))(1)
    assert(id(written.get("outputs").get(0)) == (("kafka://broker:9092", "orders")))
  }

  test("only statistics a write reports are published, and one is enough for the facet") {
    val write = WriteEvent(None, "/out/x", None, None, Nil, 3L, Map.empty, job = Some(job))
    def stats(w: WriteEvent) = published(mapper(), w)(1).get("outputs").get(0).path("outputFacets").get("outputStatistics")
    assert(stats(write) == null)
    assert(stats(write.copy(rowCount = Some(5))).get("rowCount").asLong == 5 && !stats(write.copy(rowCount = Some(5))).has("size"))
    assert(stats(write.copy(bytesWritten = Some(9))).get("size").asLong == 9)
    assert(stats(write.copy(fileCount = Some(2))).get("fileCount").asLong == 2)
  }

  test("dataset-level lineage (filters, joins, groupings) is under columnLineage.dataset, only when there is some") {
    def lineage(plan: Plan) = published(mapper(), check(plan = plan))(1).get("outputs").get(0).path("facets").get("columnLineage")
    val grouped = lineage(groupedJoinPlan)
    assert(grouped.has("dataset") && grouped.get("dataset").size > 0 && grouped.get("fields").size > 0)
    val plain = WriteLineage(LineageDataset("out/x"), Nil, plan = Some(goodPlan)).columnLineage
    assert(lineage(goodPlan).has("dataset") == plain.exists(_.field.isEmpty))
    val onlyColumnLineage = published(mapper(settings.copy(disabledFacets = Set("columnLineage"))), check())(1).get("outputs").get(0).get("facets")
    assert(!facetNames(onlyColumnLineage).contains("columnLineage") && facetNames(onlyColumnLineage).contains("schema"))
  }

  test("failuresOnly holds at most MaxHeldEvents of a run; its terminal event is always published") {
    val m = mapper(settings.copy(failuresOnly = true))
    (1 to OpenLineageMapper.MaxHeldEvents + 5).foreach(i => assert(m.map(WriteEvent(None, s"/out/$i", None, None, Nil, 1L, Map.empty, job = Some(job))).isEmpty))
    val ended = m.map(JobSummaryEvent(0, 0, 1, 1, 0, 1L, Map.empty, job = Some(job)))
    assert(ended.size == OpenLineageMapper.MaxHeldEvents + 1)
    assert(types(ended.map(e => json.readTree(JsonText.render(e)))).last == "FAIL")
  }

  test("dry run with the write's lineage: its inputs, its output's schema and column lineage, the draft's status as the verdict") {
    val lineage = com.invaract.verification.DryRunReporting.lineage(contract, goodPlan, List(orders -> inputSchema), goodOutput)
    assert(lineage.isDefined)
    val inferred = ContractInferenceEvent(InferenceStatus.Inferred, None, Some("out/report"), Some("id: x"), None, Nil, Nil, None, job, 1L, Map.empty, lineage)
    val running = published(mapper(), inferred)(1)
    val input = running.get("inputs").get(0)
    assert((input.get("name").asText(), facetNames(input.get("facets"))) == (("/work/in/orders", Set("schema"))))
    val output = running.get("outputs").get(0)
    assert(output.get("name").asText() == "/work/out/report")
    assert(facetNames(output.get("facets")) == Set("schema", "storage", "columnLineage", "lifecycleStateChange", "invaract_contract"))
    assert(output.path("facets").path("invaract_contract").get("status").asText() == "DRY_RUN_INFERRED")
    assert(output.path("facets").path("columnLineage").get("fields").has("total"))
    assert(facetNames(output.get("outputFacets")).isEmpty, "a draft is no verdict: no assertions")
    assert(com.invaract.verification.DryRunReporting.lineage(contract, UnknownPlan("not a write"), Nil, goodOutput).isEmpty)
  }

  test("dry run: each inferred write is an output marked with the inference, and the dry-run summary ends the run") {
    val m = mapper()
    val inferred = ContractInferenceEvent(InferenceStatus.Inferred, None, Some("/data/out"), Some("id: x"), None, Nil, Nil, None, job, 1L, Map.empty)
    val events = published(m, inferred, inferred.copy(writeLocation = None))
    assert(types(events) == List("START", "RUNNING", "RUNNING"))
    val output = events(1).get("outputs").get(0)
    assert(output.get("name").asText() == "/data/out")
    val c = output.path("facets").get("invaract_contract")
    assert(c.get("status").asText() == "DRY_RUN_INFERRED" && c.get("dryRun").asBoolean)
    assert(events(1).path("run").path("facets").get("invaract_run").get("mode").asText() == "dryRun")
    assert(events(2).get("outputs").size == 0, "an inference with no location names no dataset")
    val end = published(m, DryRunSummaryEvent(Map("INFERRED" -> 1L), MergeStatus.Merged, None, Nil, job, 2L, Map.empty))
    assert(types(end) == List("COMPLETE") && m.openRuns == 0)
  }

  test("code scans publish nothing") {
    assert(mapper().map(CodeScanEvent(CodeScanStatus.Clean, CodeScanPhase.Start, "report", refused = false, "lint", Nil, Map.empty, Nil, 0L, Nil, 1L, 1L, None, Map.empty, job = Some(job))).isEmpty)
  }

  test("endOfRun: START, then the terminal event carrying every dataset seen, each once") {
    val m = mapper(settings.copy(emission = Emission.EndOfRun))
    assert(published(m, check(), check(), check(outputSchema = Cols(("id", LongType, false)))).isEmpty)
    val List(start, end) = closed(m)
    assert((start.get("eventType").asText(), end.get("eventType").asText()) == (("START", "FAIL")))
    assert(end.get("inputs").size == 1 && end.get("outputs").size == 1, "the same dataset is one node")
    assert(end.path("run").path("facets").has("errorMessage"))
    assert(OpenLineageSchema.errors(json.writeValueAsString(end)).isEmpty)
  }

  test("endOfRun: several refused writes are one error message, the last one's") {
    val m = mapper(settings.copy(emission = Emission.EndOfRun))
    def refusal(message: String) = ContractValidationEvent("pipe@1.0.0", "FAILED",
      List(com.invaract.verification.Violation("UNDECLARED_INPUT", message, "r")), 1L, Map.empty, job = Some(job))
    published(m, refusal("the first"), refusal("the last"))
    val text = JsonText.render(m.closeAll().last)
    assert("\"errorMessage\"".r.findAllIn(text).size == 1, text)
    assert(text.contains("the last") && !text.contains("the first"), text)
  }

  private def bounded(s: OpenLineageSettings) = new OpenLineageMapper(s, () => Instant.EPOCH, "/w", maxRunDatasets = 3)
  private def rows(location: String, n: Long) = WriteEvent(None, location, None, None, Nil, 1L, Map.empty, rowCount = Some(n), job = Some(job))
  private def outputs(event: JsonNode) =
    event.get("outputs").elements().asScala.map(o => o.get("name").asText() -> o.path("outputFacets").path("outputStatistics").get("rowCount").asLong).toList

  test("a run that writes somewhere new for ever keeps the first maxRunDatasets of it for its end, and reports the rest as it goes") {
    val m = bounded(settings)
    val running = published(m, (1 to 5).map(i => rows(s"/out/$i", i)) :+ rows("/out/2", 20): _*).tail
    assert(running.flatMap(outputs) == List("/out/1" -> 1L, "/out/2" -> 2L, "/out/3" -> 3L, "/out/4" -> 4L, "/out/5" -> 5L, "/out/2" -> 20L))
    val end = terminal(m)
    assert(outputs(end) == List("/out/1" -> 1L, "/out/2" -> 20L, "/out/3" -> 3L), "one it already keeps is still brought up to date")
    assert(end.path("run").path("facets").get("invaract_run").get("writes").asLong == 6L)
  }

  test("inputs and outputs both count towards maxRunDatasets, and a full run's lineage no longer grows") {
    val m = bounded(settings)
    published(m, checkOf(amount), rows("/out/2", 2)) // in/orders, out/report, /out/2: full
    published(m, checkOf(amount, extra = List("note" -> ColumnReference(ColumnRef("id", Some(orders))))))
    val lineage = terminal(m).get("outputs").get(0).path("facets").path("columnLineage").get("fields")
    assert(names(lineage) == List("id", "total"))
  }

  test("endOfRun: a full run's later writes are published as they happen, its START first and once") {
    val m = bounded(settings.copy(emission = Emission.EndOfRun))
    assert(published(m, (1 to 3).map(i => rows(s"/out/$i", i)): _*).isEmpty)
    assert(types(published(m, rows("/out/4", 4), rows("/out/5", 5))) == List("START", "RUNNING", "RUNNING"))
    val List(end) = closed(m)
    assert(end.get("eventType").asText() == "COMPLETE" && outputs(end).map(_._1) == List("/out/1", "/out/2", "/out/3"))
  }

  test("failuresOnly: a full run that has not failed still publishes nothing") {
    for (emission <- List(Emission.EndOfRun, settings.emission)) {
      val m = bounded(settings.copy(emission = emission, failuresOnly = true))
      assert(published(m, (1 to 5).map(i => rows(s"/out/$i", i)): _*).isEmpty && m.closeAll().isEmpty)
    }
  }

  // --- the run's terminal event carries the run's datasets ---------------------------------------------------------

  /** The run's terminal event, held to the OpenLineage schema. */
  private def terminal(m: OpenLineageMapper): JsonNode = {
    val List(end) = m.closeAll()
    val text = JsonText.render(end)
    assert(OpenLineageSchema.errors(text).isEmpty, OpenLineageSchema.errors(text).mkString("\n") + "\n" + text)
    json.readTree(text)
  }

  private def names(node: JsonNode): List[String] = node.fieldNames().asScala.toList
  private def subtypes(inputField: JsonNode): Set[String] =
    inputField.get("transformations").elements().asScala.map(t => s"${t.get("type").asText()}/${t.get("subtype").asText()}").toSet
  private def inputField(fields: JsonNode, column: String, source: String): JsonNode =
    fields.get(column).get("inputFields").elements().asScala.find(_.get("field").asText() == source).orNull

  private val written = WriteEvent(Some("pipe@1.0.0"), "out/report", Some("parquet"), Some("overwrite"),
    List(WriteFieldInfo("id", "bigint", nullable = false)), 3L, Map.empty, rowCount = Some(10), job = Some(job))

  test("the terminal event carries every dataset the run reported, a check's lineage kept when its write's row counts follow") {
    val m = mapper()
    published(m, check(), written)
    val end = terminal(m)
    assert(end.get("eventType").asText() == "COMPLETE")
    assert(end.get("inputs").size == 1 && end.get("inputs").get(0).get("name").asText() == "/work/in/orders")
    assert(end.get("outputs").size == 1, "one dataset, reported twice, is one node")
    val output = end.get("outputs").get(0)
    assert(names(output.path("facets").path("columnLineage").get("fields")) == List("id", "total"), "the check's lineage, which the write's report lacks")
    assert(output.path("facets").has("invaract_contract"), "a facet only the earlier report has is kept")
    assert(output.path("facets").path("schema").get("fields").size == 1, "a facet both have is the later report's")
    assert(output.path("outputFacets").path("outputStatistics").get("rowCount").asLong == 10L)
    assert(output.path("outputFacets").has("dataQualityAssertions"))
  }

  test("a run with nothing reported ends with no datasets") {
    val m = mapper()
    published(m, JobSummaryEvent(0, 0, 0, 0, 0, 1L, Map.empty, job = Some(job)))
    assert(m.closeAll().isEmpty, "no run was begun")
    val begun = mapper()
    published(begun, written.copy(location = "out/other"))
    assert(terminal(begun).get("inputs").size == 0)
  }

  /** A write of `out/report` whose `total` is `value` and that keeps the rows `filter` holds, with `extra` columns. */
  private def checkOf(value: Expr, filter: Option[Expr] = None, extra: List[(String, Expr)] = Nil): ContractValidationEvent = {
    val read: Plan = Read(DatasetRef(orders))
    val rows = filter.fold(read)(f => Filter(read, f))
    val columns = List(NamedExpr("id", ColumnReference(ColumnRef("id", Some(orders)))), NamedExpr("total", value)) ++ extra.map { case (n, e) => NamedExpr(n, e) }
    val schema = LogicalSchema(goodOutput.fields ++ extra.map { case (n, _) => LogicalField(n, LongType) })
    check(plan = Write(DatasetRef("out/report"), Project(rows, columns), Some("parquet"), Some("overwrite")), outputSchema = schema)
  }

  private val amount: Expr = ColumnReference(ColumnRef("amount", Some(orders)))
  private val positive: Expr = Comparison(">", amount, Literal(0, "int"))

  test("the terminal event's column lineage is every write's to the dataset: each column, each source, each way") {
    val m = mapper()
    published(m, checkOf(Arithmetic("*", List(amount, Literal(2, "int")))),
      checkOf(amount, Some(positive), List("note" -> ColumnReference(ColumnRef("id", Some(orders))))))
    val lineage = terminal(m).get("outputs").get(0).path("facets").get("columnLineage")
    assert(names(lineage.get("fields")) == List("id", "note", "total"), "both writes' columns, by name as on every event")
    assert(subtypes(inputField(lineage.get("fields"), "total", "amount")) == Set("DIRECT/TRANSFORMATION", "DIRECT/IDENTITY"))
    assert(lineage.get("fields").get("total").get("inputFields").size == 1, "one input field per source")
    assert(subtypes(inputField(lineage.get("fields"), "note", "id")) == Set("DIRECT/IDENTITY"))
    val dataset = lineage.get("dataset")
    assert(dataset.size == 1 && dataset.get(0).get("field").asText() == "amount" && subtypes(dataset.get(0)) == Set("INDIRECT/FILTER"),
      "the whole output's lineage of the one write that has it")
  }

  test("the same write twice is its lineage once; with no whole-output lineage, the terminal event has none") {
    val m = mapper()
    published(m, check(), check())
    val lineage = terminal(m).get("outputs").get(0).path("facets").get("columnLineage")
    assert(inputField(lineage.get("fields"), "total", "amount").get("transformations").size == 1, "a transformation once")
    assert(!lineage.has("dataset"))
    assert(lineage.get("_producer").asText() == OpenLineageMapper.Producer)
  }

  test("the terminal event's merged lineage is held to columnLineage.maxFields, as every event's is") {
    val m = mapper(settings.copy(columnLineageMaxFields = 2))
    published(m, check(), checkOf(amount, extra = List("zone" -> ColumnReference(ColumnRef("id", Some(orders))))))
    assert(names(terminal(m).get("outputs").get(0).path("facets").path("columnLineage").get("fields")) == List("id", "total"))
  }

  test("with column lineage switched off, the terminal event has none either") {
    val m = mapper(settings.copy(disabledFacets = Set("columnLineage")))
    published(m, check(), check())
    assert(!terminal(m).get("outputs").get(0).path("facets").has("columnLineage"))
  }

  test("merged: a later report's entries and facets win, an earlier one's are kept, in the earlier one's order") {
    val a = JsonText.obj("namespace" -> "file", "name" -> "/out", "facets" -> JsonText.obj("schema" -> "old", "storage" -> "s"),
      "outputFacets" -> JsonText.obj("stats" -> 1))
    val b = JsonText.obj("namespace" -> "file", "name" -> "/new", "facets" -> JsonText.obj("version" -> "7", "schema" -> "new"))
    val merged = OpenLineageMapper.merged(a, b)
    assert(merged.entries.map(_._1) == List("namespace", "name", "facets", "outputFacets"))
    assert(merged.entries.toMap.apply("name") == "/new")
    assert(merged.entries.toMap.apply("outputFacets") == JsonText.obj("stats" -> 1), "an entry only the earlier report has")
    assert(merged.entries.toMap.apply("facets") == JsonText.obj("schema" -> "new", "storage" -> "s", "version" -> "7"))
    assert(OpenLineageMapper.merged(a, JsonText.obj("facets" -> "x")).entries.toMap.apply("facets") == "x", "only two facet sets are merged")
  }

  test("withFacet sets a facet, replaces it, or removes it") {
    val o = JsonText.obj("name" -> "/out", "facets" -> JsonText.obj("schema" -> 1, "columnLineage" -> 2))
    assert(OpenLineageMapper.withFacet(o, "columnLineage", Some("columnLineage" -> 3)) == JsonText.obj("name" -> "/out", "facets" -> JsonText.obj("schema" -> 1, "columnLineage" -> 3)))
    assert(OpenLineageMapper.withFacet(o, "columnLineage", None) == JsonText.obj("name" -> "/out", "facets" -> JsonText.obj("schema" -> 1)))
    assert(OpenLineageMapper.withFacet(o, "storage", Some("storage" -> 4)).entries.toMap.apply("facets") == JsonText.obj("schema" -> 1, "columnLineage" -> 2, "storage" -> 4))
  }

  // --- columnLineage.datasetLineageEnabled --------------------------------------------------------------------------

  private val grouped: ContractValidationEvent = checkOf(amount, Some(positive), List("note" -> Literal(1, "int")))

  test("by default the sources that shape the whole output are the whole output's, not each column's") {
    val lineage = published(mapper(), grouped)(1).get("outputs").get(0).path("facets").get("columnLineage")
    assert(lineage.get("dataset").size == 1)
    assert(inputField(lineage.get("fields"), "id", "amount") == null)
    assert(!lineage.get("fields").has("note"), "a literal column has no lineage of its own")
  }

  test("datasetLineageEnabled=false: every column of the output gets the sources that shape the whole output, and the whole output none") {
    val lineage = published(mapper(settings.copy(columnLineageDatasetLineage = false)), grouped)(1).get("outputs").get(0).path("facets").get("columnLineage")
    assert(!lineage.has("dataset"))
    val fields = lineage.get("fields")
    assert(names(fields) == List("id", "note", "total"))
    assert(subtypes(inputField(fields, "id", "amount")) == Set("INDIRECT/FILTER"))
    assert(subtypes(inputField(fields, "id", "id")) == Set("DIRECT/IDENTITY"), "a column's own lineage is kept")
    assert(subtypes(inputField(fields, "total", "amount")) == Set("DIRECT/IDENTITY", "INDIRECT/FILTER"))
    assert(subtypes(inputField(fields, "note", "amount")) == Set("INDIRECT/FILTER"), "a column of the schema with no lineage of its own")
  }

  test("datasetLineageEnabled=false, the output's columns unknown: each column with lineage gets them; with none, they stay the whole output's") {
    val plan = Write(DatasetRef("out/x"), Project(Filter(Read(DatasetRef("in/a")), ColumnReference(ColumnRef("flag", Some("in/a")))),
      List(NamedExpr("c", Literal(1, "int")), NamedExpr("v", ColumnReference(ColumnRef("v", Some("in/a")))))))
    def lineageOf(p: Plan, schema: Option[LogicalSchema]) = {
      val l = WriteLineage(LineageDataset("out/x", schema = schema), List(LineageDataset("in/a")), plan = Some(p))
      val inferred = ContractInferenceEvent(InferenceStatus.Inferred, None, Some("out/x"), None, None, Nil, Nil, None, job, 1L, Map.empty, Some(l))
      published(mapper(settings.copy(columnLineageDatasetLineage = false)), inferred)(1).get("outputs").get(0).path("facets").get("columnLineage")
    }
    val unknown = lineageOf(plan, None)
    assert(names(unknown.get("fields")) == List("v") && !unknown.has("dataset"))
    assert(subtypes(inputField(unknown.get("fields"), "v", "flag")) == Set("INDIRECT/FILTER"))
    val onlyLiteral = Write(DatasetRef("out/x"), Project(Filter(Read(DatasetRef("in/a")), ColumnReference(ColumnRef("flag", Some("in/a")))), List(NamedExpr("c", Literal(1, "int")))))
    val none = lineageOf(onlyLiteral, None)
    assert(names(none.get("fields")).isEmpty && none.get("dataset").get(0).get("field").asText() == "flag", "no column to give them to")
    val known = lineageOf(onlyLiteral, Some(Cols(("c", IntegerType, false))))
    assert(names(known.get("fields")) == List("c") && !known.has("dataset"))
  }

  test("failuresOnly: a run with no refused write publishes nothing; one with a refusal publishes all of it") {
    val clean = mapper(settings.copy(failuresOnly = true))
    assert(published(clean, check(), check()).isEmpty && closed(clean).isEmpty)
    val refused = mapper(settings.copy(failuresOnly = true))
    assert(published(refused, check(), check(outputSchema = Cols(("id", LongType, false)))).isEmpty)
    assert(types(closed(refused)) == List("START", "RUNNING", "RUNNING", "FAIL"))
  }

  test("facets.disabled leaves facets out; schema.maxFields and columnLineage.maxFields bound them") {
    val m = mapper(settings.copy(disabledFacets = Set("schema", "columnLineage", "invaract_contract", "processing_engine", "jobType", "errorMessage", "dataQualityAssertions")))
    val running = published(m, check(outputSchema = Cols(("id", LongType, false))))(1)
    val output = running.get("outputs").get(0)
    assert(facetNames(output.get("facets")) == Set("storage", "lifecycleStateChange"))
    assert(facetNames(output.get("outputFacets")).isEmpty)
    assert(facetNames(running.path("run").get("facets")) == Set("invaract_run") && facetNames(running.path("job").get("facets")).isEmpty)
    val bounded = published(mapper(settings.copy(schemaMaxFields = 1, columnLineageMaxFields = 1)), check())(1).get("outputs").get(0)
    assert(bounded.path("facets").path("schema").get("fields").size == 1)
    assert(bounded.path("facets").path("columnLineage").get("fields").size == 1)
    val none = published(mapper(settings.copy(schemaMaxFields = 0)), check())(1).get("outputs").get(0)
    assert(!facetNames(none.get("facets")).contains("schema"), "no fields at all is no schema facet")
  }

  test("a completed write reported after its run's end is dropped; a new check under the same key is a new run with its own id") {
    val m = mapper()
    val late = WriteEvent(None, "/out/x", None, None, Nil, 1L, Map.empty, job = Some(job))
    def ids(events: List[JsonText.Obj]) = events.map(e => json.readTree(JsonText.render(e))).map(n => n.get("eventType").asText() -> n.path("run").get("runId").asText())
    val first = OpenLineageMapper.runUuid("spark", "app-1")
    assert(ids(m.map(check())) == List("START" -> first, "RUNNING" -> first))
    assert(ids(m.endRun(Some(job))) == List("COMPLETE" -> first))
    assert(m.map(late).isEmpty && m.openRuns == 0, "the ended run is not reopened by its own write's report")
    val second = OpenLineageMapper.runUuid("spark", "app-1#1")
    assert(ids(m.map(check())) == List("START" -> second, "RUNNING" -> second) && second != first)
    assert(ids(m.endRun(Some(job))) == List("COMPLETE" -> second))
    assert(ids(m.map(check())).head == ("START" -> OpenLineageMapper.runUuid("spark", "app-1#2")), "and a third")
    val inferred = ContractInferenceEvent(InferenceStatus.Inferred, None, Some("/out/x"), None, None, Nil, Nil, None, job.copy(runId = Some("dry")), 1L, Map.empty)
    m.map(inferred); m.endRun(Some(job.copy(runId = Some("dry"))))
    assert(ids(m.map(inferred)).head == ("START" -> OpenLineageMapper.runUuid("spark", "dry#1")), "a dry run's new inference is a new run too")
    assert(types(published(m, late.copy(job = Some(job.copy(runId = Some("another")))))) == List("START", "RUNNING"), "other runs go on")
  }

  test("the ended runs remembered are bounded, the oldest forgotten first") {
    val m = new OpenLineageMapper(settings, () => Instant.EPOCH, "/w", maxOpenRuns = 1)
    def runOf(id: String) = WriteEvent(None, "/out/x", None, None, Nil, 1L, Map.empty, job = Some(job.copy(runId = Some(id))))
    (1 to 5).foreach { i => m.map(runOf(s"r$i")); m.endRun(Some(job.copy(runId = Some(s"r$i")))) }
    assert(m.map(runOf("r1")).nonEmpty, "beyond four times maxOpenRuns, the oldest ended run is forgotten")
    assert(m.map(runOf("r5")).isEmpty, "a recent one is not")
  }

  test("runs are kept apart, and at most maxOpenRuns stay open, the oldest giving way") {
    val m = new OpenLineageMapper(settings, () => Instant.EPOCH, "/w", maxOpenRuns = 2)
    published(m, check(jobInfo = Some(job.copy(runId = Some("r1")))), check(jobInfo = Some(job.copy(runId = Some("r2")))))
    assert(m.openRuns == 2)
    published(m, check(jobInfo = Some(job.copy(runId = Some("r3")))))
    assert(m.openRuns == 2)
    val ids = closed(m).map(_.path("run").get("runId").asText()).toSet
    assert(ids == Set(OpenLineageMapper.runUuid("spark", "r2"), OpenLineageMapper.runUuid("spark", "r3")))
  }

  test("a check with no lineage (an invalid contract) still publishes the run, naming no dataset") {
    val event = ContractValidationEvent("bad@1", "FAILED", List(com.invaract.verification.Violation("INVALID_CONTRACT", "m", "r")), 1L, Map.empty, job = Some(job))
    val running = published(mapper(), event)(1)
    assert(running.get("outputs").size == 0 && running.path("run").path("facets").has("errorMessage"))
  }

  test("storage layer: table formats are their own layer, files the default") {
    assert(OpenLineageMapper.storageLayer("Delta") == "delta" && OpenLineageMapper.storageLayer("iceberg") == "iceberg" && OpenLineageMapper.storageLayer("hudi") == "hudi")
    assert(OpenLineageMapper.storageLayer("parquet") == "default" && OpenLineageMapper.fileFormat("PARQUET") == "parquet")
  }

  test("the version Invaract publishes is the build's") {
    val sbt = scala.io.Source.fromFile(EventSchema.repoFile("verification-core/build.sbt")).mkString
    assert(sbt.contains("ThisBuild / version := \"" + OpenLineageMapper.InvaractVersion + "\""))
  }

  /** A check run through the real pipeline, returning the event it published. */
  private def check(plan: Plan = goodPlan, outputSchema: LogicalSchema = goodOutput, jobInfo: Option[JobInfo] = Some(job),
                    configuration: Option[Set[String]] = None, fingerprinting: Boolean = false): ContractValidationEvent = {
    val sink = new TestNotificationSink
    try VerificationPipeline.verifyWrite(contract, CheckedWrite(plan, List(orders -> inputSchema), outputSchema, caseSensitive = false, None, Set.empty,
      configuration = configuration), VerificationOptions(computeFingerprint = fingerprinting), Some(sink), None, None, jobInfo)
    catch { case _: ContractViolationException => () }
    sink.events.collect { case e: ContractValidationEvent => e }.head
  }
}

object OpenLineageMapperSpec {
  val orders = "in/orders"

  val contract: Contract = ContractParser.parse(
    """id: pipe
      |version: "1.0.0"
      |inputs:
      |  - name: src
      |    location: in/orders
      |    format: parquet
      |    schema:
      |      fields:
      |        - { name: id, type: long, required: true }
      |        - { name: amount, type: integer }
      |outputs:
      |  - name: out
      |    location: out/report
      |    format: parquet
      |    schema:
      |      fields:
      |        - { name: id, type: long, required: true }
      |        - { name: total, type: integer, required: true }
      |""".stripMargin
  )

  def Cols(fields: (String, com.invaract.contract.LogicalType, Boolean)*): LogicalSchema =
    LogicalSchema(fields.toList.map { case (n, t, nullable) => LogicalField(n, t, nullable) })

  val inputSchema: LogicalSchema = Cols(("id", LongType, false), ("amount", IntegerType, true))
  val goodOutput: LogicalSchema = Cols(("id", LongType, false), ("total", IntegerType, false))
  val nestedOutput: LogicalSchema = LogicalSchema(goodOutput.fields :+ LogicalField("address", StructType(List(LogicalField("city", StringType))), nullable = true))

  private def col(name: String) = ColumnReference(ColumnRef(name, Some(orders)))

  val goodPlan: Write = Write(
    DatasetRef("out/report"),
    Project(Read(DatasetRef(orders)), List(NamedExpr("id", col("id")), NamedExpr("total", Arithmetic("+", List(col("amount"), Literal(1, "int")))))),
    Some("parquet"),
    Some("overwrite")
  )

  val groupedJoinPlan: Write = {
    val a = ColumnRef("region", Some("in/a"))
    Write(DatasetRef("out/x"),
      Aggregate(
        Filter(
          Join(Read(DatasetRef("in/a")), Read(DatasetRef("in/b")), JoinType.Inner, Some(Comparison("=", ColumnReference(ColumnRef("k", Some("in/a"))), ColumnReference(ColumnRef("k", Some("in/b")))))),
          ColumnReference(ColumnRef("flag", Some("in/a")))
        ),
        List(ColumnReference(a)),
        List(NamedExpr("region", ColumnReference(a)), NamedExpr("total", AggregateCall("SUM", ColumnReference(ColumnRef("amount", Some("in/b"))))))
      ))
  }

  val job: JobInfo = JobInfo(runId = Some("app-1"), name = Some("spark-app-name"), jobId = Some("orders_daily"), engine = Some("spark"),
    engineVersion = Some("3.5.9"), attributes = Map("team" -> "orders"))
}
