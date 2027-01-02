// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import com.invaract.contract.MergeConflict._
import org.scalatest.funsuite.AnyFunSuite

class ContractDraftMergerTest extends AnyFunSuite {

  private def schema(fields: (String, String)*): Schema =
    Schema(fields.toList.map { case (n, t) => Field(n, t, required = true, nullable = true) })

  private val ordersSchema = schema("order_id" -> "integer", "amount" -> "integer")
  private val customersSchema = schema("customer_id" -> "string", "name" -> "string")
  private val productsSchema = schema("product_id" -> "integer")

  private def input(name: String, location: String, s: Schema, description: Option[String] = None) =
    Dataset(name, location, None, s, description = description)

  private def output(location: String, s: Schema, derivedFrom: Option[List[String]], name: String = "output") =
    Dataset(name, location, Some("parquet"), s, saveMode = Some("overwrite"), derivedFrom = derivedFrom)

  /** A draft as dry-run infers it: positional input names, one output naming what it read. */
  private def draft(inputs: List[Dataset], out: Dataset): Contract =
    Contract("inferred_contract", ContractVersion(0, 1, 0), "draft", inputs, List(out), Nil, Map.empty)

  private def merge(drafts: Contract*) = ContractDraftMerger.merge(drafts.toList, "merged", ContractVersion(1, 0, 0))

  private def notes(drafts: Contract*): List[String] =
    ContractDraftMerger.mergeRuns(List(drafts.toList), "merged", ContractVersion(1, 0, 0)).fold(c => fail(c.toString), _.notes)

  private def merged(drafts: Contract*): Contract = merge(drafts: _*) match {
    case Right(c)        => c
    case Left(conflicts) => fail(s"expected a merged contract, got: $conflicts")
  }

  // ---- the scenarios ----------------------------------------------------

  test("two writes sharing one input: one merged input, two outputs, each derivedFrom rewritten to it") {
    val a = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/a.parquet", ordersSchema, Some(List("input"))))
    val b = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/b.parquet", ordersSchema, Some(List("input"))))

    val c = merged(a, b)

    assert(c.inputs.map(i => i.name -> i.location) == List("orders" -> "/data/orders.parquet"))
    assert(c.outputs.map(o => o.name -> o.derivedFrom) == List("a" -> Some(List("orders")), "b" -> Some(List("orders"))))
    assert(c.id == "merged" && c.version == ContractVersion(1, 0, 0))
  }

  test("disjoint inputs: the union, and every output keeps naming only its own inputs") {
    val a = draft(
      List(input("input_1", "/data/orders.parquet", ordersSchema), input("input_2", "/data/customers.parquet", customersSchema)),
      output("/out/a.parquet", ordersSchema, Some(List("input_1", "input_2")))
    )
    val b = draft(List(input("input", "/data/products.parquet", productsSchema)), output("/out/b.parquet", productsSchema, Some(List("input"))))

    val c = merged(a, b)

    assert(c.inputs.map(_.name) == List("orders", "customers", "products"))
    assert(c.outputs.map(o => o.name -> o.derivedFrom) == List("a" -> Some(List("orders", "customers")), "b" -> Some(List("products"))))
    assert(c.inputsFor(c.outputs(1)).map(_.name) == List("products"))
  }

  test("conflicting schemas for the same input location are reported, not resolved to one of them") {
    val a = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/a.parquet", ordersSchema, Some(List("input"))))
    val changed = schema("order_id" -> "long", "amount" -> "integer")
    val b = draft(List(input("input", "/data/orders.parquet", changed)), output("/out/b.parquet", ordersSchema, Some(List("input"))))

    merge(a, b) match {
      case Left(List(InputSchemaConflict(loc, schemas))) =>
        assert(loc == "/data/orders.parquet")
        assert(schemas == List(ordersSchema, changed))
      case other => fail(s"expected exactly one InputSchemaConflict, got: $other")
    }
  }

  test("a location read with a null allowed once, and with a column once, is one input that asks for neither") {
    val strict = Schema(List(Field("id", "integer", required = true, nullable = false)))
    val lax = Schema(List(Field("id", "integer", required = true, nullable = true), Field("region", "string", required = true, nullable = false)))
    val a = draft(List(input("input", "/data/x.parquet", strict)), output("/out/a.parquet", ordersSchema, Some(List("input"))))
    val b = draft(List(input("input", "/data/x.parquet", lax)), output("/out/b.parquet", ordersSchema, Some(List("input"))))
    val expected = List(Field("id", "integer", required = true, nullable = true), Field("region", "string", required = false, nullable = true))

    assert(merged(a, b).inputs.map(i => i.schema.fields -> i.required) == List(expected -> true))
    assert(merged(b, a).inputs.map(_.schema.fields) == List(expected))
    assert(notes(a, b) == List("input '/data/x.parquet' does not require 'region': not every read or write of it has it"))
  }

  test("writes that read nothing: outputs keep derivedFrom [] (never 'all inputs'), and the merged contract has no inputs") {
    val a = draft(Nil, output("/out/a.parquet", ordersSchema, Some(Nil)))
    val b = draft(Nil, output("/out/b.parquet", ordersSchema, Some(Nil)))

    val c = merged(a, b)

    assert(c.inputs.isEmpty)
    assert(c.outputs.map(_.derivedFrom) == List(Some(Nil), Some(Nil)))
  }

  test("a write that reads nothing beside one that does: each keeps its own mapping") {
    val a = draft(Nil, output("/out/a.parquet", ordersSchema, Some(Nil)))
    val b = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/b.parquet", ordersSchema, Some(List("input"))))

    val c = merged(a, b)

    assert(c.outputs.map(o => o.name -> o.derivedFrom) == List("a" -> Some(Nil), "b" -> Some(List("orders"))))
  }

  // ---- outputs -----------------------------------------------------------

  test("two drafts writing one location are ONE output: schema must agree, derivedFrom is the union in merged-input order") {
    val a = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/x.parquet", ordersSchema, Some(List("input"))))
    val b = draft(List(input("input", "/data/customers.parquet", customersSchema)), output("/out/x.parquet", ordersSchema, Some(List("input"))))

    val c = merged(a, b)

    assert(c.outputs.size == 1)
    assert(c.outputs.head.derivedFrom == Some(List("orders", "customers")))
  }

  test("two writes to one location with different columns: one output that requires only the ones both write") {
    val a = draft(Nil, output("/out/x.parquet", ordersSchema, Some(Nil)))
    val b = draft(Nil, output("/out/x.parquet", schema("order_id" -> "integer", "note" -> "string", "by" -> "string"), Some(Nil)))

    assert(merged(a, b).outputs.head.schema.fields.map(f => f.name -> f.required) ==
      List("order_id" -> true, "amount" -> false, "note" -> false, "by" -> false))
    assert(notes(a, b) == List("output '/out/x.parquet' does not require 'amount', 'note', 'by': not every read or write of it has them"))
  }

  test("two writes to one location that give a column different types: an OutputSchemaConflict") {
    val other = schema("order_id" -> "string", "note" -> "string")
    val a = draft(Nil, output("/out/x.parquet", ordersSchema, Some(Nil)))
    val b = draft(Nil, output("/out/x.parquet", other, Some(Nil)))

    assert(merge(a, b) == Left(List(OutputSchemaConflict("/out/x.parquet", List(ordersSchema, other)))))
    val nested = Schema(List(Field("order_id", "integer", required = true, properties = List(Field("x", "long")))))
    assert(merge(a, draft(Nil, output("/out/x.parquet", nested, Some(Nil)))).isLeft, "its nested fields are part of its type")
  }

  test("a write whose columns are not known leaves the output's columns undeclared") {
    val a = draft(Nil, output("/out/x.parquet", ordersSchema, Some(Nil)))
    val b = draft(Nil, output("/out/x.parquet", Schema(Nil), Some(Nil)))
    assert(merged(a, b).outputs.head.schema == Schema(Nil) && merged(b, a).outputs.head.schema == Schema(Nil))
    assert(notes(a, b) == List("output '/out/x.parquet' declares no columns: the columns of some of its reads or writes are not known"))
    assert(notes(b, b).isEmpty)
  }

  test("what two writes to one location do differently is not declared, and said: format, save mode, catalog, type, CSV options") {
    def table(name: String) = Some(CatalogRequirement(required = true, table = Some(name)))
    val base = output("/out/x", ordersSchema, Some(Nil))
    val a = base.copy(format = Some("csv"), saveMode = Some("overwrite"), catalog = table("a"), datasetType = Some(DatasetType.DataAsset),
      csv = Some(CsvOptions(delimiter = Some(";"), header = Some(true), nullValue = Some("NA"))))
    val b = base.copy(format = Some("parquet"), saveMode = Some("append"), catalog = table("b"), datasetType = Some(DatasetType.Control),
      csv = Some(CsvOptions(header = Some(true), nullValue = Some(""))))
    val out = merged(draft(Nil, a), draft(Nil, b)).outputs.head

    assert((out.format, out.saveMode, out.catalog, out.datasetType) == ((None, None, None, None)))
    assert(out.csv == Some(CsvOptions(header = Some(true))), "an option one write left to the engine is a difference")
    assert(notes(draft(Nil, a), draft(Nil, b)) == List(
      "output '/out/x' declares no format: it differs (csv, parquet)",
      "output '/out/x' declares no saveMode: it differs (overwrite, append)",
      "output '/out/x' declares no csv delimiter, nullValue: not every read or write of it uses the same",
      "output '/out/x' declares no catalog: it differs (a, b)",
      "output '/out/x' declares no type: it differs (DATA_ASSET, CONTROL)"
    ))
    val same = merged(draft(Nil, a), draft(Nil, a.copy(format = Some("CSV"), saveMode = Some("OVERWRITE")))).outputs.head
    assert(same.copy(name = "output") == a, "nor is case a difference")
  }

  test("the writes of one run need what any of them does of an input; two runs what both do; and not a column one of them read the place without") {
    def reads(in: String, description: Option[String], fields: (String, Boolean)*) =
      draft(List(input("i", in, Schema(fields.toList.map { case (n, required) => Field(n, "long", required = required) }), description)), output("/o", schema("z" -> "long"), None))
    def needed(runs: List[Contract]*) = ContractDraftMerger.mergeRuns(runs.toList, "j", ContractVersion(1, 0, 0)).fold(c => fail(c.toString), identity)
      .contract.inputs.map(_.schema.fields.filter(_.required).map(_.name))
    val one = reads("/a", None, "x" -> true, "y" -> false, "z" -> false)
    val other = reads("/a/", Some("other"), "x" -> false, "y" -> true, "z" -> false)
    assert(needed(List(one, other)) == List(List("x", "y")))
    assert(needed(List(one), List(one, other)) == List(List("x")) && needed(List(one), List(other)) == List(Nil))
    assert(needed(List(one, reads("/a", None, "x" -> true, "y" -> true))) == List(List("x", "y")))
    assert(needed(List(one, reads("/a", None, "y" -> true, "z" -> false))) == List(List("y")), "x is not in every read")
    assert(needed(List(reads("/a", None, "x" -> true), reads("/b", None, "x" -> false))) == List(List("x"), Nil))

    val lacking = ContractDraftMerger.combined(List(reads("/a", None, "x" -> true, "y" -> false), reads("/a", None, "x" -> false, "w" -> true)).map(_.inputs.head)).get
    assert(lacking.description.contains("Observed: not every read of it has 'y', 'w'."))
    assert(lacking.schema.fields.map(f => f.name -> f.required) == List("x" -> true, "y" -> false, "w" -> false))
    val said = lacking.description.map("Observed: 'x' and more. " + _)
    assert(needed(List(reads("/a", said, "x" -> false, "y" -> false, "w" -> false), reads("/a", None, "x" -> true, "y" -> true, "w" -> true))) == List(List("x")))
    val whole = ContractDraftMerger.combined(List(reads("/a", None, "x" -> true), reads("/a", None, "x" -> true)).map(_.inputs.head)).get
    assert(whole.description.isEmpty)
  }

  test("partition keys and an overwrite's mode are declared only when every write to the location has the same") {
    def written(mode: Option[String], save: String, keys: String*) = draft(Nil, output("/out/x", Schema(List(
      Field("id", "long"), Field("day", "date"), Field("region", "string")
    ).map(f => if (keys.contains(f.name)) f.copy(partitioned = true, partitionKeyPosition = Some(keys.indexOf(f.name) + 1)) else f)), Some(Nil))
      .copy(partitionOverwriteMode = mode, saveMode = Some(save)))
    def out(drafts: Contract*) = { val o = merged(drafts: _*).outputs.head; (o.partitionKeys, o.partitionOverwriteMode) }
    val dynamic = Some(PartitionOverwriteModes.Dynamic)

    assert(out(written(dynamic, "overwrite", "day"), written(dynamic, "overwrite", "day")) == ((List("day"), dynamic)))
    assert(out(written(None, "append", "day"), written(dynamic, "overwrite", "day")) == ((List("day"), dynamic)), "an append has no overwrite mode")
    assert(out(written(None, "append", "day"), written(None, "append", "day")) == ((List("day"), None)))
    assert(out(written(None, "overwrite", "day"), written(dynamic, "overwrite", "day")) == ((Nil, None)))
    assert(out(written(None, "overwrite", "day"), written(None, "overwrite")) == ((Nil, None)))
    assert(out(written(None, "overwrite", "day", "region"), written(None, "overwrite", "region", "day")) == ((Nil, None)))
    assert(notes(written(None, "overwrite", "day"), written(dynamic, "overwrite", "day")) ==
      List("output '/out/x' declares no partition keys: it is overwritten in both partition modes (static, dynamic)"))
    assert(notes(written(None, "overwrite", "day", "region"), written(None, "overwrite")) ==
      List("output '/out/x' declares no partition keys: they differ (day, region; none)"))
    assert(merged(written(None, "overwrite", "day"), written(None, "overwrite")).outputs.head.schema.fields.forall(f => !f.partitioned && f.partitionKeyPosition.isEmpty))
  }

  test("an input one write to an output reads and another does not is not required; one every write reads is") {
    def appended(from: String*) = draft(from.toList.zipWithIndex.map { case (l, i) => input(s"i$i", l, ordersSchema) },
      output("/out/all", ordersSchema, Some(from.indices.map(i => s"i$i").toList)))
    val m = merged(appended("/in/us", "/in/rates"), appended("/in/de", "/in/rates"))

    assert(m.inputs.map(i => i.name -> i.required) == List("us" -> false, "rates" -> true, "de" -> false))
    assert(m.outputs.head.derivedFrom == Some(List("us", "rates", "de")) && m.outputs.head.required)
    assert(notes(appended("/in/us"), appended("/in/de")) == List(
      "input '/in/us' is not required: not every write derived from it reads it", "input '/in/de' is not required: not every write derived from it reads it"))
    val all = draft(List(input("input", "/in/us", ordersSchema)), output("/out/all", ordersSchema, None))
    assert(merged(all, appended("/in/de")).inputs.map(i => i.name -> i.required) == List("us" -> false, "de" -> false), "'all inputs' of a draft are its own")
    assert(!merged(draft(List(input("input", "/in/us", ordersSchema).copy(required = false)), output("/o", ordersSchema, Some(List("input"))))).inputs.head.required)
  }

  test("an input with another inside it is not required: a read of what is in both counts as a read of the inner one") {
    def reads(in: String) = Contract("d", ContractVersion(0, 1, 0), "draft", List(Dataset("input", in, None, Schema(Nil))),
      List(Dataset("output", s"/out/${in.length}", None, Schema(Nil), derivedFrom = Some(List("input")))), Nil, Map.empty)
    def required(in: String*) = ContractDraftMerger.mergeRuns(List(in.map(reads).toList), "j", ContractVersion(1, 0, 0)).fold(c => fail(c.toString), identity)
    val merged = required("/in", "/in/orders.csv", "/in2")
    assert(merged.contract.inputs.map(i => i.location -> i.required) == List("/in" -> false, "/in/orders.csv" -> false, "/in2" -> true))
    assert(merged.contract.outputs.map(_.derivedFrom) == List(Some(List("in", "orders")), Some(List("orders")), Some(List("in2"))), "what reads /in may read the file")
    assert(merged.notes.filter(_.contains("is not required")) == List(
      "input '/in' is not required: a read of what is in input 'orders' too counts as a read of that one",
      "input '/in/orders.csv' is not required: not every write derived from it reads it"))
    assert(required("/", "/in").contract.inputs.map(_.required) == List(false, false))
    assert(required("/in/a/b", "/in").contract.outputs.map(_.derivedFrom) == List(Some(List("b")), Some(List("b", "in"))), "however deep, whichever comes first")
  }

  test("over several runs, an output only some of them wrote is not required; within a run, every output is") {
    val daily = draft(Nil, output("/out/daily", ordersSchema, Some(Nil)))
    val monthly = draft(Nil, output("/out/monthly", ordersSchema, Some(Nil)))
    def runs(r: List[Contract]*) = ContractDraftMerger.mergeRuns(r.toList, "j", ContractVersion(0, 1, 0)).fold(c => fail(c.toString), identity)

    val three = runs(List(daily), Nil, List(daily, monthly), List(daily))
    assert(three.contract.outputs.map(o => o.name -> o.required) == List("daily" -> true, "monthly" -> false))
    assert(three.notes == List("output '/out/monthly' is not required: 1 of 3 runs wrote it"), "a run that drafted nothing is not counted")
    assert(runs(List(daily, monthly), List(monthly, daily)).contract.outputs.forall(_.required))
    assert(ContractDraftMerger.mergeRuns(List(Nil, Nil), "j", ContractVersion(0, 1, 0)) == Left(List(NoDrafts)))
  }

  test("two writes to one location keep the rules both have: a shared constraint, and no nulls only where neither allows them") {
    def range(gte: Int) = FieldConstraint(FieldConstraintType.Range, Map("gte" -> gte))
    def written(fields: Field*) = draft(Nil, output("/out/x.parquet", Schema(fields.toList), Some(Nil)))
    val a = written(Field("n", "long", nullable = false, constraints = List(range(0), range(5))), Field("s", "string", nullable = false))
    val b = written(Field("n", "long", nullable = false, constraints = List(range(5))), Field("s", "string"))
    val expected = List(Field("n", "long", nullable = false, constraints = List(range(5))), Field("s", "string"))
    assert(merged(a, b).outputs.map(_.schema.fields) == List(expected) && merged(b, a).outputs.map(_.schema.fields) == List(expected))
    assert(merge(a, written(Field("n", "integer"))).isLeft, "a type that differs is still a conflict")
  }

  test("one of the writes to a location saying 'all inputs' (derivedFrom None) makes the merged output 'all inputs'") {
    val a = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/x.parquet", ordersSchema, Some(List("input"))))
    val b = draft(Nil, output("/out/x.parquet", ordersSchema, None))

    assert(merged(a, b).outputs.head.derivedFrom.isEmpty)
  }

  // ---- naming and location identity ---------------------------------------

  test("names come from the location, not from the draft-local positional names or from which write read a dataset first") {
    val a = draft(
      List(input("input_1", "/data/customers.parquet", customersSchema), input("input_2", "/data/orders.parquet", ordersSchema)),
      output("/out/a.parquet", ordersSchema, Some(List("input_2")))
    )
    val b = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/b.parquet", ordersSchema, Some(List("input"))))

    val c = merged(a, b)

    assert(c.inputs.map(_.name) == List("customers", "orders"))
    assert(c.outputs.map(o => o.name -> o.derivedFrom) == List("a" -> Some(List("orders")), "b" -> Some(List("orders"))))
  }

  test("two different locations with the same basename get _2, _3 in order of appearance") {
    val a = draft(
      List(input("input_1", "/raw/orders.parquet", ordersSchema), input("input_2", "/curated/orders.parquet", ordersSchema)),
      output("/out/a.parquet", ordersSchema, Some(List("input_1", "input_2")))
    )
    val b = draft(List(input("input", "/other/orders.csv", ordersSchema)), output("/out/b.parquet", ordersSchema, Some(List("input"))))

    assert(merged(a, b).inputs.map(i => i.name -> i.location) ==
      List("orders" -> "/raw/orders.parquet", "orders_2" -> "/curated/orders.parquet", "orders_3" -> "/other/orders.csv"))
  }

  test("names are lower-cased and sanitized; catalog identifiers use their last dotted part; an empty result falls back to 'dataset'") {
    val a = draft(
      List(
        input("input_1", "/data/Daily Orders (v2).parquet", ordersSchema),
        input("input_2", "spark_catalog.default.Customers", customersSchema),
        input("input_3", "/data/.parquet", productsSchema)
      ),
      output("/out/Report-2024.parquet", ordersSchema, Some(List("input_1", "input_2", "input_3")))
    )

    val c = merged(a)

    assert(c.inputs.map(_.name) == List("daily_orders_v2", "customers", "dataset"))
    assert(c.outputs.head.name == "report_2024")
  }

  test("a dataset in a folder for each day is named after the folder that stays, and is one dataset") {
    def named(location: String) = merged(draft(Nil, output(location, ordersSchema, Some(Nil)))).outputs.head.name
    assert(named("/landing/{yyyy-MM-dd}") == "landing")
    assert(named("s3://b/out/dt={yyyyMMdd}/hr={HH}") == "out")
    assert(named("/daily/{yyyy}/{MM}/{dd}/orders_{yyyyMMdd}.csv") == "orders")
    assert(named("{yyyy-MM-dd}") == "dataset" && named("/{uuid}") == "dataset")
    assert(named("db.orders_{yyyyMMdd}") == "orders")
    assert(named("/out/dt=x") == "dt_x", "a folder that is always the same one is part of the name")
  }

  test("thousands of drafts merge in no time, and clashing names stay apart") {
    val drafts = (1 to 4000).toList.map(i => draft(List(input("input", s"/in/$i/orders", ordersSchema)), output(s"/out/$i/orders", ordersSchema, Some(List("input")))))
    val started = System.nanoTime
    val m = merged(drafts: _*)
    assert((System.nanoTime - started) / 1000000000L < 20)
    assert(m.outputs.map(_.name).distinct.size == 4000 && m.outputs(1).name == "orders_2" && m.outputs(3999).derivedFrom == Some(List("orders_4000")))
    val taken = List("/a/x", "/b/x", "/c/x_2", "/d/x").map(l => draft(Nil, output(l, ordersSchema, Some(Nil))))
    assert(merged(taken: _*).outputs.map(_.name) == List("x", "x_2", "x_2_2", "x_3"))
  }

  test("locations are compared normalized: file: prefix, backslashes and a trailing slash do not make a second input") {
    val a = draft(List(input("input", "file:/data/orders.parquet", ordersSchema)), output("/out/a.parquet", ordersSchema, Some(List("input"))))
    val b = draft(List(input("input", "\\data\\orders.parquet", ordersSchema)), output("/out/b.parquet", ordersSchema, Some(List("input"))))
    val c = draft(List(input("input", "/data/orders.parquet/", ordersSchema)), output("/out/c.parquet", ordersSchema, Some(List("input"))))

    val m = merged(a, b, c)

    assert(m.inputs.size == 1 && m.inputs.head.location == "file:/data/orders.parquet")
    assert(m.outputs.forall(_.derivedFrom == Some(List("orders"))))
  }

  test("a lone '/' keeps its slash when normalized (it is not turned into an empty location)") {
    val a = draft(List(input("input", "/", ordersSchema)), output("/out/a.parquet", ordersSchema, Some(List("input"))))
    assert(merged(a).inputs.map(_.name) == List("dataset"))
  }

  test("an input and an output may share a derived name (their name spaces are separate)") {
    val a = draft(List(input("input", "/data/orders.parquet", ordersSchema)), output("/out/orders.parquet", ordersSchema, Some(List("input"))))
    val c = merged(a)
    assert(c.inputs.map(_.name) == List("orders") && c.outputs.map(_.name) == List("orders"))
  }

  // ---- what else is merged ------------------------------------------------

  test("input descriptions: distinct ones, first-appearance order, space-separated; none stays None") {
    val a = draft(List(input("input", "/data/x.parquet", ordersSchema, Some("Observed: contributes."))), output("/out/a.parquet", ordersSchema, Some(List("input"))))
    val b = draft(List(input("input", "/data/x.parquet", ordersSchema, Some("Observed: referenced only in a Filter."))), output("/out/b.parquet", ordersSchema, Some(List("input"))))
    val c = draft(List(input("input", "/data/x.parquet", ordersSchema, Some("Observed: contributes."))), output("/out/c.parquet", ordersSchema, Some(List("input"))))
    val plain = draft(List(input("input", "/data/y.parquet", ordersSchema)), output("/out/d.parquet", ordersSchema, Some(List("input"))))

    val m = merged(a, b, c, plain)

    assert(m.inputs.map(_.description) == List(Some("Observed: contributes. Observed: referenced only in a Filter."), None))
  }

  test("a format or saveMode one draft does not give is not declared") {
    val a = draft(List(input("input", "/data/x.parquet", ordersSchema)), output("/out/x.parquet", ordersSchema, Some(List("input"))).copy(format = None, saveMode = None))
    val b = draft(List(input("input", "/data/x.parquet", ordersSchema).copy(format = Some("parquet"))), output("/out/x.parquet", ordersSchema, Some(List("input"))).copy(format = Some("delta"), saveMode = Some("append")))

    val m = merged(a, b)

    assert(m.inputs.head.format.isEmpty && merged(b, b).inputs.head.format == Some("parquet"))
    assert(m.outputs.head.format.isEmpty && m.outputs.head.saveMode.isEmpty)
    assert(merged(b, b).outputs.head.format == Some("delta") && merged(b, b).outputs.head.saveMode == Some("append"))
  }

  test("rules are unioned without duplicates; extensions and customRuleTypes keep the EARLIEST draft's value per key") {
    val rule = ContractRule("forbid_cross_join", Map.empty)
    val other = ContractRule("forbid_unconditional_delete", Map.empty)
    val a = draft(Nil, output("/out/a.parquet", ordersSchema, Some(Nil))).copy(
      rules = List(rule), extensions = Map("owner" -> "first", "team" -> "x"), customRuleTypes = Map("k" -> "A"), status = "active"
    )
    val b = draft(Nil, output("/out/b.parquet", ordersSchema, Some(Nil))).copy(
      rules = List(rule, other), extensions = Map("owner" -> "second"), customRuleTypes = Map("k" -> "B", "j" -> "C")
    )

    val m = merged(a, b)

    assert(m.rules == List(rule, other))
    assert(m.extensions == Map("owner" -> "first", "team" -> "x"))
    assert(m.customRuleTypes == Map("k" -> "A", "j" -> "C"))
    assert(m.status == "active", "the first draft's status")
  }

  // ---- refusals --------------------------------------------------------------

  test("no drafts: NoDrafts") {
    assert(merge() == Left(List(NoDrafts)))
    assert(NoDrafts.location.isEmpty && NoDrafts.message.nonEmpty)
  }

  test("a derivedFrom naming an input the draft does not declare is a MalformedDraft, with that draft's index") {
    val ok = draft(Nil, output("/out/a.parquet", ordersSchema, Some(Nil)))
    val bad = draft(List(input("input", "/data/x.parquet", ordersSchema)), output("/out/b.parquet", ordersSchema, Some(List("input", "ghost"))))

    merge(ok, bad) match {
      case Left(List(MalformedDraft(1, message))) => assert(message.contains("'ghost'") && message.contains("derivedFrom"))
      case other                                  => fail(s"expected one MalformedDraft(1, ...), got: $other")
    }
  }

  test("two inputs sharing a name inside one draft is a MalformedDraft") {
    val bad = draft(
      List(input("input", "/data/x.parquet", ordersSchema), input("input", "/data/y.parquet", ordersSchema)),
      output("/out/a.parquet", ordersSchema, None)
    )
    assert(merge(bad).left.exists(_.exists { case MalformedDraft(0, m) => m.contains("'input'"); case _ => false }))
  }

  test("an output-less result is reported as InvalidResult (it never returns a contract ContractValidator rejects)") {
    val noOutput = draft(Nil, output("/out/a.parquet", ordersSchema, Some(Nil))).copy(outputs = Nil)
    merge(noOutput) match {
      case Left(List(InvalidResult(message))) => assert(message.nonEmpty)
      case other                              => fail(s"expected an InvalidResult, got: $other")
    }
  }

  test("every conflict names its location, and the schema conflicts render a readable message") {
    val other = schema("order_id" -> "string", "amount" -> "integer")
    val a = draft(List(input("input", "/data/x.parquet", ordersSchema)), output("/out/x.parquet", ordersSchema, Some(List("input"))))
    val b = draft(List(input("input", "/data/x.parquet", other)), output("/out/x.parquet", other, Some(List("input"))))

    val conflicts = merge(a, b).left.getOrElse(fail("expected conflicts"))

    assert(conflicts.map(_.location) == List(Some("/data/x.parquet"), Some("/out/x.parquet")))
    assert(conflicts.forall(c => c.message.contains(c.location.get) && c.message.contains("different types of column 'order_id' (integer and string);")))
  }

  // ---- the result is a real contract -------------------------------------------

  test("the merged contract passes ContractValidator, is deterministic, and round-trips through ContractParser unchanged") {
    val a = draft(
      List(input("input_1", "/data/orders.parquet", ordersSchema, Some("Observed: contributes.")), input("input_2", "/data/customers.parquet", customersSchema)),
      output("/out/a.parquet", ordersSchema, Some(List("input_1", "input_2")))
    )
    val b = draft(List(input("input", "/data/products.parquet", productsSchema)), output("/out/b.parquet", productsSchema, Some(List("input"))))
    val c = draft(Nil, output("/out/c.parquet", ordersSchema, Some(Nil)))

    val m = merged(a, b, c)

    assert(ContractValidator.validate(m).errors.isEmpty)
    assert(merged(a, b, c) == m)
    assert(ContractParser.parse(ContractParser.write(m)) == m)
  }

  test("merges drafts exactly as dry-run prints them (parsed from YAML), and the result still parses and validates") {
    def yaml(inputLocation: String, outputLocation: String) =
      s"""id: inferred_contract
         |version: 0.1.0
         |status: draft
         |inputs:
         |- name: input
         |  location: $inputLocation
         |  schema:
         |    fields:
         |    - name: id
         |      type: integer
         |      required: true
         |      nullable: true
         |  description: 'Observed: contributes to at least one produced output column.'
         |outputs:
         |- name: output
         |  location: $outputLocation
         |  format: parquet
         |  schema:
         |    fields:
         |    - name: id
         |      type: integer
         |      required: true
         |      nullable: true
         |  saveMode: overwrite
         |  derivedFrom:
         |  - input
         |""".stripMargin
    val drafts = List(yaml("/data/in.csv", "/out/one.parquet"), yaml("/data/in.csv", "/out/two.parquet")).map(ContractParser.parse)

    val m = ContractDraftMerger.merge(drafts, "pipeline", ContractVersion(1, 0, 0)).getOrElse(fail("expected a merge"))

    assert(m.inputs.map(_.name) == List("in") && m.outputs.map(o => o.name -> o.derivedFrom) == List("one" -> Some(List("in")), "two" -> Some(List("in"))))
    assert(ContractValidator.validate(ContractParser.parse(ContractParser.write(m))).errors.isEmpty)
  }

  test("names that differ in case alone hold for both, whichever the engine takes them to be; one write with both says which") {
    def c(fields: Field*) = Contract("d", ContractVersion(0, 1, 0), "draft", Nil, List(Dataset("o", "/o", Some("parquet"), Schema(fields.toList))), Nil, Map.empty)
    val upper = Field("ID", "long", required = true, nullable = true)
    val lower = Field("id", "long", required = true, nullable = false, constraints = List(FieldConstraint("equals", Map("value" -> 1))))
    def merged(drafts: Contract*) = ContractDraftMerger.merge(drafts.toList, "m", ContractVersion(1, 0, 0)).right.map(_.outputs.head.schema.fields)
    assert(merged(c(upper), c(lower)) == Right(List(upper.copy(required = false), lower.copy(required = false, nullable = true, constraints = Nil))))
    assert(merged(c(upper), c(lower.copy(fieldType = "string"))).left.get.map(_.message).exists(_.contains("column 'id' (long and string)")))
    val both = c(upper, lower.copy(fieldType = "string"))
    assert(merged(both, c(upper)) == Right(List(upper, lower.copy(fieldType = "string", required = false, nullable = true))))
  }

  test("what one read or write does not say is not declared, with a note") {
    def c(format: Option[String], csv: Option[CsvOptions], mode: Option[String]) = {
      val in = Dataset("i", "/i", format, Schema(Nil), csv = csv)
      Contract("d", ContractVersion(0, 1, 0), "draft", List(in), List(in.copy(name = "o", location = "/o", saveMode = mode)), Nil, Map.empty)
    }
    val some = c(Some("csv"), Some(CsvOptions(header = Some(true))), Some("append"))
    val Right(MergedDrafts(merged, notes)) = ContractDraftMerger.mergeRuns(List(List(some, c(None, None, None))), "m", ContractVersion(1, 0, 0))
    assert((merged.inputs ++ merged.outputs).forall(d => d.format.isEmpty && d.csv.isEmpty && d.saveMode.isEmpty))
    assert(notes == List("input '/i' declares no format: it is not known of every read or write of it", "input '/i' declares no csv: it is not known of every read or write of it",
      "output '/o' declares no format: it is not known of every read or write of it", "output '/o' declares no saveMode: it is not known of every read or write of it",
      "output '/o' declares no csv: it is not known of every read or write of it"))
    assert(ContractDraftMerger.mergeRuns(List(List(some, some)), "m", ContractVersion(1, 0, 0)).right.get.notes.isEmpty)
  }

  test("the drafts' own names are kept when they are the job's, the first a location is given, and told apart when two locations share one") {
    def c(in: (String, String), out: (String, String)) = Contract("d", ContractVersion(0, 1, 0), "draft", List(Dataset(in._1, in._2, None, Schema(Nil))),
      List(Dataset(out._1, out._2, None, Schema(Nil), derivedFrom = Some(List(in._1)))), Nil, Map.empty)
    val drafts = List(c("orders" -> "/data/o.csv", "report" -> "/r"), c("other" -> "/data/o.csv", "report" -> "/r2"))
    def names(keep: Boolean) = {
      val m = ContractDraftMerger.mergeRuns(List(drafts), "m", ContractVersion(1, 0, 0), keep).right.get.contract
      (m.inputs.map(_.name), m.outputs.map(_.name), m.outputs.map(_.derivedFrom.get))
    }
    assert(names(keep = true) == ((List("orders"), List("report", "report_2"), List(List("orders"), List("orders")))))
    assert(names(keep = false) == ((List("o"), List("r", "r2"), List(List("o"), List("o")))))
  }

  // ---- what several drafts show that one does not

  private def mergedRuns(converts: Boolean = false)(runs: List[Contract]*): MergedDrafts =
    ContractDraftMerger.mergeRuns(runs.toList, "merged", ContractVersion(1, 0, 0), converts).fold(c => fail(c.toString), identity)
  private def from(in: String, out: String, s: Schema = ordersSchema, name: String = "output") =
    draft(List(input("input", in, s)), output(out, s, Some(List("input")), name))

  test("one write a tenant is one output, which a new tenant is in too") {
    val c = mergedRuns()(List("acme", "bolt", "core", "dyna").map(t => from("/in", s"/out/region=eu/tenant=$t/dt={yyyy-MM-dd}")))
    assert(c.contract.outputs.map(o => (o.name, o.location, o.derivedFrom)) == List(("region_eu", "/out/region=eu/tenant={any}/dt={yyyy-MM-dd}", Some(List("in")))))
    assert(c.notes == List("outputs '/out/region=eu/tenant=acme/dt={yyyy-MM-dd}', '/out/region=eu/tenant=bolt/dt={yyyy-MM-dd}', " +
      "'/out/region=eu/tenant=core/dt={yyyy-MM-dd}' and 1 more are declared as one, '/out/region=eu/tenant={any}/dt={yyyy-MM-dd}': " +
      "they have the same columns, and differ only in a partition's value"))
    // a run for each country, and inputs
    assert(mergedRuns()(List(from("/in/c=us", "/out/c=us")), List(from("/in/c=de", "/out/c=de"))).contract.inputs.map(_.location) == List("/in/c={any}"))
    val three = mergedRuns()(List("a", "b", "c").map(t => from("/in", s"/out/t=$t")))
    assert(three.notes.head.startsWith("outputs '/out/t=a', '/out/t=b', '/out/t=c' are declared as one"))
  }

  test("partition folders stay apart when one is all there is, or their columns or formats differ, or they are folders of other names") {
    def outputs(drafts: Contract*) = mergedRuns()(drafts.toList).contract.outputs.map(_.location)
    assert(outputs(from("/in", "/out/t=a")) == List("/out/t=a"))
    assert(outputs(from("/in", "/out/t=a"), from("/in2", "/out/t=b", customersSchema)) == List("/out/t=a", "/out/t=b"))
    assert(outputs(from("/in", "/out/t=a"), from("/in2", "/out/t=b", schema("order_id" -> "integer", "amount" -> "long"))) == List("/out/t=a", "/out/t=b"))
    assert(outputs(from("/in", "/out/orders"), from("/in", "/out/returns")) == List("/out/orders", "/out/returns"))
    assert(outputs(from("/in", "/out/t=a"), from("/in", "/out/u=b")) == List("/out/t=a", "/out/u=b") && outputs(from("/in", "/out/=a"), from("/in", "/out/=b")).size == 2)
    val csv = from("/in", "/out/t=b"); val asCsv = csv.copy(outputs = csv.outputs.map(_.copy(format = Some("csv"))))
    assert(outputs(from("/in", "/out/t=a"), asCsv) == List("/out/t=a", "/out/t=b"))
    // two pairs, each with columns of its own, at what would be one place
    val four = outputs(from("/in", "/out/t=a"), from("/in", "/out/t=b"), from("/in2", "/out/t=c", customersSchema), from("/in2", "/out/t=d", customersSchema))
    assert(four == List("/out/t=a", "/out/t=b", "/out/t=c", "/out/t=d"))
  }

  test("a location with another number every run is one, and so is what reads it back") {
    val c = mergedRuns()(List(from("s3://b1/in", "s3://b1/state/v17")), List(draft(List(input("input_1", "s3://b1/in", ordersSchema), input("input_2", "s3://b1/state/v17", ordersSchema)),
      output("s3://b1/state/v18", ordersSchema, Some(List("input_1", "input_2"))))))
    assert(c.contract.outputs.map(o => (o.name, o.location, o.required)) == List(("v", "s3://b1/state/v{number}", true)))
    assert(c.contract.inputs.map(i => i.location -> i.required) == List("s3://b1/in" -> true, "s3://b1/state/v{number}" -> false))
    assert(c.notes.head == "outputs 's3://b1/state/v17', 's3://b1/state/v18' are declared as one, 's3://b1/state/v{number}': no run has two of them, and they differ only in a number")
    assert(mergedRuns()(List(from("/in", "/out/7/v3/a1")), List(from("/in", "/out/8/v3/a22"))).contract.outputs.map(_.location) == List("/out/{number}/v3/a{number}"), "only the numbers that differ")
  }

  test("numbered locations stay apart when one run has two of them, their types differ, or the number is a host's") {
    def outputs(runs: List[Contract]*) = mergedRuns()(runs: _*).contract.outputs.map(_.location)
    val (one, two) = (from("/in", "/out/part1"), from("/in", "/out/part2"))
    assert(outputs(List(one, two)) == List("/out/part1", "/out/part2") && outputs(List(one, two), List(one)) == List("/out/part1", "/out/part2"))
    assert(outputs(List(one), List(one)) == List("/out/part1"))
    assert(outputs(List(one), List(from("/in2", "/out/part2", schema("order_id" -> "string")))) == List("/out/part1", "/out/part2"))
    assert(outputs(List(from("/in", "s3://b1/x")), List(from("/in", "s3://b2/x"))) == List("s3://b1/x", "s3://b2/x"))
    assert(outputs(List(from("/in", "jdbc:db1/T")), List(from("/in", "jdbc:db2/T"))) == List("jdbc:db1/T", "jdbc:db2/T"))
  }

  test("where the engine converts, a run with no value to tell a type by takes the columns the others saw; elsewhere the columns stay unknown") {
    def run(fields: Field*) = List(Contract("d", ContractVersion(0, 1, 0), "draft", Nil, List(Dataset("out", "/o", None, Schema(fields.toList))), Nil, Map.empty, Map.empty))
    val (z, a) = (Field("z", "long", required = true, nullable = false, constraints = List(FieldConstraint(FieldConstraintType.Range, Map("gte" -> 0)))), Field("a", "string", required = true))
    val (empty, full, more) = (run(), run(z, a), run(z.copy(fieldType = "double"), Field("b", "date", required = true)))
    def optional(f: Field, t: String) = Field(f.name, t, required = false, nullable = true)
    List(List(empty, full), List(full, empty)).foreach { runs =>
      assert(mergedRuns(converts = true)(runs: _*).contract.outputs.head.schema.fields == List(optional(z, "long"), optional(a, "string")))
    }
    assert(mergedRuns(converts = true)(empty, full, more).contract.outputs.head.schema.fields.map(f => f.name -> f.fieldType) == List("z" -> "double", "a" -> "string", "b" -> "date"))
    assert(mergedRuns(converts = true)(empty, empty).contract.outputs.head.schema.fields.isEmpty)
    assert(mergedRuns()(empty, full).contract.outputs.head.schema.fields.isEmpty)
  }

  test("where the engine converts, a column is declared as the widest number it was; elsewhere two types are a conflict") {
    def run(t: String) = List(from("/in", "/out", schema("n" -> t, "s" -> "string")))
    def types(all: String*) = mergedRuns(converts = true)(all.map(run): _*).contract.outputs.head.schema.fields.map(_.fieldType)
    assert(types("long", "double") == List("double", "string") && types("double", "integer", "float") == List("double", "string"))
    assert(types("integer", "long", "short") == List("long", "string") && types("float", "float") == List("float", "string"))
    assert(types("decimal(38,2)", "decimal(38,3)") == List("decimal(38,3)", "string") && types("decimal(5,2)", "decimal(6,1)") == List("decimal(7,2)", "string"))
    assert(mergedRuns(converts = true)(run("long"), run("double")).notes.last ==
      "column 'n' of output '/out' is declared double: it is double in one and long in another, and is converted to what the contract declares")
    List("string" -> "long", "decimal(5,2)" -> "long", "date" -> "timestamp").foreach { case (a, b) =>
      assert(ContractDraftMerger.mergeRuns(List(run(a), run(b)), "m", ContractVersion(1, 0, 0), keepNames = true).isLeft, s"$a $b")
    }
    assert(ContractDraftMerger.mergeRuns(List(run("long"), run("double")), "m", ContractVersion(1, 0, 0)).isLeft)
  }

  test("datasets a job calls by different names are different ones, wherever they are") {
    def outputs(a: String, b: String) = {
      val runs = List(List(from("/in", "/out/t=a/v1", name = a)), List(from("/in", "/out/t=b/v2", name = b)))
      mergedRuns(converts = true)(runs: _*).contract.outputs.map(o => o.name -> o.location)
    }
    assert(outputs("x", "y") == List("x" -> "/out/t=a/v1", "y" -> "/out/t=b/v2"))
    val numbered = mergedRuns(converts = true)(List(from("/in", "/out/v1", name = "x")), List(from("/in", "/out/v2", name = "y"))).contract.outputs
    assert(numbered.map(o => o.name -> o.location) == List("x" -> "/out/v1", "y" -> "/out/v2"))
    assert(mergedRuns(converts = true)(List(from("/in", "/out/v1", name = "x")), List(from("/in", "/out/v2", name = "x"))).contract.outputs.map(_.location) == List("/out/v{number}"))
  }

  test("a column only some writes have may be empty in the rows of the others") {
    val never = Field("more", "integer", required = true, nullable = false)
    val c = merged(from("/in", "/out"), from("/in", "/out", ordersSchema.copy(fields = ordersSchema.fields :+ never)))
    assert(c.outputs.head.schema.fields.last == never.copy(required = false, nullable = true))
  }
}
