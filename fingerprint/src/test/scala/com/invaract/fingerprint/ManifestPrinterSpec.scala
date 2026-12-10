// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** A manifest's subtrees rendered as code (`ManifestPrinter`), and every canonical tag named (`TagSchema`). */
class ManifestPrinterSpec extends AnyFunSuite {

  private val q = "s3://lake/orders"
  private def col(name: String, scope: String = q) = ColumnReference(ColumnRef(name, Some(scope)))
  private def lit(v: Any, t: String) = Literal(v, t)

  /** The column `v` computed by `e`, rendered from an all-literals manifest. */
  private def render(e: Expr, policy: LiteralPolicy = LiteralPolicy.All, level: String = "expression"): String = {
    val m = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(NamedExpr("v", e)))), None, None,
      Some(policy)).manifest.get
    new ManifestPrinter(m).render(m.roots(s"output/v/$level"))
  }

  test("a column's dataset is named without its file's format suffix; a read or write keeps the file's full name") {
    def named(location: String): String = {
      val m = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(location)),
        List(NamedExpr("v", col("amount", location))))), None, None, Some(LiteralPolicy.All)).manifest.get
      new ManifestPrinter(m).render(m.roots("output/v/expression")).stripSuffix(".amount")
    }
    assert(named("file:/data/orders.csv") == "orders")
    assert(named("/data/orders.CSV") == "orders")
    assert(named("/data/orders.json.gz") == "orders")
    assert(named("/data/orders.parquet/") == "orders")
    assert(named("/data/orders.v2") == "orders.v2", "only a format's suffix is left off")
    assert(named("/data/orders.csv.old") == "orders.csv.old")
    assert(named("/data/csv") == "csv")
    val m = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Read(DatasetRef("/data/orders.csv"))), None, None,
      Some(LiteralPolicy.All)).manifest.get
    assert(m.nodes.filter(_._2.tag.contains("Read")).keys.map(new ManifestPrinter(m).render).toSet == Set("read orders.csv"))
  }

  test("expressions read as code") {
    assert(render(Arithmetic("*", List(col("amount"), lit(BigDecimal("1.20"), "decimal(3,2)")))) == "orders.amount * 1.20")
    assert(render(Arithmetic("+", List(Arithmetic("*", List(col("a"), lit(2, "integer"))), lit(1L, "bigint")))) == "(orders.a * 2) + 1")
    assert(render(Comparison(">=", col("a"), lit(2.5, "double"))) == "orders.a >= 2.5")
    assert(render(BooleanExpr("AND", List(Comparison("=", col("a"), lit(true, "boolean")), BooleanExpr("NOT", List(Comparison("<", col("b"), lit(1.5f, "float"))))))) ==
      "orders.a = TRUE AND NOT (orders.b < 1.5)")
    assert(render(BooleanExpr("NOT", List(col("flag")))) == "NOT orders.flag")
    assert(render(Conditional(List(Comparison(">", col("a"), lit(1, "integer")) -> lit("big", "string")), Some(lit(null, "string")))) ==
      "CASE WHEN orders.a > 1 THEN 'big' ELSE NULL END")
    assert(render(Conditional(List(Comparison(">", col("a"), lit(1, "integer")) -> lit("it's", "string")), None)) == "CASE WHEN orders.a > 1 THEN 'it''s' END")
    assert(render(Function("LOWER", List(col("email")))) == "LOWER(orders.email)")
    assert(render(Cast(col("a"), "decimal(18,2)")) == "CAST(orders.a AS decimal(18,2))")
    assert(render(Alias("x", col("a"))) == "orders.a AS x")
    // a function's code is in the code level, not the expression's
    assert(render(UDF(Some("clean"), List(col("e")), Some("ScalaUDF"), Some("jvm:0123456789abcdef")), level = "code") == "clean(orders.e) [code jvm:0123456789ab…]")
    assert(render(UDF(Some("clean"), List(col("e")), Some("ScalaUDF"), Some("jvm:0123456789abcdef"))) == "clean(orders.e)")
    assert(render(UDF(None, List(col("e")), Some("PythonUDF"), Some("py:1")), level = "code") == "<anonymous>(orders.e) [code py:1]")
    assert(render(UDF(None, Nil, None)) == "<anonymous>()")
    assert(render(StructField(col("address"), "city")) == "orders.address.city")
    assert(render(StructConstruct(List("a" -> lit(1, "integer")))) == "STRUCT(a: 1)")
    assert(render(UnknownExpression("thing", "Weird", List(col("a")))) == "Weird(orders.a)")
    assert(render(lit(Array[Byte](1, 2), "binary")) == "0x0102")
    assert(render(lit(java.sql.Date.valueOf("2026-01-02"), "date")) == "2026-01-02")
    assert(render(ColumnReference(ColumnRef("bare", None))) == "orders.bare", "an unqualified reference resolves to the column it names")
  }

  test("a value the literal policy hides is written by its type") {
    assert(render(Comparison("=", col("s"), lit("paid", "string")), LiteralPolicy.Numeric) == "orders.s = <string>")
    assert(render(lit(42, "integer"), LiteralPolicy.NoLiterals) == "<integer>")
    assert(render(lit(null, "string"), LiteralPolicy.NoLiterals) == "NULL", "a null has no value to hide")
  }

  test("an aggregate column carries its keys; a window column its partitioning and ordering") {
    val agg = Write(DatasetRef("out"), Aggregate(Read(DatasetRef(q)), List(col("day")),
      List(NamedExpr("day", col("day")), NamedExpr("total", AggregateCall("SUM", col("amount"), distinct = true)))))
    val m = TransformationFingerprinter.fingerprint(agg, None, None, Some(LiteralPolicy.All)).manifest.get
    assert(new ManifestPrinter(m).render(m.roots("output/total/expression")) == "SUM(DISTINCT orders.amount) per (orders.day)")
    val win = Write(DatasetRef("out"), Project(Window(Read(DatasetRef(q)), List(NamedExpr("rn", Function("ROW_NUMBER", Nil))), List(col("id")),
      List(SortOrder(col("amount"), ascending = false))), List(NamedExpr("rn", ColumnReference(ColumnRef("rn", None))))))
    val w = TransformationFingerprinter.fingerprint(win, None, None, Some(LiteralPolicy.All)).manifest.get
    assert(new ManifestPrinter(w).render(w.roots("output/rn/expression")) == "ROW_NUMBER() OVER (PARTITION BY orders.id ORDER BY orders.amount DESC)")
    // keys whose order means nothing print alphabetically; an ordering's keys keep their order
    val keyed = Write(DatasetRef("out"), Project(Window(Read(DatasetRef(q)), List(NamedExpr("rn", Function("ROW_NUMBER", Nil))),
      List(col("zone"), col("day")), List(SortOrder(col("z"), ascending = true), SortOrder(col("a"), ascending = true))),
      List(NamedExpr("rn", ColumnReference(ColumnRef("rn", None))))))
    val k = TransformationFingerprinter.fingerprint(keyed, None, None, Some(LiteralPolicy.All)).manifest.get
    assert(new ManifestPrinter(k).render(k.roots("output/rn/expression")) ==
      "ROW_NUMBER() OVER (PARTITION BY orders.day, orders.zone ORDER BY orders.z ASC, orders.a ASC)")
    val grouped = Write(DatasetRef("out"), Aggregate(Read(DatasetRef(q)), List(col("zone"), col("day")),
      List(NamedExpr("n", AggregateCall("COUNT", col("id"))))))
    val g = TransformationFingerprinter.fingerprint(grouped, None, None, Some(LiteralPolicy.All)).manifest.get
    assert(new ManifestPrinter(g).render(g.roots("output/n/expression")) == "COUNT(orders.id) per (orders.day, orders.zone)")
  }

  test("a plan node is one line: what it does, never its input") {
    val plan = Write(DatasetRef("s3://lake/gold/out/"), Limit(Sort(Filter(Join(Read(DatasetRef(q)), Read(DatasetRef("s3://lake/customers")), JoinType.LeftOuter,
      Some(Comparison("=", col("cid"), col("id", "s3://lake/customers")))), Comparison(">", col("amount"), lit(10, "integer"))),
      List(SortOrder(col("amount"), nullsFirst = true))), 5, 2), Some("parquet"), Some("overwrite"))
    val m = TransformationFingerprinter.fingerprint(plan, None, None, Some(LiteralPolicy.All)).manifest.get
    val p = new ManifestPrinter(m)
    def node(tag: String) = m.nodes.find(_._2.tag.contains(tag)).map(_._1).get
    // the overall tree names datasets; logic names them by place, which sources maps back
    assert(p.render(m.roots("overall")) == "write out as parquet (overwrite)")
    assert(m.nodes.filter(_._2.tag.contains("Write")).keys.map(p.render).toSet == Set("write out as parquet (overwrite)", "write as parquet (overwrite)"))
    // logic's, as written, and equivalent's, its = sides in hash order
    assert(m.nodes.filter(_._2.tag.contains("Join")).keys.map(p.render).toSet.contains("LEFT OUTER JOIN ON orders.cid = customers.id"))
    assert(m.nodes.filter(_._2.tag.contains("Filter")).keys.map(p.render).toSet == Set("WHERE orders.amount > 10", "WHERE 10 < orders.amount"),
      "logic's, as written, and equivalent's, mirrored")
    assert(p.render(node("Sort")) == "ORDER BY orders.amount ASC NULLS FIRST")
    assert(p.render(node("Limit")) == "LIMIT 5 OFFSET 2")
    assert(m.nodes.filter(_._2.tag.contains("Read")).keys.map(p.render).toSet == Set("read orders", "read customers"))
  }

  test("each plan node's other spelling: descending, nulls last, no offset, not outer") {
    val plan = Write(DatasetRef("out"), Limit(Sort(Generate(Read(DatasetRef(q)), Function("EXPLODE", List(col("tags"))), List("tag")),
      List(SortOrder(col("amount"), ascending = false, nullsFirst = false))), 7))
    val m = TransformationFingerprinter.fingerprint(plan, None, None, Some(LiteralPolicy.All)).manifest.get
    val p = new ManifestPrinter(m)
    def renders(tag: String) = m.nodes.filter(_._2.tag.contains(tag)).keys.map(p.render).toSet
    assert(renders("Sort") == Set("ORDER BY orders.amount DESC"))
    assert(renders("Limit") == Set("LIMIT 7"))
    assert(renders("Generate") == Set("GENERATE EXPLODE(orders.tags) AS (tag)"))
    val projected = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(NamedExpr("b", col("x")),
      NamedExpr("a", col("y"))))), None, None, Some(LiteralPolicy.All)).manifest.get
    assert(projected.nodes.filter(_._2.tag.contains("Project")).keys.map(new ManifestPrinter(projected).render).toSet == Set("SELECT b, a"))
  }

  test("a column's lineage: its sources, how it is derived, and each aggregation, distinct or not") {
    val plan = Write(DatasetRef("out"), Aggregate(Read(DatasetRef(q)), List(col("day")),
      List(NamedExpr("n", AggregateCall("COUNT", col("id"))), NamedExpr("u", AggregateCall("COUNT", col("id"), distinct = true)))))
    val m = TransformationFingerprinter.fingerprint(plan, None, None, Some(LiteralPolicy.All)).manifest.get
    val p = new ManifestPrinter(m)
    val details = m.nodes.filter(_._2.tag.contains("AggregationDetail")).keys.map(p.render).toSet
    assert(details == Set("COUNT", "COUNT DISTINCT"), details)
    assert(p.render(m.roots("output/u/lineage")).endsWith("aggregated by COUNT DISTINCT)"), p.render(m.roots("output/u/lineage")))
  }

  test("an expression that uses another twice, over and over, renders once per node and no longer than a report shows") {
    // v = v + v, 60 times, as a manifest stores it: each level's two operands are one node, so 2^60 leaves drawn out
    val levels = (1 to 60).map(i => s"n$i" -> ManifestNode(Some("Arithmetic"), List("op", s"n${i - 1}", s"n${i - 1}"), None)).toMap
    val nodes = levels ++ Map("op" -> ManifestNode(None, Nil, Some("+")), "n0" -> ManifestNode(None, Nil, Some("v")))
    val m = FingerprintManifest(FingerprintHasher.CurrentVersion, LiteralPolicy.All, Map("output/v/expression" -> "n60"), nodes, Map.empty)
    val text = new ManifestPrinter(m).render("n60")
    assert(text.length == 160 && text.endsWith("…") && text.startsWith("((((("), text)
    assert(new ManifestPrinter(m).render("n2") == "(v + v) + (v + v)")
  }

  test("a chain deeper than forty is cut there, at any length") {
    // NOT NOT ... NOT v, fifty deep: the forty-first node down is cut
    val levels = (1 to 50).map(i => s"n$i" -> ManifestNode(Some("BooleanExpr"), List("not", s"n${i - 1}"), None)).toMap
    val nodes = levels ++ Map("not" -> ManifestNode(None, Nil, Some("NOT")), "n0" -> ManifestNode(None, Nil, Some("v")))
    val m = FingerprintManifest(FingerprintHasher.CurrentVersion, LiteralPolicy.All, Map.empty, nodes, Map.empty)
    val text = new ManifestPrinter(m, maxLength = 100000).render("n50")
    assert("NOT".r.findAllMatchIn(text).size == 41 && text.contains("…") && !text.contains("v"), text)
    assert(new ManifestPrinter(m, maxLength = 100000).render("n3") == "NOT (NOT (NOT v))")
  }

  test("text is cut at the report's length: at it, nothing cut; one past it, an ellipsis") {
    def rendered(name: String, max: Int) = {
      val m = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(NamedExpr("v", col(name))))), None,
        None, Some(LiteralPolicy.All)).manifest.get
      new ManifestPrinter(m, max).render(m.roots("output/v/expression"))
    }
    assert(rendered("abc", "orders.abc".length) == "orders.abc")
    assert(rendered("abcd", "orders.abc".length) == "orders.ab…")
  }

  test("a code identity is shortened to twelve digits, and only past them") {
    def coded(identity: String) = render(UDF(Some("f"), List(col("e")), Some("ScalaUDF"), Some(identity)), level = "code")
    assert(coded("jvm:" + "a" * 12) == "f(orders.e) [code jvm:aaaaaaaaaaaa]")
    assert(coded("jvm:" + "a" * 13) == "f(orders.e) [code jvm:aaaaaaaaaaaa…]")
  }

  test("the other plan nodes, and a MERGE's rules") {
    val plan = Write(DatasetRef("out"), Union(List(
      Aggregate(Generate(Read(DatasetRef(q)), Function("EXPLODE", List(col("tags"))), List("tag"), outer = true), List(col("tag")), List(NamedExpr("tag", col("tag")))),
      Expand(Project(UnknownPlan("a view", "View", List(Read(DatasetRef(q)))), List(NamedExpr("tag", col("x")))), List(List(col("tag"))), List("tag"))
    )))
    val mutation = RowMutation(Some(Comparison("=", col("id"), col("key"))), DeleteScope.Conditional(Comparison("<", col("age"), lit(3, "integer"))), List("b", "a"))
    val m = TransformationFingerprinter.fingerprint(plan, Some(mutation), None, Some(LiteralPolicy.All)).manifest.get
    val p = new ManifestPrinter(m)
    def renders(tag: String) = m.nodes.filter(_._2.tag.contains(tag)).keys.map(p.render).toSet
    assert(renders("Union") == Set("UNION of 2 inputs"))
    assert(renders("Generate") == Set("OUTER GENERATE EXPLODE(orders.tags) AS (tag)"))
    assert(renders("Aggregate") == Set("GROUP BY orders.tag"))
    assert(renders("Expand") == Set("EXPAND into (tag)"))
    assert(renders("UnknownPlan") == Set("View (not translated)"))
    assert(p.render(m.roots("rowMutation")) == "MERGE ON orders.id = orders.key; DELETE WHERE orders.age < 3; UPDATE a, b")
    assert(p.render(m.roots("overall")).startsWith("write out"))
    val unconditional = TransformationFingerprinter.fingerprint(plan, Some(RowMutation(None, DeleteScope.Unconditional, Nil)), None, Some(LiteralPolicy.All)).manifest.get
    assert(new ManifestPrinter(unconditional).render(unconditional.roots("rowMutation")) == "DELETE every row")
  }

  test("lineage and configuration read as a person says them") {
    val m = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Aggregate(Read(DatasetRef(q)), Nil,
      List(NamedExpr("n", AggregateCall("COUNT", col("id")))))), None, Some(Set("evalMode=ANSI", "timeZoneId=UTC")), Some(LiteralPolicy.All)).manifest.get
    val p = new ManifestPrinter(m)
    assert(p.render(m.roots("output/n/lineage")) == "from orders.id (computed, aggregated by COUNT)")
    assert(p.render(m.roots("configuration")) == "evalMode=ANSI, timeZoneId=UTC")
  }

  test("a long rendering ends in an ellipsis; a missing node is a question mark") {
    val long = (1 to 60).map(i => col(s"c$i"): Expr).reduce((a, b) => Arithmetic("+", List(a, b)))
    val m = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(NamedExpr("v", long)))), None, None,
      Some(LiteralPolicy.All)).manifest.get
    val text = new ManifestPrinter(m, maxLength = 50).render(m.roots("output/v/expression"))
    assert(text.length == 50 && text.endsWith("…"))
    assert(new ManifestPrinter(m).render("nope") == "?")
  }

  test("every tag the canonical form writes has a schema, and each field a name") {
    val m = TransformationFingerprinter.fingerprint(GoldenPlans.everyNode, Some(GoldenPlans.mutation), Some(Set("a=b")), Some(LiteralPolicy.All)).manifest.get
    val tags = m.nodes.values.flatMap(_.tag).toSet
    assert(tags.size > 40)
    tags.foreach(t => assert(TagSchema.All.contains(t), s"no schema for $t"))
    assert(TagSchema.of("Comparison").role(2) == "right side")
    assert(TagSchema.of("Project").role(0) == "input" && TagSchema.of("Project").role(3) == "column 3")
    assert(TagSchema.of("NoSuchTag").role(1) == "field 2")
    assert(TagSchema(List("a")).role(4) == "field 5")
  }
}

/** A plan with every kind of node and expression, shared by the specs that need one. */
object GoldenPlans {
  private def col(name: String, scope: String) = ColumnReference(ColumnRef(name, Some(scope)))
  private val orders = Read(DatasetRef("s3://lake/orders"), Some("o"), Some(CatalogIdentity(Some("hive"), Some("spark_catalog"), None, List("sales"), Some("orders"))))
  private val customers = Read(DatasetRef("s3://lake/customers"))
  private val joined = Join(orders, customers, JoinType.LeftOuter, Some(Comparison("=", col("customer_id", "o"), col("id", "s3://lake/customers"))))
  private val filtered = Filter(joined, BooleanExpr("AND", List(Comparison(">", col("amount", "o"), Literal(BigDecimal("1.20"), "decimal")),
    Function("RAND", List(Literal(42L, "long"))), BooleanExpr("NOT", List(Literal(false, "boolean"))))))
  private val projected = Project(filtered, List(
    NamedExpr("id", col("id", "o")),
    NamedExpr("amount", Cast(col("amount", "o"), "decimal(18,2)")),
    NamedExpr("tier", Conditional(List(Comparison(">", col("amount", "o"), Literal(100, "integer")) -> Literal("high", "string")), Some(Literal(null, "string")))),
    NamedExpr("name", UDF(Some("clean"), List(col("name", "s3://lake/customers")), Some("ScalaUDF"), Some("jvm:abc"))),
    NamedExpr("city", StructField(col("address", "s3://lake/customers"), "city")),
    NamedExpr("pair", StructConstruct(List("a" -> Literal(true, "boolean"), "b" -> Alias("x", Literal(1.5, "double"))))),
    NamedExpr("other", UnknownExpression("something", "Weird", List(col("id", "o")))),
    NamedExpr("bytes", Literal(Array[Byte](1), "binary")),
    NamedExpr("f", Literal(1.5f, "float")),
    NamedExpr("odd", Literal(Map("k" -> 1), "map<string,int>")),
    NamedExpr("tags", Arithmetic("+", List(col("qty", "o"), Literal(1, "integer"))))
  ))
  private val generated = Generate(projected, Function("EXPLODE", List(col("tags", "o"))), List("tag"), outer = true)
  private val windowed = Window(generated, List(NamedExpr("rn", Function("ROW_NUMBER", Nil))), List(col("id", "o")), List(SortOrder(col("amount", "o"), ascending = false)))
  private val aggregated = Aggregate(windowed, List(col("tier", "o"), col("city", "o")),
    List(NamedExpr("tier", col("tier", "o")), NamedExpr("total", AggregateCall("SUM", col("amount", "o"), distinct = true))))
  private val expanded = Expand(aggregated, List(List(col("tier", "o"), Literal(0, "integer")), List(Literal(null, "string"), Literal(1, "integer"))), List("tier", "gid"))
  private val unioned = Union(List(Project(expanded, List(NamedExpr("tier", col("tier", "o")))), UnknownPlan("a view", "View", List(customers))))
  val everyNode: Plan = Write(DatasetRef("s3://lake/out"), Limit(Sort(unioned, List(SortOrder(col("tier", "o")))), 10, 2), Some("parquet"), Some("overwrite"),
    Some(CatalogIdentity(Some("hive"), Some("spark_catalog"), None, List("gold"), Some("out"))))
  val mutation: RowMutation = RowMutation(Some(Comparison("=", col("id", "o"), col("id", "s3://lake/customers"))), DeleteScope.Conditional(Literal(true, "boolean")), List("b", "a"))
}
