// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** `Lineage.traceOrigins`: where each column comes from, and whether that is all of it. */
class ColumnOriginsSpec extends AnyFunSuite {
  private val orders = Read(DatasetRef("orders"))
  private val customers = Read(DatasetRef("customers"))
  private val cached = UnknownPlan("a cached relation", "Cache")
  private val rdd = UnknownPlan("an RDD", "RDD", List(Filter(orders, Literal(true, "boolean")), Union(List(customers, orders))))
  private def col(name: String, q: String = "orders") = ColumnReference(ColumnRef(name, Some(q)))
  private def bare(name: String) = ColumnReference(ColumnRef(name))
  private def src(name: String, q: String = "orders") = ColumnRef(name, Some(q))
  private val fromCache = UntracedOrigin(Some("Cache"))
  private val fromRdd = UntracedOrigin(Some("RDD"), Set("orders", "customers"))
  private val noSuchColumn = UntracedOrigin(None)

  private def select(input: Plan, columns: (String, Expr)*): Plan = Project(input, columns.toList.map { case (n, e) => NamedExpr(n, e) })
  private def origins(plan: Plan, readColumns: Read => Option[Set[String]] = Lineage.NoReadColumns): Map[String, ColumnOrigins] =
    Lineage.traceOrigins(Write(DatasetRef("out"), plan), readColumns).map(c => c.output.name -> c).toMap
  private def untraced(input: Plan, expr: Expr): Set[UntracedOrigin] = origins(select(input, "x" -> expr))("x").untraced

  test("a column traced to its reads is fully traced, with the sources trace gives it") {
    val plan = select(orders, "id" -> col("id"), "n" -> Literal(1, "int"),
      "tier" -> Conditional(List(Comparison(">", col("amount"), Literal(5, "int")) -> Literal("high", "string")), None))
    assert(Lineage.traceOrigins(plan) == List(
      ColumnOrigins(ColumnRef("id"), Set(src("id")), Set.empty),
      ColumnOrigins(ColumnRef("n"), Set.empty, Set.empty),
      ColumnOrigins(ColumnRef("tier"), Set(src("amount")), Set.empty)))
    assert(Lineage.traceOrigins(plan).map(_.sources) == Lineage.trace(plan).map(_.sources))
  }

  test("a field of a struct is named by its path, and the whole struct by its own name") {
    val found = origins(select(orders, "s" -> StructField(StructField(col("who"), "pay"), "salary"), "all" -> col("who")))
    assert(found("s").sources == Set(src("who.pay.salary")))
    assert(found("all").sources == Set(src("who")))
  }

  test("a column from a step nothing can see into names the step and the datasets beneath it") {
    assert(untraced(cached, bare("x")) == Set(fromCache))
    assert(untraced(rdd, bare("x")) == Set(fromRdd))
    assert(untraced(UnknownPlan("a step with no kind"), bare("x")) == Set(UntracedOrigin(Some("a step with no kind"))))
  }

  test("it is found through the operators that pass columns on") {
    val through = Window(Filter(Sort(Limit(Generate(cached, Function("explode", List(bare("items"))), List("item")), 5), List(SortOrder(bare("x")))), bare("keep")),
      List(NamedExpr("row", Function("row_number", Nil))), Nil, Nil)
    assert(untraced(through, bare("x")) == Set(fromCache))
    assert(untraced(through, bare("item")) == Set(fromCache), "generated from a column of the cached relation")
    assert(untraced(through, bare("row")) == Set.empty, "the window's own column")
  }

  test("what is not known of a column follows it through what is computed from it") {
    val below = select(cached, "x" -> bare("x"), "one" -> Literal(1, "int"))
    def computed(e: Expr) = untraced(Filter(below, Literal(true, "boolean")), e)
    for (e <- List(Cast(bare("x"), "string"), Arithmetic("+", List(bare("one"), bare("x"))), Function("sha2", List(bare("x"))), AggregateCall("SUM", bare("x")),
                   UDF(None, List(bare("x"))), Conditional(List(Comparison("=", bare("x"), Literal(1, "int")) -> Literal(1, "int")), None),
                   StructConstruct(List("a" -> bare("x"))), StructField(bare("x"), "a"), Alias("y", bare("x"))))
      assert(computed(e) == Set(fromCache), e)
    assert(computed(bare("one")) == Set.empty)
  }

  test("an expression nothing can see into is not fully traced, whatever its operands") {
    assert(untraced(orders, UnknownExpression("odd(id)", "Odd", List(col("id")))) == Set(UntracedOrigin(Some("Odd"))))
    assert(origins(select(orders, "x" -> UnknownExpression("odd(id)", "Odd", List(col("id")))))("x").sources == Set(src("id")))
    assert(untraced(orders, UnknownExpression("odd(id)")) == Set(UntracedOrigin(Some("odd(id)"))))
    assert(untraced(cached, UnknownExpression("odd", "Odd", List(bare("x")))) == Set(UntracedOrigin(Some("Odd")), fromCache))
  }

  test("a column the plan does not have is not fully traced, and no step is blamed for it") {
    assert(untraced(select(cached, "y" -> bare("y")), bare("x")) == Set(noSuchColumn), "a projection names all it gives")
    assert(untraced(Aggregate(cached, Nil, List(NamedExpr("y", bare("y")))), bare("x")) == Set(noSuchColumn))
    assert(untraced(Expand(cached, List(List(bare("y"))), List("y")), bare("x")) == Set(noSuchColumn))
    assert(untraced(orders, col("id", "elsewhere")) == Set(noSuchColumn))
  }

  test("a union's column is fully traced only when every input gives it") {
    val known = select(orders, "x" -> col("id"))
    def ofUnion(inputs: Plan*) = origins(select(Union(inputs.toList), "x" -> bare("x")))("x")
    assert(ofUnion(known, known) == ColumnOrigins(ColumnRef("x"), Set(src("id")), Set.empty))
    assert(ofUnion(known, cached) == ColumnOrigins(ColumnRef("x"), Set(src("id")), Set(fromCache)))
    assert(ofUnion(cached, known) == ColumnOrigins(ColumnRef("x"), Set(src("id")), Set(fromCache)), "whichever comes first")
    assert(ofUnion(cached, rdd).untraced == Set(fromCache, fromRdd))
    assert(ofUnion(cached, select(orders, "other" -> col("id"))).untraced == Set(fromCache))
    assert(origins(Union(List(known, cached)))("x").untraced == Set(fromCache), "a union that is itself what is written")
  }

  test("reads that do not all have a column leave it not fully traced") {
    val columns: Read => Option[Set[String]] = { case r if r eq orders => Some(Set("id")); case _ => Some(Set("name")) }
    val found = origins(select(Union(List(orders, customers)), "x" -> bare("id")), columns)("x")
    assert(found == ColumnOrigins(ColumnRef("x"), Set(src("id")), Set(noSuchColumn)))
  }

  test("a bare name found on one side of a join may also be what the other side hides; a qualified one may not") {
    def ofJoin(left: Plan, right: Plan, e: Expr) = origins(select(Join(left, right, JoinType.Inner), "x" -> e))("x")
    assert(ofJoin(orders, cached, bare("region")) == ColumnOrigins(ColumnRef("x"), Set(src("region")), Set(fromCache)))
    assert(ofJoin(cached, orders, bare("region")) == ColumnOrigins(ColumnRef("x"), Set(src("region")), Set(fromCache)))
    assert(ofJoin(orders, cached, col("region")) == ColumnOrigins(ColumnRef("x"), Set(src("region")), Set.empty))
    assert(ofJoin(cached, orders, col("region")) == ColumnOrigins(ColumnRef("x"), Set(src("region")), Set.empty))
    val projected = select(orders, "region" -> col("region"))
    assert(ofJoin(projected, cached, col("region")).untraced == Set.empty, "a projection that passes on the very column")
    assert(ofJoin(projected, cached, col("region", "r")).untraced == Set(fromCache), "a projection has a 'region', not 'r.region'")
    assert(ofJoin(cached, projected, col("region", "r")) == ColumnOrigins(ColumnRef("x"), Set(src("region")), Set(fromCache)))
    assert(ofJoin(orders, select(customers, "name" -> col("name", "customers")), bare("region")).untraced == Set.empty, "a side that hides nothing")
    assert(ofJoin(cached, rdd, bare("region")).untraced == Set(fromCache, fromRdd), "neither side has it")
  }

  test("a deep plan over a step nothing can see into is traced without a deep stack, each level once") {
    val deep = (1 to 3000).foldLeft(cached: Plan)((p, i) => if (i % 2 == 0) Filter(p, bare("x")) else select(p, "x" -> Arithmetic("+", List(bare("x"), bare("x")))))
    assert(origins(deep)("x").untraced == Set(fromCache))
  }
}
