// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** Telling columns of one name apart, and ordering two by the conditions a plan's rows have passed. */
class ColumnIdentitySpec extends AnyFunSuite {
  private def ref(name: String, q: String = null, id: java.lang.Long = null) = ColumnRef(name, Option(q), Option(id).map(_.longValue))
  private def col(name: String, q: String = null, id: java.lang.Long = null) = ColumnReference(ref(name, q, id))
  private def read(name: String) = Read(DatasetRef(name), Some(name))
  private val (a, b) = (read("a"), read("b"))
  private def select(input: Plan, columns: (String, Expr)*) = Project(input, columns.map { case (n, e) => NamedExpr(n, e) }.toList)

  test("by name: the exact one, else the only one ignoring case") {
    val names = new ByName[String](List("id", "ID", "Total", "id"), identity)
    assert(names("id") == List("id", "id") && names("ID") == List("ID") && names("total") == List("Total"))
    assert(names("Id") == Nil, "two names it could be")
    assert(names("other") == Nil)
  }

  test("same: by the engine's identity where both have one, else by read and name") {
    assert(ColumnIdentity.same(ref("x", "a", 1L), ref("y", "b", 1L)) && !ColumnIdentity.same(ref("x", "a", 1L), ref("x", "a", 2L)))
    assert(ColumnIdentity.same(ref("x", "a", 1L), ref("X", "a")) && !ColumnIdentity.same(ref("x", "a"), ref("x", "b")))
    assert(!ColumnIdentity.same(ref("x", "a"), ref("y", "a")) && !ColumnIdentity.same(ref("x"), ref("x")), "no read to go by")
  }

  test("has: a plan has the columns it reads and passes on, not those it makes under the name") {
    assert(ColumnIdentity.has(ref("id", "a"), a) && !ColumnIdentity.has(ref("id", "a"), b) && !ColumnIdentity.has(ref("id"), a))
    val passing = select(a, "id" -> col("id", "a", 1L), "n" -> Literal(1, "integer"))
    assert(ColumnIdentity.has(ref("id", "a", 1L), passing) && !ColumnIdentity.has(ref("id", "b", 2L), passing) && !ColumnIdentity.has(ref("n", "a"), passing))
    assert(ColumnIdentity.has(ref("id", "a"), Aggregate(a, List(col("id", "a")), List(NamedExpr("id", col("id", "a"))))))
    assert(ColumnIdentity.has(ref("id", "b"), Filter(Join(a, b, JoinType.Inner), Literal(true, "boolean"))))
    assert(ColumnIdentity.has(ref("id", "a"), Union(List(a, b))) && !ColumnIdentity.has(ref("id", "b"), Union(List(a, b))), "a union's columns are its first input's")
    assert(!ColumnIdentity.has(ref("id", "a"), Expand(a, Nil, List("id"))) && !ColumnIdentity.has(ref("id", "a"), UnknownPlan("x", "x", List(a))))
  }

  test("isOnly: whether a name can mean one column only") {
    def only(plan: Plan) = ColumnIdentity.isOnly("id", plan)
    assert(only(a) && !only(Join(a, b, JoinType.Inner)) && !only(UnknownPlan("x")))
    assert(only(select(Join(a, b, JoinType.Inner), "id" -> col("id", "a"), "other" -> col("id", "b"))) && !only(select(a, "id" -> col("id"), "ID" -> col("x"))))
    assert(!only(Window(a, List(NamedExpr("id", Function("RANK", Nil))))) && only(Window(a, List(NamedExpr("n", Function("RANK", Nil))))))
    assert(!only(Generate(a, col("xs"), List("Id"))) && only(Generate(a, col("xs"), List("x"))) && only(Sort(Limit(Filter(a, col("f")), 1), Nil)))
    assert(!only(Expand(a, Nil, List("id", "ID"))) && only(Expand(a, Nil, List("id"))) && only(Union(List(a, b))))
    assert(!only(Aggregate(a, Nil, List(NamedExpr("id", col("x")), NamedExpr("id", col("y"))))) && only(Aggregate(a, Nil, Nil)))
  }

  private def proves(plan: Plan, strictly: Boolean = false) = PropertyAnalysis.provesOrder(Write(DatasetRef("out"), plan), "end", "start", strictly)
  private def compare(op: String, l: String = "end", r: String = "start", q: String = "a") = Comparison(op, col(l, q), col(r, q))
  private def both(input: Plan) = select(input, "end" -> col("end", "a"), "start" -> col("start", "a"))

  test("order: a filter comparing the two, either way round") {
    val table = List((">=", false, true), (">=", true, false), (">", false, true), (">", true, true), ("=", false, true), ("=", true, false), ("<=", false, false), ("<", false, false), ("!=", false, false))
    table.foreach { case (op, strictly, expected) => assert(proves(both(Filter(a, compare(op))), strictly) == expected, s"$op, strictly $strictly") }
    assert(proves(both(Filter(a, compare("<=", "start", "end")))) && proves(both(Filter(a, compare("<", "start", "end"))), strictly = true))
    assert(!proves(both(Filter(a, compare("<=", "start", "end"))), strictly = true) && !proves(both(Filter(a, compare(">=", "start", "end")))))
    assert(!proves(both(a)))
  }

  test("order: one condition of several, a negated one, but not one of two alternatives") {
    val other = Function("ISNOTNULL", List(col("x", "a")))
    assert(proves(both(Filter(a, BooleanExpr("AND", List(other, compare(">=")))))) && !proves(both(Filter(a, BooleanExpr("OR", List(other, compare(">=")))))))
    assert(proves(both(Filter(a, BooleanExpr("NOT", List(compare("<")))))))
    assert(proves(both(Filter(a, BooleanExpr("NOT", List(compare("<="))))), strictly = true) && !proves(both(Filter(a, BooleanExpr("NOT", List(compare(">")))))))
  }

  test("order: through renames, casts that keep the values, sorts and limits; not through a computation") {
    val renamed = select(Limit(Sort(Filter(a, Comparison(">=", col("e", "a"), col("s", "a"))), Nil), 5), "end" -> Alias("x", col("e", "a")), "start" -> Cast(col("s", "a"), "bigint", Some("int")))
    assert(proves(renamed))
    assert(!proves(select(Filter(a, compare(">=")), "end" -> Arithmetic("-", List(col("end", "a"), Literal(1, "integer"))), "start" -> col("start", "a"))))
    assert(proves(Filter(both(a), Comparison(">=", col("end"), col("start")))), "a filter above the projection")
    assert(proves(select(a, "end" -> col("d", "a"), "start" -> col("d", "a"))) && !proves(select(a, "end" -> col("d", "a"), "start" -> col("d", "a")), strictly = true))
  }

  test("order: through a join's condition, its side, and a group's keys") {
    val across = Comparison(">=", col("end", "a"), col("start", "b"))
    def joined(kind: JoinType) = select(Join(a, b, kind, Some(across)), "end" -> col("end", "a"), "start" -> col("start", "b"))
    assert(proves(joined(JoinType.Inner)) && !proves(joined(JoinType.LeftOuter)) && !proves(joined(JoinType.FullOuter)))
    assert(proves(both(Join(Filter(a, compare(">=")), b, JoinType.LeftOuter))) && proves(both(Join(b, Filter(a, compare(">=")), JoinType.LeftOuter))))
    assert(!proves(both(Join(a, Filter(b, compare(">=", q = "b")), JoinType.Inner))))
    val keys = List(col("end", "a"), col("start", "a"))
    val grouped = Aggregate(Filter(a, compare(">=")), keys, List(NamedExpr("end", keys.head), NamedExpr("start", keys(1))))
    assert(proves(grouped))
    assert(!proves(Aggregate(Filter(a, compare(">=")), Nil, List(NamedExpr("end", AggregateCall("MIN", keys.head)), NamedExpr("start", AggregateCall("MAX", keys(1)))))))
    assert(!proves(Union(List(both(Filter(a, compare(">="))), both(a)))))
  }

  test("order: both columns must be the one side's for that side's filter to count") {
    val filtered = Filter(a, compare(">="))
    val mixed = select(Join(filtered, b, JoinType.Inner), "end" -> col("end", "a"), "start" -> col("start", "b"))
    assert(!proves(mixed) && !proves(select(Join(b, filtered, JoinType.Inner), "end" -> col("end", "b"), "start" -> col("start", "a"))))
    assert(!proves(both(Filter(a, Comparison(">=", col("end", "a"), Literal(1, "integer"))))) && !proves(both(Filter(a, Comparison("LIKE", col("end", "a"), col("start", "a"))))))
    assert(!proves(both(Filter(a, Comparison(">=", Function("ABS", List(col("end", "a"))), col("start", "a"))))))
  }

  test("has: an aggregate that makes a column does not have the one it was made from") {
    assert(!ColumnIdentity.has(ref("id", "a"), Aggregate(a, Nil, List(NamedExpr("id", AggregateCall("MAX", col("id", "a")))))))
    assert(ColumnIdentity.isOnly("id", Union(List(select(a, "id" -> col("id")), select(b, "id" -> col("id"), "ID" -> col("x"))))), "a union has its first input's columns")
  }
}
