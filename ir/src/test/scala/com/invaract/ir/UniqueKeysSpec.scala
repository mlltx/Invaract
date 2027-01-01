// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** Which columns tell a plan's rows apart, by its shape. */
class UniqueKeysSpec extends AnyFunSuite {
  private def read(name: String) = Read(DatasetRef(s"raw.$name"), Some(name))
  private val (orders, lines, customers) = (read("o"), read("l"), read("c"))
  private def col(name: String, q: String = null) = ColumnReference(ColumnRef(name, Option(q)))
  private def o(name: String) = col(name, "o")
  private def lit(v: Any, t: String = "integer") = Literal(v, t)
  private def select(input: Plan, columns: (String, Expr)*) = Project(input, columns.toList.map { case (n, e) => NamedExpr(n, e) })
  private def eq(a: Expr, b: Expr) = Comparison("=", a, b)
  private def both(conditions: Expr*) = BooleanExpr("AND", conditions.toList)
  private def group(input: Plan, keys: (String, Expr)*) = Aggregate(input, keys.toList.map(_._2), keys.toList.map { case (n, e) => NamedExpr(n, e) } :+ NamedExpr("n", AggregateCall("COUNT", lit(1))))

  private val keyed = Map(
    ColumnRef("id", Some("o")) -> Set(Set.empty[String]), ColumnRef("id", Some("c")) -> Set(Set.empty[String]), ColumnRef("order_id", Some("l")) -> Set(Set("line")))
  private def key(plan: Plan, columns: String*) = new PropertyAnalysis.Analysis(plan, Map.empty, keyed).uniqueKey(columns.toList)

  test("a group's keys, all of them, under whatever name; not what it works out") {
    val one = group(orders, "region" -> o("region"))
    assert(key(one, "region").contains(Set("region")) && key(one, "n").isEmpty && key(one, "unknown").isEmpty && key(one, "n", "region").contains(Set("region")))
    val two = group(orders, "region" -> o("region"), "day" -> o("day"))
    assert(key(two, "region").isEmpty && key(two, "day", "region", "n").contains(Set("day", "region")))
    assert(key(select(two, "r" -> col("region"), "d" -> Cast(col("day"), "timestamp", Some("date"))), "r", "d").isEmpty, "two days could become one")
    assert(key(select(two, "r" -> col("region"), "d" -> Alias("x", col("day"))), "r", "d").contains(Set("r", "d")))
    assert(key(select(one, "r" -> Function("UPPER", List(col("region")))), "r").isEmpty)
    val computed = Aggregate(orders, List(Function("UPPER", List(o("region")))), List(NamedExpr("r", Function("UPPER", List(o("region")))), NamedExpr("s", Function("LOWER", List(o("region"))))))
    assert(key(computed, "r").contains(Set("r")) && key(computed, "s").isEmpty)
    val random = Aggregate(orders, List(Function("RAND", Nil)), List(NamedExpr("r", Function("RAND", Nil))))
    assert(key(random, "r").isEmpty)
  }

  test("one row is told apart by nothing; a group keeps the keys of its input") {
    val total = Aggregate(orders, Nil, List(NamedExpr("n", AggregateCall("COUNT", lit(1)))))
    assert(key(total, "n").contains(Set.empty) && key(Limit(orders, 1), "x").contains(Set.empty) && key(Limit(orders, 2), "x").isEmpty && key(Limit(orders, 2), "id").contains(Set("id")))
    assert(key(Aggregate(orders, List(o("id"), o("region")), List(NamedExpr("id", o("id")), NamedExpr("region", o("region")))), "id").contains(Set("id")))
  }

  private def numbered(f: String = "ROW_NUMBER", by: List[Expr] = List(o("id2"))) =
    Window(select(orders, "id2" -> o("id2"), "day" -> o("day"), "x" -> o("x")), List(NamedExpr("rn", Function(f, Nil))), by)

  test("row_number() held at 1 leaves one row of each partition; held higher, it has to be asked for") {
    def kept(condition: Expr, w: Plan = numbered()) = select(Filter(w, condition), "id2" -> o("id2"), "rn" -> col("rn"))
    val rn = col("rn")
    List(eq(rn, lit(1)), Comparison("<=", rn, lit(1)), Comparison("<", rn, lit(2)), both(eq(rn, lit(1)), Function("ISNOTNULL", List(o("x")))), eq(lit(1), rn)).foreach(c => assert(key(kept(c), "id2").contains(Set("id2")), c))
    List(Comparison("<=", rn, lit(2)), Comparison("<", rn, lit(3)), Comparison(">=", rn, lit(1)), Comparison("!=", rn, lit(1)), eq(o("x"), lit(1))).foreach(c => assert(key(kept(c), "id2").isEmpty, c))
    assert(key(kept(Comparison("<=", rn, lit(2))), "id2", "rn").contains(Set("id2", "rn")))
    assert(key(kept(eq(rn, lit(1)), numbered("RANK")), "id2").isEmpty, "two rows can tie")
    assert(key(kept(eq(rn, lit(1)), numbered(by = List(o("id2"), o("day")))), "id2").isEmpty)
    assert(key(select(Filter(select(numbered(), "k" -> o("id2"), "first" -> rn), eq(col("first"), lit(1))), "k" -> col("k")), "k").contains(Set("k")), "renamed in between")
    assert(key(kept(eq(rn, lit(1)), numbered(by = Nil)), "x").contains(Set.empty), "of the whole input")
    assert(key(select(numbered(), "id2" -> o("id2"), "rn" -> rn), "id2").isEmpty, "not held at all")
    assert(key(kept(eq(rn, lit(1)), Window(orders, List(NamedExpr("rn", Function("ROW_NUMBER", Nil))), List(o("id2")))), "id2").isEmpty, "the input may have a column of that name itself")
  }

  test("row_number() beside other window columns, held below 1, and a filter that fixes no column") {
    val two = numbered().copy(windowExprs = List(NamedExpr("total", AggregateCall("SUM", o("x"))), NamedExpr("rn", Function("ROW_NUMBER", Nil))))
    def kept(condition: Expr) = select(Filter(two, condition), "id2" -> o("id2"), "total" -> col("total"))
    val rn = col("rn")
    List(eq(rn, lit(1)), Comparison("<=", rn, lit(0)), Comparison("<", rn, lit("1.5", "double"))).foreach(c => assert(key(kept(c), "id2").contains(Set("id2")), c))
    assert(key(kept(Comparison("<=", rn, lit("1.5", "double"))), "id2").isEmpty && key(kept(eq(col("total"), lit(1))), "id2").isEmpty && key(Limit(orders, 0), "x").contains(Set.empty))
    assert(key(select(Window(orders, List(NamedExpr("a", Function("RANK", Nil)), NamedExpr("b", Function("RANK", Nil))), List(o("x"))), "id" -> o("id"), "a" -> col("a")), "id", "a").contains(Set("id")))
    assert(key(select(Filter(lines, Comparison(">", col("line", "l"), lit(0))), "o" -> col("order_id", "l")), "o").isEmpty, "a line is there, whichever it is")
  }

  test("a later window's column takes the name of the row number below it, which is then held at nothing") {
    val inner = Window(select(orders, "id2" -> o("id2"), "day" -> o("day")), List(NamedExpr("rn", Function("ROW_NUMBER", Nil))), List(col("id2")))
    def kept(w: Plan) = key(select(Filter(w, eq(col("rn"), lit(1))), "id2" -> col("id2")), "id2")
    assert(kept(inner).contains(Set("id2")) && kept(Window(inner, List(NamedExpr("total", AggregateCall("SUM", col("day")))), List(col("day")))).contains(Set("id2")))
    assert(kept(Window(inner, List(NamedExpr("rn", Function("RANK", Nil))), List(col("day")))).isEmpty)
    assert(kept(Window(inner, List(NamedExpr("total", AggregateCall("SUM", col("day"))), NamedExpr("rn", Function("RANK", Nil))), List(col("day")))).isEmpty)
  }

  test("an identifier made for each row tells it apart, until something repeats the rows") {
    def made(f: String) = select(orders, "x" -> Function(f, Nil), "region" -> o("region"))
    assert(key(made("UUID"), "x").contains(Set("x")) && key(made(FunctionCatalog.RowId.name), "region", "x").contains(Set("x")) && key(made("RAND"), "x").isEmpty)
    assert(key(Generate(made("UUID"), col("tags"), List("t")), "x").isEmpty && key(Union(List(made("UUID"), made("UUID"))), "x").isEmpty && key(Union(List(made("UUID"))), "x").contains(Set("x")))
  }

  test("an input's own key, and only whole") {
    assert(key(select(Filter(orders, eq(o("x"), lit(1))), "k" -> o("id")), "k").contains(Set("k")) && key(select(orders, "k" -> o("x")), "k").isEmpty)
    val l = select(lines, "o" -> col("order_id", "l"), "n" -> col("line", "l"))
    assert(key(l, "o", "n").contains(Set("o", "n")) && key(l, "o").isEmpty && key(l, "n").isEmpty)
    assert(key(select(Filter(lines, eq(col("line", "l"), lit(1))), "o" -> col("order_id", "l")), "o").contains(Set("o")), "the first line of each order")
    assert(new PropertyAnalysis.Analysis(orders, Map.empty).uniqueKey(List("id")).isEmpty && key(Sort(orders, Nil), "ID").contains(Set("ID")))
  }

  private def joined(left: Plan, right: Plan, kind: JoinType, on: Expr) = select(Join(left, right, kind, Some(on)), "id" -> o("id"), "cid" -> col("id", "c"), "line" -> col("line", "l"), "customer" -> o("customer"))
  import JoinType._

  test("a join with at most one match for a row keeps its key; with any number, both sides' together") {
    val lookup = eq(o("customer"), col("id", "c"))
    List(Inner, LeftOuter).foreach(kind => assert(key(joined(orders, customers, kind, lookup), "id").contains(Set("id")), kind))
    List(Inner, RightOuter).foreach(kind => assert(key(joined(customers, orders, kind, lookup), "id").contains(Set("id")), kind))
    val many = eq(o("region"), col("region", "c"))
    List(Inner, LeftOuter, RightOuter, FullOuter).foreach { kind =>
      assert(key(joined(orders, customers, kind, many), "id").isEmpty && key(joined(orders, customers, kind, many), "cid").isEmpty && key(joined(orders, customers, kind, many), "id", "cid").contains(Set("id", "cid")), kind)
    }
    assert(key(joined(orders, customers, Cross, lit(true, "boolean")), "id").isEmpty)
    assert(key(joined(orders, customers, Inner, Comparison("<=", o("customer"), col("id", "c"))), "id").isEmpty)
    assert(key(joined(orders, customers, Inner, eq(o("customer"), Function("UPPER", List(col("id", "c"))))), "id").isEmpty, "two customers could be one in capitals")
    assert(key(joined(orders, customers, Inner, eq(Function("UPPER", List(o("customer"))), col("id", "c"))), "id").contains(Set("id")))
    assert(key(joined(orders, lines, Inner, eq(o("id"), col("order_id", "l"))), "id").isEmpty)
    assert(key(joined(orders, lines, Inner, both(eq(o("id"), col("order_id", "l")), eq(col("line", "l"), lit(1)))), "id").contains(Set("id")), "the first line only")
    assert(key(joined(orders, lines, Inner, eq(o("id"), col("order_id", "l"))), "id", "line").contains(Set("id", "line")), "an order's id is the line's order")
    assert(key(joined(orders, lines, FullOuter, eq(o("id"), col("order_id", "l"))), "line").isEmpty)
  }

  test("a join with a side of one row: where that side can be missing, one of its columns has to be asked for") {
    val lookup = eq(o("customer"), col("id", "c"))
    def one(kind: JoinType) = joined(Limit(orders, 1), customers, kind, lookup)
    assert(key(one(Inner), "id").contains(Set.empty) && key(one(LeftOuter), "id").contains(Set.empty) && key(one(LeftOuter), "line").contains(Set.empty))
    assert(key(one(RightOuter), "id").contains(Set("id")) && key(one(FullOuter), "id").contains(Set("id")), "a customer with no order has no id")
    assert(key(one(RightOuter), "line").isEmpty && key(one(FullOuter), "line").isEmpty && key(one(RightOuter), "cid").contains(Set("cid")))
    def other(kind: JoinType) = joined(customers, Limit(orders, 1), kind, lookup)
    assert(key(other(RightOuter), "line").contains(Set.empty) && key(other(LeftOuter), "line").isEmpty && key(other(LeftOuter), "id").contains(Set("id")) && key(other(FullOuter), "id").contains(Set("id")))
    assert(key(joined(Limit(orders, 1), customers, Inner, eq(o("region"), col("region", "c"))), "cid").contains(Set("cid")))
  }

  test("what a join compares holds only of the rows that match, and only of a value worked out from the other side") {
    def firstLines(kind: JoinType) = select(Join(lines, orders, kind, Some(both(eq(col("order_id", "l"), o("id")), eq(col("line", "l"), lit(1))))), "o" -> col("order_id", "l"))
    assert(key(firstLines(Inner), "o").contains(Set("o")) && key(firstLines(LeftOuter), "o").isEmpty, "the other lines are kept, without an order")
    def on(value: Expr) = joined(orders, customers, Inner, eq(col("id", "c"), value))
    assert(key(on(Arithmetic("+", List(o("customer"), o("x")))), "id").contains(Set("id")))
    assert(key(on(Arithmetic("+", List(o("customer"), col("x", "c")))), "id").isEmpty && key(on(Arithmetic("+", List(o("customer"), Function("RAND", Nil)))), "id").isEmpty)
    def inCase(c: Expr) = Arithmetic("+", List(o("customer"), Conditional(List(c -> lit(1)), Some(lit(0)))))
    assert(key(on(inCase(o("vip"))), "id").contains(Set("id")) && key(on(inCase(col("vip", "c"))), "id").isEmpty && key(on(inCase(eq(o("x"), col("x", "c")))), "id").isEmpty, "a CASE has columns too")
    assert(key(on(Alias("x", Cast(o("customer"), "string", Some("integer")))), "id").contains(Set("id")) && key(on(lit(5)), "id").contains(Set("id")))
  }

  test("a semi and an anti join only drop rows") {
    List(LeftSemi, LeftAnti).foreach { kind =>
      assert(key(select(Join(orders, customers, kind, Some(eq(o("region"), col("region", "c")))), "id" -> o("id")), "id").contains(Set("id")), kind)
    }
  }

  test("what can repeat a row, or is not looked inside, leaves no key") {
    val one = group(orders, "region" -> o("region"))
    assert(key(Generate(one, col("tags"), List("t")), "region").isEmpty && key(Union(List(one, one)), "region").isEmpty)
    assert(key(Expand(one, List(List(col("region")), List(lit(null, "void"))), List("region")), "region").isEmpty && key(UnknownPlan("x", "X", List(one)), "region").isEmpty)
    assert(key(select(one, "region" -> UDF(None, List(col("region")), Some("MapPartitions"))), "region").isEmpty)
    List(UDF(None, Nil, Some("MapPartitions")), UnknownExpression("x")).foreach(e => assert(key(select(Limit(orders, 1), "region" -> e), "region").isEmpty, "any number of rows for one"))
    assert(key(select(one, "region" -> col("region"), "x" -> UDF(Some("f"), List(col("region")))), "region").contains(Set("region")), "a column made by a function does not repeat the row")
  }

  test("a plan too tangled to follow proves nothing, in bounded time") {
    val deep = (1 to 40).foldLeft(orders: Plan)((p, _) => Join(p, p, Inner, Some(eq(o("id"), o("id")))))
    assert(key(select(deep, "x" -> o("region")), "x").isEmpty)
  }
}
