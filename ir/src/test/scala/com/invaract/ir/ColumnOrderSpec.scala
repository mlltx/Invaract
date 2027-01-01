// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** That one column is at least another because of how the job works the two out. `ColumnIdentitySpec` has the proofs from conditions. */
class ColumnOrderSpec extends AnyFunSuite with org.scalatest.concurrent.TimeLimits {
  private implicit val signaler: org.scalatest.concurrent.Signaler = org.scalatest.concurrent.ThreadSignaler

  private val source = Read(DatasetRef("raw.orders"), Some("o"))
  private def col(name: String) = ColumnReference(ColumnRef(name, Some("o")))
  private def lit(v: Any, t: String = "integer") = Literal(v, t)
  private def fn(name: String, args: Expr*) = Function(name, args.toList)
  private def op(o: String, args: Expr*) = Arithmetic(o, args.toList)
  private val (a, b, c) = (col("a"), col("b"), col("c"))
  private def select(input: Plan, columns: (String, Expr)*) = Project(input, columns.toList.map { case (n, e) => NamedExpr(n, e) })

  private def given(states: (String, ColumnPropertyState)*) = states.map { case (n, s) => ColumnRef(n, Some("o")) -> s }.toMap
  private def range(gte: Any = null, gt: Any = null, lte: Any = null, lt: Any = null) = {
    def bound(v: Any) = Option(v).map(x => BigDecimal(x.toString))
    ColumnPropertyState(range = Some(Property.Range(bound(gte), bound(gt), bound(lte), bound(lt))))
  }
  private val notNull = ColumnPropertyState(NullabilityFact.Proven)

  /** Whether a column made by `l` is known to be at least (`strictly`: above) one made by `r`. */
  private def above(l: Expr, r: Expr, strictly: Boolean = false, input: Plan = source, axioms: Map[ColumnRef, ColumnPropertyState] = Map.empty): Boolean =
    new PropertyAnalysis.Analysis(select(input, "l" -> l, "r" -> r), axioms).proves("l", "r", strictly)

  test("the same value is at least itself, and above nothing; not one worked out at random") {
    assert(above(op("*", a, b), Alias("x", op("*", a, b))) && !above(op("*", a, b), op("*", a, b), strictly = true))
    assert(!above(fn("RAND"), fn("RAND")) && !above(op("*", a, b), op("*", b, c)) && !above(a, b))
  }

  test("greatest is at least each of its arguments, and least at most, where that one is not left out as null") {
    assert(above(fn("GREATEST", a, b), a) && above(fn("GREATEST", b, a), a) && !above(fn("GREATEST", b, c), a))
    assert(above(a, fn("LEAST", a, b)) && !above(a, fn("LEAST", b, c)) && !above(fn("GREATEST", a, b), a, strictly = true))
    val capped = Filter(source, Comparison("<=", b, a))
    assert(!above(a, fn("LEAST", b, c), input = Filter(source, BooleanExpr("OR", List(Comparison("<=", b, a), fn("ISNULL", b))))))
    assert(above(a, fn("LEAST", b, c), input = capped), "b is there, for the filter compared it")
  }

  test("coalesce is at least what every argument is at least") {
    assert(above(fn("COALESCE", a, a), a) && !above(fn("COALESCE", a, b), a) && !above(a, fn("COALESCE", a, b)))
    val ordered = Filter(source, Comparison(">=", b, a))
    assert(above(fn("COALESCE", b, a), a, input = ordered) && above(fn("NVL", fn("COALESCE", b, a)), a, input = ordered) && above(fn("IFNULL", b), a, input = ordered) && above(b, fn("NVL", a), input = ordered) && above(b, fn("IFNULL", a), input = ordered) && above(b, fn("COALESCE", a, a), input = ordered))
  }

  test("a date moved on by a constant number of days is after, and moved back before") {
    assert(above(fn("DATE_ADD", a, lit(30)), a, strictly = true) && above(fn("DATE_ADD", a, lit(0)), a) && !above(fn("DATE_ADD", a, lit(0)), a, strictly = true))
    assert(!above(fn("DATE_ADD", a, lit(-1)), a) && !above(fn("DATE_ADD", a, b), a) && above(a, fn("DATE_ADD", a, lit(-1)), strictly = true) && !above(a, fn("DATE_ADD", a, lit(1))))
    assert(above(a, fn("DATE_SUB", a, lit(7)), strictly = true) && above(fn("DATE_SUB", a, lit(-7)), a, strictly = true) && !above(fn("DATE_SUB", a, lit(7)), a) && !above(a, fn("DATE_SUB", a, lit(-7))))
    assert(above(fn("LAST_DAY", a), a) && !above(fn("LAST_DAY", a), a, strictly = true))
  }

  test("adding what is never negative, and taking it away") {
    val fee = given("b" -> range(gte = 0)); val charge = given("b" -> range(gt = 0)); val rebate = given("b" -> range(lte = 0)); val cut = given("b" -> range(lt = 0))
    assert(above(op("+", a, b), a, axioms = fee) && above(op("+", b, a), a, axioms = fee) && !above(op("+", a, b), a) && !above(op("+", a, b), a, axioms = given("b" -> range(gte = -1))))
    assert(!above(op("+", a, b), a, strictly = true, axioms = fee) && above(op("+", a, b), a, strictly = true, axioms = charge) && above(op("+", a, b), a, strictly = true, axioms = given("b" -> range(gte = 1))))
    assert(above(a, op("-", a, b), axioms = fee) && !above(a, op("-", a, b), strictly = true, axioms = fee) && above(a, op("-", a, b), strictly = true, axioms = charge) && !above(op("-", a, b), a, axioms = fee))
    assert(above(op("-", a, b), a, axioms = rebate) && above(op("-", a, b), a, strictly = true, axioms = cut) && !above(op("-", a, b), a, strictly = true, axioms = rebate))
    assert(above(a, op("+", a, b), axioms = rebate) && above(a, op("+", b, a), axioms = rebate) && above(a, op("+", a, b), strictly = true, axioms = cut) && !above(a, op("+", a, b), axioms = fee))
  }

  test("a bound on the wrong side, or on the wrong one of the two, proves nothing") {
    val upTo5 = given("b" -> range(lte = 5)); val from5 = given("b" -> range(gte = -5)); val onlyA = given("a" -> range(gte = 1)); val lowA = given("a" -> range(lte = -1))
    assert(!above(op("+", a, b), a, axioms = upTo5) && !above(a, op("-", a, b), axioms = upTo5) && !above(op("-", a, b), a, axioms = from5) && !above(a, op("+", a, b), axioms = from5))
    assert(!above(op("+", a, b), a, axioms = onlyA) && !above(op("+", b, a), a, axioms = onlyA) && !above(a, op("+", a, b), axioms = lowA) && !above(a, op("+", b, a), axioms = lowA))
    val k = given("a" -> range(gte = 0), "b" -> range(lte = 5)); val least = given("a" -> range(gte = 0), "b" -> range(gte = 0)); val share = given("a" -> range(gte = 0), "b" -> range(gte = 0, lte = 1)); val more = given("a" -> range(gte = 0), "b" -> range(gte = 1))
    val positive = given("a" -> range(gte = 0))
    assert(above(op("*", a, b), a, axioms = more) && List(k, least, positive).forall(s => !above(op("*", a, b), a, axioms = s)))
    assert(above(a, op("*", a, b), axioms = share) && List(k, least, positive, given("b" -> range(gte = 0, lte = 1))).forall(s => !above(a, op("*", a, b), axioms = s)))
    assert(!above(a, fn("LEAST", b, c), axioms = given("b" -> notNull)) && !above(fn("GREATEST", b, c), a, axioms = given("b" -> notNull)))
    assert(!above(a, fn("DATE_ADD", a, lit(0)), strictly = true) && above(a, fn("DATE_ADD", a, lit(0))) && above(a, fn("DATE_SUB", a, lit(0))) && !above(a, fn("DATE_SUB", a, lit(0)), strictly = true) && !above(fn("DATE_SUB", a, lit(0)), a, strictly = true))
  }

  test("multiplying what is never negative by 1 or more, and by a share") {
    val positive = given("a" -> range(gte = 0))
    assert(above(op("*", a, lit("1.2", "double")), a, axioms = positive) && above(op("*", lit(1), a), a, axioms = positive) && !above(op("*", a, lit("1.2", "double")), a))
    assert(!above(op("*", a, lit("0.9", "double")), a, axioms = positive) && !above(op("*", a, lit("1.2", "double")), a, strictly = true, axioms = positive))
    assert(above(a, op("*", a, lit("0.9", "double")), axioms = positive) && above(a, op("*", lit(1), a), axioms = positive) && !above(a, op("*", a, lit("1.1", "double")), axioms = positive))
    assert(!above(a, op("*", a, lit("-0.5", "double")), axioms = positive) && !above(a, op("*", a, lit("0.9", "double"))))
  }

  test("a CASE stands in the order when each of its values does, by itself or by the branch it is given in") {
    val capped = Conditional(List(Comparison(">", a, b) -> b), Some(a))
    assert(above(b, capped) && above(a, capped) && !above(capped, b) && !above(a, capped, strictly = true))
    val raised = Conditional(List(Comparison("<", a, b) -> b), Some(a))
    assert(above(raised, a) && above(raised, b) && !above(a, raised))
    val both = Conditional(List(BooleanExpr("AND", List(fn("ISNOTNULL", c), Comparison(">", a, b))) -> a), Some(b))
    assert(above(both, b) && !above(both, a), "the branch not taken is not one where a is at most b")
    assert(above(Conditional(List(Comparison(">", a, b) -> a), None), b, strictly = true), "nothing, where there is no ELSE")
    val two = Conditional(List(c -> a, Comparison("<", a, b) -> b), Some(a))
    assert(above(two, a) && !above(two, b))
    assert(!above(Conditional(List(c -> a, c -> b), Some(b)), b), "one branch of two")
    val against = Conditional(List(Comparison(">", a, c) -> a), Some(b))
    assert(!above(against, b) && !above(Conditional(List(Comparison("<", c, a) -> a), Some(b)), b), "compared with something else")
    assert(above(Conditional(List(Comparison(">=", a, b) -> a), Some(b)), b) && above(Conditional(List(Comparison("<=", b, a) -> a), Some(b)), b) && !above(Conditional(List(Comparison("<=", a, b) -> a), Some(b)), b))
  }

  test("rounding up and down") {
    assert(above(fn("CEIL", a), a) && above(fn("CEILING", a), a) && above(a, fn("FLOOR", a)) && above(fn("CEIL", a), fn("FLOOR", a)) && !above(fn("FLOOR", a), a) && !above(a, fn("CEIL", a)) && !above(fn("ROUND", a), a))
  }

  test("a value that is always null breaks no order") {
    assert(above(lit(null, "void"), a) && above(a, Cast(lit(null, "void"), "date", Some("void"))) && !above(lit(1), a))
  }

  test("one aggregate of a group is at least another of the same values") {
    def grouped(l: Expr, r: Expr, strictly: Boolean = false) =
      new PropertyAnalysis.Analysis(Aggregate(source, List(c), List(NamedExpr("l", l), NamedExpr("r", r))), Map.empty).proves("l", "r", strictly)
    def agg(f: String, e: Expr, distinct: Boolean = false) = AggregateCall(f, e, distinct)
    List("MIN", "AVG", "MEDIAN", "FIRST[ignoreNulls=false]", "PERCENTILE").foreach { f =>
      assert(grouped(agg("MAX", a), agg(f, a)) && !grouped(agg("MAX", a), agg(f, b)) && !grouped(agg("MAX", a), agg(f, a), strictly = true), f)
    }
    assert(grouped(agg("AVG", a), agg("MIN", a)) && grouped(agg("PERCENTILE_APPROX", fn("ARGS", a, lit(1))), agg("MIN", a)) && !grouped(agg("MIN", a), agg("MAX", a)) && !grouped(agg("AVG", a), agg("MAX", a)))
    assert(grouped(agg("MAX", a), agg("MAX", a, distinct = true)) && grouped(agg("MIN", a, distinct = true), agg("MIN", a)) && !grouped(agg("AVG", a), agg("AVG", a, distinct = true)) && !grouped(agg("MAX", a), op("+", agg("MIN", a), lit(0))))
    assert(grouped(agg("COUNT", a), agg("COUNT", Alias("x", a))) && grouped(agg("COUNT", a, distinct = true), agg("COUNT", Alias("x", a), distinct = true)))
    assert(!grouped(agg("SUM", a), agg("MAX", a)) && !grouped(agg("MAX", fn("RAND")), agg("MIN", fn("RAND"))))
    assert(grouped(agg("COUNT", lit(1)), agg("COUNT", a)) && grouped(agg("COUNT", a), agg("COUNT", a, distinct = true)) && grouped(agg("COUNT", lit(1)), agg("COUNT", a, distinct = true)))
    assert(!grouped(agg("COUNT", a, distinct = true), agg("COUNT", a)) && !grouped(agg("COUNT", a), agg("COUNT", b)) && !grouped(agg("COUNT", a), agg("COUNT", lit(1))) && !grouped(agg("COUNT", lit(1), distinct = true), agg("COUNT", a)))
  }

  test("what is worked out is looked for through what comes after it, and not in what may have changed it") {
    val made = select(source, "l" -> fn("GREATEST", a, b), "r" -> a)
    def proved(p: Plan) = new PropertyAnalysis.Analysis(p, Map.empty).proves("l", "r", strictly = false)
    assert(proved(Write(DatasetRef("out"), Sort(Limit(Filter(made, fn("ISNOTNULL", ColumnReference(ColumnRef("l")))), 5), Nil))))
    assert(!proved(Union(List(made, made))) && !proved(Window(made, List(NamedExpr("r", fn("ROW_NUMBER"))))))
    assert(proved(Window(made, List(NamedExpr("n", fn("ROW_NUMBER"))))) && !proved(Window(made, List(NamedExpr("n", fn("ROW_NUMBER")), NamedExpr("l", fn("RANK"))))))
    assert(!proved(select(made, "l" -> ColumnReference(ColumnRef("l")))) && !proved(Aggregate(source, List(a), List(NamedExpr("l", a)))) && !proved(source))
    val deep = (1 to 20).foldLeft(a: Expr)((e, _) => fn("GREATEST", e, a))
    assert(!above(deep, b) && !above(fn("CEIL", fn("CEIL", fn("CEIL", fn("CEIL", fn("CEIL", fn("CEIL", fn("CEIL", fn("CEIL", fn("CEIL", a))))))))), b))
  }

  test("a job of many steps is looked into once for each, whichever way two values meet again at the same columns") {
    def steps(n: Int)(step: Plan => Plan) = (1 to n).foldLeft(select(source, "l" -> fn("GREATEST", a, b), "r" -> a): Plan)((p, _) => step(p))
    def proved(p: Plan) = new PropertyAnalysis.Analysis(p, given("c" -> range(gte = 1))).proves("l", "r", strictly = false)
    val (l, r) = (ColumnReference(ColumnRef("l")), ColumnReference(ColumnRef("r")))
    val raised = steps(60)(p => select(p, "l" -> Conditional(List(Comparison(">", l, lit(5)) -> op("+", l, lit(1))), Some(l)), "r" -> r))
    val both = steps(60)(p => select(p, "l" -> op("+", l, lit(1)), "r" -> op("-", r, lit(1))))
    val unproven = steps(60)(p => select(p, "l" -> op("-", l, lit(1)), "r" -> op("+", r, lit(1))))
    failAfter(org.scalatest.time.Span(20, org.scalatest.time.Seconds)) { assert(proved(raised) && proved(both) && !proved(unproven)) }
  }

  test("a condition that two values are not in an order says they are in the other") {
    def where(o: String, strictly: Boolean = false) = above(a, b, strictly, input = Filter(source, BooleanExpr("NOT", List(Comparison(o, a, b)))))
    assert(where("<") && where("<=") && where("<=", strictly = true) && !where("<", strictly = true) && !where(">") && !where("=") && !where("!="))
  }

  test("Repeatable: the same row gives the same value, today's date included; not a random one, nor what is not looked inside") {
    assert(Repeatable(Conditional(List(Comparison("=", a, lit(1)) -> Cast(fn("UPPER", b), "string", None)), Some(StructField(StructConstruct(List("x" -> c)), "x")))) && Repeatable(fn("CURRENT_DATE")))
    List[Expr](fn("RAND"), fn("UPPER", fn("UUID")), Alias("x", op("+", a, fn("RAND"))), BooleanExpr("AND", List(a, fn("RAND"))), Conditional(List(a -> fn("RAND")), None), Conditional(List(fn("RAND") -> a), None),
      Conditional(Nil, Some(fn("RAND"))), UDF(Some("f"), Nil), UnknownExpression("x"), AggregateCall("MAX", a), StructConstruct(List("x" -> fn("RAND"))), Comparison("=", a, fn("RAND")), StructField(fn("RAND"), "x"))
      .foreach(e => assert(!Repeatable(e), e))
  }
}
