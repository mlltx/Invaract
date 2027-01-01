// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** Direct coverage of `PredicateFacts.requiredFacts` — exercised indirectly
  * through `PropertyAnalysisSpec`'s `Filter`/`Conditional` tests, but the
  * AND/OR/NOT polarity table and each recognized predicate shape (both
  * operand orders) are precise enough to deserve direct tests of their
  * own, mirroring `RuleVerifierSpec`'s equivalent direct coverage of
  * `EqualityConditions`.
  */
class PredicateFactsSpec extends AnyFunSuite {

  private def col(name: String) = ColumnReference(ColumnRef(name))
  private val a = ColumnRef("a")
  private val b = ColumnRef("b")

  test("AND asserted true unions both sides' facts; asserted false proves nothing") {
    val cond = BooleanExpr("AND", List(Function("ISNOTNULL", List(col("a"))), Function("ISNOTNULL", List(col("b")))))
    val trueFacts = PredicateFacts.requiredFacts(cond)
    assert(trueFacts(a).notNull == NullabilityFact.Proven)
    assert(trueFacts(b).notNull == NullabilityFact.Proven)
    assert(PredicateFacts.requiredFacts(cond, negated = true).isEmpty)
  }

  test("OR asserted true proves nothing; asserted false (De Morgan) unions both sides negated") {
    val cond = BooleanExpr("OR", List(Function("ISNOTNULL", List(col("a"))), Function("ISNOTNULL", List(col("b")))))
    assert(PredicateFacts.requiredFacts(cond).isEmpty)
    val falseFacts = PredicateFacts.requiredFacts(cond, negated = true)
    assert(falseFacts(a).notNull == NullabilityFact.Refuted)
    assert(falseFacts(b).notNull == NullabilityFact.Refuted)
  }

  test("AND and OR of more than two, as a join USING several columns has") {
    val c = ColumnRef("c")
    val isThere = List("a", "b", "c").map(n => Function("ISNOTNULL", List(col(n))))
    assert(List(a, b, c).forall(PredicateFacts.requiredFacts(BooleanExpr("AND", isThere))(_).notNull == NullabilityFact.Proven) && PredicateFacts.requiredFacts(BooleanExpr("AND", isThere), negated = true).isEmpty)
    assert(List(a, b, c).forall(PredicateFacts.requiredFacts(BooleanExpr("OR", isThere), negated = true)(_).notNull == NullabilityFact.Refuted) && PredicateFacts.requiredFacts(BooleanExpr("OR", isThere)).isEmpty)
  }

  test("NOT flips polarity, including a double negation resolving back to the original") {
    val inner = Function("ISNOTNULL", List(col("a")))
    assert(PredicateFacts.requiredFacts(BooleanExpr("NOT", List(inner))) == PredicateFacts.requiredFacts(inner, negated = true))
    assert(PredicateFacts.requiredFacts(BooleanExpr("NOT", List(BooleanExpr("NOT", List(inner))))) == PredicateFacts.requiredFacts(inner))
  }

  test("ISNOTNULL/ISNULL both polarities") {
    assert(PredicateFacts.requiredFacts(Function("ISNOTNULL", List(col("a"))))(a).notNull == NullabilityFact.Proven)
    assert(PredicateFacts.requiredFacts(Function("ISNOTNULL", List(col("a"))), negated = true)(a).notNull == NullabilityFact.Refuted)
    assert(PredicateFacts.requiredFacts(Function("ISNULL", List(col("a"))))(a).notNull == NullabilityFact.Refuted)
    assert(PredicateFacts.requiredFacts(Function("ISNULL", List(col("a"))), negated = true)(a).notNull == NullabilityFact.Proven)
  }

  test("IN (...) establishes OneOf where it is true, and rules the values out where it is not") {
    val cond = Function("IN", List(col("a"), Literal("X", "string"), Literal("Y", "string")))
    assert(PredicateFacts.requiredFacts(cond)(a).oneOf.contains(Property.OneOf(Set("X", "Y"), "string")))
    assert(PredicateFacts.requiredFacts(cond, negated = true) == Map(a -> ColumnPropertyState(excluded = Set("X", "Y"))))
  }

  test("null-safe equality (<=>) with a non-null literal proves EqualsConstant AND NotNull, both operand orders") {
    val rightLiteral = Comparison("<=>", col("a"), Literal("X", "string"))
    assert(PredicateFacts.requiredFacts(rightLiteral)(a).equalsConstant.contains(Property.EqualsConstant("X", "string")))
    assert(PredicateFacts.requiredFacts(rightLiteral)(a).notNull == NullabilityFact.Proven)
    val leftLiteral = Comparison("<=>", Literal("X", "string"), col("a"))
    assert(PredicateFacts.requiredFacts(leftLiteral)(a).equalsConstant.contains(Property.EqualsConstant("X", "string")))
    assert(PredicateFacts.requiredFacts(leftLiteral)(a).notNull == NullabilityFact.Proven)
  }

  test("plain equality (=) proves EqualsConstant and NotNull, both operand orders: a null would make it null, not true") {
    val rightLiteral = Comparison("=", col("a"), Literal("X", "string"))
    val facts = PredicateFacts.requiredFacts(rightLiteral)
    assert(facts(a).equalsConstant.contains(Property.EqualsConstant("X", "string")))
    assert(facts(a).notNull == NullabilityFact.Proven)
    val leftLiteral = Comparison("=", Literal("X", "string"), col("a"))
    assert(PredicateFacts.requiredFacts(leftLiteral)(a).equalsConstant.contains(Property.EqualsConstant("X", "string")))
  }

  test("equality that is not true rules the value out, and says nothing of null") {
    assert(PredicateFacts.requiredFacts(Comparison("=", col("a"), Literal(5, "integer")), negated = true) ==
      Map(a -> ColumnPropertyState(excluded = Set(BigDecimal(5)))))
  }

  test("range comparisons establish the matching bound, and the negated bound under a false assertion") {
    def boundsFor(op: String, negated: Boolean) = PredicateFacts.requiredFacts(Comparison(op, col("a"), Literal(5, "integer")), negated)(a).range.get
    assert(boundsFor(">", negated = false) == Property.Range(gt = Some(5)))
    assert(boundsFor(">", negated = true) == Property.Range(lte = Some(5)))
    assert(boundsFor(">=", negated = false) == Property.Range(gte = Some(5)))
    assert(boundsFor(">=", negated = true) == Property.Range(lt = Some(5)))
    assert(boundsFor("<", negated = false) == Property.Range(lt = Some(5)))
    assert(boundsFor("<", negated = true) == Property.Range(gte = Some(5)))
    assert(boundsFor("<=", negated = false) == Property.Range(lte = Some(5)))
    assert(boundsFor("<=", negated = true) == Property.Range(gt = Some(5)))
  }

  test("a literal on the left flips the comparison operator (5 <= a means a >= 5)") {
    val facts = PredicateFacts.requiredFacts(Comparison("<=", Literal(5, "integer"), col("a")))
    assert(facts(a).range.contains(Property.Range(gte = Some(5))))
  }

  test("a non-numeric literal type is never treated as a range bound") {
    assert(PredicateFacts.requiredFacts(Comparison(">", col("a"), Literal("X", "string"))) == Map(a -> ColumnPropertyState(notNull = NullabilityFact.Proven)))
  }

  test("an unrecognized predicate shape contributes nothing") {
    assert(PredicateFacts.requiredFacts(Function("SOME_OTHER_FN", List(col("a")))).isEmpty)
  }

  test("merge tightens per-column facts from two independent maps, not just overwriting") {
    val left = Map(a -> ColumnPropertyState(range = Some(Property.Range(gte = Some(0)))))
    val right = Map(a -> ColumnPropertyState(range = Some(Property.Range(lte = Some(100)))))
    val merged = PredicateFacts.merge(left, right)
    assert(merged(a).range.contains(Property.Range(gte = Some(0), lte = Some(100))))
  }

  private def lit(v: Any) = Literal(v, v match { case _: String => "string"; case _: Boolean => "boolean"; case _ => "integer" })
  private def facts(e: Expr, negated: Boolean = false) = PredicateFacts.requiredFacts(e, negated)
  private def not(e: Expr) = BooleanExpr("NOT", List(e))
  private val proven = ColumnPropertyState(notNull = NullabilityFact.Proven)

  test("true and false both mean not null; not taken, a CASE branch's condition may have been null") {
    val positive = Comparison(">", col("a"), lit(0))
    assert(facts(positive)(a).notNull == NullabilityFact.Proven && facts(not(positive))(a).notNull == NullabilityFact.Proven)
    assert(facts(not(positive))(a).range.contains(Property.Range(lte = Some(0))))
    assert(facts(positive, negated = true)(a).notNull == NullabilityFact.Unknown && facts(not(positive), negated = true)(a).notNull == NullabilityFact.Unknown)
    assert(facts(not(positive), negated = true)(a).range.contains(Property.Range(gt = Some(0))))
  }

  test("either of two conditions establishes what they agree on") {
    val (x, y) = (Comparison("=", col("a"), lit("X")), Comparison("=", col("a"), lit("Y")))
    val one = facts(BooleanExpr("OR", List(x, y)))(a)
    assert(one.values.contains(Set("X", "Y")) && one.notNull == NullabilityFact.Proven)
    assert(facts(BooleanExpr("OR", List(x, Comparison("=", col("b"), lit("Y"))))).isEmpty)
    val neither = facts(BooleanExpr("OR", List(x, y)), negated = true)(a)
    assert(neither.excluded == Set("X", "Y") && neither.notNull == NullabilityFact.Unknown)
    val notBoth = facts(not(BooleanExpr("AND", List(Comparison(">", col("a"), lit(5)), Comparison(">", col("a"), lit(9))))))(a)
    assert(notBoth.range.contains(Property.Range(lte = Some(9))) && notBoth.notNull == NullabilityFact.Proven)
  }

  test("a constant is seen through the casts an engine adds, and so is a column cast to a type with all its values") {
    val zero = Cast(lit(0), "double", Some("int"))
    assert(facts(Comparison(">=", col("a"), zero))(a).range.contains(Property.Range(gte = Some(0))))
    assert(facts(Comparison(">=", Cast(col("a"), "bigint", Some("int")), lit(0)))(a).range.contains(Property.Range(gte = Some(0))))
    val narrowed = facts(Comparison(">=", Cast(col("a"), "int", Some("double")), lit(0)))(a)
    assert(narrowed == proven, "-0.5 is cast to 0, so the column is only known not to be null")
    assert(facts(Comparison("=", Alias("x", col("a")), lit(0)))(a).values.contains(Set(BigDecimal(0))))
  }

  test("a comparison of two columns, or of what is null with them, makes both not null") {
    assert(facts(Comparison("=", col("a"), col("b"))) == Map(a -> proven, b -> proven))
    assert(facts(Comparison("=", col("a"), col("b")), negated = true).isEmpty && facts(Comparison("<=>", col("a"), col("b"))).isEmpty)
    assert(facts(Comparison(">", Arithmetic("+", List(col("a"), col("b"))), lit(0))) == Map(a -> proven, b -> proven))
    assert(facts(Comparison("=", Function("UPPER", List(col("a"))), lit("X"))) == Map(a -> proven))
    assert(facts(Comparison("=", Function("COALESCE", List(col("a"), col("b"))), lit("X"))).isEmpty)
    assert(facts(Function("LIKE", List(col("a"), lit("X%")))) == Map(a -> proven) && facts(Function("LIKE", List(col("a"), lit("X%"))), negated = true).isEmpty)
  }

  test("not equal, and not in, rule values out") {
    assert(facts(not(Comparison("=", col("a"), lit("X"))))(a) == proven.copy(excluded = Set("X")))
    assert(facts(Comparison("!=", col("a"), lit("X")))(a) == proven.copy(excluded = Set("X")) && facts(Comparison("!=", col("a"), lit("X")), negated = true)(a).values.contains(Set("X")))
    assert(facts(not(Function("IN", List(col("a"), lit("X"), lit("Y")))))(a) == proven.copy(excluded = Set("X", "Y")))
    assert(facts(Comparison("<=>", col("a"), lit("X")), negated = true)(a) == ColumnPropertyState(excluded = Set("X")))
  }

  test("a null in a list matches nothing, and a value that is no constant could match anything") {
    val withNull = Function("IN", List(col("a"), lit("X"), Literal(null, "string"), Cast(Literal(null, "void"), "string", Some("void"))))
    assert(facts(withNull)(a).values.contains(Set("X")))
    assert(facts(not(withNull), negated = true) == Map.empty, "the null can be why it is not false")
    assert(facts(withNull, negated = true)(a).excluded == Set("X"))
    assert(facts(not(Function("IN", List(col("a"), lit("X"), lit("Y")))), negated = true)(a).values.contains(Set("X", "Y")), "null, or one of the list")
    assert(facts(Function("IN", List(col("a"), lit("X"), col("b")))) == Map(a -> proven))
    assert(facts(Function("IN", List(col("a"), Literal(null, "string"))))(a) == proven)
  }

  test("a boolean column by itself is the condition") {
    assert(facts(col("a"))(a).values.contains(Set(true)) && facts(col("a"))(a).notNull == NullabilityFact.Proven)
    assert(facts(not(col("a")))(a).values.contains(Set(false)) && facts(col("a"), negated = true).isEmpty && facts(not(col("a")), negated = true).isEmpty)
  }

  test("null tests see through what is null with its column, and only know a bare column to be null") {
    val cast = Cast(col("a"), "int", Some("string"))
    assert(facts(Function("ISNOTNULL", List(cast))) == Map(a -> proven) && facts(Function("ISNULL", List(cast))).isEmpty, "the cast may have failed")
    assert(facts(not(Function("ISNULL", List(col("a"))))) == Map(a -> proven) && facts(not(Function("ISNOTNULL", List(col("a")))))(a).notNull == NullabilityFact.Refuted)
  }

  test("a condition on a text's length is one on the text") {
    val length = Function("LENGTH", List(col("a")))
    def lengthOf(cond: Expr, negated: Boolean = false) = facts(cond, negated).get(a).flatMap(_.length)
    def lengths(min: Option[Int], max: Option[Int]) = Some(Property.Length(min = min, max = max))
    assert(facts(Comparison("=", length, lit(2))) == Map(a -> proven.copy(length = Some(Property.Length(exact = Some(2))))))
    assert(lengthOf(Comparison("=", lit(2), length)).contains(Property.Length(exact = Some(2))))
    assert(lengthOf(Comparison(">", length, lit(2))) == lengths(Some(3), None) && lengthOf(Comparison("<", length, lit(2))) == lengths(None, Some(1)))
    assert(lengthOf(Comparison(">", length, lit(2)), negated = true) == lengths(None, Some(2)))
    assert(lengthOf(Function("IN", List(length, lit(3), lit(5)))) == lengths(Some(3), Some(5)))
    assert(lengthOf(BooleanExpr("AND", List(Comparison(">=", length, lit(4)), Comparison("<=", length, lit(12))))) == lengths(Some(4), Some(12)))
    assert(lengthOf(BooleanExpr("OR", List(Comparison("=", length, lit(4)), Comparison("=", length, lit(2))))) == lengths(Some(2), Some(4)))
    assert(lengthOf(Comparison("<=>", length, lit(2))).contains(Property.Length(exact = Some(2))))
    Seq("CHAR_LENGTH", "CHARACTER_LENGTH").foreach(f => assert(lengthOf(Comparison("=", Function(f, List(col("a"))), lit(2))).isDefined))
    assert(lengthOf(Comparison("=", Cast(Alias("n", length), "bigint", Some("int")), lit(2))).isDefined)
  }

  test("a condition on a length that every text or none has, or on the length of something else, says nothing of the text's") {
    val length = Function("LENGTH", List(col("a")))
    def only(cond: Expr) = assert(facts(cond) == Map(a -> proven), cond)
    only(Comparison(">=", length, lit(0)))
    only(Comparison(">", length, lit(-1)))
    only(Comparison("<", length, lit(0)))
    only(Comparison("=", length, Literal(BigDecimal("2.5"), "decimal")))
    only(Comparison("<", length, Literal(3000000000L, "long")))
    only(Function("IN", List(length, lit(2), Literal(3000000000L, "long"))))
    only(Comparison("!=", length, lit(2)))
    only(Comparison("=", Function("LENGTH", List(Function("TRIM", List(col("a"))))), lit(2)))
    only(Comparison("=", Cast(length, "tinyint", Some("int")), lit(2)))
    assert(facts(Comparison("<=", length, lit(0)))(a).length.contains(Property.Length(exact = None, max = Some(0))))
    assert(facts(Comparison(">=", length, lit(1)))(a).length.contains(Property.Length(min = Some(1))))
  }

  private def lit(v: Any, t: String = "integer") = Literal(v, t)
  private def is(op: String, e: Expr, v: Any) = Comparison(op, e, v match { case s: String => lit(s, "string"); case n => lit(n) })
  private def factsOf(e: Expr, negated: Boolean = false) = PredicateFacts.requiredFacts(e, negated)
  private def range(gte: Any = null, gt: Any = null, lte: Any = null, lt: Any = null) = {
    def bound(v: Any) = Option(v).map(x => BigDecimal(x.toString))
    Some(Property.Range(bound(gte), bound(gt), bound(lte), bound(lt)))
  }
  private def day(s: String) = ConstantValues.dayOf(s).get

  test("IN (subquery) true keeps nulls out; NOT IN says nothing, for an empty subquery keeps every row") {
    val in = Function("INSUBQUERY", List(col("a"), Function("LISTQUERY", List(col("b")))))
    assert(factsOf(in).get(a).map(_.notNull).contains(NullabilityFact.Proven) && !factsOf(in).contains(b))
    assert(factsOf(in, negated = true).isEmpty && factsOf(BooleanExpr("NOT", List(in))).isEmpty && factsOf(Function("INSUBQUERY", Nil)).isEmpty)
  }

  test("a date's bounds, from a constant that is a date; a text that looks like one is a text") {
    val from = Cast(lit("2024-01-01", "string"), "date", Some("string"))
    def dates(op: String, c: Expr, negated: Boolean = false) = factsOf(Comparison(op, col("a"), c), negated).get(a).flatMap(_.dates)
    assert(dates(">=", from) == range(gte = day("2024-01-01")) && dates("<", Literal(19723, "date")) == range(lt = 19723))
    assert(factsOf(Comparison("<", from, col("a")))(a).dates == range(gt = day("2024-01-01")), "the constant on the left")
    assert(dates(">=", from, negated = true) == range(lt = day("2024-01-01")))
    assert(factsOf(Comparison(">=", col("a"), lit("2024-01-01", "string")))(a).dates.isEmpty)
    assert(dates("=", from) == range(gte = day("2024-01-01"), lte = day("2024-01-01")) && factsOf(Comparison("!=", col("a"), from))(a).excluded == Set("2024-01-01"))
  }

  test("a year's bounds are days'") {
    def dates(op: String, y: Any) = factsOf(Comparison(op, Function("YEAR", List(col("a"))), lit(y))).get(a).flatMap(_.dates)
    assert(dates(">=", 2024) == range(gte = day("2024-01-01")) && dates(">", 2024) == range(gte = day("2025-01-01")))
    assert(dates("<", 2024) == range(lte = day("2023-12-31")) && dates("=", 2024) == range(gte = day("2024-01-01"), lte = day("2024-12-31")))
    assert(dates(">=", 20240).isEmpty && dates(">=", 0).isEmpty && dates("<=", 9999) == range(lte = day("9999-12-31")) && dates(">=", 1) == range(gte = day("0001-01-01")))
  }

  test("a default that would not have passed is not what passed: the column is there, and passes itself") {
    def coalesced(x: Any, op: String, v: Any, negated: Boolean = false) = factsOf(is(op, Function("COALESCE", List(col("a"), x match { case s: String => lit(s, "string"); case n => lit(n) })), v), negated).get(a)
    val kept = coalesced(-1, ">=", 0).get
    assert(kept.notNull == NullabilityFact.Proven && kept.range == range(gte = 0))
    assert(coalesced(0, ">=", 0).isEmpty && coalesced("", "!=", "").exists(s => s.notNull == NullabilityFact.Proven && s.excluded == Set("")) && coalesced("x", "!=", "").isEmpty)
    assert(coalesced(5, ">=", 3, negated = true).isEmpty, "not at least 3, or null")
    assert(factsOf(BooleanExpr("NOT", List(is(">=", Function("NVL", List(Function("COALESCE", List(col("a"), lit(5))))), 3))))(a) == ColumnPropertyState(NullabilityFact.Proven, range = range(lt = 3)))
  }

  test("a CASE or IF as a condition: what every branch that can be true says") {
    val t = lit(true, "boolean"); val f = lit(false, "boolean")
    def when(c: Expr, v: Expr, otherwise: Expr*) = Conditional(List(c -> v), otherwise.headOption)
    val big = is(">=", col("a"), 5)
    assert(factsOf(when(big, t, f))(a) == ColumnPropertyState(NullabilityFact.Proven, range = range(gte = 5)))
    assert(factsOf(when(is("<", col("a"), 0), f, t))(a).range == range(gte = 0) && factsOf(when(is("<", col("a"), 0), f, t))(a).notNull == NullabilityFact.Unknown)
    assert(factsOf(when(big, t)).contains(a) && factsOf(when(big, t, t)).get(a).forall(s => s.notNull == NullabilityFact.Unknown && s.range.forall(r => r.least.isEmpty && r.greatest.isEmpty)))
    assert(factsOf(when(big, is("=", col("b"), 1), f)).keySet == Set(a, b), "a branch's own condition counts too")
    assert(factsOf(when(big, f, f)).isEmpty && factsOf(when(big, lit(null, "void"), is("=", col("b"), 1)))(b).notNull == NullabilityFact.Proven)
    val two = Conditional(List(is(">", col("a"), 9) -> t, is(">", col("a"), 3) -> t), Some(f))
    assert(factsOf(two)(a).range == range(gt = 3) && factsOf(when(big, f, t), negated = true)(a).range == range(gte = 5))
  }

  test("array_contains of constants is IN; RLIKE keeps its pattern and keeps nulls out") {
    val listed = Function("ARRAY_CONTAINS", List(Function("ARRAY", List(lit("A", "string"), lit("B", "string"))), col("a")))
    assert(factsOf(listed)(a).values.contains(Set("A", "B")) && factsOf(listed, negated = true).isEmpty)
    assert(factsOf(Function("ARRAY_CONTAINS", List(col("b"), col("a")))).isEmpty)
    val like = Function("RLIKE", List(col("a"), lit("^A", "string")))
    assert(factsOf(like)(a) == ColumnPropertyState(NullabilityFact.Proven, patterns = Set("^A")) && !factsOf(like, negated = true).get(a).exists(_.patterns.nonEmpty))
  }

  test("a condition written with another spelling of a function says the same") {
    val upTo = (name: String) => factsOf(is("=", Function(name, List(col("a"))), 2))
    assert(List("LEN", "CHAR_LENGTH", "CHARACTER_LENGTH").forall(f => upTo(f) == upTo("LENGTH")) && upTo("LENGTH")(a).length.contains(Property.Length(exact = Some(2))))
    val like = (name: String) => factsOf(Function(name, List(col("a"), lit("^A", "string"))))
    assert(List("REGEXP", "REGEXP_LIKE").forall(f => like(f) == like("RLIKE")) && like("RLIKE")(a).patterns == Set("^A"))
    assert(factsOf(is("=", Function("SUBSTR", List(col("a"), lit(1), lit(2))), "AB")).get(a).map(_.notNull).contains(NullabilityFact.Proven))
  }

  test("ofExpressions: what a condition says of a value that is no column") {
    val up = Function("UPPER", List(col("a")))
    val in = Function("IN", List(up, lit("A", "string"), lit("B", "string")))
    def of(e: Expr, negated: Boolean = false) = PredicateFacts.ofExpressions(e, negated)
    val List((value, state)) = of(BooleanExpr("AND", List(in, is(">", col("b"), 1))))
    assert(value == up && state.notNull == NullabilityFact.Proven && state.values.contains(Set("A", "B")))
    assert(of(in, negated = true) == List(up -> ColumnPropertyState(excluded = Set("A", "B"))), "it may be null")
    assert(of(BooleanExpr("OR", List(in, in))).isEmpty && of(BooleanExpr("OR", List(in, in)), negated = true).size == 2 && of(BooleanExpr("AND", List(in, in)), negated = true).isEmpty)
    assert(of(Function("ISNOTNULL", List(up))) == List(up -> ColumnPropertyState(NullabilityFact.Proven)) && of(Function("ISNOTNULL", List(up)), negated = true).isEmpty)
    assert(of(is("<=>", up, "A")).isEmpty && of(is("=", Function("UUID", Nil), "A")).isEmpty && of(is("=", UDF(Some("f"), Nil), "A")).isEmpty, "a random value is another the next time")
    assert(of(is("=", up, "A")).head._2.values.contains(Set("A")) && of(Comparison("<", lit(3), Arithmetic("-", List(col("a"), col("b"))))).head._2.range == range(gt = 3))
    val long = of(is("=", Function("LENGTH", List(up)), 2)).toMap
    assert(long(up).length.contains(Property.Length(exact = Some(2))) && long(Function("LENGTH", List(up))).range == range(gte = 2, lte = 2))
    assert(of(Function("RLIKE", List(up, lit("^A", "string")))).head._2.patterns == Set("^A") && of(Function("RLIKE", List(up, lit("^A", "string"))), negated = true).isEmpty)
    assert(of(Comparison(">=", Function("DATE_ADD", List(col("a"), lit(1))), Literal(19723, "date"))).head._2.dates == range(gte = 19723))
  }

  test("relative: what being at least, above or equal to a value of known bounds gives") {
    import PredicateFacts.relative
    val known = ColumnPropertyState(NullabilityFact.Unknown, range = range(gt = 1, lte = 9), dates = range(gte = 5, lt = 8), written = Set("x"), patterns = Set("p"), unsupported = true)
    assert(relative(">=", known) == ColumnPropertyState(range = range(gt = 1), dates = range(gte = 5)) && relative(">", known) == ColumnPropertyState(range = range(gt = 1), dates = range(gt = 5)))
    assert(relative("<=", known) == ColumnPropertyState(range = range(lte = 9), dates = range(lt = 8)) && relative("<", known) == ColumnPropertyState(range = range(lt = 9), dates = range(lt = 8)))
    val days = ColumnPropertyState(dates = range(gte = 5, lte = 8))
    assert(relative("<=", days).dates == range(lte = 8) && relative("<", days).dates == range(lt = 8) && relative(">=", days).dates == range(gte = 5) && relative(">", days).dates == range(gt = 5))
    assert(relative("=", known) == ColumnPropertyState(NullabilityFact.Proven, range = range(gt = 1, lte = 9), dates = range(gte = 5, lt = 8), patterns = Set("p")))
    assert(relative("<=>", known).notNull == NullabilityFact.Unknown && relative("LIKE", known) == ColumnPropertyState.Unknown && relative(">", ColumnPropertyState.Unknown) == ColumnPropertyState.Unknown)
  }

  test("betweenValues: each comparison of two values, both ways round, and the opposite of one that is false") {
    import PredicateFacts.betweenValues
    val (x, y) = (col("a"), col("b"))
    assert(betweenValues(Comparison("<", x, y)).toSet == Set(("<", x, y), (">", y, x)))
    def not(o: String) = betweenValues(BooleanExpr("AND", List(BooleanExpr("NOT", List(Comparison(o, x, y)))))).toSet
    assert(not("<") == Set((">=", x, y), ("<=", y, x)) && not(">=") == Set(("<", x, y), (">", y, x)) && not("=").isEmpty && not("!=").isEmpty)
    assert(betweenValues(Comparison("<", x, lit(1))).isEmpty && betweenValues(BooleanExpr("OR", List(Comparison("<", x, y), Comparison("<", y, x)))).isEmpty)
  }

  test("a comparison of what a function gives needs its argument, for each that is null when it is") {
    List("HEX", "BASE64", "YEAR", "UPPER", "WEEKOFYEAR").foreach(f => assert(PredicateFacts.requiredFacts(Comparison("=", Function(f, List(col("a"))), lit("x", "string")))(ColumnRef("a")).notNull == NullabilityFact.Proven, f))
    assert(PredicateFacts.requiredFacts(Comparison("=", Function("DATE_FORMAT", List(col("a"), lit("yyyy", "string"))), lit("2024", "string"))).contains(ColumnRef("a")))
    assert(PredicateFacts.requiredFacts(Comparison("=", Function("HASH", List(col("a"))), lit(42))).isEmpty, "a null has a hash")
  }
}
