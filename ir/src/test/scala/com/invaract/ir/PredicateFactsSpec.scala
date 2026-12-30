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
    only(Comparison("=", length, Literal(BigDecimal("2.5"), "decimal(2,1)")))
    only(Comparison("<", length, Literal(3000000000L, "bigint")))
    only(Function("IN", List(length, lit(2), Literal(3000000000L, "bigint"))))
    only(Comparison("!=", length, lit(2)))
    only(Comparison("=", Function("LENGTH", List(Function("TRIM", List(col("a"))))), lit(2)))
    only(Comparison("=", Cast(length, "tinyint", Some("int")), lit(2)))
    assert(facts(Comparison("<=", length, lit(0)))(a).length.contains(Property.Length(exact = None, max = Some(0))))
    assert(facts(Comparison(">=", length, lit(1)))(a).length.contains(Property.Length(min = Some(1))))
  }
}
