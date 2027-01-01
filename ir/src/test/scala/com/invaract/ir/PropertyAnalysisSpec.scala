// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** Pure-Scala coverage of `PropertyAnalysis` against hand-built `Plan`/
  * `Expr` trees — no Spark session needed, mirroring `LineageSpec`'s own
  * style. Test names cross-reference the worked examples in
  * docs/STATIC_DATA_QUALITY_VERIFICATION.md §7 where applicable.
  */
class PropertyAnalysisSpec extends AnyFunSuite {

  private val source = DatasetRef("raw.source")
  private def read(alias: Option[String] = None) = Read(source, alias)
  private def col(name: String, qualifier: Option[String] = None) = ColumnReference(ColumnRef(name, qualifier))

  private def analyzeOne(plan: Plan, axioms: Map[ColumnRef, ColumnPropertyState] = Map.empty): ColumnPropertyState =
    PropertyAnalysis.analyze(Write(DatasetRef("gold.out"), plan), axioms).head.state

  private def project(input: Plan, name: String, expr: Expr): Plan = Project(input, List(NamedExpr(name, expr)))

  // --- NotNull ---------------------------------------------------------------

  test("NotNull: no axiom and no filter is Unknown") {
    val state = analyzeOne(project(read(), "customer_id", col("customer_id")))
    assert(state.notNull == NullabilityFact.Unknown)
  }

  test("NotNull: propagates through a pure passthrough from an axiom (Example 5)") {
    val axioms = Map(ColumnRef("customer_id", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val state = analyzeOne(project(read(), "customer_id", col("customer_id", Some(source.location))), axioms)
    assert(state.notNull == NullabilityFact.Proven)
  }

  test("NotNull: established by a Filter(IS NOT NULL) with no input axiom at all (Example 1)") {
    val filtered = Filter(read(), Function("ISNOTNULL", List(col("customer_id"))))
    val state = analyzeOne(project(filtered, "customer_id", col("customer_id")))
    assert(state.notNull == NullabilityFact.Proven)
  }

  test("NotNull: removing the filter drops back to Unknown, not Proven (Example 1's negative case)") {
    val state = analyzeOne(project(read(), "customer_id", col("customer_id")))
    assert(state.notNull == NullabilityFact.Unknown)
  }

  test("NotNull: a NOT(IS NULL) has the same effect as a direct IS NOT NULL") {
    val filtered = Filter(read(), BooleanExpr("NOT", List(Function("ISNULL", List(col("customer_id"))))))
    val state = analyzeOne(project(filtered, "customer_id", col("customer_id")))
    assert(state.notNull == NullabilityFact.Proven)
  }

  test("NotNull: an OR of two IS NOT NULL checks proves nothing (only one side is guaranteed)") {
    val filtered = Filter(read(), BooleanExpr("OR", List(Function("ISNOTNULL", List(col("a"))), Function("ISNOTNULL", List(col("b"))))))
    val stateA = analyzeOne(project(filtered, "a", col("a")))
    assert(stateA.notNull == NullabilityFact.Unknown)
  }

  test("NotNull: a literal null is Refuted, not merely Unknown") {
    val state = analyzeOne(project(read(), "x", Literal(null, "string")))
    assert(state.notNull == NullabilityFact.Refuted)
  }

  test("NotNull: a UDF is always Unknown-with-unsupported, even over an otherwise-Proven column") {
    val axioms = Map(ColumnRef("customer_id", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val state = analyzeOne(project(read(), "x", UDF(Some("myFn"), List(col("customer_id", Some(source.location))))), axioms)
    assert(state.notNull == NullabilityFact.Unknown)
    assert(state.unsupported)
  }

  // --- Join semantics (Example 6) --------------------------------------------

  private def joinScenario(joinType: JoinType): ColumnPropertyState = {
    val customers = Read(DatasetRef("raw.customers"), alias = Some("c"))
    val transactions = Read(DatasetRef("raw.transactions"), alias = Some("t"))
    val axioms = Map(ColumnRef("customer_id", Some("c")) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val joined = Join(transactions, customers, joinType, Some(Comparison("=", col("customer_id", Some("t")), col("customer_id", Some("c")))))
    analyzeOne(project(joined, "customer_id", col("customer_id", Some("c"))), axioms)
  }

  test("Join: INNER JOIN preserves the joined side's own NotNull axiom (Example 6)") {
    assert(joinScenario(JoinType.Inner).notNull == NullabilityFact.Proven)
  }

  test("Join: LEFT OUTER JOIN demotes the right side's NotNull to Unknown, same input contract (Example 6's negative case)") {
    assert(joinScenario(JoinType.LeftOuter).notNull == NullabilityFact.Unknown)
  }

  test("Join: RIGHT OUTER JOIN preserves the right side (the demoted side is the left)") {
    assert(joinScenario(JoinType.RightOuter).notNull == NullabilityFact.Proven)
  }

  test("Join: FULL OUTER JOIN demotes both sides") {
    assert(joinScenario(JoinType.FullOuter).notNull == NullabilityFact.Unknown)
  }

  test("Join: CROSS JOIN preserves both sides, the same as INNER") {
    assert(joinScenario(JoinType.Cross).notNull == NullabilityFact.Proven)
  }

  test("Join: LEFT SEMI/ANTI preserve the left side's own axiom (only left-side columns ever appear in the output)") {
    val transactions = Read(DatasetRef("raw.transactions"), alias = Some("t"))
    val customers = Read(DatasetRef("raw.customers"), alias = Some("c"))
    val axioms = Map(ColumnRef("id", Some("t")) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    def leftSideState(joinType: JoinType): ColumnPropertyState = {
      val joined = Join(transactions, customers, joinType, Some(Comparison("=", col("id", Some("t")), col("customer_id", Some("c")))))
      analyzeOne(project(joined, "id", col("id", Some("t"))), axioms)
    }
    assert(leftSideState(JoinType.LeftSemi).notNull == NullabilityFact.Proven)
    assert(leftSideState(JoinType.LeftAnti).notNull == NullabilityFact.Proven)
  }

  test("Join: LEFT SEMI: a right-side reference is a subquery's value, null when the subquery has no row") {
    val transactions = Read(DatasetRef("raw.transactions"), alias = Some("t"))
    val customers = Read(DatasetRef("raw.customers"), alias = Some("c"))
    val axioms = Map(ColumnRef("customer_id", Some("c")) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val joined = Join(transactions, customers, JoinType.LeftSemi, Some(Comparison("=", col("id", Some("t")), col("customer_id", Some("c")))))
    val state = analyzeOne(project(joined, "customer_id", col("customer_id", Some("c"))), axioms)
    assert(state.notNull == NullabilityFact.Unknown)
  }

  test("Join: outputsOfT's own Join case (a bare Join directly beneath Write, no Project above it) demotes correctly too") {
    val left = Project(Read(DatasetRef("raw.transactions"), alias = Some("t")), List(NamedExpr("id", col("id", Some("t")))))
    val right = Project(Read(DatasetRef("raw.customers"), alias = Some("c")), List(NamedExpr("customer_id", col("customer_id", Some("c")))))
    val axioms = Map(ColumnRef("customer_id", Some("c")) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val joined = Join(left, right, JoinType.LeftOuter, Some(Comparison("=", col("id", Some("t")), col("customer_id", Some("c")))))
    val results = PropertyAnalysis.analyze(Write(DatasetRef("gold.out"), joined), axioms)
    val customerIdResult = results.find(_.output.name == "customer_id").get
    assert(customerIdResult.state.notNull == NullabilityFact.Unknown, "the right side of a LEFT OUTER join must be demoted here too")
  }

  // --- EqualsConstant ----------------------------------------------------------

  test("EqualsConstant: a literal constant is proven directly (Example 2)") {
    val state = analyzeOne(project(read(), "currency", Literal("GBP", "string")))
    assert(state.equalsConstant.contains(Property.EqualsConstant("GBP", "string")))
  }

  test("EqualsConstant: a plain passthrough with no axiom proves nothing (Example 2's negative case)") {
    val state = analyzeOne(project(read(), "currency", col("currency")))
    assert(state.equalsConstant.isEmpty)
  }

  test("EqualsConstant: two different constants across a Union collapse to unproven, not one silently winning") {
    val left = project(read(Some("l")), "currency", Literal("GBP", "string"))
    val right = project(read(Some("r")), "currency", Literal("USD", "string"))
    val state = analyzeOne(Union(List(left, right)))
    assert(state.equalsConstant.isEmpty, "differing per-branch constants must not collapse to either one")
  }

  test("EqualsConstant: the same constant on every Union branch is preserved") {
    val left = project(read(Some("l")), "currency", Literal("GBP", "string"))
    val right = project(read(Some("r")), "currency", Literal("GBP", "string"))
    val state = analyzeOne(Union(List(left, right)))
    assert(state.equalsConstant.contains(Property.EqualsConstant("GBP", "string")))
  }

  // --- OneOf (Example 3) --------------------------------------------------------

  private def caseWhenStatus(withElse: Boolean): Plan = {
    val branches = List((col("is_active"), Literal("ACTIVE", "string")))
    val elseValue = if (withElse) Some(Literal("INACTIVE", "string")) else None
    project(read(), "status", Conditional(branches, elseValue))
  }

  test("OneOf: a CASE WHEN with an ELSE, both branches constants, proves the finite value set (Example 3)") {
    val state = analyzeOne(caseWhenStatus(withElse = true))
    assert(state.oneOf.contains(Property.OneOf(Set("ACTIVE", "INACTIVE"), "string")))
  }

  test("OneOf: the same CASE WHEN with no ELSE proves nothing - never collapses to a false Guaranteed") {
    val state = analyzeOne(caseWhenStatus(withElse = false))
    assert(state.oneOf.isEmpty)
    assert(state.notNull == NullabilityFact.Unknown, "a missing ELSE means the result may be null for a non-matching row")
  }

  test("OneOf: a plain passthrough with no axiom proves nothing (Example 3's negative case)") {
    val state = analyzeOne(project(read(), "status", col("status")))
    assert(state.oneOf.isEmpty)
  }

  test("OneOf: established directly from an IN (...) filter") {
    val filtered = Filter(read(), Function("IN", List(col("status"), Literal("ACTIVE", "string"), Literal("INACTIVE", "string"))))
    val state = analyzeOne(project(filtered, "status", col("status")))
    assert(state.oneOf.contains(Property.OneOf(Set("ACTIVE", "INACTIVE"), "string")))
  }

  // --- Range (Examples 4 and 7) --------------------------------------------------

  test("Range: a CASE WHEN clamp proves the bound with NO input axiom at all (Example 4)") {
    val branches = List((Comparison("<", col("amount"), Literal(0, "integer")), Literal(0, "integer")))
    val plan = project(read(), "amount", Conditional(branches, Some(col("amount"))))
    val state = analyzeOne(plan)
    assert(state.range.contains(Property.Range(gte = Some(0))), s"expected gte=0, got ${state.range}")
  }

  test("Range: the CASE clamp's ELSE branch narrowing wins even over a contradicting input axiom") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(lte = Some(-5)))))
    val branches = List((Comparison("<", col("amount", Some(source.location)), Literal(0, "integer")), Literal(0, "integer")))
    val plan = project(read(), "amount", Conditional(branches, Some(col("amount", Some(source.location)))))
    val state = analyzeOne(plan, axioms)
    assert(state.range.exists(_.gte.contains(BigDecimal(0))))
  }

  test("Range: negating a non-negative axiom produces an upper-bounded-at-zero envelope (Example 7's setup)") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(0)))))
    val plan = project(read(), "amount", Arithmetic("NEGATE", List(col("amount", Some(source.location)))))
    val state = analyzeOne(plan, axioms)
    assert(state.range.contains(Property.Range(lte = Some(0))), s"expected lte=0, got ${state.range}")
  }

  test("Range: ABS establishes gte=0 unconditionally, regardless of the argument's own range") {
    val state = analyzeOne(project(read(), "x", Function("ABS", List(col("amount")))))
    assert(state.range.contains(Property.Range(gte = Some(0))))
  }

  test("NotNull: COALESCE(x, <non-null literal>) is Proven regardless of x's own nullability") {
    val state = analyzeOne(project(read(), "x", Function("COALESCE", List(col("maybe_null"), Literal(0, "integer")))))
    assert(state.notNull == NullabilityFact.Proven)
  }

  test("NotNull: COALESCE(x, y) with no literal fallback is Proven only if every argument is Proven") {
    val axioms = Map(ColumnRef("a", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val state = analyzeOne(project(read(), "x", Function("COALESCE", List(col("a", Some(source.location)), col("b")))))
    assert(state.notNull == NullabilityFact.Unknown, "b has no axiom, so the fallback itself isn't proven non-null")
  }

  test("unsupported propagates through COALESCE when an argument is opaque") {
    val state = analyzeOne(project(read(), "x", Function("COALESCE", List(UDF(None, Nil), Literal(0, "integer")))))
    assert(state.unsupported)
  }

  test("Range: a literal shift (amount + 10) shifts a known axiom's bound") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(0)))))
    val plan = project(read(), "x", Arithmetic("+", List(col("amount", Some(source.location)), Literal(10, "integer"))))
    val state = analyzeOne(plan, axioms)
    assert(state.range.contains(Property.Range(gte = Some(10))))
  }

  test("Range: subtraction is order-sensitive (amount - 10 vs 10 - amount)") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(0)))))
    val aMinus10 = analyzeOne(project(read(), "x", Arithmetic("-", List(col("amount", Some(source.location)), Literal(10, "integer")))), axioms)
    assert(aMinus10.range.contains(Property.Range(gte = Some(-10))))
    val tenMinusA = analyzeOne(project(read(), "x", Arithmetic("-", List(Literal(10, "integer"), col("amount", Some(source.location))))), axioms)
    assert(tenMinusA.range.contains(Property.Range(lte = Some(10))))
  }

  test("Range: multiplying by a non-negative literal scales a known bound") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(2)))))
    val state = analyzeOne(project(read(), "x", Arithmetic("*", List(col("amount", Some(source.location)), Literal(3, "integer")))), axioms)
    assert(state.range.contains(Property.Range(gte = Some(6))))
  }

  test("Range: multiplying by a non-negative literal on the LEFT also scales the bound (3 * amount, not just amount * 3)") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(2)))))
    val state = analyzeOne(project(read(), "x", Arithmetic("*", List(Literal(3, "integer"), col("amount", Some(source.location))))), axioms)
    assert(state.range.contains(Property.Range(gte = Some(6))))
  }

  test("Range: multiplying by a negative literal on the left swaps the bound's side") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(2)))))
    val state = analyzeOne(project(read(), "x", Arithmetic("*", List(Literal(-3, "integer"), col("amount", Some(source.location))))), axioms)
    assert(state.range.contains(Property.Range(lte = Some(-6))))
  }

  test("Range: multiplying by a negative literal on the right swaps the bound's side") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(2)))))
    val state = analyzeOne(project(read(), "x", Arithmetic("*", List(col("amount", Some(source.location)), Literal(-3, "integer")))), axioms)
    assert(state.range.contains(Property.Range(lte = Some(-6))))
  }

  test("Range: a Filter establishing a lower bound, tightened by a second AND-ed upper bound") {
    val filtered = Filter(read(), BooleanExpr("AND", List(Comparison(">=", col("amount"), Literal(0, "integer")), Comparison("<=", col("amount"), Literal(100, "integer")))))
    val state = analyzeOne(project(filtered, "amount", col("amount")))
    assert(state.range.contains(Property.Range(gte = Some(0), lte = Some(100))))
  }

  test("Range: a literal on the left of a comparison flips the operator correctly (0 <= amount means amount >= 0)") {
    val filtered = Filter(read(), Comparison("<=", Literal(0, "integer"), col("amount")))
    val state = analyzeOne(project(filtered, "amount", col("amount")))
    assert(state.range.contains(Property.Range(gte = Some(0))))
  }

  // --- Cast --------------------------------------------------------------------

  test("Cast: with the source type unknown, nothing is known of the result, not even that it is not null") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0)))))
    val state = analyzeOne(project(read(), "x", Cast(col("amount", Some(source.location)), "double")), axioms)
    assert(state == ColumnPropertyState.Unknown)
  }

  // --- Aggregate/Window --------------------------------------------------------

  test("Aggregate: over the whole input, a sum of not-null values can be null: the input may be empty") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val agg = Aggregate(read(), groupBy = Nil, aggregates = List(NamedExpr("total", AggregateCall("SUM", col("amount", Some(source.location))))))
    val state = analyzeOne(agg, axioms)
    assert(state == ColumnPropertyState.Unknown)
    val count = analyzeOne(Aggregate(read(), Nil, List(NamedExpr("n", AggregateCall("COUNT", Literal("*", "wildcard"))))))
    assert(count == ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0)))), "a count is never null, and can be 0")
    val opaque = analyzeOne(Aggregate(read(), Nil, List(NamedExpr("n", AggregateCall("SKEWNESS", col("amount"))))))
    assert(opaque == ColumnPropertyState.Unsupported)
  }

  test("Aggregate: a reference from an outer Project to the aggregate's own declared name resolves the same way outputsOfT would") {
    val axioms = Map(ColumnRef("customer_id", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val agg = Aggregate(
      read(),
      groupBy = List(col("customer_id", Some(source.location))),
      aggregates = List(NamedExpr("customer_id", col("customer_id", Some(source.location))), NamedExpr("total", AggregateCall("COUNT", Literal(1, "integer"))))
    )
    val outer = Project(agg, List(NamedExpr("out", col("customer_id"))))
    val state = analyzeOne(outer, axioms)
    assert(state.notNull == NullabilityFact.Proven)

    val outerTotal = Project(agg, List(NamedExpr("out", col("total"))))
    assert(analyzeOne(outerTotal, axioms) == ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(1)))), "a group has a row")
  }

  test("Aggregate: a bare groupBy passthrough column keeps its own axiom") {
    val axioms = Map(ColumnRef("customer_id", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val agg = Aggregate(
      read(),
      groupBy = List(col("customer_id", Some(source.location))),
      aggregates = List(NamedExpr("customer_id", col("customer_id", Some(source.location))))
    )
    val state = analyzeOne(agg, axioms)
    assert(state.notNull == NullabilityFact.Proven)
    assert(!state.unsupported)
  }

  test("Window: a row's number is at least 1 and never null; another row's value is the column's, or null where there is no such row") {
    val windowed = Window(read(), windowExprs = List(NamedExpr("rn", Function("ROW_NUMBER", Nil))))
    assert(analyzeOne(project(windowed, "rn", col("rn"))) == ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(1)))))
    val lag = Window(read(), windowExprs = List(NamedExpr("before", Function("LAG", List(Literal(1, "integer"), Literal(-1, "integer"), Literal(null, "void"))))))
    val before = analyzeOne(project(lag, "before", col("before")))
    assert(before.notNull == NullabilityFact.Unknown && before.values.contains(Set(BigDecimal(1))))
  }

  // --- Unsupported-construct propagation (§3.7) --------------------------------

  test("an unrecognized Function is NOT flagged unsupported on its own") {
    val state = analyzeOne(project(read(), "x", Function("SOME_UNKNOWN_FN", List(col("amount")))))
    assert(!state.unsupported, "an unrecognized Function is still a fully-understood shape, just with no value-domain rule")
  }

  test("an UnknownExpression is flagged unsupported") {
    val state = analyzeOne(project(read(), "x", UnknownExpression("opaque construct")))
    assert(state.unsupported)
  }

  test("NotNull: a Comparison of two Proven operands is itself Proven") {
    val axioms = Map(
      ColumnRef("a", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven),
      ColumnRef("b", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven)
    )
    val state = analyzeOne(project(read(), "x", Comparison(">", col("a", Some(source.location)), col("b", Some(source.location)))), axioms)
    assert(state.notNull == NullabilityFact.Proven)
  }

  test("unsupported propagates through a Comparison when only ONE side is opaque") {
    val state = analyzeOne(project(read(), "x", Comparison("=", UDF(None, Nil), Literal(1, "integer"))))
    assert(state.unsupported)
  }

  test("an AggregateCall outside an Aggregate or Window (a malformed hand-built plan) resolves as one with no group") {
    val state = analyzeOne(project(read(), "x", AggregateCall("SUM", Literal(1, "integer"))))
    assert(state.notNull == NullabilityFact.Unknown)
  }

  test("a reference an inner Project simply doesn't declare resolves to Unknown, not a crash") {
    val inner = Project(read(), List(NamedExpr("a", col("a"))))
    val outer = Project(inner, List(NamedExpr("b", col("b"))))
    val state = analyzeOne(outer)
    assert(state == ColumnPropertyState.Unknown)
  }

  test("an inner Project with multiple declared columns resolves the one actually named, not a different one") {
    val axioms = Map(
      ColumnRef("a", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven),
      ColumnRef("b", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Unknown)
    )
    val inner = Project(read(), List(NamedExpr("a", col("a", Some(source.location))), NamedExpr("b", col("b", Some(source.location)))))
    val outer = Project(inner, List(NamedExpr("out", col("b"))))
    val state = analyzeOne(outer, axioms)
    assert(state.notNull == NullabilityFact.Unknown, "must resolve 'b' specifically, not accidentally fall through to 'a'")
  }

  test("a Literal typed as a non-numeric type never gets a Range, even if its value would parse as one") {
    val state = analyzeOne(project(read(), "x", Literal("123", "string")))
    assert(state.range.isEmpty, "a string-typed literal must never be treated as numeric just because its text happens to look numeric")
  }

  test("unsupported propagates through an otherwise-ordinary operation wrapping it") {
    val state = analyzeOne(project(read(), "x", Arithmetic("+", List(UDF(None, Nil), Literal(1, "integer")))))
    assert(state.unsupported)
  }

  test("Function: unsupported propagates when ANY argument is unsupported, not only when ALL are") {
    val oneBad = Function("SOME_FN", List(col("clean"), UDF(None, Nil)))
    val state = analyzeOne(project(read(), "x", oneBad))
    assert(state.unsupported, "a single opaque argument must taint the whole call, not require every argument to be opaque")
  }

  test("Union: branches of different widths align by position up to the narrowest one, not the widest") {
    val wide = Project(read(Some("l")), List(NamedExpr("a", col("a")), NamedExpr("b", col("b"))))
    val narrow = Project(read(Some("r")), List(NamedExpr("a", Literal(1, "integer"))))
    // The narrower branch has only 1 column; the analysis must not crash or
    // fabricate a phantom second column out of the wider branch alone.
    val results = PropertyAnalysis.analyze(Write(DatasetRef("gold.out"), Union(List(wide, narrow))), Map.empty)
    assert(results.size == 1, s"expected alignment to the narrowest (1-column) branch, got ${results.size} columns")
  }

  // --- Struct/nested fields: construct-then-extract (§3.8) --------------------

  test("StructField(StructConstruct(...), name): resolves straight through to the matching field's own value state") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string"), "city" -> Literal("SF", "string")))
    val state = analyzeOne(project(read(), "z", StructField(built, "zip")))
    assert(state.equalsConstant.contains(Property.EqualsConstant("94107", "string")))
    assert(!state.unsupported)
  }

  test("StructField(StructConstruct(...), name): picks the field actually named, not merely the first one") {
    val built = StructConstruct(List("a" -> Literal(1, "integer"), "b" -> Literal(2, "integer")))
    val stateA = analyzeOne(project(read(), "x", StructField(built, "a")))
    val stateB = analyzeOne(project(read(), "x", StructField(built, "b")))
    assert(stateA.equalsConstant.contains(Property.EqualsConstant(1, "integer")))
    assert(stateB.equalsConstant.contains(Property.EqualsConstant(2, "integer")))
  }

  test("StructField(StructConstruct(...), name): a real axiom-backed range flows through the extracted field too") {
    val axioms = Map(ColumnRef("amount", Some(source.location)) -> ColumnPropertyState(range = Some(Property.Range(gte = Some(0)))))
    val built = StructConstruct(List("amt" -> col("amount", Some(source.location))))
    val state = analyzeOne(project(read(), "x", StructField(built, "amt")), axioms)
    assert(state.range.contains(Property.Range(gte = Some(0))))
  }

  test("StructField(StructConstruct(...), name): a name not present among the constructed fields is Unknown-with-unsupported") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string")))
    val state = analyzeOne(project(read(), "x", StructField(built, "missing_field")))
    assert(state == ColumnPropertyState.Unknown.copy(unsupported = true))
  }

  test("StructField(other, name): any non-StructConstruct struct expression is Unknown-with-unsupported, even over a Proven-axiom column") {
    val axioms = Map(ColumnRef("address", Some(source.location)) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val state = analyzeOne(project(read(), "x", StructField(col("address", Some(source.location)), "zip")), axioms)
    assert(state.unsupported)
    assert(state.notNull == NullabilityFact.Unknown, "the input struct's own axiom must not leak into an unresolvable nested-field access")
  }

  test("StructField(other, name): a struct value wrapped in a UDF stays Unknown-with-unsupported, not a crash") {
    val state = analyzeOne(project(read(), "x", StructField(UDF(Some("f"), Nil), "zip")))
    assert(state.unsupported)
  }

  test("StructField(StructField(StructConstruct(...), name1), name2): resolves through a doubly-nested struct construction") {
    // struct(geo = struct(code = "XYZ")).geo.code
    val built = StructConstruct(List("geo" -> StructConstruct(List("code" -> Literal("XYZ", "string")))))
    val state = analyzeOne(project(read(), "x", StructField(StructField(built, "geo"), "code")))
    assert(state.notNull == NullabilityFact.Proven)
    assert(state.equalsConstant.contains(Property.EqualsConstant("XYZ", "string")))
  }

  test("StructField(StructField(StructConstruct(...), name1), name2): None when the OUTER field name isn't present at the inner level") {
    // struct(geo = struct(code = "XYZ")).missing.code - "missing" isn't a field geo's struct declares
    val built = StructConstruct(List("geo" -> StructConstruct(List("code" -> Literal("XYZ", "string")))))
    val state = analyzeOne(project(read(), "x", StructField(StructField(built, "missing"), "code")))
    assert(state.unsupported)
  }

  test("StructField(StructField(StructConstruct(...), name1), name2): unsupported when the intermediate field's value isn't itself a struct") {
    // struct(geo = "not a struct").geo.code - "geo" resolves to a plain Literal, not a StructConstruct,
    // so nothing beneath it (.code) can be traced through - the type-guard in
    // reduceToStructConstruct, not just the field-name match, is what decides this.
    val built = StructConstruct(List("geo" -> Literal("flat", "string")))
    val state = analyzeOne(project(read(), "x", StructField(StructField(built, "geo"), "code")))
    assert(state.unsupported)
  }

  test("StructConstruct: a freshly-built struct is provably NotNull, regardless of any individual field's own nullability") {
    val built = StructConstruct(List("zip" -> Literal(null, "string"), "city" -> Literal("SF", "string")))
    val state = analyzeOne(project(read(), "addr", built))
    assert(state.notNull == NullabilityFact.Proven, "constructing the struct itself never yields SQL NULL, independent of its fields")
  }

  test("StructConstruct: NotNull holds even when a field's own value is opaque (a UDF)") {
    val built = StructConstruct(List("risk" -> UDF(Some("f"), Nil)))
    val state = analyzeOne(project(read(), "addr", built))
    assert(state.notNull == NullabilityFact.Proven)
  }

  test("StructConstruct: an empty struct construction is still provably NotNull") {
    val state = analyzeOne(project(read(), "addr", StructConstruct(Nil)))
    assert(state.notNull == NullabilityFact.Proven)
  }

  // --- Length (string constraints, §3.9) ---------------------------------------

  test("Length: a string literal is provably its own exact length") {
    val state = analyzeOne(project(read(), "x", Literal("ABCDEFGHIJ", "string")))
    assert(state.length.contains(Property.Length(exact = Some(10))))
  }

  test("Length: an empty-string literal has exact length 0, not treated as absent") {
    val state = analyzeOne(project(read(), "x", Literal("", "string")))
    assert(state.length.contains(Property.Length(exact = Some(0))))
  }

  test("Length: a numeric literal never gets a Length fact, even though its printed form has a length") {
    val state = analyzeOne(project(read(), "x", Literal(12345, "integer")))
    assert(state.length.isEmpty)
  }

  test("Length: propagates through a pure passthrough from an input axiom, the same as Range/NotNull (Example 5's shape)") {
    val axioms = Map(ColumnRef("identifier", Some(source.location)) -> ColumnPropertyState(length = Some(Property.Length(exact = Some(10)))))
    val state = analyzeOne(project(read(), "identifier", col("identifier", Some(source.location))), axioms)
    assert(state.length.contains(Property.Length(exact = Some(10))))
  }

  test("Length: a plain passthrough with no axiom proves nothing") {
    val state = analyzeOne(project(read(), "identifier", col("identifier")))
    assert(state.length.isEmpty)
  }

  test("Length: LENGTH(...) bridges to a numeric Range equal to its argument's own exact length") {
    val state = analyzeOne(project(read(), "x", Function("LENGTH", List(Literal("ABCDEFGHIJ", "string")))))
    assert(state.range.contains(Property.Range(gte = Some(10), lte = Some(10))))
  }

  test("Length: LENGTH(...) bridges a min/max Length envelope to the equivalent gte/lte Range") {
    val axioms = Map(ColumnRef("identifier", Some(source.location)) -> ColumnPropertyState(length = Some(Property.Length(min = Some(1), max = Some(50)))))
    val state = analyzeOne(project(read(), "x", Function("LENGTH", List(col("identifier", Some(source.location))))), axioms)
    assert(state.range.contains(Property.Range(gte = Some(1), lte = Some(50))))
  }

  test("Length: LENGTH(...) is never negative, whatever its argument") {
    val state = analyzeOne(project(read(), "x", Function("LENGTH", List(col("identifier")))))
    assert(state.range.contains(Property.Range(gte = Some(0))))
    assert(!state.unsupported, "LENGTH is still a recognized, understood construct even with no length rule to apply")
  }

  test("Length: CHAR_LENGTH and CHARACTER_LENGTH are recognized aliases of LENGTH") {
    val charLength = analyzeOne(project(read(), "x", Function("CHAR_LENGTH", List(Literal("ABCDE", "string")))))
    val characterLength = analyzeOne(project(read(), "x", Function("CHARACTER_LENGTH", List(Literal("ABCDE", "string")))))
    assert(charLength.range.contains(Property.Range(gte = Some(5), lte = Some(5))))
    assert(characterLength.range.contains(Property.Range(gte = Some(5), lte = Some(5))))
  }

  test("Length: UPPER/LOWER preserve the argument's own exact Length verbatim") {
    val upper = analyzeOne(project(read(), "x", Function("UPPER", List(Literal("hello", "string")))))
    val lower = analyzeOne(project(read(), "x", Function("LOWER", List(Literal("hello", "string")))))
    assert(upper.length.contains(Property.Length(exact = Some(5))))
    assert(lower.length.contains(Property.Length(exact = Some(5))))
  }

  test("Length: TRIM of a known text is that text trimmed") {
    val state = analyzeOne(project(read(), "x", Function("TRIM", List(Literal("  hi  ", "string")))))
    assert(state.values.contains(Set("hi")) && state.length.contains(Property.Length(exact = Some(2))))
  }

  test("Length: TRIM over an argument with only a known max keeps that same max, not a fresh exact") {
    val axioms = Map(ColumnRef("identifier", Some(source.location)) -> ColumnPropertyState(length = Some(Property.Length(max = Some(20)))))
    val state = analyzeOne(project(read(), "x", Function("TRIM", List(col("identifier", Some(source.location))))), axioms)
    assert(state.length.contains(Property.Length(max = Some(20))))
  }

  test("Length: TRIM over an argument with no known length at all proves nothing") {
    val state = analyzeOne(project(read(), "x", Function("TRIM", List(col("identifier")))))
    assert(state.length.isEmpty)
  }

  test("Length: LTRIM and RTRIM are recognized aliases of TRIM, with the same upper-bound-only rule") {
    val ltrim = analyzeOne(project(read(), "x", Function("LTRIM", List(Literal("  hi  ", "string")))))
    val rtrim = analyzeOne(project(read(), "x", Function("RTRIM", List(Literal("  hi  ", "string")))))
    assert(ltrim.length.contains(Property.Length(max = Some(6))))
    assert(rtrim.length.contains(Property.Length(max = Some(6))))
  }

  test("Length: unsupported propagates through LENGTH/UPPER/TRIM when the argument is opaque") {
    assert(analyzeOne(project(read(), "x", Function("LENGTH", List(UDF(None, Nil))))).unsupported)
    assert(analyzeOne(project(read(), "x", Function("UPPER", List(UDF(None, Nil))))).unsupported)
    assert(analyzeOne(project(read(), "x", Function("TRIM", List(UDF(None, Nil))))).unsupported)
  }

  test("Length: Cast drops the Length fact, the same as it already drops Range/EqualsConstant/OneOf") {
    val axioms = Map(ColumnRef("identifier", Some(source.location)) -> ColumnPropertyState(length = Some(Property.Length(exact = Some(10)))))
    val state = analyzeOne(project(read(), "x", Cast(col("identifier", Some(source.location)), "string")), axioms)
    assert(state.length.isEmpty)
  }

  test("Length: a CASE WHEN of two different-length string literals proves only the enclosing min/max envelope, never a false exact") {
    val branches = List((col("is_short"), Literal("ab", "string")))
    val state = analyzeOne(project(read(), "x", Conditional(branches, Some(Literal("abcdefghij", "string")))))
    assert(state.length.contains(Property.Length(min = Some(2), max = Some(10))))
  }

  test("Conditional: a later branch's narrowing correctly inherits an EARLIER branch's condition negated, not asserted true") {
    // WHEN amount < 0 THEN -1
    // WHEN amount < 10 THEN amount   -- must be narrowed by NOT(amount < 0) i.e. amount >= 0, combined with amount < 10
    // ELSE 999
    val branch1Cond = Comparison("<", col("amount"), Literal(0, "integer"))
    val branch2Cond = Comparison("<", col("amount"), Literal(10, "integer"))
    val plan = project(
      read(),
      "amount",
      Conditional(List((branch1Cond, Literal(-1, "integer")), (branch2Cond, col("amount"))), Some(Literal(999, "integer")))
    )
    val state = analyzeOne(plan)
    // If branch2's narrowing wrongly inherited branch1's condition asserted
    // TRUE instead of negated, the union's lower bound collapses to
    // unbounded (None) instead of the correct gte=-1 - see this test's
    // derivation in the commit that added it for the full arithmetic.
    assert(state.range.exists(_.gte.contains(BigDecimal(-1))), s"expected a provable lower bound of -1, got ${state.range}")
    assert(state.range.exists(_.lte.contains(BigDecimal(999))), s"expected a provable upper bound of 999, got ${state.range}")
  }

  // --- definingExpr / analyzeExpr (nested-field tracing support) -------------

  test("definingExpr: returns the defining Expr and its resolving input Plan directly beneath a Write's Project") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string")))
    val plan = Write(DatasetRef("gold.out"), project(read(), "address", built))
    assert(PropertyAnalysis.definingExpr(plan, "address") == Some((built, read())))
  }

  test("definingExpr: returns None when the requested name isn't defined by the top Project at all") {
    val plan = Write(DatasetRef("gold.out"), project(read(), "other", col("other")))
    assert(PropertyAnalysis.definingExpr(plan, "address") == None)
  }

  test("definingExpr: chases a single level of ColumnReference indirection back to the real defining Expr") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string")))
    val inner = project(read(), "address", built)
    val outer = project(inner, "address", col("address"))
    val plan = Write(DatasetRef("gold.out"), outer)
    assert(PropertyAnalysis.definingExpr(plan, "address") == Some((built, read())))
  }

  test("definingExpr: chases multiple levels of ColumnReference indirection through an intervening Filter") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string")))
    val innermost = project(read(), "address", built)
    val filtered = Filter(innermost, Function("ISNOTNULL", List(col("address"))))
    val mid = project(filtered, "address", col("address"))
    val outer = project(mid, "address", col("address"))
    val plan = Write(DatasetRef("gold.out"), outer)
    assert(PropertyAnalysis.definingExpr(plan, "address") == Some((built, read())))
  }

  test("definingExpr: passes through Sort and Limit exactly as it does Filter") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string")))
    val sorted = Sort(project(read(), "address", built), List(SortOrder(col("address"), ascending = true)))
    val limited = Limit(sorted, 10)
    val plan = Write(DatasetRef("gold.out"), limited)
    assert(PropertyAnalysis.definingExpr(plan, "address") == Some((built, read())))
  }

  test("definingExpr: returns None for a struct read straight from an input Read, with no intervening Project at all") {
    val plan = Write(DatasetRef("gold.out"), read())
    assert(PropertyAnalysis.definingExpr(plan, "address") == None)
  }

  test("definingExpr: returns None when a ColumnReference chain bottoms out at a bare Read (struct passed straight through)") {
    val plan = Write(DatasetRef("gold.out"), project(read(), "address", col("address")))
    assert(PropertyAnalysis.definingExpr(plan, "address") == None)
  }

  test("definingExpr: returns None for an Aggregate output - no single defining Expr in the same sense") {
    val agg = Aggregate(read(), groupBy = Nil, aggregates = List(NamedExpr("address", AggregateCall("SUM", col("amount")))))
    val plan = Write(DatasetRef("gold.out"), agg)
    assert(PropertyAnalysis.definingExpr(plan, "address") == None)
  }

  test("definingExpr: returns None for a Window output") {
    val windowed = Window(read(), windowExprs = List(NamedExpr("address", Function("ROW_NUMBER", Nil))))
    val plan = Write(DatasetRef("gold.out"), windowed)
    assert(PropertyAnalysis.definingExpr(plan, "address") == None)
  }

  test("definingExpr: returns None for a Union output") {
    val left = project(read(Some("l")), "address", StructConstruct(List("zip" -> Literal("1", "string"))))
    val right = project(read(Some("r")), "address", StructConstruct(List("zip" -> Literal("2", "string"))))
    val plan = Write(DatasetRef("gold.out"), Union(List(left, right)))
    assert(PropertyAnalysis.definingExpr(plan, "address") == None)
  }

  test("definingExpr: returns None for a Join output") {
    val left = project(read(Some("l")), "address", StructConstruct(List("zip" -> Literal("1", "string"))))
    val right = read(Some("r"))
    val joined = Join(left, right, JoinType.Inner, None)
    val plan = Write(DatasetRef("gold.out"), joined)
    assert(PropertyAnalysis.definingExpr(plan, "address") == None)
  }

  test("analyzeExpr: resolves an already-extracted Expr the same way analyze resolves it inline") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string")))
    val state = PropertyAnalysis.analyzeExpr(StructField(built, "zip"), read(), Map.empty)
    assert(state.notNull == NullabilityFact.Proven)
    assert(state.equalsConstant.contains(Property.EqualsConstant("94107", "string")))
  }

  test("a generator or an expansion keeps what is proven of its input's columns, and defines no column's expression") {
    val orders = Read(DatasetRef("orders"))
    val id = ColumnReference(ColumnRef("id", Some("orders")))
    val notNull = Map(ColumnRef("id", Some("orders")) -> ColumnPropertyState(notNull = NullabilityFact.Proven))
    val g = Generate(Project(orders, List(NamedExpr("id", id))), Function("explode", List(id)), List("x"))
    val e = Expand(Project(orders, List(NamedExpr("id", id))), List(List(id)), List("id"))
    for (node <- List(g, e)) {
      assert(PropertyAnalysis.analyze(Write(DatasetRef("out"), node), notNull).head.state.notNull == NullabilityFact.Proven)
      val above = Project(node, List(NamedExpr("id", ColumnReference(ColumnRef("id")))))
      assert(PropertyAnalysis.analyze(Write(DatasetRef("out"), above), notNull).head.state.notNull == NullabilityFact.Proven)
      assert(PropertyAnalysis.definingExpr(node, "id").isEmpty)
    }
    assert(PropertyAnalysis.analyze(Write(DatasetRef("out"), Project(Project(orders, List(NamedExpr("id", id))), List(NamedExpr("id", ColumnReference(ColumnRef("id")))))), notNull)
      .head.state.notNull == NullabilityFact.Proven, "the same projection without one keeps it: the control")
  }

  // --- Columns told apart, and plans as an engine writes them --------------------

  private val at = source.location
  private def given(states: (String, ColumnPropertyState)*) = states.map { case (n, s) => ColumnRef(n, Some(at)) -> s }.toMap
  private val positive = ColumnPropertyState(range = Some(Property.Range(gte = Some(0))))
  private val proven = ColumnPropertyState(notNull = NullabilityFact.Proven)
  private def named(plan: Plan, name: String, axioms: Map[ColumnRef, ColumnPropertyState] = Map.empty) = PropertyAnalysis.analyzeColumn(Write(DatasetRef("out"), plan), name, axioms)
  private def select(input: Plan, columns: (String, Expr)*) = Project(input, columns.map { case (n, e) => NamedExpr(n, e) }.toList)
  private def atLeast(c: Expr, n: Int) = Comparison(">=", c, Literal(n, "integer"))

  test("a read with nothing above it is asked for its columns by name, in either case") {
    assert(named(read(), "amount", given("amount" -> positive)) == positive && named(read(), "Amount", given("amount" -> positive)) == positive)
    assert(named(read(), "other", given("amount" -> positive)) == ColumnPropertyState.Unknown)
  }

  test("a filter counts wherever it is: under a projection, over one, and over a read") {
    val bounded = Property.Range(gte = Some(0))
    assert(named(Filter(read(), atLeast(col("amount", Some(at)), 0)), "amount").range.contains(bounded))
    assert(named(Filter(select(read(), "amount" -> col("amount", Some(at))), atLeast(col("amount", Some(at)), 0)), "amount").range.contains(bounded))
    assert(named(Filter(select(read(), "amount" -> col("amount", Some(at)), "x" -> Literal(1, "integer")), atLeast(col("x"), 0)), "amount").range.isEmpty)
  }

  test("a filter on one of two columns of a name says nothing of the other") {
    val (a, b) = (Read(DatasetRef("a"), Some("a")), Read(DatasetRef("b"), Some("b")))
    val filtered = Filter(Join(a, b, JoinType.Inner), atLeast(col("n", Some("a")), 0))
    assert(named(select(filtered, "x" -> col("n", Some("a"))), "x").range.isDefined && named(select(filtered, "x" -> col("n", Some("b"))), "x").range.isEmpty)
    val both = select(Join(a, b, JoinType.Inner), "n" -> col("n", Some("a")), "n" -> col("n", Some("b")))
    assert(named(Filter(both, atLeast(col("n", Some("a")), 0)), "n").range.isEmpty, "the output is one of the two")
  }

  test("two columns of one name are told apart by identity, and otherwise only what is true of both is claimed") {
    def id(n: Long) = ColumnReference(ColumnRef("id", Some(at), Some(n)))
    val inner = select(read(), "id" -> id(1), "id" -> id(2))
    val twice = Project(Union(List(select(read(), "id" -> Literal(1, "integer"), "id" -> Literal(null, "integer")))), List(NamedExpr("x", col("id"))))
    assert(named(twice, "x").notNull == NullabilityFact.Unknown)
    val filtered = Filter(inner, Function("ISNOTNULL", List(id(1))))
    assert(named(select(filtered, "x" -> id(1)), "x").notNull == NullabilityFact.Proven && named(select(filtered, "x" -> id(2)), "x").notNull == NullabilityFact.Unknown)
  }

  test("a union matches its inputs by position, whatever they call the column") {
    val union = Union(List(select(read(), "x" -> col("amount", Some(at)), "y" -> col("qty", Some(at))), select(read(), "a" -> col("qty", Some(at)), "x" -> col("amount", Some(at)))))
    val states = given("amount" -> positive)
    assert(named(union, "x", states).range.isEmpty && named(select(union, "out" -> col("x")), "out", states).range.isEmpty)
    assert(named(select(union, "out" -> col("x")), "out", states ++ given("qty" -> positive)).range.isDefined)
    assert(named(select(union, "out" -> col("a")), "out", states) == ColumnPropertyState.Unknown, "only the first input's names are the union's")
    val reads = Union(List(read(), Read(DatasetRef("other"))))
    assert(named(select(reads, "out" -> col("amount")), "out", states).range.isEmpty, "nothing is known of the other read")
    assert(named(select(Union(List(read(), read())), "out" -> col("amount")), "out", states) == positive)
  }

  test("a join's condition holds of the rows it keeps, and a side filled with nulls loses only that it is not null") {
    val (l, r) = (Read(DatasetRef("l"), Some("l")), Read(DatasetRef("r"), Some("r")))
    val axioms = Map(ColumnRef("n", Some("r")) -> positive.copy(notNull = NullabilityFact.Proven), ColumnRef("n", Some("l")) -> positive.copy(notNull = NullabilityFact.Proven))
    def of(kind: JoinType, side: String, column: String) =
      named(select(Join(l, r, kind, Some(Comparison("=", col("id", Some("l")), col("id", Some("r"))))), "x" -> col(column, Some(side))), "x", axioms)
    import JoinType._
    val keyNotNull = List((Inner, true, true), (Cross, true, true), (LeftOuter, false, false), (RightOuter, false, false), (FullOuter, false, false), (LeftSemi, true, false), (LeftAnti, false, false))
    keyNotNull.foreach { case (kind, left, right) =>
      assert((of(kind, "l", "id").notNull == NullabilityFact.Proven) == left, s"$kind, left key")
      assert((of(kind, "r", "id").notNull == NullabilityFact.Proven) == right, s"$kind, right key")
      assert(of(kind, "l", "n").range == positive.range && of(kind, "r", "n").range == positive.range, s"$kind keeps the range")
    }
    val stays = List((Inner, true, true), (LeftOuter, true, false), (RightOuter, false, true), (FullOuter, false, false), (LeftSemi, true, false), (LeftAnti, true, false))
    stays.foreach { case (kind, left, right) =>
      assert((of(kind, "l", "n").notNull == NullabilityFact.Proven) == left && (of(kind, "r", "n").notNull == NullabilityFact.Proven) == right, s"$kind, not null")
    }
  }

  test("a name both sides of a join have is the side's that has the column") {
    def id(q: String, n: Long) = ColumnReference(ColumnRef("id", Some(q), Some(n)))
    val (l, r) = (select(Read(DatasetRef("l"), Some("l")), "id" -> id("l", 1)), select(Read(DatasetRef("r"), Some("r")), "id" -> id("r", 2)))
    val axioms = Map(ColumnRef("id", Some("l")) -> proven)
    def out(c: Expr) = named(select(Join(l, r, JoinType.Cross), "x" -> c), "x", axioms).notNull
    assert(out(id("x", 1)) == NullabilityFact.Proven && out(id("x", 2)) == NullabilityFact.Unknown && out(col("id")) == NullabilityFact.Unknown)
    assert(PropertyAnalysis.analyze(Join(l, r, JoinType.LeftSemi), axioms).map(_.output.name) == List("id"), "a semi join gives its left columns")
    assert(PropertyAnalysis.analyze(Join(l, r, JoinType.Cross), axioms).size == 2)
  }

  test("a constant the code writes is remembered until rows may be dropped") {
    val written = select(read(), "s" -> Conditional(List((col("f"), Literal("OLD", "string"))), Some(col("s"))))
    assert(named(written, "s").written == Set("OLD") && named(Sort(written, Nil), "s").written == Set("OLD"))
    List(Filter(written, col("f")), Limit(written, 5), Join(written, read(), JoinType.Inner), Generate(written, col("xs"), List("x"))).foreach { plan =>
      assert(named(plan, "s").written.isEmpty, plan.getClass.getSimpleName)
      assert(named(select(plan, "s" -> col("s")), "s").written.isEmpty, plan.getClass.getSimpleName)
    }
    List(Join(written, read(), JoinType.LeftOuter), Join(read(), written, JoinType.RightOuter), Generate(written, col("xs"), List("x"), outer = true)).foreach { plan =>
      assert(named(plan, "s").written == Set("OLD"), plan.getClass.getSimpleName)
    }
  }

  test("CASE: without an ELSE the other rows are null, and a branch no row can reach is left out") {
    val status = col("status", Some(at))
    def is(v: String) = Comparison("=", status, Literal(v, "string"))
    val known = given("status" -> ColumnPropertyState(notNull = NullabilityFact.Proven, oneOf = Some(Property.OneOf(Set("A", "B"), "string"))))
    val covering = select(read(), "n" -> Conditional(List((is("A"), Literal(1, "integer")), (is("B"), Literal(2, "integer"))), None))
    val all = named(covering, "n", known)
    assert(all.notNull == NullabilityFact.Proven && all.range.contains(Property.Range(gte = Some(1), lte = Some(2))))
    assert(named(covering, "n").notNull == NullabilityFact.Unknown && named(covering, "n").range.contains(Property.Range(gte = Some(1), lte = Some(2))))
    val dead = select(read(), "n" -> Conditional(List((is("C"), Literal(9, "integer")), (Function("ISNULL", List(status)), Literal(8, "integer"))), Some(Literal(1, "integer"))))
    assert(named(dead, "n", known).values.contains(Set(BigDecimal(1))) && named(dead, "n").values.contains(Set(BigDecimal(1), BigDecimal(8), BigDecimal(9))))
  }

  test("CASE: what a branch's condition says counts in all of its value, not only when that is the bare column") {
    val amount = col("amount", Some(at))
    val clamped = Conditional(List((Comparison("<", amount, Literal(0, "integer")), Literal(0, "integer"))), Some(Arithmetic("*", List(amount, Literal(2, "integer")))))
    assert(named(select(read(), "x" -> clamped), "x").range.contains(Property.Range(gte = Some(0))))
  }

  test("dividing can give null, unless by a constant that is not zero") {
    val states = given("a" -> positive.copy(notNull = NullabilityFact.Proven))
    def over(op: String, d: Expr) = named(select(read(), "x" -> Arithmetic(op, List(col("a", Some(at)), d))), "x", states)
    assert(over("/", Literal(4, "integer")) == ColumnPropertyState(NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0)))))
    assert(over("/", Literal(-4, "integer")).range.contains(Property.Range(lte = Some(0))))
    assert(over("/", Literal(0, "integer")).notNull == NullabilityFact.Unknown && over("/", col("a", Some(at))) == ColumnPropertyState(range = Some(Property.Range(gte = Some(0)))))
    assert(over("%", Literal(4, "integer")).notNull == NullabilityFact.Proven && over("%", Literal(0, "integer")).notNull == NullabilityFact.Unknown)
    assert(over("/", Literal(3, "integer")).range.contains(Property.Range(gte = Some(0))), "a third is no exact decimal, and has a sign")
    assert(over("+", Literal(0, "integer")).notNull == NullabilityFact.Proven && over("*", col("a", Some(at))).range.contains(Property.Range(gte = Some(0))))
  }

  test("an expansion's column is any of its projections', a key it repeats included; what an untranslated node has is not known") {
    val key = col("k", Some(at))
    val expand = Expand(read(), List(List(key, key), List(key, Literal(null, "string"))), List("k", "k"))
    assert(named(select(expand, "x" -> col("k")), "x", given("k" -> proven)).notNull == NullabilityFact.Unknown)
    assert(named(select(Expand(read(), List(List(key)), List("k")), "x" -> col("k")), "x", given("k" -> proven)).notNull == NullabilityFact.Proven)
    assert(named(select(UnknownPlan("x", "x", List(read())), "x" -> col("k")), "x") == ColumnPropertyState.Unsupported)
    assert(named(select(Generate(read(), key, List("e")), "x" -> col("e")), "x") == ColumnPropertyState.Unsupported)
  }

  test("null-safe equality is never null; a function's written parameters are not arguments") {
    assert(named(select(read(), "x" -> Comparison("<=>", col("a"), col("b"))), "x") == proven)
    val hashed = Function("HASH", List(Literal(1, "integer"), Literal("seed=42", "parameter")))
    assert(named(select(read(), "x" -> hashed), "x").notNull == NullabilityFact.Proven)
    val upper = Function("UPPER", List(Literal("a", "string"), Literal("x=y", "parameter")))
    assert(named(select(read(), "x" -> upper), "x").values.contains(Set("A")))
  }

  test("a read's columns are its own: a reference to another read finds nothing in it") {
    val (l, r) = (Read(DatasetRef("l"), Some("l")), Read(DatasetRef("r"), Some("r")))
    val axioms = Map(ColumnRef("n", Some("l")) -> proven, ColumnRef("n", Some("r")) -> positive)
    val joined = Join(l, r, JoinType.Cross)
    assert(named(select(joined, "x" -> col("n", Some("l"))), "x", axioms) == proven && named(select(joined, "x" -> col("n", Some("r"))), "x", axioms) == positive)
    assert(named(select(l, "x" -> col("n", Some("other"))), "x", axioms) == ColumnPropertyState.Unknown)
  }

  test("of two columns of a name, the one passing the reference on is meant, not the other") {
    def id(n: Long) = ColumnReference(ColumnRef("id", Some(at), Some(n)))
    val axioms = given("a" -> proven)
    val inner = select(read(), "id" -> id(1), "id" -> Alias("made", col("a", Some(at))))
    assert(named(select(inner, "x" -> id(1)), "x", axioms).notNull == NullabilityFact.Unknown)
    val filtered = Filter(select(read(), "id" -> id(1), "id" -> id(2)), Function("ISNOTNULL", List(id(2))))
    assert(named(select(filtered, "x" -> id(2)), "x").notNull == NullabilityFact.Proven && named(select(filtered, "x" -> id(1)), "x").notNull == NullabilityFact.Unknown)
  }

  test("a generator keeps its input's columns when asked for by name: its own are unknown, an outer one's rows all stay") {
    val written = select(read(), "s" -> Conditional(List((col("f"), Literal("OLD", "string"))), Some(col("s"))))
    val outer = Generate(written, col("xs"), List("a", "b"), outer = true)
    assert(named(select(outer, "x" -> col("s")), "x").written == Set("OLD") && named(select(outer, "x" -> col("a")), "x") == ColumnPropertyState.Unsupported)
    assert(named(select(Generate(written, col("xs"), List("a", "b")), "x" -> col("s")), "x").written.isEmpty)
  }

  test("null-safe equality with something opaque is still never null, and still opaque") {
    assert(named(select(read(), "x" -> Comparison("<=>", UDF(None, Nil), Literal(1, "integer"))), "x") == proven.copy(unsupported = true))
  }

  private def bounds(gte: Any = null, gt: Any = null, lte: Any = null, lt: Any = null) = {
    def b(v: Any) = Option(v).map(x => BigDecimal(x.toString))
    Property.Range(b(gte), b(gt), b(lte), b(lt))
  }
  private def ranged(gte: Any = null, gt: Any = null, lte: Any = null, lt: Any = null) = ColumnPropertyState(range = Some(bounds(gte, gt, lte, lt)))
  private def number(n: Any) = Literal(n, if (n.isInstanceOf[Int]) "integer" else "decimal")

  test("a remainder is smaller than what it divides by, and has the sign of what is divided") {
    def of(op: String, by: Any, a: ColumnPropertyState) = named(project(read(), "x", Arithmetic(op, List(col("a"), number(by)))), "x", given("a" -> a)).range
    assert(of("%", 5, ranged(gte = 0)).contains(bounds(gte = 0, lt = 5)) && of("%", -5, ranged(gte = 3)).contains(bounds(gte = 0, lt = 5)))
    assert(of("%", 5, ranged(gte = -1)).contains(bounds(gt = -5, lt = 5)) && of("%", 5, ranged(lte = 9)).contains(bounds(gt = -5, lt = 5)) && of("%", 5, proven).contains(bounds(gt = -5, lt = 5)))
    assert(of("%", 0, ranged(gte = 0)).isEmpty)
    assert(of("pmod", 5, ranged(lte = -1)).contains(bounds(gte = 0, lt = 5)) && of("pmod", -5, proven).isEmpty && of("pmod", 0, proven).isEmpty)
  }

  test("a quotient's bounds, where dividing them is exact, and otherwise only its sign") {
    def of(a: ColumnPropertyState, b: Expr, bs: ColumnPropertyState = ColumnPropertyState.Unknown) =
      named(project(read(), "x", Arithmetic("/", List(col("a"), b))), "x", given("a" -> a, "b" -> bs)).range
    assert(of(ranged(gte = 4, lte = 8), number(4)).contains(bounds(gte = 1, lte = 2)) && of(ranged(gte = 4), number(-4)).contains(bounds(lte = -1)))
    assert(of(ranged(gte = 4), number(3)).contains(bounds(gte = 0)), "4/3 is no decimal number")
    assert(of(ranged(gte = -4), number(3)).isEmpty && of(ranged(gte = 4), number(0)).forall(_ == bounds(gte = 0)))
    val (plus, minus, either) = (ranged(gte = 0), ranged(lte = 0), ranged(gte = -1, lte = 1))
    assert(of(plus, col("b"), plus).contains(bounds(gte = 0)) && of(minus, col("b"), minus).contains(bounds(gte = 0)))
    assert(of(plus, col("b"), minus).contains(bounds(lte = 0)) && of(minus, col("b"), plus).contains(bounds(lte = 0)))
    List(plus -> either, either -> plus, minus -> either, either -> minus, either -> either, ranged(gte = -1) -> plus, ranged(lte = 1) -> minus)
      .foreach { case (a, b) => assert(of(a, col("b"), b).isEmpty, s"$a / $b") }
  }

  test("a number times itself, and the difference of two in order, are not negative") {
    def of(e: Expr, input: Plan = read()) = named(project(input, "x", e), "x").range
    assert(of(Arithmetic("*", List(col("a"), col("a")))).contains(bounds(gte = 0)) && of(Arithmetic("*", List(col("a"), col("b")))).isEmpty)
    val inOrder = Filter(read(), Comparison(">=", col("a"), col("b")))
    assert(of(Arithmetic("-", List(col("a"), col("b"))), inOrder).contains(bounds(gte = 0)) && of(Arithmetic("-", List(col("b"), col("a"))), inOrder).isEmpty)
    assert(of(Function("DATE_DIFF", List(col("a"), col("b"))), inOrder).contains(bounds(gte = 0)) && of(Function("DATEDIFF", List(col("b"), col("a"))), inOrder).isEmpty)
  }

  test("a filter that compares two columns gives each the other's bounds, whether the filter or what is below it set them") {
    def of(c: String, condition: Expr, input: Plan = read(), axioms: Map[ColumnRef, ColumnPropertyState] = Map.empty) = named(select(Filter(input, condition), c -> col(c)), c, axioms)
    def and(es: Expr*) = BooleanExpr("AND", es.toList)
    val atLeastB = Comparison(">=", col("a"), col("b"))
    assert(of("a", and(atLeastB, atLeast(col("b"), 3))).range.contains(bounds(gte = 3)))
    assert(of("a", atLeastB, Filter(read(), atLeast(col("b"), 3))).range.contains(bounds(gte = 3)) && of("a", atLeastB, axioms = given("b" -> ranged(gte = 3))).range.contains(bounds(gte = 3)))
    assert(of("a", Comparison(">", col("a"), col("b")), axioms = given("b" -> ranged(gte = 3))).range.contains(bounds(gt = 3)))
    assert(of("b", atLeastB, axioms = given("a" -> ranged(gte = 3))).range.isEmpty, "b is at most a, which has no top")
    assert(of("b", atLeastB, axioms = given("a" -> ranged(lte = 3))).range.contains(bounds(lte = 3)))
    assert(of("a", Comparison("!=", col("a"), col("b")), axioms = given("b" -> ranged(gte = 3))).range.isEmpty)
    assert(of("c", atLeastB, axioms = given("b" -> ranged(gte = 3))).range.isEmpty, "another column is not compared")
    assert(of("a", BooleanExpr("OR", List(atLeastB, atLeast(col("c"), 0))), axioms = given("b" -> ranged(gte = 3))).range.isEmpty)
  }

  test("a filter above a join reaches a column through the one it was matched on") {
    val (l, r) = (read(Some("l")), read(Some("r")))
    val on = Comparison("=", col("k", Some("l")), col("k", Some("r")))
    def of(join: JoinType, side: String = "l", condition: Expr = on, through: Plan => Plan = identity) =
      named(select(Filter(through(Join(l, r, join, Some(condition))), atLeast(col("k", Some("r")), 3)), "x" -> col("k", Some(side))), "x").range
    assert(of(JoinType.Inner).contains(bounds(gte = 3)) && of(JoinType.Inner, side = "r").contains(bounds(gte = 3)))
    assert(of(JoinType.Inner, through = Sort(_, Nil)).contains(bounds(gte = 3)) && of(JoinType.Inner, through = Limit(_, 5)).contains(bounds(gte = 3)))
    assert(of(JoinType.Inner, through = Filter(_, atLeast(col("v", Some("l")), 0))).contains(bounds(gte = 3)))
    assert(of(JoinType.FullOuter).isEmpty, "a row with no match has one of the two null")
    assert(of(JoinType.Inner, condition = Comparison(">=", col("k", Some("l")), col("v", Some("r")))).isEmpty)
    def own(c: String) = col(c, Some(at))
    val filtered = Filter(Filter(read(), Comparison("=", own("a"), own("b"))), atLeast(own("b"), 3))
    assert(named(select(filtered, "a" -> own("a")), "a").range.contains(bounds(gte = 3)))
  }

  test("a join's comparison of two columns bounds them in the rows that match, and in no others") {
    val (l, r) = (Read(DatasetRef("l"), Some("l")), Read(DatasetRef("r"), Some("r")))
    val axioms = Map(ColumnRef("v", Some("r")) -> ranged(gte = 3))
    def of(join: JoinType) = named(select(Join(l, r, join, Some(Comparison(">=", col("a", Some("l")), col("v", Some("r"))))), "x" -> col("a", Some("l"))), "x", axioms).range
    assert(of(JoinType.Inner).contains(bounds(gte = 3)) && of(JoinType.LeftSemi).contains(bounds(gte = 3)))
    List(JoinType.LeftOuter, JoinType.RightOuter, JoinType.FullOuter, JoinType.LeftAnti).foreach(j => assert(of(j).isEmpty, j))
  }

  test("what a filter says of an expression is true of that expression written again, while the rows are the same") {
    val up = Function("UPPER", List(col("s")))
    def isOpen(e: Expr) = Comparison("=", e, Literal("OPEN", "string"))
    val open = Some(Set[Any]("OPEN"))
    def of(input: Plan, e: Expr = up) = named(project(input, "x", e), "x").values
    val filtered = Filter(read(), isOpen(up))
    assert(of(filtered) == open && of(Sort(filtered, Nil)) == open && of(Limit(filtered, 5)) == open && of(Filter(filtered, atLeast(col("a"), 0))) == open)
    assert(of(filtered, Function("LOWER", List(col("s")))).isEmpty && of(filtered, Function("UPPER", List(col("t")))).isEmpty)
    assert(of(project(filtered, "s", col("t"))).isEmpty, "s is another column by then")
    val random = Function("RAND", List(Literal(1L, "long")))
    assert(named(project(Filter(read(), atLeast(random, 1)), "x", random), "x").range.contains(bounds(gte = 0, lt = 1)), "a new number each time")
    val kept = Conditional(List(isOpen(up) -> up), None)
    assert(of(read(), kept) == open)
    assert(of(read(), Conditional(List(BooleanExpr("NOT", List(isOpen(up))) -> Literal("OPEN", "string")), Some(Literal("OPEN", "string")))) == open)
    assert(named(project(read(), "x", Conditional(List(Comparison("<", Arithmetic("+", List(col("a"), col("b"))), Literal(0, "integer")) -> Literal(0, "integer")), Some(Arithmetic("+", List(col("a"), col("b")))))), "x").range.contains(bounds(gte = 0)),
      "where the condition is not true the sum is at least 0, or null")
  }
}
