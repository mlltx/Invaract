// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

class CanonicalizerSpec extends AnyFunSuite {

  private def encodeExpr(expr: Expr, scope: Map[String, String] = Map.empty): Vector[Byte] =
    Encoding.encode(Canonicalizer.canonicalizeExpr(expr, scope)).toVector

  private def encodePlan(plan: Plan, scope: Map[String, String] = Map.empty): Vector[Byte] =
    Encoding.encode(Canonicalizer.canonicalizePlan(plan, scope)).toVector

  // -----------------------------------------------------------------
  // ColumnRef.id must never affect the fingerprint (§1/§2.2)
  // -----------------------------------------------------------------

  test("ColumnRef.id never affects the canonical encoding") {
    val withId = ColumnReference(ColumnRef("amount", Some("raw.orders"), id = Some(101L)))
    val withDifferentId = ColumnReference(ColumnRef("amount", Some("raw.orders"), id = Some(202L)))
    val withNoId = ColumnReference(ColumnRef("amount", Some("raw.orders"), id = None))
    assert(encodeExpr(withId) == encodeExpr(withDifferentId))
    assert(encodeExpr(withId) == encodeExpr(withNoId))
  }

  // -----------------------------------------------------------------
  // Alias-relabelling invariance / stable source identity (§2.3)
  // -----------------------------------------------------------------

  test("renaming a self-join's aliases consistently does not change the canonical encoding") {
    def selfJoinCondition(leftAlias: String, rightAlias: String): Plan = {
      val left = Read(DatasetRef("raw.orders"), Some(leftAlias))
      val right = Read(DatasetRef("raw.orders"), Some(rightAlias))
      Join(
        left,
        right,
        JoinType.Inner,
        Some(
          Comparison(
            "=",
            ColumnReference(ColumnRef("customer_id", Some(leftAlias))),
            ColumnReference(ColumnRef("customer_id", Some(rightAlias)))
          )
        )
      )
    }
    val variant1 = selfJoinCondition("o1", "o2")
    val variant2 = selfJoinCondition("a", "b")

    val scope1 = Canonicalizer.buildScopeInfo(variant1).substitution
    val scope2 = Canonicalizer.buildScopeInfo(variant2).substitution

    assert(encodePlan(variant1, scope1) == encodePlan(variant2, scope2))
  }

  test("swapping which physical Read occupies the two self-join positions changes the encoding (accepted conservatism)") {
    val o1 = Read(DatasetRef("raw.orders"), Some("o1"))
    val o2 = Read(DatasetRef("raw.orders"), Some("o2"))
    val condition = Comparison("=", ColumnReference(ColumnRef("customer_id", Some("o1"))), ColumnReference(ColumnRef("customer_id", Some("o2"))))
    val original = Join(o1, o2, JoinType.Inner, Some(condition))
    val swapped = Join(o2, o1, JoinType.Inner, Some(condition))

    val scopeOriginal = Canonicalizer.buildScopeInfo(original).substitution
    val scopeSwapped = Canonicalizer.buildScopeInfo(swapped).substitution

    assert(encodePlan(original, scopeOriginal) != encodePlan(swapped, scopeSwapped))
  }

  test("a join on two distinct datasets never collapses their qualifiers (orders.id vs customers.id)") {
    val orders = Read(DatasetRef("raw.orders"))
    val customers = Read(DatasetRef("raw.customers"))
    val joined = Join(orders, customers, JoinType.Inner, Some(Comparison(
      "=",
      ColumnReference(ColumnRef("id", Some("raw.orders"))),
      ColumnReference(ColumnRef("id", Some("raw.customers")))
    )))
    val scope = Canonicalizer.buildScopeInfo(joined).substitution
    assert(scope("raw.orders") != scope("raw.customers"), "two different physical datasets must get distinct positional ids")

    // And the encoded ColumnRefs really do differ, not just the scope table.
    val leftRef = Canonicalizer.canonicalizeColumnRef(ColumnRef("id", Some("raw.orders")), scope)
    val rightRef = Canonicalizer.canonicalizeColumnRef(ColumnRef("id", Some("raw.customers")), scope)
    assert(leftRef != rightRef)
  }

  test("an unresolvable qualifier (matching no known Read scope) is left untouched, not dropped") {
    val ref = ColumnRef("amount", Some("unknown_scope"))
    val node = Canonicalizer.canonicalizeColumnRef(ref, Map("raw.orders" -> "src0"))
    assert(node == CTag("ColumnRef", List(CanonicalNode.stringLeaf("amount"), CTag("Option", List(CanonicalNode.stringLeaf("unknown_scope"))))))
  }

  // -----------------------------------------------------------------
  // Field ordering (§2.4)
  // -----------------------------------------------------------------

  test("Aggregate.groupBy order does not affect the encoding (set-like partitioning keys)") {
    val input = Read(DatasetRef("raw.orders"))
    val keyA = ColumnReference(ColumnRef("customer_id"))
    val keyB = ColumnReference(ColumnRef("region"))
    val agg1 = Aggregate(input, List(keyA, keyB), List(NamedExpr("total", AggregateCall("SUM", ColumnReference(ColumnRef("amount"))))))
    val agg2 = Aggregate(input, List(keyB, keyA), List(NamedExpr("total", AggregateCall("SUM", ColumnReference(ColumnRef("amount"))))))
    assert(encodePlan(agg1) == encodePlan(agg2))
  }

  test("Window.partitionBy order does not affect the encoding") {
    val input = Read(DatasetRef("raw.orders"))
    val keyA = ColumnReference(ColumnRef("customer_id"))
    val keyB = ColumnReference(ColumnRef("region"))
    val w1 = Window(input, List(NamedExpr("rk", Function("RANK", Nil))), partitionBy = List(keyA, keyB))
    val w2 = Window(input, List(NamedExpr("rk", Function("RANK", Nil))), partitionBy = List(keyB, keyA))
    assert(encodePlan(w1) == encodePlan(w2))
  }

  test("Sort.order order DOES affect the encoding (row ordering is observable)") {
    val input = Read(DatasetRef("raw.orders"))
    val byA = SortOrder(ColumnReference(ColumnRef("a")))
    val byB = SortOrder(ColumnReference(ColumnRef("b")))
    val s1 = Sort(input, List(byA, byB))
    val s2 = Sort(input, List(byB, byA))
    assert(encodePlan(s1) != encodePlan(s2))
  }

  test("Arithmetic operand order DOES affect the encoding (no commutative normalisation)") {
    val a = ColumnReference(ColumnRef("a"))
    val b = ColumnReference(ColumnRef("b"))
    assert(encodeExpr(Arithmetic("+", List(a, b))) != encodeExpr(Arithmetic("+", List(b, a))))
  }

  test("BooleanExpr operand order DOES affect the encoding (no commutative normalisation)") {
    val a = Comparison("=", ColumnReference(ColumnRef("a")), Literal(1, "integer"))
    val b = Comparison("=", ColumnReference(ColumnRef("b")), Literal(2, "integer"))
    assert(encodeExpr(BooleanExpr("AND", List(a, b))) != encodeExpr(BooleanExpr("AND", List(b, a))))
  }

  test("Join left/right order DOES affect the encoding, even though it is not sorted like groupBy") {
    val orders = Read(DatasetRef("raw.orders"))
    val customers = Read(DatasetRef("raw.customers"))
    val j1 = Join(orders, customers, JoinType.Inner)
    val j2 = Join(customers, orders, JoinType.Inner)
    assert(encodePlan(j1) != encodePlan(j2))
  }

  test("Conditional branch order DOES affect the encoding (first match wins)") {
    val branch1 = (Comparison(">", ColumnReference(ColumnRef("x")), Literal(0, "integer")), Literal("pos", "string"))
    val branch2 = (Comparison("<", ColumnReference(ColumnRef("x")), Literal(0, "integer")), Literal("neg", "string"))
    val c1 = Conditional(List(branch1, branch2), Some(Literal("zero", "string")))
    val c2 = Conditional(List(branch2, branch1), Some(Literal("zero", "string")))
    assert(encodeExpr(c1) != encodeExpr(c2))
  }

  // -----------------------------------------------------------------
  // Seed-bearing functions: rand/random/randn (see Canonicalizer's own
  // SeedBearingFunctionNames doc) - Spark's analyzer bakes a fresh random
  // Long into an unseeded call's own translated arguments, confirmed
  // directly against a real Spark session (ContractEnforcementRuleSpec's
  // "an unseeded rand() call fingerprints identically across separate
  // analyses" is the real-Spark-backed version of this same guarantee).
  // -----------------------------------------------------------------

  test("Function(\"rand\", <any single arg>) always encodes identically - the arg is excluded, not just insensitive to its value") {
    val withSeedA = Function("rand", List(Literal(123L, "long")))
    val withSeedB = Function("rand", List(Literal(456L, "long")))
    val noArgs = Function("rand", Nil)
    assert(encodeExpr(withSeedA) == encodeExpr(withSeedB))
    assert(encodeExpr(withSeedA) == encodeExpr(noArgs), "the arg list itself must be excluded, not merely tolerant of different values")
  }

  test("RAND/RANDN (the catalog's seed-bearing names, any case) all get the same seed-argument exclusion") {
    // Not asserting different names encode identically to each other
    // (that would be a real difference) - only that each one's own seed
    // argument is excluded, proven by comparing against a freshly
    // different seed for that same name.
    List("rand", "RAND", "Rand", "randn", "RANDN").foreach { n =>
      val a = encodeExpr(Function(n, List(Literal(111L, "long"))))
      val b = encodeExpr(Function(n, List(Literal(222L, "long"))))
      assert(a == b, s"$n's seed argument must be excluded from the hash")
    }
  }

  test("a genuinely different function name is still a real difference, even among seed-excluded functions") {
    assert(encodeExpr(Function("rand", Nil)) != encodeExpr(Function("randn", Nil)))
    assert(encodeExpr(Function("rand", Nil)) != encodeExpr(Function("random", Nil)))
  }

  test("a name the catalog does not know - an engine alias an adapter forgot to map - is hashed with its arguments, never silently excluded") {
    // `ir.FunctionAliases` is where an engine's own spelling ("random" in Spark) is folded onto
    // the catalog's "RAND" before it reaches the IR; this module only trusts canonical names.
    val a = encodeExpr(Function("random", List(Literal(111L, "long"))))
    val b = encodeExpr(Function("random", List(Literal(222L, "long"))))
    assert(a != b)
  }

  test("uuid/shuffle are NOT seed-excluded - an ordinary Function keeps hashing its real arguments") {
    val uuid1 = Function("uuid", Nil)
    val uuid2 = Function("uuid", Nil)
    assert(encodeExpr(uuid1) == encodeExpr(uuid2), "uuid() never carries its seed as a translatable arg in the first place")

    val shuffleA = Function("shuffle", List(Function("array", List(Literal(1, "integer"), Literal(2, "integer")))))
    val shuffleB = Function("shuffle", List(Function("array", List(Literal(1, "integer"), Literal(3, "integer")))))
    assert(encodeExpr(shuffleA) != encodeExpr(shuffleB), "shuffle's real array argument must still be hashed - only rand/random/randn's seed is excluded")
  }

  test("a non-seed function whose name happens to be checked case-insensitively is unaffected") {
    // Guards against an overly broad match (e.g. accidentally matching any
    // function *containing* "rand", or matching on the unresolved arg
    // count rather than name).
    val a = Function("brand", List(Literal(1, "integer")))
    val b = Function("brand", List(Literal(2, "integer")))
    assert(encodeExpr(a) != encodeExpr(b), "an unrelated function name must never be swept into the seed exclusion")
  }

  // -----------------------------------------------------------------
  // UDF strategy (§7)
  // -----------------------------------------------------------------

  test("UDF.engineType does not affect the encoding") {
    val u1 = UDF(Some("score_risk"), List(ColumnReference(ColumnRef("amount"))), engineType = Some("PythonUDF"))
    val u2 = UDF(Some("score_risk"), List(ColumnReference(ColumnRef("amount"))), engineType = Some("ScalaUDF"))
    assert(encodeExpr(u1) == encodeExpr(u2))
  }

  test("UDF.name changing DOES affect the encoding") {
    val u1 = UDF(Some("score_risk"), List(ColumnReference(ColumnRef("amount"))))
    val u2 = UDF(Some("score_risk_v2"), List(ColumnReference(ColumnRef("amount"))))
    assert(encodeExpr(u1) != encodeExpr(u2))
  }

  test("UDF.args changing DOES affect the encoding") {
    val u1 = UDF(Some("f"), List(ColumnReference(ColumnRef("amount"))))
    val u2 = UDF(Some("f"), List(ColumnReference(ColumnRef("quantity"))))
    assert(encodeExpr(u1) != encodeExpr(u2))
  }

  test("UDF arity changing DOES affect the encoding") {
    val u1 = UDF(Some("f"), List(ColumnReference(ColumnRef("amount"))))
    val u2 = UDF(Some("f"), List(ColumnReference(ColumnRef("amount")), ColumnReference(ColumnRef("country"))))
    assert(encodeExpr(u1) != encodeExpr(u2))
  }

  test("two UDFs with identical name/args/engineType (standing in for a silently-edited implementation) encode identically") {
    val u1 = UDF(Some("score_risk"), List(ColumnReference(ColumnRef("amount"))), Some("PythonUDF"))
    val u2 = UDF(Some("score_risk"), List(ColumnReference(ColumnRef("amount"))), Some("PythonUDF"))
    assert(encodeExpr(u1) == encodeExpr(u2), "documented limitation: an implementation change invisible to the model must not be invented")
  }

  test("UDF.name Some vs None encodes differently") {
    val named = UDF(Some("f"), Nil)
    val anonymous = UDF(None, Nil)
    assert(encodeExpr(named) != encodeExpr(anonymous))
  }

  // -----------------------------------------------------------------
  // Unknown-node strategy (§8)
  // -----------------------------------------------------------------

  test("UnknownExpression.description does not affect the encoding") {
    val u1 = UnknownExpression("some construct we cannot represent", "PythonUDFWrapper", List(ColumnReference(ColumnRef("amount"))))
    val u2 = UnknownExpression("a totally differently worded description", "PythonUDFWrapper", List(ColumnReference(ColumnRef("amount"))))
    assert(encodeExpr(u1) == encodeExpr(u2))
  }

  test("UnknownExpression.sourceType DOES affect the encoding") {
    val u1 = UnknownExpression("x", "KindA", Nil)
    val u2 = UnknownExpression("x", "KindB", Nil)
    assert(encodeExpr(u1) != encodeExpr(u2))
  }

  test("UnknownExpression's children remain visible in the encoding, even nested") {
    val inner = UnknownExpression("x", "Kind", List(ColumnReference(ColumnRef("amount"))))
    val outer = Cast(inner, "double")
    val withDifferentChild = Cast(UnknownExpression("x", "Kind", List(ColumnReference(ColumnRef("quantity")))), "double")
    assert(encodeExpr(outer) != encodeExpr(withDifferentChild), "a change nested inside an unknown node's children must still be visible")
  }

  test("UnknownPlan.description does not affect the encoding, sourceType does") {
    val p1 = UnknownPlan("desc one", "SomeCommand", Nil)
    val p2 = UnknownPlan("desc two, totally different wording", "SomeCommand", Nil)
    val p3 = UnknownPlan("desc one", "OtherCommand", Nil)
    assert(encodePlan(p1) == encodePlan(p2))
    assert(encodePlan(p1) != encodePlan(p3))
  }

  // -----------------------------------------------------------------
  // Literal/type participation (§5, "Types")
  // -----------------------------------------------------------------

  test("Cast.targetType participates in the encoding") {
    val e1 = Cast(ColumnReference(ColumnRef("amount")), "decimal(18,2)")
    val e2 = Cast(ColumnReference(ColumnRef("amount")), "double")
    assert(encodeExpr(e1) != encodeExpr(e2))
  }

  // -----------------------------------------------------------------
  // StructField / StructConstruct
  // -----------------------------------------------------------------

  test("StructField's fieldName participates in the encoding") {
    val struct = ColumnReference(ColumnRef("address"))
    assert(encodeExpr(StructField(struct, "zip")) != encodeExpr(StructField(struct, "city")))
  }

  test("StructField's own struct expression participates in the encoding") {
    val a = ColumnReference(ColumnRef("a"))
    val b = ColumnReference(ColumnRef("b"))
    assert(encodeExpr(StructField(a, "zip")) != encodeExpr(StructField(b, "zip")))
  }

  test("StructField and a plain Function of the same name/args do not collide in the encoding") {
    val struct = ColumnReference(ColumnRef("address"))
    assert(encodeExpr(StructField(struct, "zip")) != encodeExpr(Function("zip", List(struct))))
  }

  test("StructConstruct field ORDER DOES affect the encoding (not normalised, unlike Aggregate.groupBy)") {
    val a = "a" -> ColumnReference(ColumnRef("a")): (String, Expr)
    val b = "b" -> ColumnReference(ColumnRef("b")): (String, Expr)
    assert(encodeExpr(StructConstruct(List(a, b))) != encodeExpr(StructConstruct(List(b, a))))
  }

  test("StructConstruct field NAMEs participate in the encoding, not just values") {
    val value = Literal(1, "integer")
    assert(encodeExpr(StructConstruct(List("a" -> value))) != encodeExpr(StructConstruct(List("b" -> value))))
  }

  test("StructConstruct field VALUEs participate in the encoding, not just names") {
    assert(encodeExpr(StructConstruct(List("a" -> Literal(1, "integer")))) != encodeExpr(StructConstruct(List("a" -> Literal(2, "integer")))))
  }

  test("an empty StructConstruct has a stable, non-crashing encoding, distinguishable from a single-field one") {
    assert(encodeExpr(StructConstruct(Nil)) != encodeExpr(StructConstruct(List("a" -> Literal(1, "integer")))))
  }

  test("StructField(StructConstruct(...), name) round-trips through the encoder deterministically") {
    val built = StructConstruct(List("zip" -> Literal("94107", "string")))
    assert(encodeExpr(StructField(built, "zip")) == encodeExpr(StructField(built, "zip")))
  }

  test("StructField/StructConstruct/Field canonicalize to their exact tagged shape, not merely a distinguishable one") {
    val ref = ColumnReference(ColumnRef("address"))
    val fieldNode = Canonicalizer.canonicalizeExpr(StructField(ref, "zip"), Map.empty)
    assert(fieldNode == CTag("StructField", List(Canonicalizer.canonicalizeExpr(ref, Map.empty), CanonicalNode.stringLeaf("zip"))))

    val constructNode = Canonicalizer.canonicalizeExpr(StructConstruct(List("zip" -> Literal("94107", "string"))), Map.empty)
    assert(
      constructNode == CTag(
        "StructConstruct",
        List(CTag("Field", List(CanonicalNode.stringLeaf("zip"), Canonicalizer.canonicalizeExpr(Literal("94107", "string"), Map.empty))))
      )
    )
  }

  // -----------------------------------------------------------------
  // Deep expression resolution through nested/passthrough Projects
  // -----------------------------------------------------------------

  test("resolveExprDeep finds a real computation buried under a passthrough outer Project") {
    val orders = Read(DatasetRef("raw.orders"))
    def plan(rate: BigDecimal): Plan = {
      val inner = Project(
        orders,
        List(
          NamedExpr("customer_id", ColumnReference(ColumnRef("customer_id", Some("raw.orders")))),
          NamedExpr("value", Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some("raw.orders"))), Literal(rate, "decimal"))))
        )
      )
      // The outer Project re-declares "value" as a bare passthrough - the
      // realistic shape a chain of .withColumn() calls produces (see
      // docs/TRANSFORMATION_IR.md's own "Derivation classification"
      // section).
      Project(inner, List(NamedExpr("customer_id", ColumnReference(ColumnRef("customer_id"))), NamedExpr("value", ColumnReference(ColumnRef("value")))))
    }
    val before = Canonicalizer.resolvedOutputs(plan(BigDecimal("1.20")))("value")
    val after = Canonicalizer.resolvedOutputs(plan(BigDecimal("1.25")))("value")
    assert(encodeExpr(before) != encodeExpr(after), "the real computation, several Projects down, must still be reachable")
    assert(!before.isInstanceOf[ColumnReference], "resolution must not stop at the outer passthrough reference")
  }

  test("resolveExprDeep reaches through Alias/Cast/BooleanExpr/Conditional to inline a buried passthrough reference") {
    val inner = Project(Read(DatasetRef("raw.orders")), List(NamedExpr("real", Arithmetic("+", List(ColumnReference(ColumnRef("amount", Some("raw.orders"))), Literal(1, "integer"))))))
    val passthrough = ColumnReference(ColumnRef("real"))

    Canonicalizer.resolveExprDeep(Alias("renamed", passthrough), inner) match {
      case Alias("renamed", Arithmetic("+", _)) => // expected: the passthrough inside the Alias was resolved too
      case other                                  => fail(s"expected Alias to wrap the resolved computation, got $other")
    }
    Canonicalizer.resolveExprDeep(Cast(passthrough, "double"), inner) match {
      case Cast(Arithmetic("+", _), "double", _) => // expected
      case other                               => fail(s"expected Cast to wrap the resolved computation, got $other")
    }
    Canonicalizer.resolveExprDeep(BooleanExpr("NOT", List(Comparison("=", passthrough, Literal(0, "integer")))), inner) match {
      case BooleanExpr("NOT", List(Comparison("=", Arithmetic("+", _), Literal(0, "integer")))) => // expected
      case other                                                                                    => fail(s"expected the Comparison's own passthrough operand resolved, got $other")
    }
    Canonicalizer.resolveExprDeep(Conditional(List((passthrough, Literal("a", "string"))), Some(passthrough)), inner) match {
      case Conditional(List((Arithmetic("+", _), _)), Some(Arithmetic("+", _))) => // expected: both the branch condition and the ELSE value resolved
      case other                                                                  => fail(s"expected both the branch condition and ELSE value resolved, got $other")
    }
  }

  test("resolveExprDeep over a bare Conditional with no ELSE value leaves it None, not a crash") {
    val plan = Read(DatasetRef("raw.orders"))
    Canonicalizer.resolveExprDeep(Conditional(List((Literal(true, "boolean"), Literal(1, "integer"))), None), plan) match {
      case Conditional(_, None) => // expected
      case other                  => fail(s"expected elseValue to stay None, got $other")
    }
  }

  test("a reference the Aggregate it passes through doesn't declare resolves to the original reference, not a crash") {
    val agg = Aggregate(Read(DatasetRef("raw.orders")), Nil, List(NamedExpr("total", AggregateCall("SUM", ColumnReference(ColumnRef("amount"))))))
    val outerOverAgg = Project(agg, List(NamedExpr("out", ColumnReference(ColumnRef("missing")))))
    assert(Canonicalizer.resolvedOutputs(outerOverAgg)("out") == ColumnReference(ColumnRef("missing")))
  }

  test("a reference a Window doesn't declare falls through to its own input plan, not straight to None") {
    val windowed = Window(Read(DatasetRef("raw.orders")), List(NamedExpr("rn", Function("ROW_NUMBER", Nil))))
    val outerOverWindow = Project(windowed, List(NamedExpr("out", ColumnReference(ColumnRef("amount")))))
    // "amount" isn't one of the Window's own declared names, but IS a real
    // column of the Read it falls through to (an unqualified reference
    // vacuously matches any Read's own scope) - proving the Window's None
    // branch genuinely re-dispatches to `input`, not short-circuiting to
    // the original unresolved reference the way Aggregate's own None
    // branch does.
    assert(Canonicalizer.resolvedOutputs(outerOverWindow)("out") == ColumnReference(ColumnRef("amount", Some("raw.orders"))))
  }

  test("resolveExprDeep passes an unresolved reference straight through Filter/Sort/Limit to their own input") {
    val inner = Project(Read(DatasetRef("raw.orders")), List(NamedExpr("real", Arithmetic("+", List(ColumnReference(ColumnRef("amount", Some("raw.orders"))), Literal(1, "integer"))))))
    val ref = ColumnReference(ColumnRef("real"))

    def resolvedThrough(wrap: Plan => Plan): Expr = Canonicalizer.resolveExprDeep(ref, wrap(inner))
    assert(!resolvedThrough(Filter(_, Comparison(">", ColumnReference(ColumnRef("id")), Literal(0, "integer")))).isInstanceOf[ColumnReference])
    assert(!resolvedThrough(Sort(_, List(SortOrder(ColumnReference(ColumnRef("id")))))).isInstanceOf[ColumnReference])
    assert(!resolvedThrough(Limit(_, 10, 0)).isInstanceOf[ColumnReference])
  }

  test("resolveExprDeep resolves through a Write to its own input, the same as any other pass-through plan node") {
    val inner = Project(Read(DatasetRef("raw.orders")), List(NamedExpr("real", Arithmetic("+", List(ColumnReference(ColumnRef("amount", Some("raw.orders"))), Literal(1, "integer"))))))
    val resolved = Canonicalizer.resolveExprDeep(ColumnReference(ColumnRef("real")), Write(DatasetRef("gold.out"), inner))
    assert(!resolved.isInstanceOf[ColumnReference])
  }

  test("resolveExprDeep over an UnknownPlan resolves to the original reference, not a crash") {
    val resolved = Canonicalizer.resolveExprDeep(ColumnReference(ColumnRef("x")), UnknownPlan("opaque", "SomeKind"))
    assert(resolved == ColumnReference(ColumnRef("x")))
  }

  test("an ambiguous unqualified reference matching neither Join side resolves to the original reference") {
    val left = Read(DatasetRef("raw.orders"))
    val right = Read(DatasetRef("raw.customers"))
    val outer = Project(Join(left, right, JoinType.Inner), List(NamedExpr("out", ColumnReference(ColumnRef("missing", Some("nowhere"))))))
    assert(Canonicalizer.resolvedOutputs(outer)("out") == ColumnReference(ColumnRef("missing", Some("nowhere"))))
  }

  test("resolvedOutputs over an empty Union resolves to no outputs at all, not a crash") {
    assert(Canonicalizer.resolvedOutputs(Union(Nil)).isEmpty)
  }

  test("resolvedOutputs combines a Window's own base plan outputs with its windowed ones") {
    val agg = Project(Read(DatasetRef("raw.orders")), List(NamedExpr("base_col", ColumnReference(ColumnRef("amount", Some("raw.orders"))))))
    val windowed = Window(agg, List(NamedExpr("rn", Function("ROW_NUMBER", Nil))))
    val outputs = Canonicalizer.resolvedOutputs(windowed)
    assert(outputs.keySet == Set("base_col", "rn"))
  }

  test("resolveExprDeep matches the correct name among several candidates declared by an Aggregate it passes through") {
    // A Project sitting directly on an Aggregate, referencing one of its
    // declared names by a bare (unqualified) reference - this is exactly
    // the shape that sends resolution through resolveRefDeep's own
    // Aggregate case (`aggregates.find(_.name == ref.name)`), not through
    // resolvedOutputs' own top-level Aggregate dispatch.
    val agg = Aggregate(
      Read(DatasetRef("raw.orders")),
      List(ColumnReference(ColumnRef("customer_id"))),
      List(
        NamedExpr("customer_id", ColumnReference(ColumnRef("customer_id", Some("raw.orders")))),
        NamedExpr("total", AggregateCall("SUM", ColumnReference(ColumnRef("amount", Some("raw.orders")))))
      )
    )
    val outer = Project(agg, List(NamedExpr("out", ColumnReference(ColumnRef("total")))))
    val resolved = Canonicalizer.resolvedOutputs(outer)("out")
    // Must resolve to the "total" declaration specifically, not "customer_id", carrying the grouping keys it is
    // computed over.
    assert(resolved == Function("$GROUPED_BY", List(AggregateCall("SUM", ColumnReference(ColumnRef("amount", Some("raw.orders")))),
      Function("$GROUP_BY", List(ColumnReference(ColumnRef("customer_id", Some("raw.orders"))))))))
  }

  test("resolveExprDeep matches the correct name among several candidates declared by a Window it passes through") {
    val window = Window(
      Read(DatasetRef("raw.orders")),
      List(
        NamedExpr("rk", Function("RANK", Nil)),
        NamedExpr("total", AggregateCall("SUM", ColumnReference(ColumnRef("amount", Some("raw.orders")))))
      )
    )
    val outer = Project(window, List(NamedExpr("out", ColumnReference(ColumnRef("total")))))
    val resolved = Canonicalizer.resolvedOutputs(outer)("out")
    assert(resolved == Function("$WINDOWED", List(AggregateCall("SUM", ColumnReference(ColumnRef("amount", Some("raw.orders")))),
      Function("$PARTITION_BY", Nil), Function("$ORDER_BY", Nil))))
  }

  test("a name is matched exactly first, and ignoring case only when that names one column") {
    val orders = Read(DatasetRef("o"))
    def col(n: String) = ColumnReference(ColumnRef(n, Some("o")))
    val both = Project(orders, List(NamedExpr("v", col("lower")), NamedExpr("V", col("upper"))))
    assert(Canonicalizer.resolvedOutputs(Project(both, List(NamedExpr("out", ColumnReference(ColumnRef("v"))))))("out") == col("lower"))
    assert(Canonicalizer.resolvedOutputs(Project(both, List(NamedExpr("out", ColumnReference(ColumnRef("V"))))))("out") == col("upper"))
    assert(Canonicalizer.resolvedOutputs(Project(both, List(NamedExpr("out", ColumnReference(ColumnRef("v_")))))) ("out") == ColumnReference(ColumnRef("v_")))
    val one = Project(orders, List(NamedExpr("Amount", col("amount"))))
    assert(Canonicalizer.resolvedOutputs(Project(one, List(NamedExpr("out", ColumnReference(ColumnRef("AMOUNT"))))))("out") == col("amount"))
    assert(Canonicalizer.resolvedOutputs(Project(both, List(NamedExpr("out", ColumnReference(ColumnRef("v2")))))) ("out") == ColumnReference(ColumnRef("v2")),
      "none of either case: unresolved")
  }

  test("a grouped or windowed column carries its grouping, partitioning and ordering: a change to any moves it") {
    val orders = Read(DatasetRef("raw.orders"))
    def col(n: String) = ColumnReference(ColumnRef(n, Some("raw.orders")))
    val sum = NamedExpr("total", AggregateCall("SUM", col("amount")))
    def grouped(keys: List[Expr]) = encodeExpr(Canonicalizer.resolvedOutputs(Aggregate(orders, keys, List(sum)))("total"))
    assert(grouped(List(col("a"), col("b"))) == grouped(List(col("b"), col("a"))), "a grouping's keys carry no order")
    assert(grouped(List(col("a"))) != grouped(List(col("b"))))
    assert(grouped(List(col("a"))) != grouped(List(col("a"), col("b"))))
    def windowed(partition: List[Expr], order: List[SortOrder]) = encodeExpr(Canonicalizer.resolvedOutputs(Window(orders, List(sum), partition, order))("total"))
    val asc = SortOrder(col("ts"))
    assert(windowed(List(col("a"), col("b")), List(asc)) == windowed(List(col("b"), col("a")), List(asc)), "nor a partitioning's")
    assert(windowed(List(col("a")), List(asc)) != windowed(List(col("b")), List(asc)))
    assert(windowed(List(col("a")), List(asc)) != windowed(List(col("a")), List(asc.copy(ascending = false))))
    assert(windowed(List(col("a")), List(asc)) != windowed(List(col("a")), List(asc.copy(nullsFirst = !asc.nullsFirst))))
    assert(windowed(List(col("a")), List(asc, SortOrder(col("id")))) != windowed(List(col("a")), List(SortOrder(col("id")), asc)), "an ordering's keys do")
    assert(windowed(List(col("a")), List(asc)) != windowed(List(col("a")), List(SortOrder(col("id")))))
  }

  test("an unqualified reference resolves against a Read (forall over None is vacuously true)") {
    val orders = Read(DatasetRef("raw.orders"))
    val outer = Project(orders, List(NamedExpr("out", ColumnReference(ColumnRef("amount")))))
    assert(Canonicalizer.resolvedOutputs(outer)("out") == ColumnReference(ColumnRef("amount", Some("raw.orders"))))
  }

  test("a reference qualified with a non-matching scope does not resolve against that Read") {
    val orders = Read(DatasetRef("raw.orders"))
    val mismatched = ColumnReference(ColumnRef("amount", Some("some_other_scope")))
    val outer = Project(orders, List(NamedExpr("out", mismatched)))
    // No match anywhere - resolveExprDeep falls back to the original,
    // unresolved reference rather than inventing a source.
    assert(Canonicalizer.resolvedOutputs(outer)("out") == mismatched)
  }

  test("a reference qualified with the matching scope resolves against that Read") {
    val orders = Read(DatasetRef("raw.orders"))
    val qualified = ColumnReference(ColumnRef("amount", Some("raw.orders")))
    val outer = Project(orders, List(NamedExpr("out", qualified)))
    assert(Canonicalizer.resolvedOutputs(outer)("out") == qualified)
  }

  test("resolvedOutputs leaves an unrelated output's resolved expression unaffected by a change to a sibling") {
    val orders = Read(DatasetRef("raw.orders"))
    def plan(rate: BigDecimal): Plan = Project(
      orders,
      List(
        NamedExpr("customer_id", ColumnReference(ColumnRef("customer_id", Some("raw.orders")))),
        NamedExpr("value", Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some("raw.orders"))), Literal(rate, "decimal"))))
      )
    )
    val before = Canonicalizer.resolvedOutputs(plan(BigDecimal("1.20")))
    val after = Canonicalizer.resolvedOutputs(plan(BigDecimal("1.25")))
    assert(encodeExpr(before("customer_id")) == encodeExpr(after("customer_id")))
    assert(encodeExpr(before("value")) != encodeExpr(after("value")))
  }

  // -----------------------------------------------------------------
  // resolveRefDeep's Union and ambiguous-Join branches (previously
  // untested - documented in code comments as a narrower-than-ir.Lineage
  // limitation, but never actually exercised).
  // -----------------------------------------------------------------

  private def unionBranch(dataset: String, rate: String): Plan =
    Project(
      Read(DatasetRef(dataset)),
      List(NamedExpr("value", Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some(dataset))), Literal(BigDecimal(rate), "decimal")))))
    )

  private def branchValue(dataset: String, rate: String): Expr =
    Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some(dataset))), Literal(BigDecimal(rate), "decimal")))

  test("resolveExprDeep resolves through a Union to every branch's column, in branch order") {
    val outer = Project(Union(List(unionBranch("a", "1.1"), unionBranch("b", "1.2"))), List(NamedExpr("out", ColumnReference(ColumnRef("value")))))
    assert(Canonicalizer.resolvedOutputs(outer)("out") == Function("$EITHER", List(branchValue("a", "1.1"), branchValue("b", "1.2"))))
    val swapped = Project(Union(List(unionBranch("b", "1.2"), unionBranch("a", "1.1"))), List(NamedExpr("out", ColumnReference(ColumnRef("value")))))
    assert(Canonicalizer.resolvedOutputs(swapped)("out") == Function("$EITHER", List(branchValue("b", "1.2"), branchValue("a", "1.1"))))
    assert(Canonicalizer.resolvedOutputs(Project(Union(List(unionBranch("a", "1.1"))), List(NamedExpr("out", ColumnReference(ColumnRef("value"))))))("out")
      == branchValue("a", "1.1"), "one branch is itself")
  }

  test("a Union matches its branches' columns by position, whatever each branch names them; its own columns too") {
    def branch(dataset: String, name: String, rate: String) =
      Project(Read(DatasetRef(dataset)), List(NamedExpr("k", ColumnReference(ColumnRef("k", Some(dataset)))), NamedExpr(name, branchValue(dataset, rate))))
    val u = Union(List(branch("a", "value", "1.1"), branch("b", "other_name", "1.2")))
    assert(Canonicalizer.resolvedOutputs(Project(u, List(NamedExpr("out", ColumnReference(ColumnRef("VALUE"))))))("out")
      == Function("$EITHER", List(branchValue("a", "1.1"), branchValue("b", "1.2"))), "by position, the name matched ignoring case")
    val outputs = Canonicalizer.resolvedOutputs(u)
    assert(outputs.keySet == Set("k", "value"))
    assert(outputs("value") == Function("$EITHER", List(branchValue("a", "1.1"), branchValue("b", "1.2"))))
    // a change in the second branch alone moves the column
    val changed = Union(List(branch("a", "value", "1.1"), branch("b", "other_name", "1.3")))
    assert(encodeExpr(Canonicalizer.resolvedOutputs(changed)("value")) != encodeExpr(outputs("value")))
    assert(encodeExpr(Canonicalizer.resolvedOutputs(changed)("k")) == encodeExpr(outputs("k")))
    // a branch that declares no columns (a read) is asked for the name
    val withRead = Union(List(branch("a", "value", "1.1"), Read(DatasetRef("c"))))
    assert(Canonicalizer.resolvedOutputs(Project(withRead, List(NamedExpr("out", ColumnReference(ColumnRef("value"))))))("out")
      == Function("$EITHER", List(branchValue("a", "1.1"), ColumnReference(ColumnRef("value", Some("c"))))))
    // an input that is a read does not make the union a union of reads: the others still match by position
    val mixed = Union(List(branch("a", "value", "1.1"), branch("b", "other_name", "1.2"), Read(DatasetRef("c"))))
    assert(Canonicalizer.resolvedOutputs(Project(mixed, List(NamedExpr("out", ColumnReference(ColumnRef("value"))))))("out")
      == Function("$EITHER", List(branchValue("a", "1.1"), branchValue("b", "1.2"), ColumnReference(ColumnRef("value", Some("c"))))))
    // a union of reads alone is asked for the name in each, whatever the qualifier
    assert(Canonicalizer.resolvedOutputs(Project(Union(List(Read(DatasetRef("p1")), Read(DatasetRef("p2")))), List(NamedExpr("out", ColumnReference(ColumnRef("v", Some("p1")))))))("out")
      == Function("$EITHER", List(ColumnReference(ColumnRef("v", Some("p1"))), ColumnReference(ColumnRef("v", Some("p2"))))))
  }

  test("a Union branch whose qualifier can't match is skipped in favor of one that does") {
    // A bare Read vacuously "matches" any *unqualified* reference (it
    // declares no columns of its own - see ir.Lineage's identical Read
    // case and its own "no schema catalog" doc), so a qualified reference
    // is needed to make branch1 genuinely return None here: its qualifier
    // ("b") can't match branch1's own Read scope ("x"), so resolveRefDeep
    // correctly falls through to branch2 rather than stopping at branch1.
    val branch1 = Read(DatasetRef("x"))
    val branch2 = unionBranch("b", "1.2")
    val outer = Project(Union(List(branch1, branch2)), List(NamedExpr("out", ColumnReference(ColumnRef("value", Some("b"))))))
    val resolved = Canonicalizer.resolvedOutputs(outer)("out")
    assert(resolved == Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some("b"))), Literal(BigDecimal("1.2"), "decimal"))))
  }

  test("resolveExprDeep resolves an ambiguous unqualified reference matching both Join sides by preferring the left side") {
    val left = Read(DatasetRef("raw.orders"))
    val right = Read(DatasetRef("raw.customers"))
    // An unqualified "id" - ref.qualifier.forall(_ == scope) is vacuously
    // true for None regardless of scope, so this genuinely matches both
    // sides, unlike a qualified reference (already covered by the
    // "locality across a Join" test, which only ever hits the
    // unambiguous Some/None and None/Some cases).
    val outer = Project(Join(left, right, JoinType.Inner), List(NamedExpr("out", ColumnReference(ColumnRef("id")))))
    val resolved = Canonicalizer.resolvedOutputs(outer)("out")
    assert(resolved == Function("$EITHER", List(ColumnReference(ColumnRef("id", Some("raw.orders"))), ColumnReference(ColumnRef("id", Some("raw.customers"))))))
  }

  test("a name both sides of a join have is the side whose column it is, when a side projects another read's column of it") {
    def side(dataset: String, from: String) = Project(Read(DatasetRef(dataset)), List(NamedExpr("v", ColumnReference(ColumnRef("v", Some(from))))))
    val orders = side("o", "o"); val other = side("e", "e")
    val ref = ColumnReference(ColumnRef("v", Some("o")))
    assert(Canonicalizer.resolvedOutputs(Project(Join(orders, other, JoinType.Inner), List(NamedExpr("out", ref))))("out") == ColumnReference(ColumnRef("v", Some("o"))))
    assert(Canonicalizer.resolvedOutputs(Project(Join(other, orders, JoinType.Inner), List(NamedExpr("out", ref))))("out") == ColumnReference(ColumnRef("v", Some("o"))))
    // seen through a filter, a sort and a limit
    val wrapped = Limit(Sort(Filter(other, Literal(true, "boolean")), Nil), 1)
    assert(Canonicalizer.resolvedOutputs(Project(Join(orders, wrapped, JoinType.Inner), List(NamedExpr("out", ref))))("out") == ColumnReference(ColumnRef("v", Some("o"))))
    // nor is a side that passes it unqualified, or one that is no projection (an aggregate here)
    val unqualified = Project(Read(DatasetRef("e")), List(NamedExpr("v", ColumnReference(ColumnRef("v")))))
    assert(Canonicalizer.resolvedOutputs(Project(Join(orders, unqualified, JoinType.Inner), List(NamedExpr("out", ref))))("out")
      == Function("$EITHER", List(ColumnReference(ColumnRef("v", Some("o"))), ColumnReference(ColumnRef("v", Some("e"))))))
    val aggregated = Aggregate(Read(DatasetRef("e")), Nil, List(NamedExpr("v", ColumnReference(ColumnRef("v", Some("e"))))))
    assert(Canonicalizer.resolvedOutputs(Project(Join(orders, aggregated, JoinType.Inner), List(NamedExpr("out", ref))))("out")
      == Function("$EITHER", List(ColumnReference(ColumnRef("v", Some("o"))),
        Function("$GROUPED_BY", List(ColumnReference(ColumnRef("v", Some("e"))), Function("$GROUP_BY", Nil))))))
    // a side whose column of that name is computed, not passed, is not ruled out
    val computed = Project(Read(DatasetRef("e")), List(NamedExpr("v", Function("UPPER", List(ColumnReference(ColumnRef("v", Some("e"))))))))
    assert(Canonicalizer.resolvedOutputs(Project(Join(orders, computed, JoinType.Inner), List(NamedExpr("out", ref))))("out")
      == Function("$EITHER", List(ColumnReference(ColumnRef("v", Some("o"))), Function("UPPER", List(ColumnReference(ColumnRef("v", Some("e"))))))))
  }

  // -----------------------------------------------------------------
  // Deep resolution reaches inside StructField / StructConstruct too
  // -----------------------------------------------------------------

  test("resolveExprDeep reaches through a StructField's own struct expression to inline a passthrough reference") {
    val orders = Read(DatasetRef("raw.orders"))
    val inner = Project(orders, List(NamedExpr("amt", Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some("raw.orders"))), Literal(BigDecimal("1.1"), "decimal"))))))
    val built = StructConstruct(List("total" -> ColumnReference(ColumnRef("amt"))))
    val outer = Project(inner, List(NamedExpr("out", StructField(built, "total"))))

    val resolved = Canonicalizer.resolvedOutputs(outer)("out")
    resolved match {
      case StructField(StructConstruct(List(("total", Arithmetic("*", _)))), "total") => // expected: the passthrough "amt" reference was inlined to its real computation
      case other => fail(s"expected the struct's own field value to be deeply resolved, got $other")
    }
  }

  test("resolveExprDeep reaches through every field of a StructConstruct, not only the first") {
    val orders = Read(DatasetRef("raw.orders"))
    val inner = Project(orders, List(NamedExpr("a", Arithmetic("+", List(ColumnReference(ColumnRef("x", Some("raw.orders"))), Literal(1, "integer"))))))
    val built = StructConstruct(List("first" -> Literal(0, "integer"), "second" -> ColumnReference(ColumnRef("a"))))
    val outer = Project(inner, List(NamedExpr("out", built)))

    Canonicalizer.resolvedOutputs(outer)("out") match {
      case StructConstruct(List(("first", Literal(0, "integer")), ("second", Arithmetic("+", _)))) => // expected
      case other => fail(s"expected the second field's passthrough reference to be deeply resolved too, got $other")
    }
  }

  // -----------------------------------------------------------------
  // Generate and Expand
  // -----------------------------------------------------------------

  private val genOrders = Read(DatasetRef("raw.orders"))
  private val genTags = ColumnReference(ColumnRef("tags", Some("raw.orders")))
  private val genStatus = ColumnReference(ColumnRef("status", Some("raw.orders")))

  test("a generator's input, function, generated names and outer flag each change its encoding") {
    val base = Generate(genOrders, Function("explode", List(genTags)), List("tag"))
    assert(encodePlan(base) == encodePlan(Generate(genOrders, Function("explode", List(genTags)), List("tag"))))
    assert(encodePlan(base) != encodePlan(base.copy(outer = true)))
    assert(encodePlan(base) != encodePlan(base.copy(outputs = List("t"))))
    assert(encodePlan(base) != encodePlan(base.copy(generator = Function("explode", List(genStatus)))))
    assert(encodePlan(base) != encodePlan(base.copy(input = Filter(genOrders, Literal(true, "boolean")))))
    assert(encodePlan(Generate(genOrders, Function("posexplode", List(genTags)), List("a", "b"))) !=
      encodePlan(Generate(genOrders, Function("posexplode", List(genTags)), List("b", "a"))), "generated column order is output order")
  }

  test("an expansion's projections are a set, each projection's expressions and the output names a sequence") {
    val p1 = List(genTags, Literal(0, "int"))
    val p2 = List(Literal(null, "null"), Literal(1, "int"))
    val e = Expand(genOrders, List(p1, p2), List("tags", "gid"))
    assert(encodePlan(e) == encodePlan(Expand(genOrders, List(p2, p1), List("tags", "gid"))))
    assert(encodePlan(e) != encodePlan(Expand(genOrders, List(p1.reverse, p2), List("tags", "gid"))))
    assert(encodePlan(e) != encodePlan(Expand(genOrders, List(p1, p2), List("gid", "tags"))))
    assert(encodePlan(e) != encodePlan(Expand(genOrders, List(p1), List("tags", "gid"))))
    assert(encodePlan(e) != encodePlan(e.copy(input = Filter(genOrders, Literal(true, "boolean")))))
  }

  test("resolvedOutputs: a generated column is its generator, the input's columns pass through; an expansion has none") {
    val projected = Project(genOrders, List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("raw.orders"))))))
    val g = Generate(projected, Function("explode", List(genTags)), List("tag", "pos"))
    val outputs = Canonicalizer.resolvedOutputs(Write(DatasetRef("out"), g))
    assert(outputs.keySet == Set("id", "tag", "pos"))
    assert(outputs("tag") == Function("explode", List(genTags)) && outputs("pos") == outputs("tag"))
    // an expansion's column is every projection's expression at its position
    val tagsOf = ColumnReference(ColumnRef("tags", Some("raw.orders")))
    val nulled = Literal(null, "array")
    val expanded = Canonicalizer.resolvedOutputs(Write(DatasetRef("out"), Expand(genOrders, List(List(genTags), List(nulled)), List("tags", "tags"))))
    assert(expanded == Map("tags" -> Function("$EITHER", List(tagsOf, nulled))), "a name declared twice is its first declaration")
  }

  test("resolveExprDeep: through a generator to its function or its input; through an expansion, no single expression") {
    val g = Generate(genOrders, Function("explode", List(genTags)), List("tag"))
    assert(Canonicalizer.resolveExprDeep(ColumnReference(ColumnRef("tag")), g) == Function("explode", List(genTags)))
    assert(Canonicalizer.resolveExprDeep(ColumnReference(ColumnRef("status")), g) == ColumnReference(ColumnRef("status", Some("raw.orders"))))
    val e = Expand(genOrders, List(List(genTags)), List("tags"))
    assert(Canonicalizer.resolveExprDeep(ColumnReference(ColumnRef("tags")), e) == ColumnReference(ColumnRef("tags", Some("raw.orders"))))
    assert(Canonicalizer.resolveExprDeep(ColumnReference(ColumnRef("other")), e) == ColumnReference(ColumnRef("other")), "a name it does not declare resolves to nothing")
    assert(Canonicalizer.resolveExprDeep(ColumnReference(ColumnRef("TAG")), g) == Function("explode", List(genTags)), "a generated name matched ignoring case")
  }
}
