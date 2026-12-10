// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** The equivalent level (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 19): `logic` with the rewrites Spark's own
  * `Canonicalize` treats as the same expression undone, and nothing else. */
class EquivalentFingerprintSpec extends AnyFunSuite {

  private val q = "raw.orders"
  private def col(name: String) = ColumnReference(ColumnRef(name, Some(q)))
  private def lit(i: Int) = Literal(i, "integer")
  private val a = Comparison(">", col("amount"), lit(10))
  private val b = Comparison("=", col("status"), Literal("paid", "string"))
  private val c = Comparison("<", col("qty"), lit(5))
  private val rand = Comparison(">", Function("RAND", Nil), Literal(0.5, "double"))
  private val udf = Comparison(">", UDF(Some("score"), List(col("amount"))), lit(1))

  private def job(condition: Expr): Plan =
    Write(DatasetRef("out"), Project(Filter(Read(DatasetRef(q)), condition), List(NamedExpr("id", col("id")))))

  private def fp(condition: Expr) = TransformationFingerprinter.fingerprint(job(condition))

  private def equivalentAlike(x: Expr, y: Expr, label: String): Unit = {
    val (fx, fy) = (fp(x), fp(y))
    assert(fx.equivalent == fy.equivalent, s"$label: equivalent")
    assert(fx.logic != fy.logic, s"$label: logic tells them apart, as it must")
  }

  private def equivalentApart(x: Expr, y: Expr, label: String): Unit =
    assert(fp(x).equivalent != fp(y).equivalent, label)

  test("an AND's or an OR's operands in another order") {
    equivalentAlike(BooleanExpr("AND", List(a, b)), BooleanExpr("AND", List(b, a)), "AND")
    equivalentAlike(BooleanExpr("OR", List(a, b, c)), BooleanExpr("OR", List(c, a, b)), "OR of three")
  }

  test("nested ANDs (ORs) taken as one, however they are grouped; an AND inside an OR is not flattened into it") {
    equivalentAlike(BooleanExpr("AND", List(BooleanExpr("AND", List(a, b)), c)), BooleanExpr("AND", List(a, BooleanExpr("AND", List(b, c)))), "regrouped")
    equivalentAlike(BooleanExpr("AND", List(BooleanExpr("AND", List(a, b)), c)), BooleanExpr("AND", List(a, b, c)), "flat")
    equivalentApart(BooleanExpr("OR", List(BooleanExpr("AND", List(a, b)), c)), BooleanExpr("OR", List(a, b, c)), "AND inside OR")
    equivalentApart(BooleanExpr("AND", List(a, b)), BooleanExpr("OR", List(a, b)), "AND vs OR")
  }

  test("a comparison written the other way round") {
    equivalentAlike(Comparison(">", col("amount"), lit(10)), Comparison("<", lit(10), col("amount")), "> / <")
    equivalentAlike(Comparison(">=", col("amount"), lit(10)), Comparison("<=", lit(10), col("amount")), ">= / <=")
    equivalentApart(Comparison(">", col("amount"), lit(10)), Comparison("<", col("amount"), lit(10)), "the other way round is not the same way round")
    equivalentApart(Comparison(">", col("amount"), lit(10)), Comparison(">=", col("amount"), lit(10)), "> vs >=")
  }

  test("a negated comparison as its complement, for each of the four orderings") {
    Seq(">" -> "<=", ">=" -> "<", "<" -> ">=", "<=" -> ">").foreach { case (op, complement) =>
      equivalentAlike(BooleanExpr("NOT", List(Comparison(op, col("amount"), lit(10)))), Comparison(complement, col("amount"), lit(10)), s"NOT $op")
    }
    def not(e: Expr) = BooleanExpr("NOT", List(e))
    val lt = Comparison("<", lit(3), lit(2))
    equivalentAlike(not(not(lt)), not(Comparison(">=", lit(3), lit(2))), "NOT NOT as NOT of the complement (the form found on real Spark)")
    equivalentAlike(not(not(lt)), lt, "two NOTs undo each other around a comparison")
    equivalentAlike(not(not(not(lt))), Comparison(">=", lit(3), lit(2)), "three NOTs are one")
    equivalentApart(not(not(lt)), not(lt), "an odd count is not an even one")
    equivalentApart(not(not(BooleanExpr("AND", List(a, b)))), BooleanExpr("AND", List(a, b)), "NOTs around anything else stay")
    equivalentApart(not(not(Comparison("=", col("amount"), lit(10)))), Comparison("=", col("amount"), lit(10)), "NOTs around = stay")
    equivalentApart(BooleanExpr("NOT", List(Comparison("=", col("amount"), lit(10)))), Comparison("=", col("amount"), lit(10)), "NOT = is not =")
    equivalentApart(BooleanExpr("NOT", List(a)), a, "NOT is never dropped")
    equivalentApart(BooleanExpr("NOT", List(BooleanExpr("AND", List(a, b)))), BooleanExpr("AND", List(a, b)), "NOT of an AND")
  }

  test("the two sides of = and <=> in either order; of another comparison, not") {
    equivalentAlike(Comparison("=", col("amount"), col("qty")), Comparison("=", col("qty"), col("amount")), "=")
    equivalentAlike(Comparison("<=>", col("amount"), col("qty")), Comparison("<=>", col("qty"), col("amount")), "<=>")
    equivalentApart(Comparison("<", col("amount"), col("qty")), Comparison("<", col("qty"), col("amount")), "<")
    equivalentApart(Comparison("=", col("amount"), col("qty")), Comparison("<=>", col("amount"), col("qty")), "= vs <=>")
  }

  test("operands that are not known to be deterministic keep their order") {
    equivalentApart(BooleanExpr("AND", List(a, rand)), BooleanExpr("AND", List(rand, a)), "rand()")
    equivalentApart(BooleanExpr("AND", List(a, udf)), BooleanExpr("AND", List(udf, a)), "a UDF")
    equivalentApart(Comparison("=", Function("RAND", Nil), col("amount")), Comparison("=", col("amount"), Function("RAND", Nil)), "= with rand()")
    equivalentApart(Comparison("=", col("amount"), UDF(None, List(col("qty")))), Comparison("=", UDF(None, List(col("qty"))), col("amount")), "= with a UDF on the right")
    // mirroring and negating stay safe whatever the operands: nothing is reordered
    equivalentAlike(Comparison(">", Function("RAND", Nil), lit(0)), Comparison("<", lit(0), Function("RAND", Nil)), "mirrored rand()")
  }

  test("the rewrites reach a condition anywhere: a join's, a CASE's, a column's, a MERGE's") {
    def joined(cond: Expr) = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"),
      Join(Read(DatasetRef("l")), Read(DatasetRef("r")), JoinType.Inner, Some(cond))))
    val l = ColumnReference(ColumnRef("id", Some("l")))
    val r = ColumnReference(ColumnRef("id", Some("r")))
    assert(joined(Comparison("=", l, r)).equivalent == joined(Comparison("=", r, l)).equivalent)
    assert(joined(Comparison("=", l, r)).logic != joined(Comparison("=", r, l)).logic)
    def column(e: Expr) = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(q)),
      List(NamedExpr("tier", Conditional(List(e -> Literal("high", "string")), None))))))
    assert(column(BooleanExpr("AND", List(a, b))).equivalent == column(BooleanExpr("AND", List(b, a))).equivalent)
    val plan = job(a)
    def merge(e: Expr) = TransformationFingerprinter.fingerprint(plan, Some(RowMutation(matchCondition = Some(e))))
    assert(merge(Comparison("=", col("id"), col("key"))).equivalent == merge(Comparison("=", col("key"), col("id"))).equivalent)
    assert(merge(Comparison("=", col("id"), col("key"))).logic != merge(Comparison("=", col("key"), col("id"))).logic)
    assert(merge(Comparison("=", col("id"), col("key"))).equivalent != fp(a).equivalent, "the MERGE's condition counts")
  }

  test("a job with nothing to rewrite: its equivalent is the same run to run, and a literal still moves it") {
    val f = fp(Comparison("<", col("amount"), lit(10)))
    assert(f.equivalent.isDefined)
    assert(f.equivalent == fp(Comparison("<", col("amount"), lit(10))).equivalent, "deterministic")
    assert(f.equivalent != fp(Comparison("<", col("amount"), lit(11))).equivalent, "a literal is still a change")
  }

  test("a chain of thousands of ANDs is flattened without recursion") {
    val conditions = (0 until 5000).map(i => Comparison("<", col("amount"), lit(i)): Expr)
    val nested = conditions.reduceLeft((x, y) => BooleanExpr("AND", List(x, y)))
    val reversed = conditions.reverse.reduceLeft((x, y) => BooleanExpr("AND", List(x, y)))
    assert(fp(nested).equivalent == fp(reversed).equivalent)
  }

  test("the equivalent fingerprint is the pinned one") {
    val actual = fp(BooleanExpr("AND", List(a, BooleanExpr("NOT", List(c))))).equivalent.get.value
    assert(actual == "722ca97c8d3699caa62413fa5465b68462a3ec6ca1e466634b0eb9d589bcbf4e", "a canonical form changed: bump FingerprintHasher.CurrentVersion and pin " + actual)
    // with a swapped =, and a MERGE's condition
    val merged = TransformationFingerprinter.fingerprint(job(b), Some(RowMutation(matchCondition = Some(Comparison("=", col("id"), col("key"))))))
    assert(merged.equivalent.get.value == "44c4b14ada9b3f01430fe666e55eb402fb47963560476da849e228d27ac2b80f", "a canonical form changed: bump FingerprintHasher.CurrentVersion and pin " + merged.equivalent.get.value)
  }
}
