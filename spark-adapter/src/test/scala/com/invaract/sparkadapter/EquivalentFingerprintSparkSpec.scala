// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import scala.util.Random

import com.invaract.fingerprint.{TransformationFingerprint, TransformationFingerprinter}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** The equivalent fingerprint (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 19) held to real Spark: for random
  * conditions over nullable columns, each rewritten as the equivalent level undoes (operands of AND/OR reordered and
  * regrouped, comparisons mirrored, a negated comparison as its complement, the sides of `=` and `<=>` swapped), the
  * equivalent fingerprint is the same AND Spark gives every row the same value (true, false or null) for both - the
  * level never calls two conditions the same that Spark tells apart. And a condition with one comparison changed has
  * another equivalent fingerprint. Seeded, so a failure reproduces. */
class EquivalentFingerprintSparkSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private var rows: DataFrame = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[1]").appName("EquivalentFingerprintSparkSpec")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    val s = spark
    import s.implicits._
    val values: Seq[Option[Int]] = Seq(None, Some(-1), Some(0), Some(1), Some(5))
    rows = (for (a <- values; b <- values; c <- values) yield (a, b, c)).toDF("a", "b", "c").cache()
  }

  override def afterAll(): Unit = spark.stop()

  private sealed trait Term { def column: Column }
  private final case class Col(name: String) extends Term { def column: Column = col(name) }
  private final case class Lit(value: Int) extends Term { def column: Column = lit(value) }

  private sealed trait Cond { def column: Column }
  private final case class Cmp(op: String, left: Term, right: Term) extends Cond {
    def column: Column = op match {
      case "<"   => left.column < right.column
      case "<="  => left.column <= right.column
      case ">"   => left.column > right.column
      case ">="  => left.column >= right.column
      case "="   => left.column === right.column
      case "<=>" => left.column <=> right.column
    }
  }
  private final case class All(conds: List[Cond]) extends Cond { def column: Column = conds.map(_.column).reduceLeft(_ && _) }
  private final case class Any_(conds: List[Cond]) extends Cond { def column: Column = conds.map(_.column).reduceLeft(_ || _) }
  private final case class Not_(cond: Cond) extends Cond { def column: Column = not(cond.column) }

  private val Ops = Vector("<", "<=", ">", ">=", "=", "<=>")

  private def term(r: Random): Term = if (r.nextInt(3) == 0) Lit(r.nextInt(7) - 2) else Col(Seq("a", "b", "c")(r.nextInt(3)))

  private def cond(r: Random, depth: Int): Cond =
    if (depth == 0 || r.nextInt(3) == 0) Cmp(Ops(r.nextInt(Ops.size)), term(r), term(r))
    else r.nextInt(3) match {
      case 0 => All(List.fill(2 + r.nextInt(2))(cond(r, depth - 1)))
      case 1 => Any_(List.fill(2 + r.nextInt(2))(cond(r, depth - 1)))
      case _ => Not_(cond(r, depth - 1))
    }

  /** `c` rewritten in ways the equivalent level undoes, each chosen at random. */
  private def rewrite(c: Cond, r: Random): Cond = c match {
    case Cmp(">", left, right) if r.nextBoolean()                    => Cmp("<", right, left)
    case Cmp(">=", left, right) if r.nextBoolean()                   => Cmp("<=", right, left)
    case Cmp(op @ ("=" | "<=>"), left, right) if r.nextBoolean()     => Cmp(op, right, left)
    case Not_(Cmp(op, left, right)) if Set("<", "<=", ">", ">=")(op) && r.nextBoolean() =>
      rewrite(Cmp(Map(">" -> "<=", ">=" -> "<", "<" -> ">=", "<=" -> ">")(op), left, right), r)
    case All(conds) => regroup(r.shuffle(conds.map(rewrite(_, r))), r, All, a => All(a))
    case Any_(conds) => regroup(r.shuffle(conds.map(rewrite(_, r))), r, Any_, a => Any_(a))
    case Not_(inner) => Not_(rewrite(inner, r))
    case other => other
  }

  /** `conds` under one `make`, or, at random, its first two nested under their own. */
  private def regroup(conds: List[Cond], r: Random, nest: List[Cond] => Cond, make: List[Cond] => Cond): Cond =
    if (conds.size > 2 && r.nextBoolean()) make(nest(conds.take(2)) :: conds.drop(2)) else make(conds)

  /** `c` with one comparison's operator replaced by another. */
  private def changed(c: Cond, r: Random): Cond = c match {
    case Cmp(op, left, right) =>
      // a < a and a > a are the same condition (never true): with both sides alike, not the mirrored operator either
      val mirror = Map("<" -> ">", ">" -> "<", "<=" -> ">=", ">=" -> "<=").get(op)
      val others = Ops.filterNot(o => o == op || (left == right && mirror.contains(o)))
      Cmp(others(r.nextInt(others.size)), left, right)
    case All(conds)  => val i = r.nextInt(conds.size); All(conds.updated(i, changed(conds(i), r)))
    case Any_(conds) => val i = r.nextInt(conds.size); Any_(conds.updated(i, changed(conds(i), r)))
    case Not_(inner) => Not_(changed(inner, r))
  }

  private def fp(c: Cond): TransformationFingerprint =
    TransformationFingerprinter.fingerprint(SparkPlanAdapter.translate(rows.filter(c.column).select("a").queryExecution.analyzed).plan)

  /** Rows on which Spark gives `x` and `y` different values (null-safe: a null and a false differ). */
  private def disagreements(x: Cond, y: Cond): Long =
    rows.select(x.column.as("x"), y.column.as("y")).where(!(col("x") <=> col("y"))).count()

  test("a condition rewritten as the equivalent level undoes: the same equivalent fingerprint, and the same value on every row") {
    val r = new Random(20261210L)
    var rewrittenAtAll = 0
    (1 to 150).foreach { i =>
      val original = cond(r, depth = 3)
      val rewritten = rewrite(original, r)
      val (fo, fr) = (fp(original), fp(rewritten))
      assert(fo.equivalent == fr.equivalent, s"case $i: $original vs $rewritten")
      assert(disagreements(original, rewritten) == 0, s"case $i: Spark tells $original and $rewritten apart")
      if (fo.logic != fr.logic) rewrittenAtAll += 1
    }
    assert(rewrittenAtAll > 50, s"only $rewrittenAtAll of the cases were rewritten into something logic tells apart")
  }

  test("a condition with one comparison changed has another equivalent fingerprint") {
    val r = new Random(42L)
    (1 to 100).foreach { i =>
      val original = cond(r, depth = 3)
      val other = changed(original, r)
      assert(fp(original).equivalent != fp(other).equivalent, s"case $i: $original vs $other")
    }
  }

  test("an operand that is not deterministic keeps its place: rand() in an AND, swapped, is another fingerprint") {
    val a = rows.filter(rand() > 0.5 && col("a") > 0).select("a")
    val b = rows.filter(col("a") > 0 && rand() > 0.5).select("a")
    def eq(df: DataFrame) = TransformationFingerprinter.fingerprint(SparkPlanAdapter.translate(df.queryExecution.analyzed).plan).equivalent
    assert(eq(a) != eq(b))
  }
}
