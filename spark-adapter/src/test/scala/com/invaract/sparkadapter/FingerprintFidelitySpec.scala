// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.fingerprint.{TransformationFingerprint, TransformationFingerprinter}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** What a fingerprint of a real Spark job tells apart, and what it keeps the same: docs/SEMANTIC_LINEAGE_FINGERPRINTING.md,
  * "Hardening review". Each pair below is two jobs that differ in one thing; the fingerprint must tell them apart
  * at the level that thing belongs to (a column's own fingerprint for what computes it, `overall` for which rows
  * there are), and must not move for what is not the job's code (a run, a session, the datasets it is pointed at).
  */
class FingerprintFidelitySpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[1]").appName("FingerprintFidelitySpec")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()

  private def fp(df: DataFrame): TransformationFingerprint =
    TransformationFingerprinter.fingerprint(SparkPlanAdapter.translate(df.queryExecution.analyzed).plan)

  private def base(s: SparkSession = spark): DataFrame = {
    import s.implicits._
    Seq((1L, "a", BigDecimal("10.50"), 3, """{"a":1}"""), (2L, "b", BigDecimal("20.25"), 4, """{"a":2}""")).toDF("id", "name", "amount", "qty", "js")
  }

  /** Whether `x` and `y`'s column `v` fingerprints alike, and whether their `overall`s do. */
  private def compare(x: DataFrame, y: DataFrame): (Boolean, Boolean) = {
    val (fx, fy) = (fp(x), fp(y))
    (fx.outputs("v").combined == fy.outputs("v").combined, fx.overall == fy.overall)
  }

  private def differsInColumn(label: String)(x: => DataFrame, y: => DataFrame): Unit =
    test(s"tells apart, in the column and overall: $label") {
      val (column, overall) = compare(x, y)
      assert(!column, s"$label: the column's fingerprint did not move")
      assert(!overall, s"$label: overall did not move")
    }

  private def differsInRows(label: String)(x: => DataFrame, y: => DataFrame): Unit =
    test(s"tells apart, overall only (which rows there are): $label") {
      val (column, overall) = compare(x, y)
      assert(column, s"$label: a column's fingerprint moved for what decides its rows, not its value")
      assert(!overall, s"$label: overall did not move")
    }

  private def same(label: String)(x: => DataFrame, y: => DataFrame): Unit =
    test(s"keeps the same: $label") {
      val (column, overall) = compare(x, y)
      assert(column && overall, s"$label: column same $column, overall same $overall")
    }

  // --- what a translation used to drop ------------------------------------------------------------------------------
  differsInColumn("cast vs try_cast")(base().select(expr("cast(name as int)").as("v")), base().select(expr("try_cast(name as int)").as("v")))
  differsInColumn("cast to decimal(18,2) vs decimal(10,4)")(base().select(col("amount").cast("decimal(18,2)").as("v")), base().select(col("amount").cast("decimal(10,4)").as("v")))
  differsInColumn("cast to array<int> vs array<string>")(base().select(expr("cast(array(qty) as array<int>)").as("v")), base().select(expr("cast(array(qty) as array<string>)").as("v")))
  differsInColumn("a window frame's bounds")(base().select(sum("qty").over(Window.orderBy("id").rowsBetween(-1, 0)).as("v")), base().select(sum("qty").over(Window.orderBy("id").rowsBetween(-2, 0)).as("v")))
  differsInColumn("a ROWS vs a RANGE frame")(
    base().select(sum("qty").over(Window.orderBy("id").rowsBetween(Window.unboundedPreceding, Window.currentRow)).as("v")),
    base().select(sum("qty").over(Window.orderBy("id").rangeBetween(Window.unboundedPreceding, Window.currentRow)).as("v")))
  differsInColumn("first(x) vs first(x, ignoreNulls = true)")(base().groupBy("name").agg(first("qty").as("v")), base().groupBy("name").agg(first("qty", ignoreNulls = true).as("v")))
  differsInColumn("lag(x) vs lag(x) ignoring nulls")(base().select(lag(col("qty"), 1, null, false).over(Window.orderBy("id")).as("v")), base().select(lag(col("qty"), 1, null, true).over(Window.orderBy("id")).as("v")))
  differsInColumn("from_json into another schema")(base().select(from_json(col("js"), new StructType().add("a", "int")).as("v")), base().select(from_json(col("js"), new StructType().add("a", "string")).as("v")))
  differsInColumn("from_json with other options")(base().select(from_json(col("js"), new StructType().add("a", "int")).as("v")),
    base().select(from_json(col("js"), new StructType().add("a", "int"), Map("allowComments" -> "true")).as("v")))
  differsInColumn("a LIKE's escape character")(base().select(expr("name like 'a%'").as("v")), base().select(expr("name like 'a%' escape '!'").as("v")))
  differsInColumn("approx_count_distinct's accuracy")(base().groupBy("name").agg(approx_count_distinct(col("qty"), 0.05).as("v")), base().groupBy("name").agg(approx_count_distinct(col("qty"), 0.01).as("v")))
  differsInColumn("a time window's length")(
    base().withColumn("ts", current_timestamp()).groupBy(window(col("ts"), "10 minutes")).agg(sum("qty").as("v")),
    base().withColumn("ts", current_timestamp()).groupBy(window(col("ts"), "1 hour")).agg(sum("qty").as("v")))

  // --- what a column's value depends on besides its own expression ----------------------------------------------------
  differsInColumn("a window's ordering")(base().select(row_number().over(Window.orderBy(col("qty").asc)).as("v")), base().select(row_number().over(Window.orderBy(col("qty").desc)).as("v")))
  differsInColumn("a window's partitioning")(base().select(sum("qty").over(Window.partitionBy("name")).as("v")), base().select(sum("qty").over(Window.partitionBy("id")).as("v")))
  differsInColumn("an aggregate's grouping")(base().groupBy("name").agg(sum("qty").as("v")), base().groupBy("id").agg(sum("qty").as("v")))
  differsInColumn("a union's second branch")(base().select((col("qty") * 2).as("v")).union(base().select((col("qty") * 3).as("v"))),
    base().select((col("qty") * 2).as("v")).union(base().select((col("qty") * 4).as("v"))))
  differsInColumn("a union's second branch's column, matched by position")(base().select(col("qty").as("v")).union(base().select(col("id").as("other"))),
    base().select(col("qty").as("v")).union(base().select(col("qty").as("other"))))
  differsInColumn("the right side of a join both of whose sides have the column")({
    val l = base().select(col("id"), col("qty").as("w")); val r = base().select(col("id").as("rid"), (col("qty") * 10).as("w"))
    l.join(r, l("id") === r("rid")).select(r("w").as("v"))
  }, {
    val l = base().select(col("id"), col("qty").as("w")); val r = base().select(col("id").as("rid"), (col("qty") * 20).as("w"))
    l.join(r, l("id") === r("rid")).select(r("w").as("v"))
  })
  differsInColumn("a ROLLUP key's computation")(base().withColumn("v", col("qty") * 2).rollup("v").agg(sum("id").as("s")), base().withColumn("v", col("qty") * 3).rollup("v").agg(sum("id").as("s")))

  // --- which rows there are: overall --------------------------------------------------------------------------------
  differsInRows("a sample vs none")(base().sample(0.5).select(col("qty").as("v")), base().select(col("qty").as("v")))
  differsInRows("a sample's fraction")(base().sample(0.5).select(col("qty").as("v")), base().sample(0.9).select(col("qty").as("v")))
  differsInRows("a sample with replacement or without")(base().sample(withReplacement = false, 0.5, 1L).select(col("qty").as("v")),
    base().sample(withReplacement = true, 0.5, 1L).select(col("qty").as("v")))
  differsInRows("a filter's literal")(base().filter(col("qty") > 3).select(col("qty").as("v")), base().filter(col("qty") > 4).select(col("qty").as("v")))
  differsInRows("an inner join vs a left join")({
    val r = base().select(col("id"), col("qty").as("q2")); base().join(r, Seq("id"), "inner").select(col("q2").as("v"))
  }, {
    val r = base().select(col("id"), col("qty").as("q2")); base().join(r, Seq("id"), "left").select(col("q2").as("v"))
  })

  // --- what is not the job's code -----------------------------------------------------------------------------------
  same("the same job in another session (other expression ids)")(base().groupBy("name").agg(sum("qty").as("v")), base(spark.newSession()).groupBy("name").agg(sum("qty").as("v")))
  same("an unseeded sample, run twice (a seed drawn at random each time)")(base().sample(0.5).select(col("qty").as("v")), base().sample(0.5).select(col("qty").as("v")))
  same("rand(), run twice (a seed drawn at random each time)")(base().select(rand().as("v")), base().select(rand().as("v")))
  same("ANSI mode on or off: the session's configuration, not the code")({
    spark.conf.set("spark.sql.ansi.enabled", "false"); val d = base().select(expr("cast(name as int)").as("v")); d.queryExecution.analyzed; d
  }, {
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try { val d = base().select(expr("cast(name as int)").as("v")); d.queryExecution.analyzed; d } finally spark.conf.set("spark.sql.ansi.enabled", "false")
  })
  same("the session time zone: configuration")({
    spark.conf.set("spark.sql.session.timeZone", "UTC"); val d = base().select(col("name").cast("timestamp").as("v")); d.queryExecution.analyzed; d
  }, {
    spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    try { val d = base().select(col("name").cast("timestamp").as("v")); d.queryExecution.analyzed; d } finally spark.conf.set("spark.sql.session.timeZone", "UTC")
  })
  same("a repartition: how rows are spread, not which")(base().repartition(4).select(col("qty").as("v")), base().select(col("qty").as("v")))

  test("logic is the same for the same code against other datasets; overall is not") {
    val dir = java.nio.file.Files.createTempDirectory("fidelity")
    def at(name: String) = { val p = dir.resolve(name).toString; base().write.mode("overwrite").parquet(p); p }
    val (dev, prod) = (at("dev"), at("prod"))
    def job(path: String) = spark.read.parquet(path).groupBy("name").agg(sum("qty").as("v"))
    val (d, p) = (fp(job(dev)), fp(job(prod)))
    assert(d.logic.isDefined && d.logic == p.logic)
    assert(d.overall != p.overall)
    assert(d.outputs("v") == p.outputs("v"), "a column's fingerprint never names a dataset")
    assert(fp(spark.read.parquet(dev).groupBy("name").agg(max("qty").as("v"))).logic != d.logic)
  }

  test("a cast keeps its full target type, and a TRY cast is TRY_CAST, in the translation itself") {
    val translated = SparkPlanAdapter.translate(base().select(col("amount").cast("decimal(18,2)").as("a"), expr("try_cast(name as int)").as("b")).queryExecution.analyzed).plan
    val rendered = com.invaract.ir.PlanPrinter.render(translated)
    assert(rendered.contains("decimal(18,2)"), rendered)
    assert(rendered.contains("TRY_CAST"), rendered)
  }

  /** Analyzes `n` small queries, each taking expression ids from Spark's one counter for the JVM, as other jobs do. */
  private def otherQueries(n: Int): Unit = (1 to n).foreach(_ => spark.range(1).selectExpr("id + 1 AS x").queryExecution.analyzed)

  /** `sql` over a fresh `having_t`, as a new run of the job reads its input: its columns get new expression ids. */
  private def run(sql: String): DataFrame = { base().createOrReplaceTempView("having_t"); spark.sql(sql) }

  test("a HAVING aggregate the query does not select is named without Spark's expression ids: the same query fingerprints alike however many ran before it") {
    val query = "SELECT name, sum(qty) AS v FROM having_t GROUP BY name HAVING count(*) > 1 AND max(id) > 1"
    val first = fp(run(query))
    otherQueries(7)
    val second = fp(run(query))
    assert(first.logic.isDefined && first.logic == second.logic, "logic moved with the expression counter")
    assert(first == second)
    val rendered = com.invaract.ir.PlanPrinter.render(SparkPlanAdapter.translate(run(query).queryExecution.analyzed).plan)
    assert(rendered.contains("max(id) = MAX("), rendered)
    assert(rendered.contains("max(id) > CAST(1 AS bigint)"), s"the reference to the alias is named as the alias is: $rendered")
    assert(!rendered.contains("max(id#"), rendered)
  }

  test("a HAVING aggregate in a subquery over a table the query reads again, whose columns Spark numbers twice, fingerprints alike too") {
    val files = java.nio.file.Files.createTempDirectory("fidelity").resolve("t").toString
    base().write.parquet(files)
    def again() = {
      spark.read.parquet(files).createOrReplaceTempView("having_t")
      spark.sql("SELECT name, qty FROM having_t WHERE id IN (SELECT id FROM having_t GROUP BY id HAVING sum(qty) > 1)")
    }
    val first = fp(again())
    otherQueries(3)
    assert(fp(again()) == first)
    val rendered = com.invaract.ir.PlanPrinter.render(SparkPlanAdapter.translate(again().queryExecution.analyzed).plan)
    assert(rendered.contains("sum(qty) = SUM(") && !rendered.contains("sum(qty#"), rendered)
  }

  test("an ORDER BY aggregate the query does not select, and one inside a CTE, fingerprint alike however many ran before") {
    val ordered = "SELECT name, sum(qty) AS v FROM having_t GROUP BY name ORDER BY max(id)"
    val withCte = "WITH c AS (SELECT name, sum(qty) AS v FROM having_t GROUP BY name HAVING max(id) > 1) SELECT * FROM c"
    val usedTwice = "WITH c AS (SELECT name, sum(qty) AS v FROM having_t GROUP BY name HAVING max(id) > 1) " +
      "SELECT a.name, a.v + b.v AS v FROM c a JOIN c b ON a.name = b.name"
    val (o1, c1, t1) = (fp(run(ordered)), fp(run(withCte)), fp(run(usedTwice)))
    otherQueries(5)
    assert(fp(run(ordered)) == o1)
    assert(fp(run(withCte)) == c1)
    assert(fp(run(usedTwice)) == t1)
    val rendered = com.invaract.ir.PlanPrinter.render(SparkPlanAdapter.translate(run(usedTwice).queryExecution.analyzed).plan)
    assert(!rendered.contains("max(id#"), rendered)
  }
}
