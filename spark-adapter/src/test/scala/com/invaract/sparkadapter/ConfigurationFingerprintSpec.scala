// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.fingerprint.{TransformationFingerprint, TransformationFingerprinter}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Cast, Literal => CatalystLiteral}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, TimestampType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** The configuration a real Spark job's results depend on (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 17): what
  * `ExpressionParameters.configurationOf` finds in an analyzed plan under different sessions, and the configuration
  * fingerprint built from it - which moves with a setting the job depends on, and only then, while `logic` does not. */
class ConfigurationFingerprintSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[1]").appName("ConfigurationFingerprintSpec")
      .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.ansi.enabled", "false") // Spark 3's default, not Spark 4's
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()

  private def base: DataFrame = {
    val s = spark
    import s.implicits._
    Seq((1L, "a", "2024-01-01 10:00:00", 3)).toDF("id", "name", "ts", "qty")
  }

  /** `job`'s configuration, built under the session settings `settings` (put back afterwards). */
  private def under(settings: (String, String)*)(job: => DataFrame): Set[String] = {
    val before = settings.map { case (k, _) => k -> spark.conf.getOption(k) }
    settings.foreach { case (k, v) => spark.conf.set(k, v) }
    try ExpressionParameters.configurationOf(job.queryExecution.analyzed)
    finally before.foreach { case (k, v) => v.fold(spark.conf.unset(k))(spark.conf.set(k, _)) }
  }

  private def fingerprintUnder(settings: (String, String)*)(job: => DataFrame): TransformationFingerprint = {
    val before = settings.map { case (k, _) => k -> spark.conf.getOption(k) }
    settings.foreach { case (k, v) => spark.conf.set(k, v) }
    try {
      val analyzed = job.queryExecution.analyzed
      TransformationFingerprinter.fingerprint(SparkPlanAdapter.translate(analyzed).plan, None, Some(ExpressionParameters.configurationOf(analyzed)))
    } finally before.foreach { case (k, v) => v.fold(spark.conf.unset(k))(spark.conf.set(k, _)) }
  }

  private val Ansi = "spark.sql.ansi.enabled"
  private val TimeZone = "spark.sql.session.timeZone"

  test("a job no setting changes depends on none, whatever the session") {
    def job = base.select(col("id"), col("name"))
    assert(under()(job) == Set.empty)
    assert(under(Ansi -> "true")(job) == Set.empty)
    assert(under(TimeZone -> "Asia/Tokyo")(job) == Set.empty)
  }

  test("arithmetic and an aggregate carry ANSI mode, as the session has it") {
    def job = base.groupBy("name").agg(sum(col("qty") * 2).as("v"))
    assert(under(Ansi -> "false")(job) == Set("evalMode=LEGACY"))
    assert(under(Ansi -> "true")(job) == Set("evalMode=ANSI"))
  }

  test("a time-zone-dependent expression carries the time zone; a cast only when it needs one") {
    assert(under(TimeZone -> "Asia/Tokyo")(base.select(hour(col("ts")).as("v"))).contains("timeZoneId=Asia/Tokyo"))
    assert(under(TimeZone -> "UTC")(base.select(col("ts").cast("timestamp").as("v"))) == Set("evalMode=LEGACY", "timeZoneId=UTC"))
    assert(under(TimeZone -> "Asia/Tokyo")(base.select(col("name").cast("int").as("v"))) == Set("evalMode=LEGACY"),
      "a cast from a string to an integer does not depend on the time zone Spark gives it")
  }

  test("a cast that cannot fail carries no ANSI mode; one that can does") {
    assert(under(Ansi -> "true")(base.select(col("qty").cast("long").as("v"))) == Set.empty, "an int widened to a long never fails")
    assert(under(Ansi -> "true")(base.select(col("id").cast("int").as("v"))) == Set("evalMode=ANSI"), "a long narrowed to an int can")
  }

  test("try_ functions are the job's code, not its configuration") {
    assert(under(Ansi -> "true")(base.select(expr("try_cast(name as int)").as("v"))) == Set.empty)
    assert(under(Ansi -> "true")(base.select(expr("try_add(qty, 1)").as("v"))) == Set.empty)
  }

  test("the other settings Spark resolves into expressions: element_at's and size's") {
    assert(under(Ansi -> "true")(base.select(element_at(array(col("name")), 1).as("v"))).contains("failOnError=true"))
    assert(under(Ansi -> "false")(base.select(element_at(array(col("name")), 1).as("v"))).contains("failOnError=false"))
    assert(under(Ansi -> "false", "spark.sql.legacy.sizeOfNull" -> "true")(base.select(size(array(col("name"))).as("v"))).contains("legacySizeOfNull=true"))
    assert(under(Ansi -> "false", "spark.sql.legacy.sizeOfNull" -> "false")(base.select(size(array(col("name"))).as("v"))).contains("legacySizeOfNull=false"))
    assert(!under()(base.select(array(col("name")).as("v"))).exists(_.startsWith("useStringTypeWhenEmpty")), "an array with elements has their type")
    assert(under()(base.select(expr("array()").as("v"))) == Set("useStringTypeWhenEmpty=false"), "an empty one takes the setting's")
  }

  test("a subquery's expressions count too") {
    base.createOrReplaceTempView("cfg_base")
    try {
      val job = spark.sql("select id from cfg_base where qty > (select max(qty * 2) from cfg_base)")
      assert(ExpressionParameters.configurationOf(job.queryExecution.analyzed) == Set("evalMode=LEGACY"))
    } finally spark.catalog.dropTempView("cfg_base")
  }

  test("settingsOf: an expression's own settings, not its children's; none unresolved") {
    val cast = Cast(CatalystLiteral("1"), IntegerType, Some("UTC"))
    assert(ExpressionParameters.settingsOf(cast) == List("evalMode=LEGACY"), "string to int: ANSI mode counts, the time zone does not")
    assert(ExpressionParameters.settingsOf(Cast(CatalystLiteral("2024-01-01"), TimestampType, Some("UTC"))) == List("timeZoneId=UTC", "evalMode=LEGACY"))
    assert(ExpressionParameters.settingsOf(Cast(CatalystLiteral("2024-01-01"), TimestampType, None)) == List("evalMode=LEGACY"), "no time zone yet: none")
    assert(ExpressionParameters.settingsOf(Cast(CatalystLiteral(1), LongType, Some("UTC"))) == Nil, "an int to a long: neither")
    assert(ExpressionParameters.settingsOf(Cast(cast, StringType, Some("UTC"))) == Nil, "the inner cast's settings are its own")
    assert(ExpressionParameters.settingsOf(CatalystLiteral(1)) == Nil)
  }

  test("the configuration fingerprint moves with a setting the job depends on, and only then; logic never does") {
    def arithmetic = base.groupBy("name").agg(sum(col("qty") * 2).as("v"))
    def projection = base.select(col("id"), col("name"))
    val (legacy, ansi) = (fingerprintUnder(Ansi -> "false")(arithmetic), fingerprintUnder(Ansi -> "true")(arithmetic))
    assert(legacy.configuration.get.settings == List("evalMode=LEGACY"))
    assert(ansi.configuration.get.settings == List("evalMode=ANSI"))
    assert(legacy.configuration != ansi.configuration, "ANSI mode changes what this job returns")
    assert(legacy.logic == ansi.logic && legacy.overall == ansi.overall && legacy.outputs == ansi.outputs, "the code did not change")
    val (utc, tokyo) = (fingerprintUnder(TimeZone -> "UTC")(projection), fingerprintUnder(TimeZone -> "Asia/Tokyo")(projection))
    assert(utc.configuration == tokyo.configuration, "nothing in this job depends on the time zone")
    assert(utc.configuration.get.settings.isEmpty)
    val (hourUtc, hourTokyo) = (fingerprintUnder(TimeZone -> "UTC")(base.select(hour(col("ts")).as("v"))),
      fingerprintUnder(TimeZone -> "Asia/Tokyo")(base.select(hour(col("ts")).as("v"))))
    assert(hourUtc.configuration != hourTokyo.configuration && hourUtc.logic == hourTokyo.logic)
  }
}
