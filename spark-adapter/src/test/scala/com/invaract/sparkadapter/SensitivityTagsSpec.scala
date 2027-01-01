// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.ir
import com.invaract.verification.{ColumnSensitivity, ContractViolationException, SensitivityLineage}
import com.invaract.verification.notification.{ContractValidationEvent, NotificationJson, TestNotificationSink}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._

import java.nio.file.{Files, Path}

/** Which sensitivity tags real jobs' columns carry: a tag is never lost to how a job is written, and where Invaract cannot
  * tell what a column holds it says so (docs/CROSS_BORDER_POLICY_PLAN.md, PR 1). */
class SensitivityTagsSpec extends ConnectorSpecBase {
  private var dir: Path = _
  private def path(name: String) = dir.resolve(name).toString
  private def customers: DataFrame = spark.read.parquet(path("customers"))

  override def beforeAll(): Unit = {
    dir = Files.createTempDirectory("invaract-sensitivity-tags")
    spark = SparkSession.builder().master("local[2]").appName("SensitivityTagsSpec")
      .config("spark.sql.warehouse.dir", path("warehouse"))
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .withExtensions(injectContractCheck)
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    val s = spark
    import s.implicits._
    Seq((1L, "GB1", 100.0, "UK", "n1"), (2L, "GB2", 900.0, "US", "n2")).toDF("id", "account", "salary", "region", "note")
      .withColumn("who", struct(col("salary"), upper(col("region")).as("city")))
      .write.parquet(path("customers"))
    Seq((1L, "UK")).toDF("id", "region").write.parquet(path("orders"))
  }

  /** `customers` with `salary`, `account` and `who.salary` tagged and `note` left out, and `orders`, which has no tag. */
  private def contract: String =
    s"""id: tags
       |version: "1.0.0"
       |inputs:
       |  - name: customers
       |    location: ${path("customers")}
       |    schema:
       |      fields:
       |        - { name: id, type: long }
       |        - { name: account, type: string, sensitivityTags: [pii] }
       |        - { name: salary, type: double, sensitivityTags: [pii] }
       |        - { name: region, type: string }
       |        - name: who
       |          type: struct
       |          properties:
       |            - { name: salary, type: double, sensitivityTags: [pay] }
       |            - { name: city, type: string }
       |  - name: orders
       |    location: ${path("orders")}
       |    schema:
       |      fields:
       |        - { name: id, type: long }
       |        - { name: region, type: string }
       |outputs:
       |  - name: out
       |    location: ${path("out")}
       |    schema:
       |      fields:
       |        - { name: x, type: double, constraints: [ { type: range, gte: 10 } ] }
       |""".stripMargin

  /** Each output column of `df`, written somewhere, as `SensitivityLineage.classify` has it. */
  private def classified(df: DataFrame): Map[String, ColumnSensitivity] =
    SensitivityLineage.classify(SparkPlanAdapter.translateAsWrite(df.queryExecution.analyzed, ir.DatasetRef("out")).plan, parseContract(contract))
      .map(c => c.output -> c).toMap

  private def assertKnown(df: DataFrame, expected: (String, Set[String])*): Unit =
    assert(classified(df) == expected.map { case (name, tags) => name -> ColumnSensitivity(name, tags, Nil) }.toMap)

  test("the report of docs/CROSS_BORDER_POLICY_PLAN.md: the region is clear, and what is made of an account or a salary is not") {
    assertKnown(
      customers.select(col("region"), sha2(col("account"), 256).as("customer_ref"), when(col("salary") > 500, "high").otherwise("low").as("risk_band")),
      "region" -> Set.empty, "customer_ref" -> Set("pii"), "risk_band" -> Set("pii"))
    assertKnown(customers.groupBy("region").agg(sum("salary").as("region_total")), "region" -> Set.empty, "region_total" -> Set("pii"))
  }

  test("a column's tag does not depend on the case the job writes its name in") {
    assertKnown(customers.select(col("SALARY").as("x"), (col("Salary") * 2).as("y")), "x" -> Set("pii"), "y" -> Set("pii"))
    customers.createOrReplaceTempView("c")
    assertKnown(spark.sql("SELECT Account AS x FROM c"), "x" -> Set("pii"))
  }

  test("a tag on a field of a struct reaches what reads the field or the struct, and not what reads another field") {
    assertKnown(customers.select(col("who.salary").as("pay"), col("who"), col("who.city").as("city"), to_json(col("who")).as("json")),
      "pay" -> Set("pay"), "who" -> Set("pay"), "city" -> Set.empty, "json" -> Set("pay"))
  }

  test("a column the contract does not declare is unknown, not clear") {
    assert(classified(customers.select("note", "id")) == Map(
      "note" -> ColumnSensitivity("note", Set.empty, List("the contract does not declare 'note' of customers")),
      "id" -> ColumnSensitivity("id", Set.empty, Nil)))
  }

  private val throughRdd = "it comes through RDDRelation, which Invaract cannot see into"
  private def viaRdd(df: DataFrame): DataFrame = spark.createDataFrame(df.rdd, df.schema)

  test("data taken through an RDD carries the tags of the files it was read from, and may carry more") {
    val all = Set("pii", "pay")
    assert(classified(viaRdd(customers.select("id", "salary"))) == Map("id" -> ColumnSensitivity("id", all, List(throughRdd)), "salary" -> ColumnSensitivity("salary", all, List(throughRdd))))
    assert(classified(viaRdd(spark.read.parquet(path("orders"))).select((col("id") + 1).as("n"))) == Map("n" -> ColumnSensitivity("n", Set.empty, List(throughRdd))))
  }

  test("data the driver or a cache supplies is unknown") {
    val collected = spark.createDataFrame(java.util.Arrays.asList(Row(1.0)), customers.select("salary").schema)
    val fromDriver = classified(collected)("salary")
    assert(fromDriver.tags.isEmpty && !fromDriver.established, fromDriver)
  }

  test("a column of a join's traced side is not taken for one an RDD on the other side supplies") {
    val rdd = viaRdd(customers.select(col("id"), col("salary").as("region")))
    val joined = spark.read.parquet(path("orders")).as("o").join(rdd.as("r"), col("o.id") === col("r.id"))
    val fromRdd = classified(joined.select(col("r.region").as("x")))("x")
    assert(!fromRdd.established, s"the RDD's 'region' is a salary: $fromRdd")
    val projected = spark.read.parquet(path("orders")).select("id", "region").as("o").join(rdd.as("r"), col("o.id") === col("r.id"))
    val named = classified(projected.select(col("r.region").as("x")))("x")
    assert(!named.established, s"the traced side is a projection, which has a 'region' too: $named")
  }

  test("a value the job's code holds a tagged column to is hidden from the event, in whatever case the code names the column") {
    for (name <- List("salary", "SALARY")) {
      val sink = new TestNotificationSink
      withSink(sink)(withContract(contract.replaceAll("(?s)  - name: orders.*(?=outputs:)", ""), ConnectorSpecBase.lenient.copy(staticDataQuality = true)) {
        customers.select(greatest(col(name), lit(77777.0)).as("x")).write.mode("overwrite").parquet(path("out"))
      })
      val shown = sink.events.collect { case e: ContractValidationEvent => NotificationJson.toJson(e) }.mkString("\n")
      assert(shown.contains("hidden"), shown)
      assert(!shown.contains("77777"), s"$name: $shown")
    }
  }

  test("a refusal does not show a value compared with a tagged column, read directly or through an RDD") {
    for (df <- List(customers, viaRdd(customers))) {
      val refused = intercept[Exception](withContract(contract)(
        df.select(greatest(col("salary"), lit(77777.0)).as("undeclared")).write.mode("overwrite").parquet(path("out"))))
      val message = Iterator.iterate[Throwable](refused)(_.getCause).takeWhile(_ != null).collectFirst { case e: ContractViolationException => e.getMessage }.get
      assert(message.contains("hidden"), message)
      assert(!message.contains("77777"), message)
    }
  }
}
