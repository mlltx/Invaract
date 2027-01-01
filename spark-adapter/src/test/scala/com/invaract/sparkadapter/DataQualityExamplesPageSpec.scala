// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.ir.{DatasetRef, Write}
import com.invaract.verification.{ContractViolationException, GuaranteedRules, StaticDataQualityVerifier, VerificationOptions, ViolationType}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

/** Every example in the user guide's "Data Quality Rule Examples", read from the page and run as it stands: the query gets the verdict its
  * section promises, and a write of it, under the default settings, goes ahead or is refused as the page says. */
class DataQualityExamplesPageSpec extends ConnectorSpecBase {
  import DataQualityExamplesPageSpec._

  private lazy val dir = Files.createTempDirectory("invaract-dq-examples")
  private def at(name: String): String = dir.resolve(name).toString.replace('\\', '/')

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("DataQualityExamplesPageSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1").config("spark.sql.ansi.enabled", "false")
      .withExtensions(injectContractCheck(_)).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("""SELECT * FROM VALUES
      (1L, 1L, 'OPEN', 'GBP', 'GB', 'a@example.com', 'SAVE10', '12', '{}', 2, CAST(9.99 AS DECIMAL(10,2)), 19.98D, 0.1D, DATE'2024-01-01', DATE'2024-01-03'),
      (2L, NULL, 'HELD', 'EUR', 'FRA', NULL, NULL, 'x', NULL, NULL, NULL, -5.0D, NULL, DATE'2024-01-02', NULL)
      AS t(order_id, customer_id, status, currency, country, email, coupon, amount_text, payload, quantity, unit_price, amount, discount, ordered_on, shipped_on)""")
      .write.parquet(at("orders"))
    spark.sql("SELECT 1L AS customer_id, 'Ada' AS name, 'GB' AS country, 'GOLD' AS tier, 100.0D AS credit_limit").write.parquet(at("customers"))
    spark.sql("SELECT 1L AS order_id, -3.0D AS amount, 'DONE' AS status").write.parquet(at("refunds"))
    Tables.foreach(t => spark.read.parquet(at(t)).createOrReplaceTempView(t))
  }

  /** The contract of `example`: its rule on its field, the query's other columns as they are, and what the example declares of an input. */
  private def contractOf(example: Example, sql: String): String = {
    def inlineField(name: String, dataType: String, rule: Option[String]): String = {
      val declared = rule.fold(", nullable: true")(r => if (r.startsWith("{")) s", nullable: true, constraints: [ $r ]" else s", $r")
      s"""{ name: $name, type: "$dataType", required: true$declared }"""
    }
    val inputs = Tables.filter(t => s"\\b(FROM|JOIN) $t\\b".r.findFirstIn(sql).isDefined).map { table =>
      val declared = example.inputRule.collect { case (`table`, column, rule) => inlineField(column, spark.table(table).schema(column).dataType.sql.toLowerCase, Some(rule)) }
      s"  - { name: $table, location: ${at(table)}, schema: { fields: [ ${declared.mkString} ] } }"
    }
    val outputs = spark.sql(sql).schema.fields.map(f => inlineField(f.name, f.dataType.sql.toLowerCase, Some(example.rule).filter(_ => f.name == example.field)))
    s"""id: examples
       |version: "1.0.0"
       |inputs:
       |${inputs.mkString("\n")}
       |outputs:
       |  - { name: out, location: ${at("out")}, schema: { fields: [ ${outputs.mkString(", ")} ] } }
       |""".stripMargin
  }

  /** The verdict on the example's rule, and what the write of `sql` is refused with (nothing when it goes ahead). */
  private def outcome(example: Example, sql: String): (String, List[String]) = {
    val yaml = contractOf(example, sql)
    val plan = Write(DatasetRef(at("out")), SparkPlanAdapter.translate(spark.sql(sql).queryExecution.analyzed).plan, Some("parquet"), None)
    val verdicts = StaticDataQualityVerifier.verify(parseContract(yaml), plan).filter(_.field == example.field).map(_.verdict.toString)
    val refused = withContract(yaml, VerificationOptions()) {
      try { spark.sql(sql).write.mode("overwrite").parquet(at("out")); Nil }
      catch { case e: ContractViolationException => e.result.violations.map(_.violationType) }
    }
    (verdicts.distinct.mkString(","), refused)
  }

  for (example <- examples) {
    test(s"line ${example.line}: ${example.field} ${example.rule}: ${example.sql}") {
      assert(outcome(example, example.sql) == ((example.verdict, example.refusedWith)))
      example.provenBy.foreach(sql => assert(outcome(example, sql) == (("Guaranteed", Nil)), sql))
    }
  }

  test("the rules listed as guaranteed by a job's code are ones the same job is guaranteed to meet, and by its code") {
    val listed = examples.filter(e => e.inputRule.isEmpty && e.verdict == "Guaranteed").flatMap { example =>
      val plan = Write(DatasetRef(at("out")), SparkPlanAdapter.translate(spark.sql(example.sql).queryExecution.analyzed).plan, Some("parquet"), None)
      val asWritten = parseContract(contractOf(example.copy(rule = "nullable: true"), example.sql))
      val declared = GuaranteedRules.declaredIn(asWritten, plan)
      val verdicts = StaticDataQualityVerifier.verifyWithEvidence(declared, com.invaract.verification.PlanFacts.of(plan))
      assert(verdicts.forall(v => v.verdict.toString == "Guaranteed" && v.guaranteedBy.contains("job")), s"${example.sql}: $verdicts")
      GuaranteedRules.undeclared(asWritten, com.invaract.verification.PlanFacts.of(plan)).filter(_.field == example.field).map(r => example.rule -> r.rule)
    }
    assert(listed.size > 60, listed.size)
    assert(listed.contains("{ type: range, gte: 0 }" -> "{ type: range, gte: 0 }") && listed.contains("{ type: oneOf, values: [OPEN, CLOSED] }" -> "{ type: oneOf, values: [CLOSED, OPEN] }"))
  }

  test("the whole job, its contract as the page has it, and every verdict the page lists") {
    val yaml = block("yaml", "id: order_summary").replace("silver/orders", at("orders")).replace("gold/summary", at("summary"))
    val job = spark.read.parquet(at("orders")).withColumn("status", upper(col("status"))).withColumn("country", trim(col("country")))
      .filter(col("status").isin("OPEN", "CLOSED")).filter(length(col("country")) === 2).filter(col("quantity") > 0 && col("unit_price") >= 0)
      .withColumn("total", col("quantity") * col("unit_price")).withColumn("size", when(col("total") > 100, "LARGE").otherwise("SMALL"))
      .groupBy("country", "status", "size").agg(count("*").as("orders"), sum("total").as("revenue")).withColumn("source", lit("SHOP"))
    withContract(yaml, VerificationOptions())(job.write.mode("overwrite").parquet(at("summary")))
    val plan = Write(DatasetRef(at("summary")), SparkPlanAdapter.translate(job.queryExecution.analyzed).plan, Some("parquet"), None)
    val listed = StaticDataQualityVerifier.verifyWithEvidence(parseContract(yaml), com.invaract.verification.PlanFacts.of(plan)).map(r =>
      s"""  {"field": "${r.field}", "constraint": "${r.constraint}", "verdict": "${r.verdict}", "guaranteedBy": "${r.guaranteedBy.get}", "reason": "${r.reason.get}"}""")
    assert(block("json", "\"dataQuality\"").split("\n").toList.drop(1).dropRight(1).map(_.stripSuffix(",")) == listed)
  }

  test("the guide's first check: the job as written gets the three answers it shows, and the fixed one goes ahead") {
    spark.sql("SELECT * FROM VALUES (1L, 'GB', 20.0D), (2L, 'FR', 135.5D), (3L, 'GB', -4.0D) AS t(order_id, country, amount)").write.parquet(at("first"))
    val yaml = block("yaml", "id: daily_sales", guide).replace("data/orders.csv", at("first")).replace("out/sales", at("sales"))
    val job = block("python", "from pyspark", guide).split("\"\"\"")(1)
    def refused(sql: String): List[String] = withContract(yaml, VerificationOptions()) {
      spark.read.parquet(at("first")).createOrReplaceTempView("orders")
      try { spark.sql(sql).write.mode("overwrite").parquet(at("sales")); Nil }
      catch { case e: ContractViolationException => e.result.violations.map(v => s"[${v.violationType}] ${v.message}") }
      finally spark.read.parquet(at("orders")).createOrReplaceTempView("orders")
    }
    val messages = refused(job)
    assert(messages.size == 2 && messages.forall(m => guide.contains(m)), messages)
    def planOf(sql: String) = {
      spark.read.parquet(at("first")).createOrReplaceTempView("orders")
      try com.invaract.verification.PlanFacts.of(Write(DatasetRef(at("sales")), SparkPlanAdapter.translate(spark.sql(sql).queryExecution.analyzed).plan, Some("parquet"), None))
      finally spark.read.parquet(at("orders")).createOrReplaceTempView("orders")
    }
    def listed(start: String) = block("json", start, guide).split("\n").toList.drop(1).takeWhile(_ != "]").map(_.trim.stripSuffix(","))
    assert(listed("\"dataQuality\"") == StaticDataQualityVerifier.verifyWithEvidence(parseContract(yaml), planOf(job)).map(v =>
      s"""{"field": "${v.field}", "constraint": "${v.constraint}", "verdict": "${v.verdict}", "reason": "${v.reason.get}"${v.guaranteedBy.fold("")(by => s""", "guaranteedBy": "$by"""")}}"""))
    val fixed = block("sql", "SELECT order_id", guide)
    assert(refused(fixed).isEmpty && spark.read.parquet(at("sales")).count() == 2)
    assert(listed("\"undeclaredRules\"") == GuaranteedRules.undeclared(parseContract(yaml), planOf(fixed)).map(u => s"""{"field": "${u.field}", "rule": "${u.rule}"}"""))
  }

  test("nullable: false on a table filled by position is proven of the column that lands in it, not of one with its name") {
    spark.sql(s"CREATE TABLE positional (id BIGINT, other BIGINT) USING parquet LOCATION '${at("positional")}'")
    val contract =
      s"""id: positional
         |version: "1.0.0"
         |outputs:
         |  - { name: t, location: ${at("positional")}, schema: { fields: [ { name: id, type: long, nullable: false }, { name: other, type: long, nullable: true } ] } }
         |""".stripMargin
    def insert(columns: String): Boolean =
      try { withContract(contract)(spark.sql(s"INSERT INTO positional SELECT $columns FROM orders WHERE customer_id IS NOT NULL")); true }
      catch { case e: ContractViolationException => assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputFieldNullabilityMismatch), e.getMessage); false }
    assert(insert("customer_id, order_id") && !insert("order_id, customer_id") && !insert("order_id AS other, customer_id AS id"))
    assert(insert("customer_id AS other, order_id AS id"))
    spark.sql("DROP TABLE positional")
  }

  test("every section of the page has its examples read") {
    val sections = examples.groupBy(_.section).map { case (s, es) => s -> es.size }
    assert(sections.size == 15 && sections.values.forall(_ >= 3), sections)
  }
}

object DataQualityExamplesPageSpec {
  private val Page = "docs-site/src/content/docs/guides/data-quality-rule-examples.mdx"
  private val Guide = "docs-site/src/content/docs/guides/verifying-static-data-quality.mdx"
  private val Tables = List("orders", "customers", "refunds")

  /** One row of one of the page's tables. `inputRule` is a table, its column and the rule declared of it. */
  private case class Example(
    line: Int, section: String, field: String, rule: String, sql: String, inputRule: Option[(String, String, String)], provenBy: Option[String],
    verdict: String, refusedWith: List[String]
  )

  /** The fenced block of `language` in `from` that starts with `start`, without the indentation a numbered step gives it. */
  private def block(language: String, start: String, from: => String = text): String =
    from.split(s"```$language\n").drop(1).map(_.split("\n *```")(0)).map { b =>
      val indent = b.takeWhile(_ == ' ')
      b.split("\n").map(_.stripPrefix(indent)).mkString("", "\n", "\n")
    }.find(_.startsWith(start)).getOrElse(throw new IllegalStateException(s"no $language block starts with $start"))

  private lazy val text: String = read(Page)
  private lazy val guide: String = read(Guide)

  private def read(name: String): String = {
    val page = Iterator.iterate(new File(".").getCanonicalFile)(_.getParentFile).takeWhile(_ != null).map(d => Paths.get(d.getPath, name)).find(Files.isRegularFile(_))
      .getOrElse(throw new IllegalStateException(s"$name not found above ${new File(".").getCanonicalPath}"))
    new String(Files.readAllBytes(page), StandardCharsets.UTF_8).replace("\r\n", "\n")
  }

  /** The text of each code span in a cell. */
  private def code(cell: String): List[String] = "`([^`]+)`".r.findAllMatchIn(cell).map(_.group(1)).toList

  /** The page's examples: the rows of every table that has a column "The rule" and one "The job". A section's own verdict is
    * `Guaranteed` with the write going ahead, but for the three that say otherwise. */
  private lazy val examples: List[Example] = {
    val lines = text.split("\n").toList.zipWithIndex
    def cells(line: String) = line.trim.stripPrefix("|").stripSuffix("|").split('|').map(_.trim).toList
    lines.foldLeft((List.empty[Example], "", "", List.empty[String])) { case ((found, section, before, header), (line, index)) =>
      if (line.startsWith("## ")) (found, line.drop(3), "", Nil)
      else if (!line.startsWith("|")) (found, section, if (line.isEmpty) before else line, Nil)
      else if (header.isEmpty) (found, section, before, cells(line))
      else if (line.startsWith("|---") || !header.contains("The rule") || !header.contains("The job")) (found, section, before, header)
      else {
        val row = header.zip(cells(line)).toMap
        val List(field, rule) = code(row("The rule"))
        val (verdict, refusedWith) = section match {
          case "Rules a job breaks"         => ("Violated", List(ViolationType.DataQualityViolation))
          case "Rules a job does not prove" =>
            ("NotGuaranteed", List(if (rule.startsWith("{")) ViolationType.DataQualityUnproven else ViolationType.OutputFieldNullabilityMismatch))
          case _                            => ("Guaranteed", Nil)
        }
        val inputRule = row.get("The input declares").map(code).map { case List(column, r) => (column.takeWhile(_ != '.'), column.dropWhile(_ != '.').drop(1), r) }
        val example = Example(index + 1, section, field, rule, code(row("The job")).head, inputRule, row.get("This proves it").map(code(_).head), verdict, refusedWith)
        (example :: found, section, before, header)
      }
    }._1.reverse
  }
}
