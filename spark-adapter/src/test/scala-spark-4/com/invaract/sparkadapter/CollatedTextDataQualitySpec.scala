// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.ir.{DatasetRef, Write}
import com.invaract.verification.{DataQualityVerdict, StaticDataQualityVerifier}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** Text compared by a collation that holds different texts equal (`UTF8_LCASE`: 'open' = 'OPEN'), which Spark 4 added. A condition on such a column
  * says nothing of its exact values, so no rule may be proven from it; what does not compare is as good as for any text. */
class CollatedTextDataQualitySpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val dir = Files.createTempDirectory("invaract-collated").toString.replace('\\', '/')
  private lazy val spark = SparkSession.builder().master("local[2]").appName("CollatedTextDataQualitySpec").config("spark.ui.enabled", "false").getOrCreate()

  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("SELECT 'open' status, 'OPEN' other, 'open' plain, 1L id").write.parquet(s"$dir/orders")
    spark.read.parquet(s"$dir/orders").createOrReplaceTempView("raw")
    spark.sql("SELECT status COLLATE UTF8_LCASE status, other COLLATE UTF8_LCASE other, plain, id FROM raw").createOrReplaceTempView("orders")
  }
  override def afterAll(): Unit = spark.stop()

  private def verdict(rule: String, query: String): DataQualityVerdict = {
    val contract = ContractParser.parse(s"""
      |id: c
      |version: 1.0.0
      |inputs: [{ name: in, location: $dir/orders, schema: { fields: [{ name: id, type: long }] } }]
      |outputs:
      |  - name: out
      |    location: $dir/out
      |    schema: { fields: [{ name: x, type: string, $rule }] }
      |""".stripMargin)
    val plan = SparkPlanAdapter.translate(spark.sql(query).queryExecution.analyzed).plan
    val List(result) = StaticDataQualityVerifier.verify(contract, Write(DatasetRef(s"$dir/out"), plan))
    result.verdict
  }
  private def constraint(c: String) = s"constraints: [$c]"
  private val isOpen = constraint("{ type: oneOf, values: [OPEN] }")

  List(
    isOpen -> "SELECT status x FROM orders WHERE status = 'OPEN'",
    isOpen -> "SELECT status x FROM orders WHERE 'OPEN' = status",
    isOpen -> "SELECT status x FROM orders WHERE status <=> 'OPEN'",
    isOpen -> "SELECT status x FROM orders WHERE status IN ('OPEN')",
    isOpen -> "SELECT status x FROM orders WHERE status IN ('OPEN', 'OPEN')",
    isOpen -> "SELECT coalesce(CASE WHEN status = 'OPEN' THEN status END, 'OPEN') x FROM orders",
    isOpen -> "SELECT plain x FROM orders WHERE plain COLLATE UTF8_LCASE = 'OPEN'",
    isOpen -> "SELECT plain x FROM orders WHERE plain = 'OPEN' COLLATE UTF8_LCASE",
    isOpen -> "SELECT plain x FROM raw WHERE plain COLLATE UTF8_LCASE = other AND other = 'OPEN'",
    isOpen -> "SELECT o.plain x FROM raw o JOIN (SELECT 'OPEN' s) l ON o.plain = l.s COLLATE UTF8_LCASE",
    constraint("{ type: unique }") -> "SELECT o.other x FROM (SELECT other FROM raw GROUP BY other) o JOIN (SELECT plain FROM raw GROUP BY plain) c ON o.other = c.plain COLLATE UTF8_LCASE",
    isOpen -> "SELECT status x FROM orders WHERE status = other AND other COLLATE UTF8_BINARY = 'OPEN'",
    constraint("{ type: pattern, regex: 'OPEN' }") -> "SELECT status x FROM orders WHERE status LIKE '%OPEN%'",
    constraint("{ type: pattern, regex: 'OPEN' }") -> "SELECT status x FROM orders WHERE contains(status, 'OPEN')",
    constraint("{ type: pattern, regex: '^OPEN' }") -> "SELECT status x FROM orders WHERE startswith(status, 'OPEN')",
    constraint("{ type: pattern, regex: 'OPEN' }") -> "SELECT status x FROM orders WHERE status RLIKE 'OPEN'",
    constraint("{ type: unique }") -> "SELECT x COLLATE UTF8_LCASE x FROM (SELECT plain x FROM orders GROUP BY plain)"
  ).foreach { case (rule, query) =>
    test(s"not proven ($rule): $query") { assert(verdict(rule, query) != DataQualityVerdict.Guaranteed) }
  }

  List(
    "nullable: false" -> "SELECT status x FROM orders WHERE status = 'OPEN'",
    isOpen -> "SELECT status COLLATE UTF8_BINARY x FROM orders WHERE status COLLATE UTF8_BINARY = 'OPEN'",
    isOpen -> "SELECT upper(plain) x FROM orders WHERE upper(plain) = 'OPEN'",
    isOpen -> "SELECT CASE WHEN status = 'OPEN' THEN 'OPEN' ELSE 'OPEN' END x FROM orders",
    isOpen -> "SELECT status x FROM (SELECT 'OPEN' COLLATE UTF8_BINARY status) WHERE status = 'OPEN'",
    isOpen -> "SELECT o.plain x FROM raw o JOIN (SELECT 'OPEN' s) l ON o.plain = l.s",
    constraint("{ type: unique }") -> "SELECT o.other x FROM (SELECT other FROM raw GROUP BY other) o JOIN (SELECT plain FROM raw GROUP BY plain) c ON o.other = c.plain",
    constraint("{ type: unique }") -> "SELECT status x FROM orders GROUP BY status"
  ).foreach { case (rule, query) =>
    test(s"proven ($rule): $query") { assert(verdict(rule, query) == DataQualityVerdict.Guaranteed) }
  }
}
