// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.{ContractViolationException, VerificationOptions}
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.nio.file.{Files, Path}
import scala.util.Try

/** What is left of a table when a write that was to replace its contents is refused. */
class RefusedOverwriteSpec extends ConnectorSpecBase {
  private var dir: Path = _

  override def beforeAll(): Unit = {
    dir = Files.createTempDirectory("invaract-refused-overwrite")
    spark = SparkSession.builder().master("local[2]").appName("RefusedOverwriteSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", dir.resolve("warehouse").toString).withExtensions(injectContractCheck).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  /** The rows of a table of five after `replace`, refused, was to put others in their place; `None` if there is no table. */
  private def rowsLeft(name: String, external: Boolean = false)(replace: DataFrame => Unit): Option[Long] = {
    val location = if (external) s"LOCATION '${files(name)}'" else ""
    spark.sql(s"CREATE TABLE $name (id BIGINT, amount BIGINT) USING parquet $location")
    spark.sql(s"INSERT INTO $name SELECT id, id FROM range(5)")
    intercept[ContractViolationException](withContract(
      s"""id: refused
         |version: "1.0.0"
         |outputs:
         |  - { name: out, location: default/$name, schema: { fields: [ { name: id, type: long } ] } }
         |""".stripMargin, VerificationOptions(rejectUndeclaredInputs = false, rejectUndeclaredFields = true))(replace(spark.range(3).selectExpr("id", "id AS amount"))))
    Try(spark.table(name).count()).toOption
  }
  private def files(name: String) = dir.resolve(name).toString.replace('\\', '/')

  // Spark 3.5 itself drops the table before it plans the write that fills the new one, which is what there is to check
  // (DataFrameWriter.saveAsTable); Spark 4.1 replaces it within that write.
  test("saveAsTable over an ordinary table: Spark 3.5 has dropped it before the refusal, Spark 4.1 leaves it as it was") {
    val left = if (org.apache.spark.SPARK_VERSION.startsWith("3.")) None else Some(5L)
    assert(rowsLeft("managed")(_.write.mode("overwrite").saveAsTable("managed")) == left)
    assert(rowsLeft("external", external = true)(_.write.mode("overwrite").saveAsTable("external")) == left)
    assert(spark.read.parquet(files("external")).count() == 5, "an external table's files are not the table's to delete")
  }

  test("the ways to replace what is in a table that Spark checks first leave it as it was") {
    assert(rowsLeft("inserted")(_.write.mode("overwrite").insertInto("inserted")).contains(5L))
    assert(rowsLeft("overwritten") { rows =>
      rows.createOrReplaceTempView("rows")
      spark.sql("INSERT OVERWRITE TABLE overwritten SELECT * FROM rows")
    }.contains(5L))
  }
}
