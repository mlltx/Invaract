// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.DryRunSummary.FromData

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

/** Which of a job's schemas a dry run says it has only from the data, on writes Spark really plans. */
class SchemasFromDataSpec extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark = {
    SparkSession.clearActiveSession(); SparkSession.clearDefaultSession()
    SparkSession.builder().master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
  }
  private lazy val dir = Files.createTempDirectory("from-data")
  override def afterAll(): Unit = spark.stop()

  private def file(path: String, text: String): String = {
    val p: Path = dir.resolve(path); Files.createDirectories(p.getParent); Files.write(p, text.getBytes(UTF_8)).getParent.toString
  }
  private def notes(df: DataFrame): List[String] = {
    val out = dir.resolve("out/2026-12-31").toString
    val seen = new java.util.concurrent.atomic.AtomicReference[List[String]]
    df.createOrReplaceTempView("source")
    val plan = spark.sessionState.sqlParser.parsePlan(s"insert overwrite directory '$out' using parquet select * from source")
    val analyzed = spark.sessionState.executePlan(plan).analyzed
    seen.set(SchemasFromData.notes(analyzed, WriteCommandSupport.combined(analyzed)))
    seen.get.map(_.replace(dir.toString, ""))
  }

  test("a CSV read with inferSchema, by any spelling of it, and not one without or with it off") {
    val csv = file("csv/2026-12-31/a.csv", "id,n\n1,2\n")
    val said = List(FromData + "the columns of input '/csv/{yyyy-MM-dd}' and their types, which Spark works out from the files (inferSchema); give the read a schema to fix them")
    val read = spark.read.option("header", "true")
    assert(notes(read.option("INFERSCHEMA", "True").csv(csv)) == said)
    assert(notes(spark.read.option("header", "true").option("inferSchema", "false").csv(csv)).isEmpty && notes(spark.read.option("header", "true").csv(csv)).isEmpty)
    val both = spark.read.option("header", "true").option("inferSchema", "true").csv(csv)
    assert(notes(both.union(both)) == said, "said once")
  }

  test("JSON read with no schema, and not with one, nor a file that carries its own") {
    val json = file("json/a.json", """{"b": {"y": 1, "z": [1.5]}, "a": "x"}""")
    assert(notes(spark.read.json(json)) == List(FromData + "the columns of input '/json' and their types, which Spark works out from the files (JSON, which looks read with no schema); give the read a schema to fix them"))
    assert(notes(spark.read.schema("b struct<y: int>, a string").json(json)).isEmpty)
    spark.range(2).selectExpr("id as a", "id as b").write.parquet(dir.resolve("parquet").toString)
    assert(notes(spark.read.parquet(dir.resolve("parquet").toString)).isEmpty)
  }

  test("a pivot's columns") {
    val pivoted = spark.range(4).selectExpr("id", "cast(id % 2 as string) as k", "id as v").groupBy("id").pivot("k").agg(sum("v"))
    assert(notes(pivoted) == List(FromData + "the columns a pivot gives output '/out/{yyyy-MM-dd}', one for each value it finds unless pivot(...) lists them"))
    assert(notes(spark.range(4).groupBy("id").agg(sum("id").as("s"))).isEmpty)
  }

  test("what a schema JSON was read into looks like") {
    def looks(ddl: String) = SchemasFromData.looksInferred(StructType.fromDDL(ddl))
    assert(looks("a bigint, b string") && looks("a array<double>, b boolean, c struct<x: bigint, y: string>"))
    List("a bigint", "b string, a bigint", "a int, b string", "a bigint not null, b string", "a date, b string", "a struct<y: string, x: string>, b string", "a array<int>, b string",
      "a struct<x: bigint not null>, b string").foreach(ddl => assert(!looks(ddl), ddl))
    assert(!SchemasFromData.looksInferred(StructType(List(StructField("a", ArrayType(LongType, containsNull = false)), StructField("b", LongType)))))
  }
}
