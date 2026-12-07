// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** Spark's zstd codecs on the zstd-jni this build pins (build.sbt: 1.5.6-5, which kafka-clients 3.9.2 brings in place of
  * Spark's own 1.5.5-4; docs/CVE_REMEDIATION.md 7ae). Spark compresses shuffle blocks with `spark.io.compression.codec`
  * (lz4 unless set, so no other test reaches zstd) and Parquet files with their `compression` option, both through
  * zstd-jni's native binding: a version Spark could not run on would otherwise pass every test. */
class ZstdCodecSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("ZstdCodecSpec")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "3")
      .config("spark.io.compression.codec", "zstd")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  test("a shuffle and a broadcast compressed with zstd give the right answer, through zstd-jni's native binding") {
    // a session left running by another suite would keep its own codec: this one must really be zstd
    assert(spark.sparkContext.getConf.get("spark.io.compression.codec") == "zstd")
    val sums = spark.range(0, 1000).select((col("id") % 7).as("k"), col("id"))
      .groupBy("k").agg(sum("id").as("total"))
      .join(broadcast(spark.range(0, 7).withColumnRenamed("id", "k")), "k")
      .collect().map(r => r.getLong(0) -> r.getLong(1)).toMap
    val expected = (0L until 1000L).groupBy(_ % 7).map { case (k, ids) => k -> ids.sum }
    assert(sums == expected)
    assert(com.github.luben.zstd.util.Native.isLoaded, "zstd-jni's native library loaded")
  }

  test("a Parquet file written with zstd compression reads back whole") {
    val dir = Files.createTempDirectory("zstd").resolve("t").toString
    val rows = spark.range(0, 500).select(col("id"), concat(lit("row-"), col("id").cast("string")).as("name"))
    rows.write.option("compression", "zstd").parquet(dir)
    val files = new java.io.File(dir).listFiles().map(_.getName).filter(_.endsWith(".parquet"))
    assert(files.nonEmpty && files.forall(_.contains(".zstd.")), files.toList)
    val back = spark.read.parquet(dir)
    assert(back.count() == 500L)
    assert(back.except(rows).isEmpty && rows.except(back).isEmpty)
  }
}
