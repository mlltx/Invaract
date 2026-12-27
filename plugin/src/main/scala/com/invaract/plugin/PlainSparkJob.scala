// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.plugin

import org.apache.spark.sql.SparkSession

/** An ordinary Spark job that knows nothing of Invaract: it reads a CSV, runs `InvaractPlugin.process` and writes parquet.
  *
  * `./dev/regression` submits it with the shipped `invaract-spark-adapter` jar in `--jars` and everything else in `--conf`, as
  * a user installs Invaract on a job they already have. So this file, and the `plugin` jar it is in, must never mention the
  * engine: what refuses the write has to come from the jar beside it. (`DemoJobHarness` is the job that installs Invaract in
  * its own code.)
  *
  * Arguments: `<input csv> <output parquet>`, then any of:
  *   - `--checkpoint`: checkpoints the input after reading it, which hides the read from Spark's own plan;
  *   - `--ignore-write-errors`: carries on when the write fails, as a job with a broad `try` around it does.
  */
object PlainSparkJob {
  def main(args: Array[String]): Unit = {
    val (flags, paths) = args.partition(_.startsWith("--"))
    val Array(input, output) = paths

    val spark = SparkSession.builder().appName("PlainSparkJob").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val read = spark.read.option("header", "true").option("inferSchema", "true").csv(input)
    val orders =
      if (flags.contains("--checkpoint")) {
        spark.sparkContext.setCheckpointDir(s"$output.checkpoints")
        read.checkpoint()
      } else read

    try InvaractPlugin.process(orders).write.mode("overwrite").parquet(output)
    catch {
      case e: Exception if flags.contains("--ignore-write-errors") =>
        println(s"PlainSparkJob: carrying on after ${e.getClass.getSimpleName}")
    }

    // The driver is in this list too, so 0 means it ran the tasks itself (a local master)
    println(s"PlainSparkJob: separate executors: ${spark.sparkContext.statusTracker.getExecutorInfos.length - 1}")
    spark.stop()
  }
}
