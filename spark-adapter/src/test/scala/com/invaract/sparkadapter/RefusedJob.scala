// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.apache.spark.sql.SparkSession

import scala.util.control.NonFatal

/** A real Spark job for `SparkDataLocationSpec`, run in a JVM of its own so its exit status can be read. It catches whatever
  * Spark refuses it, says so, and returns as if nothing were wrong. Everything Invaract is told comes from the pin file
  * `INVARACT_PINNED_CONF` names.
  *
  * Arguments: how Invaract is attached (`plugin`, `extension`), and the output folder.
  */
object RefusedJob {
  def main(args: Array[String]): Unit = {
    val Array(attached, out) = args
    val builder = SparkSession.builder().master("local[1]").appName("RefusedJob").config("spark.ui.enabled", "false")
    try {
      val spark = (attached match {
        case "plugin"    => builder.config("spark.plugins", classOf[InvaractSparkPlugin].getName)
        case "extension" => builder.config("spark.sql.extensions", classOf[InvaractSparkSessionExtension].getName)
      }).getOrCreate()
      spark.range(3).write.parquet(out)
      println("THE JOB WROTE")
    } catch {
      case NonFatal(e) => println(s"THE JOB CAUGHT ${e.getClass.getSimpleName}")
    }
  }
}
