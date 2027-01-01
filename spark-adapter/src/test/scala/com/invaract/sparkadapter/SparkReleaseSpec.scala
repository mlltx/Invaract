// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.scalatest.funsuite.AnyFunSuite

/** Which Spark a jar may run on. That the check runs where Invaract's Scala classes cannot load is proved with real jars on a real
  * Spark by `.github/scripts/check_wrong_spark.py`. */
class SparkReleaseSpec extends AnyFunSuite {
  private def allowed(jar: (String, String), running: (String, String)): Boolean =
    SparkRelease.problem(jar._1, jar._2, running._1, running._2) == null

  private val spark35 = ("3.5.9", "2.12")
  private val spark41 = ("4.1.4", "2.13")

  test("a jar runs on every patch release of its Spark, whatever the patch release of Scala") {
    assert(allowed(spark35, ("3.5.1", "2.12.18")) && allowed(spark35, ("3.5.12", "2.12.20")))
    assert(allowed(spark41, ("4.1.0", "2.13.16")) && allowed(spark41, ("4.1.11-amzn-0", "2.13.17")))
  }

  test("the jar for Spark 3.5 is only warned about on another Spark 3") {
    assert(allowed(spark35, ("3.4.4", "2.12.17")))
  }

  test("another major release, another minor release of Spark 4, and another Scala are each refused") {
    assert(!allowed(spark35, ("4.1.4", "2.13.17")))
    assert(!allowed(spark35, ("4.1.4", "2.12.18")))
    assert(!allowed(spark35, ("3.5.9", "2.13.8")))
    assert(!allowed(spark41, ("3.5.9", "2.12.18")))
    assert(!allowed(spark41, ("3.5.9", "2.13.8")))
    assert(!allowed(spark41, ("4.0.1", "2.13.16")))
    assert(!allowed(spark41, ("4.2.1", "2.13.18")))
    assert(!allowed(spark41, ("4.10.0", "2.13.18")))
  }

  test("the refusal says what the jar is for, what is running, what could have happened, and where to look") {
    val message = SparkRelease.problem("3.5.9", "2.12", "4.1.4", "2.13.17")
    assert(message.contains("this jar is for Spark 3.5 on Scala 2.12, and this job runs Spark 4.1.4 on Scala 2.13."))
    assert(message.contains("what it writes could go unchecked"))
    assert(message.contains("https://mlltx.github.io/Invaract/reference/spark-version-support/"))
  }

  test("this build is for the Spark it is tested on") {
    SparkRelease.check()
  }
}
