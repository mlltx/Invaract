// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** `PinnedSettings`: the settings a platform pins in the file `INVARACT_PINNED_CONF` names (H-07). */
class PinnedSettingsSpec extends AnyFunSuite {
  import PinnedSettings._

  private def file(lines: String*): String = {
    val f = Files.createTempFile("invaract-pins", ".properties")
    Files.write(f, lines.mkString("\n").getBytes("UTF-8"))
    f.toString
  }

  test("no variable, or an empty one: nothing is pinned") {
    assert(load(Map.empty) == Map.empty)
    assert(load(Map(EnvVar -> "  ")) == Map.empty)
    assert(load(Map("OTHER" -> file("spark.invaract.dryRun=false"))) == Map.empty)
  }

  test("a readable file: its settings, as Spark spells them, values trimmed") {
    val path = file("spark.invaract.contract = /contracts/orders.yaml ", "spark.invaract.dryRun=false", "# a comment")
    assert(load(Map(EnvVar -> s" $path ")) == Map("spark.invaract.contract" -> "/contracts/orders.yaml", "spark.invaract.dryRun" -> "false"))
  }

  test("a file that cannot be read stops the job, naming the variable and the path") {
    val missing = Files.createTempDirectory("invaract-pins").resolve("absent.properties").toString
    val e = intercept[IllegalStateException](load(Map(EnvVar -> missing)))
    assert(e.getMessage.contains(EnvVar) && e.getMessage.contains(missing))
  }

  test("a key that is not an Invaract setting stops the job") {
    val path = file("spark.invaract.dryRun=false", "spark.sql.extensions=x")
    val e = intercept[IllegalArgumentException](load(Map(EnvVar -> path)))
    assert(e.getMessage.contains("'spark.sql.extensions'") && e.getMessage.contains(path) && e.getMessage.contains("spark.invaract."))
  }

  test("a misspelt Invaract setting stops the job, with the setting it was probably meant to be") {
    val path = file("spark.invaract.dryrun=false")
    val e = intercept[IllegalArgumentException](load(Map(EnvVar -> path)))
    assert(e.getMessage.contains(EnvVar) && e.getMessage.contains("'spark.invaract.dryrun'") && e.getMessage.contains("Did you mean 'spark.invaract.dryRun'?"))
  }

  test("get: a pinned key's value, nothing for any other; the pins in force are restored after a test's own") {
    assert(get("spark.invaract.dryRun").isEmpty, "this test JVM pins nothing")
    assert(!inForce, "this test JVM names no pin file")
    withPinsForTest(Map("spark.invaract.dryRun" -> "false")) {
      assert(inForce)
      assert(get("spark.invaract.dryRun").contains("false"))
      assert(get("spark.invaract.contract").isEmpty)
      withPinsForTest(Map.empty)(assert(current.isEmpty && inForce, "a file that pins nothing is still in force"))
      assert(current == Map("spark.invaract.dryRun" -> "false"))
    }
    assert(current.isEmpty && !inForce)
  }

  test("named: a pin file is in force when the variable names one, not when it is unset or blank") {
    assert(named(Map(EnvVar -> "/etc/pins.properties")))
    assert(!named(Map(EnvVar -> "  ")))
    assert(!named(Map(EnvVar -> "")))
    assert(!named(Map("OTHER" -> "/etc/pins.properties")))
  }

  test("ignored: the settings Invaract reads that the file does not hold with the same value, in key order; nothing with no file") {
    val conf = Map(
      "spark.invaract.locationMap" -> "/m.properties", // not pinned
      "spark.invaract.dryRun" -> "true",               // pinned, another value
      "spark.invaract.contract" -> "/c.yaml",          // pinned, the same value
      "spark.invaract.job.metadata.team" -> "a",       // a metadata family: read from the session either way
      "spark.invaract.notASetting" -> "x",             // not a setting: SparkSettingNames.unknown's to report
      "spark.sql.shuffle.partitions" -> "2"
    )
    assert(ignored(conf) == Nil, "no pin file in force")
    withPinsForTest(Map("spark.invaract.dryRun" -> "false", "spark.invaract.contract" -> "/c.yaml")) {
      assert(ignored(conf) == List("spark.invaract.dryRun", "spark.invaract.locationMap"))
      assert(ignored(Map.empty) == Nil)
    }
  }
}
