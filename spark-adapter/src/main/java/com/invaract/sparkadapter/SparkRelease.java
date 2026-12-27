// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Stops a job that has the Invaract jar for another Spark release, before anything of Invaract's runs.
 *
 * <p>Without this, a jar for Spark 3.5 on Spark 4 (or the reverse) fails to load a class of Scala's library. Spark takes that for a
 * missing extension: it logs one warning and runs the job with no check at all.
 *
 * <p>In Java, and calling nothing else of Invaract's, because it has to run where Invaract's Scala classes cannot: they need the
 * Scala version the jar was built with.
 */
final class SparkRelease {
  private static final String DOCS = "https://mlltx.github.io/Invaract/reference/spark-version-support/";

  private SparkRelease() {}

  /** Throws if this jar is not for the Spark it is running on. */
  static void check() {
    String problem = problem(builtFor(), BuiltFor.SCALA, org.apache.spark.package$.MODULE$.SPARK_VERSION(), scala.util.Properties.versionNumberString());
    // Not one of the errors Spark takes for a missing extension (ClassNotFoundException, NoClassDefFoundError, ClassCastException)
    if (problem != null) throw new IllegalStateException(problem);
  }

  /** Why a jar built for Spark {@code spark} on Scala {@code scala} cannot be used on another, or null when it can. */
  static String problem(String spark, String scala, String runningSpark, String runningScala) {
    boolean sameScala = line(runningScala).equals(line(scala));
    // Spark 4 changes what a check can rely on from one minor release to the next, so a jar is for the one it was tested on. For
    // another release of Spark 3 there is a warning instead (VersionCompatibilityGuard).
    boolean sameSpark = major(spark).equals("3") ? major(runningSpark).equals("3") : line(runningSpark).equals(line(spark));
    if (sameScala && sameSpark) return null;
    return "Invaract: this jar is for Spark " + line(spark) + " on Scala " + line(scala) + ", and this job runs Spark " + runningSpark
        + " on Scala " + line(runningScala) + ". The job was stopped, because what it writes could go unchecked. Use the Invaract jar for its"
        + " Spark version, if there is one: " + DOCS;
  }

  private static String builtFor() {
    try (InputStream in = SparkRelease.class.getResourceAsStream("/supported-versions.properties")) {
      Properties versions = new Properties();
      versions.load(in);
      return versions.getProperty(BuiltFor.KEYS + "spark.primary");
    } catch (IOException e) {
      throw new IllegalStateException("Invaract: its jar is damaged: supported-versions.properties cannot be read", e);
    }
  }

  /** "4.1" of "4.1.4". */
  private static String line(String version) {
    String[] parts = version.split("[.-]");
    return parts.length < 2 ? version : parts[0] + "." + parts[1];
  }

  private static String major(String version) {
    return version.split("[.-]")[0];
  }
}
