// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths => JPaths}
import scala.collection.JavaConverters._

/** The PySpark corpus: jobs written in Python (`python/corpus.py`, one function each), run as PySpark jobs, each in a
  * process of its own with Invaract, openlineage-spark and Spline's agent capturing it, configured as the Scala corpus's
  * jobs are. What a Scala job cannot show: PySpark's own operators (Python and pandas UDFs, `mapInPandas`,
  * `applyInPandas`, `mapInArrow`), pandas-on-Spark, and the plans the Python API builds. Notes here, as in Corpus.scala. */
object PySparkCorpus {
  private def theirs(text: String) = Note(Cause.Reference, text)
  private val OLS = Reference.OpenLineageSpark
  private val Spline = Reference.Spline
  private val DataHub = Reference.DataHub

  private def job(id: String, construct: String, description: String, notes: (Reference, Note)*): Job =
    Job(id, construct, description, (_, _, _) => sys.error("a PySpark job runs in Python (PySparkHarness)"), notes.toMap)

  /** The corpus, with each job's notes on DataHub added, as Corpus.scala adds them. */
  lazy val jobs: List[Job] = Corpus.withDataHubNotes(listed, dataHubAsOpenLineageSpark, dataHubNotes)

  private val dataHubAsOpenLineageSpark: Set[String] =
    Set("python-udf", "pandas-scalar-udf", "map-in-pandas", "map-in-arrow", "apply-in-pandas", "cogroup-apply-in-pandas")

  private val dataHubNotes: Map[String, Note] = Map(
    "from-pandas" -> Note(Cause.Choice, "toPandas() reads orders in a query of its own; the write reads only the rows the job made in Python, which Invaract and openlineage-spark report as no input. DataHub's agent merges every query of a run into one DataHub job, so it lists orders as an input of the write: the run did read it, though no column of it reaches the write in any plan.")
  )

  private val listed: List[Job] = List(
    job("python-udf", "Python UDF", "a Python UDF over a column",
      OLS -> theirs("openlineage-spark reports no lineage for a column a Python UDF computes. Invaract reports the UDF's input column, as an opaque TRANSFORMATION.")),
    job("pandas-scalar-udf", "pandas UDF", "a scalar pandas UDF over a column",
      OLS -> theirs("openlineage-spark reports no lineage for a column a scalar pandas UDF computes. Invaract reports the UDF's input column, as an opaque TRANSFORMATION.")),
    job("pandas-grouped-agg-udf", "pandas UDF", "a grouped-aggregate pandas UDF"),
    job("map-in-pandas", "pandas function", "mapInPandas: each partition as a pandas DataFrame",
      OLS -> theirs("openlineage-spark reports no column lineage through mapInPandas. Invaract reports each column the function returns as an opaque TRANSFORMATION of every column it is given: what the Python code does with them is not known."), Spline -> theirs("Spline reports no column dependencies through mapInPandas: what the Python function returns has no source in its lineage.")),
    job("map-in-arrow", "Arrow function", "mapInArrow: each partition as Arrow batches",
      OLS -> theirs("openlineage-spark reports no column lineage through mapInArrow. Invaract reports each column the function returns as an opaque TRANSFORMATION of every column it is given."), Spline -> theirs("Spline reports no column dependencies through mapInArrow: what the Python function returns has no source in its lineage.")),
    job("apply-in-pandas", "pandas function", "groupBy().applyInPandas: each group as a pandas DataFrame",
      OLS -> theirs("openlineage-spark reports no column lineage through applyInPandas, nor the grouping key. Invaract reports each column the function returns as an opaque TRANSFORMATION of every column of the group, and the key as grouping the rows."), Spline -> theirs("Spline reports no column dependencies through applyInPandas: what the Python function returns has no source in its lineage.")),
    job("cogroup-apply-in-pandas", "pandas function", "a cogroup of two inputs, applyInPandas over each pair of groups",
      OLS -> theirs("openlineage-spark reports no column lineage through a cogroup's applyInPandas, nor the keys that match the two inputs' groups. Invaract reports each column the function returns as an opaque TRANSFORMATION of every column of both groups, and both keys as grouping them."), Spline -> theirs("Spline reports no column dependencies through a cogroup's applyInPandas: what the Python function returns has no source in its lineage.")),
    job("pandas-on-spark", "pandas-on-Spark", "a pandas-on-Spark DataFrame with a computed column (the default index)"),
    job("pandas-on-spark-sequence-index", "pandas-on-Spark", "a pandas-on-Spark filter and selection, with the sequence index"),
    job("sql-from-python", "SQL", "SQL over a temporary view, from Python"),
    job("from-pandas", "pandas round trip", "toPandas, a filter in pandas, then createDataFrame")
  )
}

/** Runs one PySpark corpus job: `python corpus.py <job> <settings> <inputs> <out>` with the Spark settings the Scala
  * harness gives a job (Harness.scala), Invaract, openlineage-spark and Spline's agent on the Python job's JVM through
  * `spark.driver.extraClassPath` (this test JVM's own classpath, but for the Spark, Scala and Hadoop jars PySpark brings).
  * `python` is a Python with PySpark of this build's Spark version, pandas and pyarrow. */
object PySparkHarness {
  private val corpus: Path = JPaths.get("python/corpus.py").toAbsolutePath

  /** Invaract as a PySpark job installs it: spark-adapter's assembled jar (`INVARACT_SPARK_ADAPTER_JAR`, else the one
    * `./dev/build` leaves in spark-adapter/target). Its dependencies are bundled and Spark's are not, so it sits beside
    * PySpark's own jars as it does in a real job; this test JVM's classpath would not (its Jackson is newer than Spark's). */
  private lazy val adapterJar: String = sys.env.get("INVARACT_SPARK_ADAPTER_JAR").filter(_.nonEmpty).getOrElse {
    val target = JPaths.get("../spark-adapter/target", if (Harness.onSpark4) s"spark-${org.apache.spark.SPARK_VERSION.split('.').take(2).mkString(".")}/assembly" else "scala-2.12").toAbsolutePath
    Option(target.toFile.listFiles()).toList.flatten.map(_.getName)
      .find(n => n.startsWith("invaract-spark-adapter-") && n.endsWith(".jar")).map(n => target.resolve(n).toString)
      .getOrElse(sys.error(s"no spark-adapter assembly in $target: run ./dev/build, or set INVARACT_SPARK_ADAPTER_JAR"))
  }

  /** openlineage-spark's, Spline's and DataHub's agent jars (each self-contained), and this module's test classes
    * (`SplineCapture`), from this test JVM's classpath. */
  private lazy val referenceJars: List[String] = {
    val entries = System.getProperty("java.class.path").split(java.io.File.pathSeparator).toList
    def one(part: String) = entries.find(_.replace('\\', '/').contains(part)).getOrElse(sys.error(s"no $part on the classpath"))
    // SplineCapture configures itself through Commons Configuration 1, which Spark does not ship
    List(one("openlineage-spark_2.1"), one("acryl-spark-lineage_2.1")) ++
      (if (Harness.onSpark4) Nil
       else List(one("spark-3.5-spline-agent-bundle"), one("lineage-crosscheck/target/scala-2.12/test-classes"), one("/commons-configuration/commons-configuration/")))
  }

  def run(job: Job, fixture: Fixture, python: String): Observed = {
    val dir = Files.createTempDirectory(fixture.root, job.id)
    val out = Out(dir)
    val contract = dir.resolve("contract.yaml")
    Files.write(contract, Harness.contractFor(job, out).getBytes(StandardCharsets.UTF_8))
    val olConfig = dir.resolve("openlineage.properties")
    Files.write(olConfig, s"transport=file\npath=${Harness.slashes(dir.resolve("invaract.jsonl"))}\nnamespace=crosscheck\n".getBytes(StandardCharsets.UTF_8))
    val notify = dir.resolve("notify.properties")
    Files.write(notify, FingerprintBaseline.notifyConfig(dir.resolve("events.jsonl")).getBytes(StandardCharsets.UTF_8))
    val classpath = (adapterJar :: referenceJars).mkString(java.io.File.pathSeparator)
    val settings = Map(
      "spark.ui.enabled" -> "false",
      "spark.sql.shuffle.partitions" -> "1",
      "spark.sql.session.timeZone" -> "UTC",
      "spark.sql.ansi.enabled" -> "false", // as in Harness.scala
      "spark.sql.warehouse.dir" -> out.warehouse,
      "spark.driver.extraClassPath" -> classpath,
      // Arrow (pandas UDFs, mapInArrow) on Java 17 and later, as Spark's documentation gives it; and the package Spline's
      // agent closes the jar it reads its defaults from through (as build.sbt opens it for the Scala corpus)
      "spark.driver.extraJavaOptions" -> ("-Dio.netty.tryReflectionSetAccessible=true --add-opens=java.base/java.nio=ALL-UNNAMED " +
        "--add-opens=java.base/sun.net.www.protocol.jar=ALL-UNNAMED"),
      "spark.sql.extensions" -> "com.invaract.sparkadapter.InvaractSparkSessionExtension",
      "spark.invaract.contract" -> contract.toString,
      // the contract names only the output (Harness.contractFor)
      "spark.invaract.rejectUndeclaredInputs" -> "false",
      "spark.invaract.openLineageConfig" -> olConfig.toString,
      "spark.invaract.computeFingerprint" -> "true",
      "spark.invaract.notifyConfig" -> notify.toString,
      "spark.extraListeners" -> ("io.openlineage.spark.agent.OpenLineageSparkListener," + DataHub.listener),
      "spark.openlineage.transport.type" -> "file",
      "spark.openlineage.transport.location" -> dir.resolve("openlineage-spark.jsonl").toString,
      "spark.openlineage.namespace" -> "crosscheck",
      "spark.openlineage.columnLineage.datasetLineageEnabled" -> "true"
    ) ++ Harness.splineSettings(dir.resolve("spline.jsonl")) ++ DataHub.settings(dir.resolve("datahub.json"))
    val settingsFile = dir.resolve("settings.json")
    val json = settings.map { case (k, v) => s"${quote(k)}: ${quote(v)}" }.mkString("{", ",\n", "}")
    Files.write(settingsFile, json.getBytes(StandardCharsets.UTF_8))
    val log = dir.resolve("python.log").toFile
    val builder = new ProcessBuilder(python, corpus.toString, job.id, settingsFile.toString, Harness.slashes(fixture.root.resolve("inputs")), out.at(""))
      .redirectErrorStream(true).redirectOutput(log)
    // Spark 3.5's Arrow (pandas UDFs, mapInPandas, mapInArrow) runs on Java 11 and 17, not 21: the Java PySpark starts
    sys.env.get("INVARACT_CROSSCHECK_JAVA_HOME").filter(_.nonEmpty).foreach(home => builder.environment().put("JAVA_HOME", home))
    // the Spark and the Python workers are that Python's PySpark's and that Python, never a Spark installed elsewhere
    builder.environment().remove("SPARK_HOME")
    builder.environment().put("PYSPARK_PYTHON", python)
    builder.environment().put("PYSPARK_DRIVER_PYTHON", python)
    val process = builder.start()
    if (!process.waitFor(10, java.util.concurrent.TimeUnit.MINUTES)) { process.destroyForcibly(); sys.error(s"${job.id} did not end in 10 minutes") }
    val output = new String(Files.readAllBytes(log.toPath), StandardCharsets.UTF_8)
    val refused = output.linesIterator.collectFirst { case l if l.startsWith("INVARACT-REFUSED ") => l.stripPrefix("INVARACT-REFUSED ") }
    if (process.exitValue() != 0 && refused.isEmpty) sys.error(s"${job.id} failed (exit ${process.exitValue()}):\n" + output.linesIterator.toList.takeRight(40).mkString("\n"))
    Harness.observe(dir, dir.resolve("invaract.jsonl"), fixture, refused, job.id)
  }

  private def quote(s: String): String =
    "\"" + s.flatMap { case '"' => "\\\""; case '\\' => "\\\\"; case c => c.toString } + "\""

  /** A job's Python code, as `python/corpus.py` has it: its function, decorator to the next one. */
  def code(id: String): String = {
    val lines = new String(Files.readAllBytes(corpus), StandardCharsets.UTF_8).split("\n").toList
    val name = id.replace('-', '_')
    val start = lines.indexWhere(_.startsWith(s"def $name("))
    if (start < 0) sys.error(s"no function $name in python/corpus.py")
    val rest = lines.drop(start + 1)
    val end = rest.indexWhere(l => l.startsWith("@") || l.startsWith("if __name__") || l.startsWith("def "))
    (lines(start) :: (if (end < 0) rest else rest.take(end))).reverse.dropWhile(_.trim.isEmpty).reverse.mkString("\n")
  }
}

/** The PySpark corpus's page: docs-site's "PySpark Column Lineage Coverage". */
object PySparkFlavor extends Flavor {
  def code(job: Job): String = "```python\n" + PySparkHarness.code(job.id) + "\n```\n"
  def header(jobs: Int, versions: String, agreeing: Reference => Int): String =
    s"""---
      |title: PySpark Column Lineage Coverage
      |description: How the column lineage Invaract publishes for PySpark jobs compares with openlineage-spark, Spline and DataHub's Spark agent, measured on real PySpark jobs.
      |---
      |
      |<!-- Generated by lineage-crosscheck (PySparkCrossCheckSpec; run with CROSSCHECK_UPDATE=true to regenerate). Do not edit by hand. -->
      |
      |The [Spark Column Lineage Coverage](/reference/spark-column-lineage/) page measures Invaract's column lineage on
      |Spark jobs written in Scala. This page does the same for $jobs jobs written in Python: PySpark's own operators
      |(Python and pandas UDFs, `mapInPandas`, `applyInPandas`, `mapInArrow`), pandas-on-Spark, and plans the Python API
      |builds. Each job runs once, as a PySpark job, with Invaract, [openlineage-spark](https://openlineage.io/docs/integrations/spark/),
      |the [Spline](https://absaoss.github.io/spline/) agent and [DataHub's Spark agent](https://docs.datahub.com/docs/metadata-integration/java/acryl-spark-lineage) capturing it. Versions measured: $versions. DataHub is
      |compared in its own model, with Invaract's events put through DataHub's converter, as the
      |[Spark page](/reference/spark-column-lineage/) explains.
      |
      |Invaract agrees with openlineage-spark on ${agreeing(Reference.OpenLineageSpark)} of $jobs jobs, with Spline on
      |${agreeing(Reference.Spline)} of $jobs, and with DataHub on ${agreeing(Reference.DataHub)} of $jobs. Each
      |difference is listed below with its reason. What a Python function computes is not known to any of the four: Invaract
      |reports each column it produces as an opaque `TRANSFORMATION` of every column it is given.
      |
      |## Check it yourself
      |
      |From a checkout of Invaract, with Java 11 or later, sbt, and a Python with PySpark of the same Spark version, pandas
      |and pyarrow:
      |
      |```bash
      |./dev/build
      |pip install "pyspark==3.5.9" "pandas<2.2" "pyarrow==14.0.2" "numpy<2"
      |cd lineage-crosscheck && INVARACT_CROSSCHECK_PYTHON=$$(which python) sbt "testOnly com.invaract.crosscheck.PySparkCrossCheckSpec"
      |```
      |
      |The run fails when any job's lineage differs from what is recorded here
      |(`lineage-crosscheck/src/test/resources/crosscheck-baseline-pyspark.txt`). Each job reads the inputs the Scala corpus
      |reads (`orders` and `customers`, Parquet) and its result is written as Parquet to `out`.
      |
      |""".stripMargin
}

/** Runs the PySpark corpus (PySparkCorpus.jobs) and holds it to what is checked in, as LineageCrossCheckSpec holds the
  * Scala corpus: crosscheck-baseline-pyspark.txt, fingerprint-baseline-pyspark.txt and docs-site's "PySpark Column
  * Lineage Coverage". Canceled when
  * `INVARACT_CROSSCHECK_PYTHON` names no Python (CI's `crosscheck-pyspark` job sets it). */
class PySparkCrossCheckSpec extends AnyFunSuite {
  private val python = sys.env.get("INVARACT_CROSSCHECK_PYTHON").filter(_.nonEmpty)
  private lazy val fixture = Fixture.create()
  private val results = scala.collection.mutable.LinkedHashMap.empty[Job, Outcome]
  private val update = sys.env.get("CROSSCHECK_UPDATE").contains("true")
  private val spark3Baseline: Path = JPaths.get("src/test/resources/crosscheck-baseline-pyspark.txt")
  private val baselineFile: Path = if (Harness.onSpark4) JPaths.get("src/test/resources/crosscheck-baseline-pyspark-spark4.txt") else spark3Baseline
  private val fingerprintFile: Path = JPaths.get("src/test/resources/fingerprint-baseline-pyspark.txt")
  private val pageFile: Path = JPaths.get("../docs-site/src/content/docs/reference/pyspark-column-lineage.md")
  private val versions = "openlineage-spark 1.55.0, Spline agent 2.4.0, DataHub agent 1.9.0, Spark " + org.apache.spark.SPARK_VERSION

  for (job <- PySparkCorpus.jobs) test(s"${job.id}: ${job.description}") {
    assume(python.isDefined, "INVARACT_CROSSCHECK_PYTHON names no Python with PySpark")
    val observed = PySparkHarness.run(job, fixture, python.get)
    assert(observed.refused.isEmpty, s"Invaract refused the job's write: ${observed.refused.getOrElse("")}")
    assert(observed.invaract.output.isDefined, "Invaract published nothing for the write")
    val in = Harness.slashes(fixture.root.resolve("inputs"))
    val diffs = Reference.all.map(r => r -> Comparison.against(r, observed, in)).toMap
    results(job) = Outcome(job, diffs, Description.of(observed.invaract, observed.dir, in), observed.fingerprints)
    assert(observed.fingerprints.nonEmpty, "Invaract published no fingerprint of the checked write")
    assert(observed.fingerprints.forall(_.version == com.invaract.fingerprint.FingerprintHasher.CurrentVersion))
    if (!FingerprintBaseline.only) for (reference <- Reference.all) {
      val lines = diffs(reference)
      if (lines.nonEmpty) info(s"vs ${reference.name}:\n  " + lines.mkString("\n  "))
      if (lines.nonEmpty)
        assert(job.notes.contains(reference), s"differs from ${reference.name}, and no note in PySparkCrossCheck.scala says why:\n  " + lines.mkString("\n  "))
      else
        assert(!job.notes.contains(reference), s"agrees with ${reference.name} now: remove its note from PySparkCrossCheck.scala")
    }
  }

  test("the differences are the PySpark baseline's, and its coverage page is this run's") {
    assume(python.isDefined, "INVARACT_CROSSCHECK_PYTHON names no Python with PySpark")
    assume(!FingerprintBaseline.only, "CROSSCHECK_ONLY=fingerprints")
    assert(results.size == PySparkCorpus.jobs.size, "every job ran")
    val ordered = PySparkCorpus.jobs.map(results)
    val baseline = Report.baseline(ordered, "PySparkCrossCheckSpec (CROSSCHECK_UPDATE=true, INVARACT_CROSSCHECK_PYTHON set); each difference is explained in PySparkCrossCheck.scala")
    // the page is of the released jar's Spark, 3.5
    val page = if (Harness.onSpark4) "" else Report.page(ordered, versions, PySparkFlavor)
    def read(p: Path) = if (Files.exists(p)) new String(Files.readAllBytes(p), StandardCharsets.UTF_8) else ""
    if (update) {
      Files.write(baselineFile, baseline.getBytes(StandardCharsets.UTF_8))
      if (!Harness.onSpark4) Files.write(pageFile, page.getBytes(StandardCharsets.UTF_8))
    } else {
      assert(read(baselineFile) == baseline, "Invaract's PySpark lineage, or a reference's, changed since the baseline: " +
        "explain it in PySparkCrossCheck.scala and run CROSSCHECK_UPDATE=true with INVARACT_CROSSCHECK_PYTHON set")
      if (!Harness.onSpark4) assert(read(pageFile) == page, s"$pageFile is out of date")
    }
  }

  test("on Spark 4, Invaract's lineage of every PySpark job is what it is on Spark 3.5") {
    assume(python.isDefined, "INVARACT_CROSSCHECK_PYTHON names no Python with PySpark")
    assume(Harness.onSpark4, "this is Spark 3.5")
    assume(!FingerprintBaseline.only, "CROSSCHECK_ONLY=fingerprints")
    Report.assertSameLineage(PySparkCorpus.jobs.map(results), spark3Baseline)
  }

  test("the PySpark jobs' fingerprints are the baseline's; one that moved has a new fingerprint version") {
    assume(python.isDefined, "INVARACT_CROSSCHECK_PYTHON names no Python with PySpark")
    assert(results.size == PySparkCorpus.jobs.size, "every job ran")
    FingerprintBaseline.check(fingerprintFile, PySparkCorpus.jobs.map(results), update,
      "PySparkCrossCheckSpec (CROSSCHECK_UPDATE=true, INVARACT_CROSSCHECK_PYTHON set)")
  }
}
