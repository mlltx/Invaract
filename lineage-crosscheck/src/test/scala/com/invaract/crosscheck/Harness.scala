// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.apache.spark.sql.SparkSession

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.collection.JavaConverters._

/** What the tools reported about one job's write. `dataHub` is DataHub's agent's; `invaractInDataHub` Invaract's events
  * as DataHub ingests them (DataHub.scala), what the agent's is compared with. */
final case class Observed(invaract: Captured, openLineageSpark: Captured, spline: Captured, refused: Option[String], dir: String,
    fingerprints: List[Fingerprints] = Nil, dataHub: Captured = Captured.empty, invaractInDataHub: Captured = Captured.empty)

/** The fingerprints of one write Invaract checked: its version, its `logic` (the code, whatever datasets it is run
  * against), each output column's `combined`, and the settings its results depend on (`configuration`, in a session
  * whose time zone the harness fixes). None of them names a dataset, so they are the same on every run and machine,
  * wherever the corpus writes: what the fingerprint baseline pins. */
final case class Fingerprints(version: Int, logic: String, outputs: List[(String, String)], configuration: Option[List[String]] = None)

object Fingerprints {
  private val json = new com.fasterxml.jackson.databind.ObjectMapper()

  /** Every checked write's fingerprints, in the order Invaract published its validation events (one per write). */
  def read(events: Path): List[Fingerprints] =
    if (!Files.exists(events)) Nil
    else Files.readAllLines(events).asScala.toList.filter(_.trim.nonEmpty).map(json.readTree).collect {
      case e if e.path("eventType").asText() == "CONTRACT_VALIDATION" && e.path("fingerprints").isObject =>
        val f = e.path("fingerprints")
        Fingerprints(f.path("version").asInt(), f.path("logic").path("value").asText(),
          f.path("outputs").fields().asScala.map(o => o.getKey -> o.getValue.path("combined").path("value").asText()).toList.sortBy(_._1),
          Option(f.get("configuration")).filter(_.isObject).map(_.path("settings").elements().asScala.map(_.asText()).toList))
    }
}

/** Holds a corpus's fingerprints to its checked-in baseline: every one the same, or the fingerprint version bumped. */
object FingerprintBaseline {

  /** `CROSSCHECK_ONLY=fingerprints`: check only that the fingerprints are the baseline's, not the comparison with the
    * other tools. CI's fingerprint-spark-matrix job runs the corpus so on every Spark version spark-adapter is tested
    * against: a Spark release whose plans differ must not move a fingerprint under an unchanged version (what the other
    * tools report on that release is no part of that). */
  val only: Boolean = sys.env.get("CROSSCHECK_ONLY").contains("fingerprints")

  /** The notification settings that put each checked write's validation event, with its fingerprints, in `events`. */
  def notifyConfig(events: Path): String =
    "sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\n" +
      s"sink.property.path=${Harness.slashes(events)}\n"

  /** Fails when a fingerprint in `results` differs from `file`'s under the same fingerprint version, or when `file` is
    * not this run's; rewrites `file` instead when `update`. */
  def check(file: Path, results: List[Outcome], update: Boolean, source: String): Unit =
    check(file, Report.fingerprints(results, com.invaract.fingerprint.FingerprintHasher.CurrentVersion, source), update, Corpus.fingerprintsOnSpark4.keySet)

  /** The same for a baseline as `current` has it, whose jobs `movesOnSpark4` have other fingerprints on Spark 4. */
  def check(file: Path, current: String, update: Boolean, movesOnSpark4: Set[String]): Unit = {
    val version = com.invaract.fingerprint.FingerprintHasher.CurrentVersion
    val was = if (Files.exists(file)) new String(Files.readAllBytes(file), StandardCharsets.UTF_8) else ""
    val wasVersion = was.split("\n").find(_.startsWith("version ")).map(_.stripPrefix("version ").trim.toInt)
    val (before, now) = (entries(was), entries(current))
    val differ = (before.keySet intersect now.keySet).toList.sorted.filter(k => before(k) != now(k))
    // Spark 4 plans these another way (where they are listed says how); one that is as on Spark 3.5 again has to come off the list
    def knownToMove(k: String) = Harness.onSpark4 && movesOnSpark4.exists(id => k.startsWith(s"[$id write "))
    if (Harness.onSpark4) for (id <- movesOnSpark4 if before.keys.exists(_.startsWith(s"[$id write ")))
      assert(differ.exists(_.startsWith(s"[$id write ")), s"$id has Spark 3.5's fingerprints on Spark 4 now: take it off the list")
    val moved = differ.filterNot(knownToMove)
    // a fingerprint of a job whose code did not change moved: the version must say so, or two runs of the same job on
    // either side of the change would be compared as if they were the same ruleset
    assert(moved.isEmpty || !wasVersion.contains(version),
      s"fingerprints moved with FingerprintHasher.CurrentVersion still $version (Spark ${org.apache.spark.SPARK_VERSION}): " +
        "bump it (and say why in its doc), then run CROSSCHECK_UPDATE=true sbt test. Moved:\n  " +
        moved.map(k => s"$k: ${before(k)} -> ${now(k)}").mkString("\n  "))
    // the baseline is Spark 3.5's run
    if (Harness.onSpark4) {
      val (missing, extra) = ((before.keySet -- now.keySet).filterNot(knownToMove), (now.keySet -- before.keySet).filterNot(knownToMove))
      assert(missing.isEmpty && extra.isEmpty, s"not each write of the baseline, and no other, was fingerprinted: missing $missing, more $extra")
    }
    else if (update) Files.write(file, current.getBytes(StandardCharsets.UTF_8))
    else assert(was == current, s"$file is out of date (version ${wasVersion.getOrElse("none")}, now $version): run CROSSCHECK_UPDATE=true sbt test")
  }

  /** `[job write n] what` -> value, for each line of a baseline. */
  private def entries(text: String): Map[String, String] = {
    var section = ""
    text.split("\n").toList.flatMap { line =>
      if (line.startsWith("[")) { section = line; Nil }
      else if (line.startsWith("  ")) { val parts = line.trim.split(' '); List(s"$section ${parts.init.mkString(" ")}" -> parts.last) }
      else Nil
    }.toMap
  }
}

/** Runs one corpus job in a fresh SparkSession with Invaract, openlineage-spark, Spline's agent and DataHub's agent all
  * capturing it,
  * each attached the way a platform would attach it (configuration only), and reads back what each reported. */
object Harness {
  val onSpark4: Boolean = org.apache.spark.SPARK_VERSION.startsWith("4.")

  /** `SplineCapture`, which is compiled for Spark 3 only (src/test/scala-spark-3), as Spline is. */
  val SplineCaptureClass = "com.invaract.crosscheck.SplineCapture"

  /** Spline's agent attached, writing to `file`: nothing on Spark 4, which it does not support. */
  def splineSettings(file: Path): Map[String, String] =
    if (onSpark4) Map.empty
    else Map(
      "spark.sql.queryExecutionListeners" -> "za.co.absa.spline.harvester.listener.SplineQueryExecutionListener",
      "spark.spline.lineageDispatcher" -> "capture",
      "spark.spline.lineageDispatcher.capture.className" -> SplineCaptureClass,
      "spark.spline.lineageDispatcher.capture.path" -> file.toString
    )

  /** `perColumnIndirect`: Invaract and openlineage-spark (and so DataHub's agent, which reads the same key) give the
    * sources that shape the whole output to every output column (`columnLineage.datasetLineageEnabled=false`, each tool's
    * setting of that name), as DataHubIndirectSpec runs them. */
  def run(job: Job, fixture: Fixture, perColumnIndirect: Boolean = false): Observed = {
    val dir = Files.createTempDirectory(fixture.root, job.id)
    val out = Out(dir)
    val contract = dir.resolve("contract.yaml")
    Files.write(contract, contractFor(job, out).getBytes(StandardCharsets.UTF_8))
    val notify = dir.resolve("notify.properties")
    Files.write(notify, FingerprintBaseline.notifyConfig(dir.resolve("events.jsonl")).getBytes(StandardCharsets.UTF_8))
    val olConfig = dir.resolve("openlineage.properties")
    val perColumn = if (perColumnIndirect) "columnLineage.datasetLineageEnabled=false\n" else ""
    Files.write(olConfig, (s"transport=file\npath=${slashes(dir.resolve("invaract.jsonl"))}\nnamespace=crosscheck\n" + perColumn).getBytes(StandardCharsets.UTF_8))
    val builder = SparkSession.builder().master("local[1]").appName(job.id)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      // fixed, so the settings a job depends on (its configuration fingerprint) are the same on every machine
      .config("spark.sql.session.timeZone", "UTC")
      // Spark 4 turns it on by default, which a configuration fingerprint reports: off, so that a job's fingerprints are held to
      // one baseline on every Spark
      .config("spark.sql.ansi.enabled", "false")
      .config("spark.sql.warehouse.dir", out.warehouse)
      .config("spark.sql.extensions", ("com.invaract.sparkadapter.InvaractSparkSessionExtension" :: job.extensions).mkString(","))
      .config("spark.invaract.contract", contract.toString)
      // the contract names only the output (contractFor)
      .config("spark.invaract.rejectUndeclaredInputs", "false")
      .config("spark.invaract.openLineageConfig", olConfig.toString)
      .config("spark.invaract.computeFingerprint", "true")
      .config("spark.invaract.notifyConfig", notify.toString)
      .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener," + DataHub.listener)
      .config("spark.openlineage.transport.type", "file")
      .config("spark.openlineage.transport.location", dir.resolve("openlineage-spark.jsonl").toString)
      .config("spark.openlineage.namespace", "crosscheck")
      .config("spark.openlineage.columnLineage.datasetLineageEnabled", (!perColumnIndirect).toString)
    val withDataHub = (splineSettings(dir.resolve("spline.jsonl")) ++ DataHub.settings(dir.resolve("datahub.json"))).foldLeft(builder) { case (b, (k, v)) => b.config(k, v) }
    val withConf = job.conf(out).foldLeft(withDataHub) { case (b, (k, v)) => b.config(k, v) }
    DataHub.reset()
    val spark = withConf.getOrCreate()
    val refused =
      try { job.run(spark, fixture, out); None }
      catch { case e: Exception if e.getClass.getSimpleName == "ContractViolationException" => Some(e.getMessage) }
      finally spark.stop()
    // Invaract delivers off the job's thread: its run's end is the last thing it writes
    val invaract = dir.resolve("invaract.jsonl")
    val deadline = System.nanoTime() + 30L * 1000000000L
    def ended = Files.exists(invaract) && Files.readAllLines(invaract).asScala.exists(l => l.contains("\"COMPLETE\"") || l.contains("\"FAIL\""))
    while (!ended && System.nanoTime() < deadline) Thread.sleep(50)
    observe(dir, invaract, fixture, refused, job.id)
  }

  /** What each tool wrote to `dir` about the job's write, Invaract's events also ingested as DataHub would. */
  private[crosscheck] def observe(dir: Path, invaract: Path, fixture: Fixture, refused: Option[String], appName: String): Observed = {
    // every job writes one dataset, never one of the shared inputs: each tool's outputs are that write, however it
    // names it (a difference in naming is then a difference the comparison reports, not a write the harness fails to
    // find). openlineage-spark also reports a CREATE TABLE over existing files as an output of that location.
    val inputs = slashes(fixture.root.resolve("inputs"))
    def isOutput(d: Ds) = !Option(d.name).exists(_.startsWith(inputs))
    DataHub.ingest(invaract, dir.resolve("invaract-datahub.json"), appName)
    Observed(
      Captured.fromOpenLineage(invaract, isOutput),
      Captured.fromOpenLineage(dir.resolve("openlineage-spark.jsonl"), isOutput),
      Captured.fromSpline(dir.resolve("spline.jsonl"), isOutput),
      refused,
      slashes(dir),
      Fingerprints.read(dir.resolve("events.jsonl")),
      DataHub.read(dir.resolve("datahub.json"), isOutput),
      DataHub.read(dir.resolve("invaract-datahub.json"), isOutput)
    )
  }

  /** A contract that declares only the job's output, where it writes: every read is undeclared, as in a job whose
    * contract names only what it produces. Lineage is published for a checked write, so the write must pass. */
  private[crosscheck] def contractFor(job: Job, out: Out): String =
    s"""id: ${job.id.replace('-', '_')}
       |version: "1.0.0"
       |outputs:
       |  - { name: out, location: "${job.contractLocation(out)}" }
       |""".stripMargin

  def slashes(path: Path): String = path.toString.replace('\\', '/')
}

/** Where one job writes: its own directory, and a warehouse for the catalog tables it creates. */
final case class Out(dir: Path) {
  def at(name: String): String = Harness.slashes(dir.resolve(name))
  def warehouse: String = at("warehouse")
}
