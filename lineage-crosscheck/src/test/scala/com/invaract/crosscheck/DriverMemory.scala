// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit
import scala.collection.JavaConverters._

/** One driver's run of one workload, then its memory: what DriverMemorySpec runs in a JVM of its own, with a lineage tool
  * attached by its `spark.*` settings as JVM system properties (`SparkConf` reads them, as `spark-submit --conf` sets
  * them). Writes one line of JSON to the report file.
  *
  * Run as: DriverMemoryProbe <workload> <input CSV> <output directory> <report file>
  */
object DriverMemoryProbe {

  /** The workloads: one small write; a hundred small writes in one application (memory that grows with the writes); one
    * write of a plan built by 300 `withColumn` calls (memory that grows with the plan, and with the plans Spark analyzes
    * on the way: one per step). */
  val Workloads: List[String] = List("tiny", "many", "wide")

  /** The heap still in use once everything nothing holds is collected: more than once, because Spark's cleaner lets go of more after. */
  private[crosscheck] def liveHeap(): Long = {
    (1 to 3).foreach { _ => System.gc(); Thread.sleep(300) }
    ManagementFactory.getMemoryMXBean.getHeapMemoryUsage.getUsed
  }

  def main(args: Array[String]): Unit = {
    val Array(workload, in, out, report) = args
    val spark = SparkSession.builder().master("local[1]").appName(s"driver-memory-$workload")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    def read = spark.read.option("header", "true").option("inferSchema", "true").csv(in)
    val started = System.nanoTime()
    workload match {
      case "tiny" => read.withColumn("doubled", col("value") * 2).write.mode("overwrite").parquet(out)
      case "many" => (1 to 100).foreach(i => read.withColumn("k", lit(i)).filter(col("value") > i % 50).write.mode("append").parquet(out))
      case "wide" => (1 to 300).foldLeft(read)((df, i) => df.withColumn(s"c$i", col("value") + i)).write.mode("overwrite").parquet(out)
    }
    val seconds = (System.nanoTime() - started) / 1e9
    Thread.sleep(3000) // the tools that publish off the job's thread finish with the last write
    val heap = ManagementFactory.getMemoryPoolMXBeans.asScala.filter(_.getType == java.lang.management.MemoryType.HEAP)
    val peakHeap = heap.map(_.getPeakUsage.getUsed).sum
    val live = liveHeap()
    val metaspace = ManagementFactory.getMemoryPoolMXBeans.asScala.find(_.getName == "Metaspace").map(_.getUsage.getUsed).getOrElse(0L)
    // the process's peak resident memory (Linux); 0 where /proc is not there
    val peakRss = scala.util.Try(scala.io.Source.fromFile("/proc/self/status").getLines().find(_.startsWith("VmHWM"))
      .map(_.split("\\s+")(1).toLong * 1024).getOrElse(0L)).getOrElse(0L)
    def mb(bytes: Long) = f"${bytes / 1048576.0}%.1f"
    Files.write(Paths.get(report),
      s"""{"seconds":${f"$seconds%.2f"},"liveHeapMB":${mb(live)},"peakHeapMB":${mb(peakHeap)},"metaspaceMB":${mb(metaspace)},"peakRssMB":${mb(peakRss)}}""".getBytes(StandardCharsets.UTF_8))
    spark.stop()
  }
}

/** One run's measurements, in MB and seconds. */
final case class MemoryRun(liveHeapMB: Double, peakHeapMB: Double, metaspaceMB: Double, peakRssMB: Double, seconds: Double)

/** A lineage tool as DriverMemorySpec attaches it: its `spark.*` settings for a run in `dir`, and which jars of this
  * module's classpath are its own (left out of every other tool's run, so each run has Spark and one tool). */
final case class MemoryTool(id: String, title: String, jars: List[String], settings: Path => Map[String, String])

object MemoryTools {
  private val InvaractJars = List("/com.invaract/", "invaract-")
  private val SplineJars = List("spark-3.5-spline-agent-bundle")
  private val OpenLineageSparkJars = List("openlineage-spark_2.1", "openlineage-java", "openlineage-sql-java", "spark-extension-interfaces")
  private val DataHubJars = List("acryl-spark-lineage")
  /** This module's test dependencies that are neither Spark nor a lineage tool: left out of every run. */
  val Others: List[String] = List("delta-spark", "delta-storage", "iceberg-spark-runtime", "spark-sql-kafka", "spark-token-provider-kafka",
    "kafka_2.1", "kafka-clients", "/com.h2database/", "trino", "scalatest", "scalactic")

  /** Invaract's settings for a run in `dir`: its OpenLineage configuration, publishing to a file there. */
  private def invaract(dir: Path): Map[String, String] = {
    val config = dir.resolve("openlineage.properties")
    Files.write(config, s"transport=file\npath=${Harness.slashes(dir.resolve("invaract.jsonl"))}\nnamespace=memory\n".getBytes(StandardCharsets.UTF_8))
    Map("spark.sql.extensions" -> "com.invaract.sparkadapter.InvaractSparkSessionExtension", "spark.invaract.openLineageConfig" -> config.toString)
  }

  private def spline(scan: Boolean)(dir: Path) = Map(
    "spark.sql.queryExecutionListeners" -> "za.co.absa.spline.harvester.listener.SplineQueryExecutionListener",
    "spark.spline.lineageDispatcher" -> "console"
  ) ++ (if (scan) Map.empty else Map("spark.spline.scanClasspath" -> "false"))

  val none: MemoryTool = MemoryTool("none", "No lineage tool", Nil, _ => Map.empty)
  val invaractEnforce: MemoryTool = MemoryTool("invaract", "Invaract, enforcing a contract", InvaractJars, dir => {
    val contract = dir.resolve("contract.yaml")
    Files.write(contract, s"""id: memory\nversion: "1.0.0"\noutputs:\n  - { name: out, location: "${Harness.slashes(dir.resolve("out"))}" }\n""".getBytes(StandardCharsets.UTF_8))
    // the contract declares no input: the read is not what is being measured
    invaract(dir) + ("spark.invaract.contract" -> contract.toString) + ("spark.invaract.rejectUndeclaredInputs" -> "false")
  })
  val invaractDryRun: MemoryTool = MemoryTool("invaract-dry-run", "Invaract, dry-run mode", InvaractJars, dir => invaract(dir) + ("spark.invaract.dryRun" -> "true"))
  val splineDefault: MemoryTool = MemoryTool("spline", "Spline agent 2.4.0", SplineJars, spline(scan = true))
  val splineNoScan: MemoryTool = MemoryTool("spline-no-scan", "Spline agent 2.4.0, `spark.spline.scanClasspath=false`", SplineJars, spline(scan = false))
  val openLineageSpark: MemoryTool = MemoryTool("openlineage-spark", "openlineage-spark 1.55.0", OpenLineageSparkJars, dir => Map(
    "spark.extraListeners" -> "io.openlineage.spark.agent.OpenLineageSparkListener", "spark.openlineage.transport.type" -> "file",
    "spark.openlineage.transport.location" -> dir.resolve("openlineage-spark.jsonl").toString, "spark.openlineage.namespace" -> "memory"))
  val dataHub: MemoryTool = MemoryTool("datahub", "DataHub agent 1.9.0", DataHubJars, dir => Map(
    "spark.extraListeners" -> DataHub.listener) ++ DataHub.settings(dir.resolve("datahub.json")))

  val all: List[MemoryTool] =
    List(none, invaractEnforce, invaractDryRun) ++ (if (Harness.onSpark4) Nil else List(splineDefault, splineNoScan)) ++ List(openLineageSpark, dataHub)
}

/** Runs DriverMemoryProbe in a driver JVM of its own: this module's test classpath without the other tools' jars and
  * without the connectors only the cross-check's corpus uses, the tool attached by its settings. */
object DriverMemoryRunner {
  private lazy val classpath: List[String] = System.getProperty("java.class.path").split(File.pathSeparator).toList

  /** The JVM options the forked test JVM runs with that Spark needs on Java 17 and later (`--add-opens`, build.sbt). */
  private lazy val opens: List[String] =
    ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.toList.filter(_.startsWith("--add-opens"))

  /** Below 450 MB Spark refuses to start in local mode; this lets the JVM's own heap limit decide whether a run fits. */
  private val TestingMemory = "471859200"

  def run(tool: MemoryTool, workload: String, heapMB: Int, root: Path, input: Path): Either[String, MemoryRun] = {
    val dir = Files.createTempDirectory(root, s"${tool.id}-$workload-")
    val report = dir.resolve("report.json")
    java(tool, dir, heapMB, DriverMemoryProbe.getClass, List(workload, input.toString, dir.resolve("out").toString, report.toString)).toLeft {
      val r = Captured.json.readTree(report.toFile)
      MemoryRun(r.get("liveHeapMB").asDouble, r.get("peakHeapMB").asDouble, r.get("metaspaceMB").asDouble, r.get("peakRssMB").asDouble, r.get("seconds").asDouble)
    }
  }

  /** Runs `main` with `arguments` in a JVM of its own, `tool` attached; the end of its log if it failed. */
  def java(tool: MemoryTool, dir: Path, heapMB: Int, main: Class[_], arguments: List[String], jvm: List[String] = Nil, minutes: Int = 5): Option[String] = {
    val others = MemoryTools.all.flatMap(_.jars).distinct.filterNot(tool.jars.contains) ++ MemoryTools.Others
    val cp = classpath.filterNot(e => others.exists(part => e.replace('\\', '/').contains(part)))
    val settings = tool.settings(dir) + ("spark.testing.memory" -> TestingMemory)
    val javaBin = Harness.slashes(Paths.get(System.getProperty("java.home"), "bin", "java"))
    // the test JVM's temporary directory (target/test-tmp, emptied after the run), not the machine's.
    // ExitOnOutOfMemoryError: a heap too small often kills one of Spark's own threads, a task's for instance, and the
    // main thread then waits for that task for ever. The run is over at the first such error, and does not fit.
    val command = List(javaBin, s"-Xmx${heapMB}m", "-XX:+ExitOnOutOfMemoryError", s"-Djava.io.tmpdir=${System.getProperty("java.io.tmpdir")}") ++ jvm ++ opens ++ settings.map { case (k, v) => s"-D$k=$v" } ++
      List("-cp", cp.mkString(File.pathSeparator), main.getName.stripSuffix("$")) ++ arguments
    val log = dir.resolve("driver.log")
    val process = new ProcessBuilder(command.asJava).redirectErrorStream(true).redirectOutput(log.toFile).start()
    if (!process.waitFor(minutes, TimeUnit.MINUTES)) { process.destroyForcibly(); Some(s"did not end in $minutes minutes") }
    else if (process.exitValue() == 0) None
    else Some(new String(Files.readAllBytes(log), StandardCharsets.UTF_8).linesIterator.toList.takeRight(5).mkString("\n"))
  }

  /** The smallest heap, in 16 MB steps between `from` and 512 MB, `tool` runs `workload` in: `None` if not even 512. */
  def smallestHeap(tool: MemoryTool, workload: String, root: Path, input: Path, from: Int = 32): Option[Int] = {
    var (lo, hi) = (from, 512)
    if (run(tool, workload, hi, root, input).isLeft) None
    else {
      while (hi - lo > 16) {
        val mid = (lo + hi) / 2
        if (run(tool, workload, mid, root, input).isRight) hi = mid else lo = mid
      }
      Some(hi)
    }
  }

  /** The input every workload reads: ten rows of `value,name`. */
  def input(root: Path): Path = {
    val file = root.resolve("in.csv")
    Files.write(file, ("value,name\n" + (1 to 10).map(i => s"${i * 10},n$i").mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8))
    file
  }
}

/** docs-site's "Driver Memory" page, from a full measurement (DriverMemorySpec with CROSSCHECK_UPDATE=true). */
object DriverMemoryPage {
  final case class Row(tool: MemoryTool, at1g: MemoryRun, smallestHeapMB: Option[Int])

  private def describe(workload: String): String = workload match {
    case "tiny" => "One small write: ten rows read from CSV, a computed column, written as Parquet."
    case "many" => "A hundred small writes in one application, each a filter of the same input appended to one Parquet dataset."
    case "wide" => "One write of a plan built by 300 `withColumn` calls, as a job that adds its columns in a loop builds it. Spark analyzes a plan for every step."
  }

  def render(results: Map[String, List[Row]], versions: String): String = {
    val sb = new StringBuilder
    sb ++= """---
      |title: Driver Memory
      |description: How much memory a Spark driver needs with Invaract attached, beside running with no lineage tool, openlineage-spark, Spline and DataHub's agent, measured on real Spark jobs.
      |---
      |
      |<!-- Generated by lineage-crosscheck (DriverMemorySpec; run with CROSSCHECK_UPDATE=true to regenerate). Do not edit by hand. -->
      |
      |A lineage tool runs inside your Spark driver, so the memory it uses is memory your job's driver must have. This page
      |measures it: each workload below runs once per tool, in a driver of its own, with one lineage tool attached by its
      |settings alone, as a platform attaches it to a job it does not own. Invaract is measured enforcing a contract and in
      |dry-run mode, both publishing [OpenLineage events](/guides/openlineage/) to a file; each other tool publishes to a
      |file too, so no network is involved. Versions measured: """.stripMargin + versions + """.
      |
      |For each run:
      |
      |- **Peak heap**: the most heap the driver used, with a 1 GB heap (`--driver-memory 1g`). A JVM lets its heap grow
      |  toward its limit when a lot is allocated in a short time, so this shows how much a tool allocates, not only what it
      |  keeps.
      |- **Live after the job**: the heap still in use after the job's writes and a full garbage collection: what the tool
      |  keeps.
      |- **Peak process memory**: the driver process's peak resident memory, the figure a container's memory limit applies to.
      |- **Smallest heap**: the smallest heap, in 16 MB steps, the driver runs the workload in (Spark's own 450 MB minimum
      |  for local mode set aside, so that the JVM's limit decides). This is what the tool *needs*.
      |
      |Times are the job's own and vary with the machine; they are shown to compare tools, run one after another on one machine.
      |
      |""".stripMargin
    for (workload <- DriverMemoryProbe.Workloads) {
      val rows = results(workload)
      sb ++= s"## The `$workload` workload\n\n${describe(workload)}\n\n"
      sb ++= "| Tool | Peak heap | Live after the job | Peak process memory | Smallest heap | Time |\n|---|---|---|---|---|---|\n"
      for (r <- rows) {
        val small = r.smallestHeapMB.fold("over 512 MB")(m => s"$m MB")
        sb ++= f"| ${r.tool.title} | ${r.at1g.peakHeapMB}%.0f MB | ${r.at1g.liveHeapMB}%.0f MB | ${r.at1g.peakRssMB}%.0f MB | $small | ${r.at1g.seconds}%.1f s |\n"
      }
      sb ++= "\n"
    }
    sb ++= """## What the numbers show
      |
      |- **Invaract keeps little.** Its live heap after each job is within a few tens of MB of the driver's with no lineage
      |  tool, after one write, a hundred, or a plan built in 300 steps. Invaract sees every plan Spark
      |  analyzes, not only writes (it needs them to see through a `.checkpoint()`), and of each it keeps only its reads and
      |  a hash, so a job that builds a DataFrame step by step costs it no more than the final plan does.
      |- **Spline's agent needs the most heap, even for the smallest job.** When it starts, it scans the driver's whole
      |  classpath to discover its plugins, reading every class of every jar, Spark's own included. That is its peak heap
      |  close to the 1 GB limit and its smallest heap well above every other tool's, in every workload above. Spline's own
      |  setting turns the scan off: `--conf spark.spline.scanClasspath=false`, and with it Spline's figures are close to
      |  the driver's with no lineage tool. Spline's built-in plugins are listed in its default configuration, so they still
      |  load; a custom or third-party plugin then has to be named in `spark.spline.plugins`. If you keep Spline beside
      |  Invaract, set it.
      |- **Dry-run mode** drafts a contract for each write on top of tracing its lineage, so at that write it holds more at
      |  once than enforcing does; it keeps no more afterwards.
      |
      |## Check it yourself
      |
      |From a checkout of Invaract, with Java 11 or later and sbt:
      |
      |```bash
      |./dev/build
      |cd lineage-crosscheck && CROSSCHECK_UPDATE=true sbt "testOnly com.invaract.crosscheck.DriverMemorySpec"
      |```
      |
      |That runs every workload under every tool and rewrites this page. Without `CROSSCHECK_UPDATE`, the same spec runs on
      |every pull request and push, holding Invaract's driver to the driver with no lineage tool: its live heap after each
      |job, enforcing and in dry-run mode, within 32 MB of it, and the 300-column job, enforcing, running in no more than
      |32 MB more heap.
      |""".stripMargin
    sb.toString
  }
}
