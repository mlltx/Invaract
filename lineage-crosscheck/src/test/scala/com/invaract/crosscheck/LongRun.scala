// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.apache.spark.sql.SparkSession

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import scala.collection.JavaConverters._
import scala.util.Try

/** An application that runs for a long time, as a Spark Thrift server, a Spark Connect server or a streaming job does: thousands of
  * small writes, one after another, in sessions that come and go. Every so often it collects its garbage and notes how much heap is
  * left in use. LongRunSpec runs it in a JVM of its own.
  *
  * Run as: LongRunProbe <kind of write> <writes> <directory> <report file>
  */
object LongRunProbe {

  /** What is written over and over: each kind is an application of its own.
    *
    *   - `same`: the same few places, let through, refused, into tables, and from a session of its own each time;
    *   - `new`: somewhere new each time, as a job that writes a folder per hour does. */
  val Kinds: List[String] = List("same", "new")

  def main(args: Array[String]): Unit = {
    val Array(kind, count, directory, report) = args
    val out = s"$directory/out"
    // Spark's own history of jobs and queries, which it keeps up to a limit far above these runs, kept short
    val history = List("spark.ui.retainedJobs", "spark.ui.retainedStages", "spark.ui.retainedTasks", "spark.sql.ui.retainedExecutions", "spark.ui.retainedDeadExecutors")
    val spark = history.foldLeft(SparkSession.builder().master("local[2]").appName(s"long-run-$kind"))(_.config(_, "20"))
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").config("spark.sql.warehouse.dir", s"$directory/warehouse").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    Files.write(Files.createDirectory(Paths.get(directory, "in")).resolve("rows.csv"), (1 to 10).map(i => s"$i,${i * 10}\n").mkString.getBytes(UTF_8))
    var refused = 0
    def write(i: Int): Unit = {
      val s = if (i % 5 == 0) spark.newSession() else spark
      val rows = s.read.schema("id BIGINT, amount BIGINT").csv(s"$directory/in").selectExpr("id", s"amount + ${i % 7} AS amount")
      if (kind == "new") rows.write.parquet(s"$out/hour=$i/orders")
      else i % 5 match {
        case 1 => rows.write.mode("overwrite").saveAsTable("written")
        case 2 => if (Try(rows.selectExpr("id", "amount", "id AS undeclared").write.mode("overwrite").parquet(s"$out/refused")).isFailure) refused += 1
        case n => rows.write.mode("overwrite").parquet(s"$out/$n")
      }
    }
    val writes = count.toInt
    // the first ones fill caches, Spark's and Invaract's, that then stay as they are
    val live = (1 to writes).flatMap { i =>
      write(i)
      if (i % (writes / LongRun.Readings) == 0) { org.apache.spark.CrossCheckListenerBus.drain(spark.sparkContext); Some(DriverMemoryProbe.liveHeap()) } else None
    }
    Files.write(Paths.get(report), s"""{"live":[${live.mkString(",")}],"refused":$refused}""".getBytes(UTF_8))
    spark.stop()
  }
}

/** The heap in use, in bytes, after each twentieth of the writes, and how many were refused. */
final case class LongRun(live: List[Long], refused: Int) {
  /** How much the heap grew with each write, over the last two fifths of them: by then caches are full, and an OpenLineage run has
    * kept the datasets it keeps (`OpenLineageMapper.maxRunDatasets`).
    *
    * The median of the growth between every two readings: a reading is now and then over a megabyte too high, with or without
    * Invaract, and right again at the next. That moves a few of the pairs, where what is kept of every write moves them all. */
  def bytesPerWrite(writes: Int): Double = {
    val settled = live.zipWithIndex.drop(LongRun.Readings * 3 / 5 - 1)
    val growth = (for ((before, i) <- settled; (after, j) <- settled if j > i) yield (after - before).toDouble / (j - i)).sorted
    (growth((growth.size - 1) / 2) + growth(growth.size / 2)) / 2 / (writes / LongRun.Readings)
  }
}

object LongRun {
  /** How many times the heap in use is read in a run. */
  val Readings = 20
}

object LongRunner {
  def run(tool: MemoryTool, kind: String, writes: Int, root: Path): Either[String, LongRun] = {
    val dir = Files.createTempDirectory(root, s"long-${tool.id}-$kind-")
    val report = dir.resolve("report.json")
    DriverMemoryRunner.java(tool, dir, 512, LongRunProbe.getClass, List(kind, writes.toString, Harness.slashes(dir), report.toString),
      // what is only softly held, as Spark's and Invaract's plan caches are, is let go of when collecting: it is not a leak
      List("-XX:SoftRefLRUPolicyMSPerMB=0"), minutes = 30).toLeft {
      val r = Captured.json.readTree(report.toFile)
      LongRun(r.get("live").elements().asScala.map(_.asLong).toList, r.get("refused").asInt)
    }
  }
}
