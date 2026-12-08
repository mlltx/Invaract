// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import datahub.client.file.{FileEmitter, FileEmitterConfig}
import datahub.spark.conf.{SparkAppContext, SparkConfigParser}
import io.acryl.shaded.io.datahubproject.openlineage.converter.OpenLineageToDataHub
import io.acryl.shaded.io.openlineage.client.OpenLineageClientUtils

import java.nio.file.{Files, Path}
import scala.collection.JavaConverters._

/** DataHub's Spark agent (`io.acryl:acryl-spark-lineage`) beside Invaract.
  *
  * The agent is openlineage-spark (a shaded copy) whose OpenLineage events DataHub's converter (`OpenLineageToDataHub`)
  * turns into DataHub's model: datasets named by DataHub URN (platform, name), and for each output column one
  * fine-grained lineage entry listing its upstream columns and the transformation types of all of them together
  * (`DIRECT:IDENTITY,INDIRECT:CONDITIONAL`). The model has no place for lineage of the whole output (the columns a filter,
  * join, grouping or sort reads), for which upstream each type belongs to, or for masking.
  *
  * Invaract is compared with it in that model: Invaract's own OpenLineage events are put through the same converter, with
  * the configuration the agent runs with, the way DataHub ingests OpenLineage from any producer. The comparison then says
  * whether a DataHub user sees the same lineage from Invaract's events as from DataHub's own agent. */
object DataHub {
  /** The agent's listener and the settings that have it write what it would send DataHub to `file`. */
  val listener = "datahub.spark.DatahubSparkListener"
  def settings(file: Path): Map[String, String] = Map(
    "spark.datahub.emitter" -> "file",
    "spark.datahub.file.filename" -> file.toString
  )

  /** The agent keeps its OpenLineage context factory in a static field, set by the first application a JVM runs (on a
    * cluster a driver runs one); every listener built after it then leaves itself uninitialized and publishes nothing.
    * The Scala corpus runs one application per job in one JVM, so the field is cleared before each. */
  def reset(): Unit = {
    val field = Class.forName(listener).getDeclaredField("contextFactory")
    field.setAccessible(true)
    field.set(null, null)
  }

  /** Invaract's OpenLineage events (`events`, one per line) as DataHub ingests them: each converted by DataHub's
    * `OpenLineageToDataHub` with the agent's default configuration (the harness sets none of its lineage settings), and
    * the resulting metadata change proposals written to `file` by DataHub's own file emitter, as the agent writes its own. */
  def ingest(events: Path, file: Path, appName: String): Unit = {
    val context = new SparkAppContext()
    context.setAppName(appName)
    val config = SparkConfigParser.sparkConfigToDatahubOpenlineageConf(SparkConfigParser.parsePropertiesToConfig(new java.util.Properties()), context)
    val emitter = new FileEmitter(FileEmitterConfig.builder().fileName(file.toString).build())
    try {
      val lines = if (Files.exists(events)) Files.readAllLines(events).asScala.toList.filter(_.trim.nonEmpty) else Nil
      for (line <- lines if json.readTree(line).has("run")) {
        val job = OpenLineageToDataHub.convertRunEventToJob(OpenLineageClientUtils.runEventFromJson(line), config)
        job.toMcps(config).asScala.foreach(mcp => emitter.emit(mcp, null).get())
      }
    } finally emitter.close()
  }

  private val json = new ObjectMapper()

  /** A dataset URN, `urn:li:dataset:(urn:li:dataPlatform:<platform>,<name>,<env>)`, as (platform, name); an environment
    * other than PROD (the agent's default, which the harness keeps) is kept in the name. */
  def dataset(urn: String): Ds = {
    val inner = urn.stripPrefix("urn:li:dataset:(").stripSuffix(")")
    val platformEnd = inner.indexOf(',')
    val envStart = inner.lastIndexOf(',')
    val platform = inner.substring(0, platformEnd).stripPrefix("urn:li:dataPlatform:")
    val name = inner.substring(platformEnd + 1, envStart)
    val env = inner.substring(envStart + 1)
    Ds(platform, if (env == "PROD") name else s"$name ($env)")
  }

  /** A column URN, `urn:li:schemaField:(<dataset URN>,<field>)`, as (dataset, field). */
  def field(urn: String): (Ds, String) = {
    val inner = urn.stripPrefix("urn:li:schemaField:(").stripSuffix(")")
    val split = inner.lastIndexOf("),")
    (dataset(inner.substring(0, split + 1)), inner.substring(split + 2))
  }

  /** The transformation types of a fine-grained lineage entry. DataHub writes them comma-separated; when the job has a
    * SQL facet it writes them as a comment line followed by the SQL (`-- DIRECT:IDENTITY\nCREATE TABLE ...`). */
  def operations(op: String): Set[String] = {
    val head = if (op.startsWith("-- ")) op.drop(3).takeWhile(_ != '\n') else op
    if (head.matches("[A-Z_]+:[A-Z_]+(,[A-Z_]+:[A-Z_]+)*")) head.split(',').toSet else Set.empty
  }

  /** The write to `output` as one DataHub file (the agent's, or Invaract's events ingested) describes it: the
    * `dataJobInputOutput` aspects naming that output, their input datasets, and each fine-grained lineage entry as one
    * edge per (output column, upstream column), carrying that column's transformation types.
    *
    * Each job's latest aspect is taken, as a store that keeps the latest version of an aspect has it: each event converts
    * to an UPSERT of the job's whole `dataJobInputOutput`. The agent writes one per run (it merges the run's events);
    * Invaract's events give one each, so a run's lineage counts only if its last event carries it, which Invaract's
    * terminal event does (docs/OPENLINEAGE.md, sections 2.1 and 11). */
  def read(file: Path, output: Ds => Boolean): Captured = {
    val mcps: List[JsonNode] = if (!Files.exists(file) || Files.size(file) == 0) Nil else json.readTree(file.toFile).elements().asScala.toList
    val latest = mcps.filter(_.path("aspectName").asText() == "dataJobInputOutput")
      .groupBy(_.path("entityUrn").asText()).values.map(_.last).toList
    val aspects = latest.map { m =>
      val a = m.path("aspect")
      if (a.has("value")) json.readTree(a.path("value").asText()) else a.path("json")
    }
    def urns(a: JsonNode, edges: String, plain: String): List[Ds] =
      (a.path(edges).elements().asScala.map(_.path("destinationUrn").asText()) ++ a.path(plain).elements().asScala.map(_.asText())).map(dataset).toList
    val writes = aspects.filter(a => urns(a, "outputDatasetEdges", "outputDatasets").exists(output))
    val outputs = writes.flatMap(urns(_, "outputDatasetEdges", "outputDatasets")).filter(output)
    val inputs = writes.flatMap(urns(_, "inputDatasetEdges", "inputDatasets")).toSet
    val edges = for {
      a <- writes
      g <- a.path("fineGrainedLineages").elements().asScala.toList
      ops = operations(g.path("transformOperation").asText(""))
      down <- g.path("downstreams").elements().asScala.toList.map(n => field(n.asText()))
      if output(down._1)
      up <- g.path("upstreams").elements().asScala.toList.map(n => field(n.asText()))
    } yield Direct(down._2, up._1, up._2) -> ops
    Captured(inputs, outputs.headOption, edges.groupBy(_._1).map { case (k, vs) => k -> vs.flatMap(_._2).toSet }, Map.empty)
  }
}
