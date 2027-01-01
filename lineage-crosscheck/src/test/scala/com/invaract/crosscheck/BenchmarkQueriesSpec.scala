// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import com.invaract.contract.{Contract, ContractParser}
import com.invaract.fingerprint.FingerprintHasher
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.Executors
import scala.collection.JavaConverters._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.util.Try

/** Every TPC-DS and TPC-H query as a job that writes its result, taken the way a team adopts Invaract (docs-site's "Dry-run mode"):
  *
  *  1. in dry run, which drafts a contract and changes nothing;
  *  1. enforcing that draft, which lets the same job through;
  *  1. enforcing it with one input, then one output column, taken out, which refuses the job and leaves what it wrote before alone.
  *
  * What each writes is held to the same query run without Invaract, the inputs drafted to the tables the query's text names, and the
  * logic fingerprint to `benchmark-fingerprints.txt`, on Spark 3.5 and on Spark 4. */
class BenchmarkQueriesSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val root = Files.createTempDirectory("benchmarks")
  private var spark: SparkSession = _
  private val baselineFile = Paths.get("src/test/resources/benchmark-fingerprints.txt")
  private val logic = scala.collection.mutable.LinkedHashMap.empty[String, String]

  /** The queries whose logic fingerprint is another on Spark 4: each uses a WITH table more than once. Spark 4 gives the columns of each
    * copy of it ids of their own; Spark 3.5 leaves the copies some in common, so a subquery in it has one name there and two on Spark 4
    * (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 15.2). */
  private val repeatedWith = Set("q2", "q14a", "q14b", "q23a", "q23b", "q39a", "q39b", "q47", "q54", "q57", "q64", "q75").map("tpcds-" + _)

  private def start(extensions: String): SparkSession = {
    val s = SparkSession.builder().master("local[4]").appName("BenchmarkQueriesSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "false")
      .config("spark.sql.extensions", extensions)
      .config("spark.invaract.dryRun", "true") // for the session that only makes the tables' names known
      .getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    BenchmarkQueries.register(s, root)
    s
  }

  /** The query as a job writes it: parquet takes no two columns of one name, so such a job names them. */
  private def result(s: SparkSession, q: BenchmarkQuery): DataFrame = {
    s.sql(s"USE ${q.suite}")
    val df = s.sql(q.sql)
    val names = df.columns.map(_.toLowerCase)
    if (names.distinct.length == names.length) df else df.toDF(names.indices.map(i => s"c$i"): _*)
  }

  /** The files at `path`: Spark gives each it writes a name of its own, so any write moves this. */
  private def files(path: Path): Set[(String, Long)] = {
    val listed = Files.list(path)
    try listed.iterator.asScala.map(f => f.getFileName.toString -> Files.size(f)).toSet finally listed.close()
  }

  /** What is at `path`, in no order, the last digits of a floating-point sum or average left out: they depend on the order Spark adds in. */
  private def written(s: SparkSession, path: Path): List[String] =
    s.read.parquet(path.toString).collect().map(_.toSeq.map {
      case d: Double => f"$d%.6g"
      case other     => String.valueOf(other)
    }.mkString("|")).toList.sorted

  private var plain = Map.empty[String, List[String]]

  override def beforeAll(): Unit = {
    val making = bare()
    BenchmarkQueries.createData(making, root)
    making.stop() // an application of its own next, whose settings all its sessions have
    val without = start("")
    // several at once, each in a session of its own for the database it uses
    val pool = Executors.newFixedThreadPool(4)
    try {
      implicit val context: ExecutionContext = ExecutionContext.fromExecutor(pool)
      val running = BenchmarkQueries.all.map(q => Future {
        val (s, out) = (without.newSession(), root.resolve("plain").resolve(q.id))
        result(s, q).write.parquet(out.toString)
        q.id -> written(s, out)
      })
      plain = running.map(Await.result(_, Duration.Inf)).toMap
    } finally pool.shutdownNow()
    without.stop()
    spark = start("com.invaract.sparkadapter.InvaractSparkSessionExtension")
  }
  private def bare(): SparkSession = {
    val s = SparkSession.builder().master("local[4]").config("spark.ui.enabled", "false").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    s
  }
  override def afterAll(): Unit = Option(spark).foreach(_.stop())

  /** A session of its own, as each client of a server has, with these Invaract settings, and the events it publishes. */
  private def attached(name: String, settings: (String, String)*): (SparkSession, () => List[com.fasterxml.jackson.databind.JsonNode]) = {
    val events = root.resolve(s"$name.jsonl")
    val sink = Files.write(root.resolve(s"$name.properties"), FingerprintBaseline.notifyConfig(events).getBytes(StandardCharsets.UTF_8))
    val s = spark.newSession()
    (("dryRun" -> "false") +: settings :+ ("notifyConfig" -> sink.toString)).foreach { case (k, v) => s.conf.set(s"spark.invaract.$k", v) }
    (s, () => {
      org.apache.spark.CrossCheckListenerBus.drain(spark.sparkContext)
      Captured.lines(events)
    })
  }
  private def of(kind: String, events: List[com.fasterxml.jackson.databind.JsonNode]) = events.filter(_.path("eventType").asText == kind)
  private def save(name: String, contract: Contract): String =
    Files.write(root.resolve(s"$name.yaml"), ContractParser.write(contract).getBytes(StandardCharsets.UTF_8)).toString

  test("the queries are all there, and most have something to say about the data") {
    assert(BenchmarkQueries.all.count(_.suite == "tpcds") == 103 && BenchmarkQueries.all.count(_.suite == "tpch") == 22)
    assert(BenchmarkQueries.all.forall(_.tables.nonEmpty))
    assert(plain.values.count(_.nonEmpty) >= 100, s"queries with no row: ${plain.collect { case (id, Nil) => id }.toList.sorted}")
  }

  for (q <- BenchmarkQueries.all) test(s"${q.id}: drafted, let through and refused, with the result it has without Invaract") {
    val out = root.resolve("out").resolve(q.id)
    val (dry, dryEvents) = attached(s"${q.id}-dry", "dryRun" -> "true")
    result(dry, q).write.mode("overwrite").parquet(out.toString)
    assert(written(dry, out) == plain(q.id), "a dry run changed the result")
    val drafts = of("CONTRACT_INFERENCE", dryEvents())
    assert(drafts.map(d => (d.path("status").asText, d.path("selfCheck").asText)) == List(("INFERRED", "PASSED")), drafts)
    val contract = ContractParser.parse(drafts.head.path("contractYaml").asText)
    def table(location: String) = location.split('/').last
    assert(contract.inputs.map(i => table(i.location)).toSet == q.tables, "the inputs are not the tables the query names")

    val (enforced, events) = attached(s"${q.id}-enforced", "contract" -> save(q.id, contract), "computeFingerprint" -> "true")
    result(enforced, q).write.mode("overwrite").parquet(out.toString)
    assert(written(enforced, out) == plain(q.id), "enforcing changed the result")
    val published = events()
    assert(of("CONTRACT_VALIDATION", published).map(_.path("status").asText) == List("PASSED"))
    assert(of("WRITE", published).map(_.path("rowCount").asLong) == List(plain(q.id).size.toLong))
    logic(q.id) = of("CONTRACT_VALIDATION", published).head.path("fingerprints").path("logic").path("value").asText

    val left = files(out)
    def refused(what: String, by: Contract, violation: String): Unit = {
      val (s, _) = attached(s"${q.id}-$what", "contract" -> save(s"${q.id}-$what", by))
      val refusal = Try(result(s, q).write.mode("overwrite").parquet(out.toString)).failed.toOption
      assert(refusal.exists(_.getMessage.contains(violation)), s"$what: ${refusal.getOrElse("it was let through")}")
      assert(files(out) == left, s"$what: a refused write touched what was there")
    }
    val output = contract.outputs.head
    val dropped = contract.inputs.head
    refused("input", contract.copy(inputs = contract.inputs.tail, outputs = List(output.copy(derivedFrom = output.derivedFrom.map(_.filterNot(_ == dropped.name))))), "UNDECLARED_INPUT")
    // its whole schema gone, a contract with one column would check none
    if (output.schema.fields.size > 1) refused("column", contract.copy(outputs = List(output.copy(schema = output.schema.copy(fields = output.schema.fields.tail)))), "UNDECLARED_OUTPUT_COLUMN")
  }

  test("the logic of every query has the fingerprint it had, on Spark 4 too") {
    val current = s"version ${FingerprintHasher.CurrentVersion}\n" + logic.map { case (id, value) => s"\n[$id write 1]\n  logic $value\n" }.mkString
    FingerprintBaseline.check(baselineFile, current, sys.env.get("CROSSCHECK_UPDATE").contains("true"), repeatedWith)
  }
}
