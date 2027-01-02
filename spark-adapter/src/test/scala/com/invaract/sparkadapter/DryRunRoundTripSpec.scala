// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.invaract.contract.{Contract, ContractParser, ContractValidator}
import com.invaract.verification.ContractViolationException

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.collection.JavaConverters._

/** The migration a team adopting Invaract makes, end to end and through configuration alone: a job is run with
  * `spark.invaract.dryRun=true`, the contract its `DRY_RUN_SUMMARY` carries is saved to a file exactly as it was published,
  * and the job is run again with `spark.invaract.contract` naming that file, under the strict defaults. Whatever the job does,
  * the second run must pass: a contract a dry run hands over that its own job then fails is the one thing this feature must
  * never produce. Each test is a shape real jobs have that could make it do so.
  *
  * Where the second run is "the next day", the job is given another date, as its scheduler would.
  */
class DryRunRoundTripSpec extends AnyFunSuite {

  private val json = new ObjectMapper

  private def write(path: Path, text: String): Path = {
    Files.createDirectories(path.getParent)
    Files.write(path, text.getBytes(UTF_8))
  }

  private def session(dir: Path, confs: (String, String)*): SparkSession = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val base = Seq(
      "spark.sql.extensions" -> classOf[InvaractSparkSessionExtension].getName,
      "spark.sql.shuffle.partitions" -> "1",
      "spark.ui.enabled" -> "false",
      "spark.sql.warehouse.dir" -> dir.resolve("warehouse").toString
    )
    val s = (base ++ confs).foldLeft(SparkSession.builder().master("local[2]").appName("round trip")) { case (b, (k, v)) => b.config(k, v) }.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    s
  }

  /** What a dry run of `job` reports: each write's event, and the summary. */
  private case class DryRun(writes: List[JsonNode], summary: JsonNode) {
    /** The statuses of the drafts: a statement with none (DROP TABLE) has nothing to check. */
    def statuses: List[String] = writes.filterNot(_.get("contractYaml").isNull).map(w => s"${w.get("status").asText} ${w.get("selfCheck").asText}")
    def yaml: String = summary.get("mergedContractYaml").asText
    def contract: Contract = ContractParser.parse(yaml)
    def describe: String = s"${statuses.mkString(", ")}\n${writes.map(_.toPrettyString).mkString("\n")}\n$summary"
  }

  private def dryRun(dir: Path, confs: Seq[(String, String)])(job: SparkSession => Unit): DryRun = {
    val events = dir.resolve("events.jsonl")
    Files.deleteIfExists(events)
    val sink = write(dir.resolve("notify.properties"),
      s"sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\nsink.property.path=$events\n")
    val s = session(dir, Seq("spark.invaract.dryRun" -> "true", "spark.invaract.notifyConfig" -> sink.toString, "spark.invaract.jobId" -> "nightly") ++ confs: _*)
    try job(s) finally s.stop()
    val all = Files.readAllLines(events).asScala.toList.map(json.readTree)
    DryRun(all.filter(_.get("eventType").asText == "CONTRACT_INFERENCE"), all.filter(_.get("eventType").asText == "DRY_RUN_SUMMARY").last)
  }

  private def enforce(dir: Path, yaml: String, confs: Seq[(String, String)])(job: SparkSession => Unit): Unit = {
    val contract = write(dir.resolve("contract.yaml"), yaml)
    val s = session(dir, Seq("spark.invaract.contract" -> contract.toString, "spark.invaract.failOnMissingOutput" -> "true") ++ confs: _*)
    try job(s)
    catch { case e: ContractViolationException => fail(s"the contract the dry run produced refused its own job:\n${e.getMessage}\n$yaml", e) }
    finally s.stop()
  }

  /** `setup` prepares the data with no Invaract attached; `job` is dry-run, and `again` (the same job, a day later perhaps) enforced. */
  private def roundTrip(confs: (String, String)*)(setup: (SparkSession, Path) => Unit)(job: (SparkSession, Path) => Unit)(again: (SparkSession, Path) => Unit = job): DryRun =
    upstreamChanges(confs: _*)(setup)(job)(nothing)(again)

  /** The same, with what others do to the data before the next day's run (`between`), Invaract watching none of it. */
  private def upstreamChanges(confs: (String, String)*)(setup: (SparkSession, Path) => Unit)(job: (SparkSession, Path) => Unit)(
      between: (SparkSession, Path) => Unit)(again: (SparkSession, Path) => Unit = job): DryRun = {
    val dir = Files.createTempDirectory("invaract-round-trip")
    def plain(body: (SparkSession, Path) => Unit): Unit = {
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      val s = SparkSession.builder().master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", dir.resolve("warehouse").toString).getOrCreate()
      s.sparkContext.setLogLevel("ERROR")
      try body(s, dir) finally s.stop()
    }
    plain(setup)
    val dry = dryRun(dir, confs)(job(_, dir))
    assert(dry.summary.get("mergeStatus").asText == "MERGED", dry.describe)
    assert(dry.statuses.forall(_.endsWith(" PASSED")), dry.describe)
    assert(ContractValidator.validate(dry.contract).errors.isEmpty, dry.describe)
    plain(between)
    enforce(dir, dry.yaml, confs)(again(_, dir))
    dry
  }

  private def orders(s: SparkSession, path: String, format: String = "parquet"): Unit =
    s.range(6).select(col("id"), (col("id") * 10).as("amount"), concat(lit("c"), col("id")).as("customer")).write.mode("overwrite").option("header", "true").format(format).save(path)

  private val nothing: (SparkSession, Path) => Unit = (_, _) => ()

  // ---- one location, several writes

  test("a location overwritten, then appended to") {
    roundTrip()((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      val o = s.read.parquet(s"$d/orders")
      o.filter(col("id") < 3).write.mode("overwrite").parquet(s"$d/out")
      o.filter(col("id") >= 3).write.mode("append").parquet(s"$d/out")
    }()
  }

  test("a location appended to from a different input each time") {
    roundTrip()((s, d) => List("us", "de", "fr").foreach(c => orders(s, s"$d/in/$c"))) { (s, d) =>
      List("us", "de", "fr").foreach(c => s.read.parquet(s"$d/in/$c").write.mode("append").parquet(s"$d/out"))
    }()
  }

  test("a location written with a column more the second time") {
    roundTrip()((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      val o = s.read.parquet(s"$d/orders")
      o.select("id").write.mode("overwrite").parquet(s"$d/out")
      o.select("amount", "id").write.mode("append").parquet(s"$d/out")
    }()
  }

  test("a location partitioned by one write and not by another") {
    roundTrip()((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      val o = s.read.parquet(s"$d/orders")
      o.write.mode("overwrite").partitionBy("customer").parquet(s"$d/out")
      o.write.mode("overwrite").parquet(s"$d/out")
    }()
  }

  private def deleteFolder(p: Path): Unit = { val all = Files.walk(p); try all.iterator.asScala.toList.reverse.foreach(Files.delete(_)) finally all.close() }

  test("a location a job reads before and after it changes its columns") {
    roundTrip()((s, d) => List("orders", "fresh").foreach(f => orders(s, s"$d/$f"))) { (s, d) =>
      s.read.parquet(s"$d/orders").groupBy("customer").count().write.mode("overwrite").parquet(s"$d/first")
      s.range(3).withColumn("customer", lit("c")).withColumn("region", lit("eu")).write.mode("overwrite").parquet(s"$d/orders")
      s.read.parquet(s"$d/orders").groupBy("region").count().write.mode("overwrite").parquet(s"$d/second")
    } { (s, d) =>
      // the data as a new day delivers it, put in place by another job
      val day = java.nio.file.Paths.get(s"$d/fresh")
      deleteFolder(java.nio.file.Paths.get(s"$d/orders")); Files.move(day, java.nio.file.Paths.get(s"$d/orders"))
      s.read.parquet(s"$d/orders").groupBy("customer").count().write.mode("overwrite").parquet(s"$d/first")
      s.range(3).withColumn("customer", lit("c")).withColumn("region", lit("eu")).write.mode("overwrite").parquet(s"$d/orders")
      s.read.parquet(s"$d/orders").groupBy("region").count().write.mode("overwrite").parquet(s"$d/second")
    }
  }

  test("one location read as two schemas in one write") {
    roundTrip()((s, d) => orders(s, s"$d/orders", "csv")) { (s, d) =>
      val ids = s.read.schema("id long").option("header", "true").csv(s"$d/orders")
      val all = s.read.schema("id long, amount long, customer string").option("header", "true").csv(s"$d/orders")
      all.join(ids, "id").write.mode("overwrite").parquet(s"$d/out")
    }()
  }

  // ---- the next day

  test("an output written to a partition's own folder, a new one each day") {
    def job(day: String)(s: SparkSession, d: Path): Unit = s.read.parquet(s"$d/orders").write.mode("overwrite").parquet(s"$d/out/dt=$day")
    roundTrip()((s, d) => orders(s, s"$d/orders"))(job("2026-12-31"))(job("2027-01-01"))
  }

  test("an input and an output in folders named for the day") {
    def job(day: String)(s: SparkSession, d: Path): Unit = s.read.parquet(s"$d/landing/$day").write.mode("overwrite").parquet(s"$d/exports/$day")
    roundTrip()((s, d) => List("2026-12-31", "2027-01-01").foreach(day => orders(s, s"$d/landing/$day")))(job("2026-12-31"))(job("2027-01-01"))
  }

  test("yesterday's folder compared with today's") {
    def job(before: String, day: String)(s: SparkSession, d: Path): Unit =
      s.read.parquet(s"$d/landing/$day").join(s.read.parquet(s"$d/landing/$before"), Seq("id"), "left_anti").write.mode("overwrite").parquet(s"$d/new/$day")
    roundTrip()((s, d) => List("20261230", "20261231", "20270101").foreach(day => orders(s, s"$d/landing/$day")))(job("20261230", "20261231"))(job("20261231", "20270101"))
  }

  test("two files of one folder that are two datasets, and a file named for the day") {
    def file(d: Path, name: String, text: String): Unit = { Files.createDirectories(d.resolve("in")); write(d.resolve(s"in/$name"), text) }
    def job(day: String)(s: SparkSession, d: Path): Unit = {
      val csv = s.read.option("header", "true").option("inferSchema", "true")
      csv.csv(s"$d/in/orders.csv").select("id", "customer").write.mode("overwrite").parquet(s"$d/orders")
      csv.csv(s"$d/in/customers.csv").join(csv.csv(s"$d/in/returns_$day.csv"), col("id") === col("who")).write.mode("overwrite").parquet(s"$d/returned")
      csv.csv(s"$d/in/returns_*.csv").groupBy("who").count().write.mode("overwrite").parquet(s"$d/all_returns")
      csv.csv(s"$d/eu/shop.csv").write.mode("overwrite").parquet(s"$d/one_shop")
      csv.csv(s"$d/eu/*.csv").write.mode("overwrite").parquet(s"$d/all_shops")
    }
    val dry = roundTrip() { (_, d) =>
      file(d, "orders.csv", "id,customer\n1,a\n"); file(d, "customers.csv", "id,name\na,Ann\n")
      List("20261230", "20261231", "20270101").foreach(day => file(d, s"returns_$day.csv", "who\na\n"))
      Files.createDirectories(d.resolve("eu")); write(d.resolve("eu/shop.csv"), "shop\ns\n"); write(d.resolve("eu/kiosk.csv"), "shop\nk\n")
    }(job("20261231"))(job("20270101"))
    val inputs = dry.contract.inputs.map(i => i.location.split("/").takeRight(2).mkString("/") -> i.schema.fields.map(f => s"${f.name} ${f.fieldType}")).toMap
    val folder = inputs.keys.find(_.endsWith("/eu")).getOrElse(fail(dry.describe))
    assert(inputs == Map("in/orders.csv" -> List("id integer", "customer string"), "in/customers.csv" -> List("id string", "name string"),
      "in/returns_{yyyyMMdd}.csv" -> List("who string"), "eu/shop.csv" -> List("shop string"), folder -> List("shop string")), dry.describe)
  }

  // ---- CSV

  test("a CSV with quoting turned off, split on Hive's control character") {
    roundTrip()((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      s.read.parquet(s"$d/orders").write.mode("overwrite").option("sep", "\u0001").option("quote", "").csv(s"$d/out")
      s.read.schema("id long, amount long, customer string").option("sep", "\u0001").option("quote", "\u0000").csv(s"$d/out").write.mode("overwrite").parquet(s"$d/back")
    }()
  }

  test("a CSV whose dates are written in a pattern only Spark's legacy parser reads") {
    roundTrip("spark.sql.legacy.timeParserPolicy" -> "LEGACY")((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      s.read.parquet(s"$d/orders").withColumn("day", lit("2026-12-31").cast("date"))
        .write.mode("overwrite").option("dateFormat", "EEE, d MMM yyyy u").option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSZZ").csv(s"$d/out")
    }()
  }

  test("a CSV with a separator of two characters and markers YAML gives a meaning to") {
    roundTrip()((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      s.read.parquet(s"$d/orders").write.mode("overwrite").option("sep", "||").option("nullValue", "null").option("escape", "'").csv(s"$d/out")
      s.read.parquet(s"$d/orders").write.mode("overwrite").option("sep", "\t").option("nullValue", "~").option("header", "true").csv(s"$d/out2")
    }()
  }

  // ---- names YAML or a path gives a meaning to

  private val awkward = List("order id", "a.b", "on", "No", "null", "~", "123", "1e5", "1_000", "0x1F", "12:30:45", "2026-12-31", "na\u00efve", "\u540d\u524d", "x: y", "#c", "- d",
    "it's", "say \"hi\"", "back\\slash", "a\u0001b", "tab\tbed", "two\nlines", " padded ", "{brace}", "[bracket]", "*star", "&amp", "!bang", "%pct", "@at", "`tick`", "\ud83d\ude00", "x" * 200)

  test("column names YAML would read as something else") {
    roundTrip()(nothing) { (s, d) =>
      s.range(2).select(awkward.map(n => col("id").as(n)): _*).write.mode("overwrite").json(s"$d/out")
    }()
  }

  test("locations with spaces, quotes and YAML's own characters") {
    roundTrip()((s, d) => orders(s, s"$d/in put/it's here #1")) { (s, d) =>
      s.read.parquet(s"$d/in put/it's here #1").write.mode("overwrite").parquet(s"$d/- out & co/x @y, z")
    }()
  }

  test("contract metadata YAML would read as something else") {
    val dry = roundTrip("spark.invaract.contract.metadata.version" -> "1.10", "spark.invaract.contract.metadata.enabled" -> "yes", "spark.invaract.contract.metadata.since" -> "2026-12-31",
      "spark.invaract.contract.metadata.note" -> "a: b\nc \u0007")(nothing)((s, d) => s.range(2).write.mode("overwrite").parquet(s"$d/out"))()
    assert(dry.contract.extensions == Map("version" -> "1.10", "enabled" -> "yes", "since" -> "2026-12-31", "note" -> "a: b\nc \u0007"))
  }

  // ---- types

  test("every kind of column type") {
    roundTrip()(nothing) { (s, d) =>
      s.sql(
        """select cast(1 as tinyint) a, cast(1 as smallint) b, 1 c, 1L d, cast(1 as float) e, 1.5d f, cast(1.5 as decimal(38,10)) g, true h, 'x' i, cast('x' as binary) j,
          |  current_date() k, current_timestamp() l, cast(current_timestamp() as timestamp_ntz) m, array(1, null) n, map('k', array(struct(1 as `odd name`, 'z' as y))) o,
          |  struct(struct(1 as deep) as s, array(1.5) as t) p, interval '1' day q, interval '2' year r, cast('x' as varchar(10)) v, cast('x' as char(3)) w""".stripMargin)
        .write.mode("overwrite").parquet(s"$d/out")
      s.read.parquet(s"$d/out").write.mode("overwrite").parquet(s"$d/copy")
    }()
  }

  // ---- catalog tables

  test("tables created, rebuilt, inserted into and partitioned") {
    def job(s: SparkSession, d: Path): Unit = {
      s.sql("create table if not exists gold (id bigint, amount bigint, customer varchar(20)) using parquet partitioned by (customer)")
      s.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
      s.read.parquet(s"$d/orders").write.mode("overwrite").insertInto("gold")
      s.read.parquet(s"$d/orders").filter("id > 2").write.mode("append").insertInto("gold")
      s.sql("drop table if exists silver")
      s.table("gold").write.saveAsTable("silver")
      s.sql("drop table if exists bronze")
      s.sql("create table bronze using orc as select customer, count(*) n from silver group by customer")
      s.sql("insert into bronze select customer, 1L from silver")
    }
    roundTrip("spark.sql.catalogImplementation" -> "in-memory")((s, d) => orders(s, s"$d/orders"))(job) { (s, d) =>
      // the in-memory catalog went with the first session, and left its tables' folders
      deleteFolder(d.resolve("warehouse"))
      job(s, d)
    }
  }

  // ---- what the code guarantees

  test("the rules a job's code guarantees, in the contract it is then held to") {
    val dry = roundTrip("spark.invaract.guaranteedRules" -> "true")((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      val o = s.read.parquet(s"$d/orders")
      o.filter("amount >= 0 and customer is not null").withColumn("source", lit("https://host/x?token=abc")).write.mode("overwrite").parquet(s"$d/out")
      o.groupBy("customer").agg(sum("amount").as("total")).withColumn("kind", when(col("total") > 5, "a\u0001").otherwise("no")).write.mode("overwrite").parquet(s"$d/totals")
      o.filter("amount >= 10").write.mode("overwrite").parquet(s"$d/twice")
      o.filter("amount >= 20").write.mode("overwrite").parquet(s"$d/twice")
    }()
    assert(dry.contract.outputs.exists(_.schema.fields.exists(_.constraints.nonEmpty)), dry.yaml)
  }

  // ---- what the calendar, the data and the job's own growth change from one run to the next

  test("folders named as schedulers and exporters name them, across new year") {
    val runs = List("2026/12/31" -> "2027/1/1", "2026-12-25_2026-12-31" -> "2026-12-26_2027-01-01", "2026Q4" -> "2027Q1", "build=871" -> "build=872", "31Dec2026" -> "01Jan2027")
    val dry = roundTrip()((s, d) => runs.foreach { case (one, two) => orders(s, s"$d/in/$one"); orders(s, s"$d/in/$two") }) { (s, d) =>
      runs.foreach { case (one, _) => s.read.parquet(s"$d/in/$one").write.mode("overwrite").parquet(s"$d/out/$one") }
    } { (s, d) => runs.foreach { case (_, two) => s.read.parquet(s"$d/in/$two").write.mode("overwrite").parquet(s"$d/out/$two") } }
    assert(dry.contract.outputs.map(_.location.replaceAll(".*/out/", "")) == List("{yyyy}/{M}/{d}", "{yyyy-MM-dd}_{yyyy-MM-dd}", "{yyyy}Q{number}", "build={number}", "{number}{any}{yyyy}"))
  }

  test("one write a tenant, and a tenant more the next day") {
    def job(tenants: String*)(s: SparkSession, d: Path): Unit =
      tenants.foreach(t => s.read.parquet(s"$d/orders").filter(col("customer") =!= t).write.mode("overwrite").parquet(s"$d/out/tenant=$t"))
    val dry = roundTrip()((s, d) => orders(s, s"$d/orders"))(job("acme", "bolt"))(job("acme", "bolt", "core"))
    assert(dry.contract.outputs.map(_.location.replaceAll(".*/out/", "")) == List("tenant={any}"))
  }

  test("a table that gains a column, changed again the next day when it has it; a column the code leaves empty") {
    val dry = roundTrip(delta: _*)((s, d) => orders(s, s"$d/orders")) { (s, d) =>
      val o = s.read.parquet(s"$d/orders")
      o.write.format("delta").mode("append").save(s"$d/table")
      s.sql(s"update delta.`$d/table` set amount = 0 where id = 1")
      o.withColumn("more", lit(1)).write.format("delta").mode("append").option("mergeSchema", "true").save(s"$d/table")
      o.withColumn("reserved", lit(null)).write.mode("overwrite").json(s"$d/json")
    }()
    val more = dry.contract.outputs.head.schema.fields.find(_.name == "more").get
    assert(!more.required && more.nullable)
    assert(dry.contract.outputs.last.schema.fields.last.fieldType == "void")
  }

  test("a query that names the day it asks for, and a window of days that reaches over the month's end") {
    val db = s"jdbc:h2:mem:trip${System.nanoTime};DB_CLOSE_DELAY=-1"
    def job(day: String, window: String*)(s: SparkSession, d: Path): Unit = {
      s.read.format("jdbc").option("url", db).option("dbtable", s"(select * from ORDERS where DT = '$day') q").load().write.mode("overwrite").parquet(s"$d/asked")
      s.read.option("basePath", s"$d/in").parquet(window.map(w => s"$d/in/dt=$w"): _*).write.mode("overwrite").parquet(s"$d/window")
    }
    roundTrip() { (s, d) =>
      val c = java.sql.DriverManager.getConnection(db)
      try c.createStatement.execute("create table ORDERS(ID bigint, DT varchar(10))") finally c.close()
      List("2026-12-31", "2027-01-01").foreach(w => orders(s, s"$d/in/dt=$w"))
    }(job("2026-12-31", "2026-12-31"))(job("2027-01-01", "2026-12-31", "2027-01-01"))
  }

  // ---- the rest

  test("several sources in several formats, filtered by a third, through a cache, a checkpoint and a stream") {
    roundTrip() { (s, d) =>
      orders(s, s"$d/orders")
      orders(s, s"$d/orders_json", "json")
      orders(s, s"$d/orders_orc", "orc")
    } { (s, d) =>
      s.sparkContext.setCheckpointDir(s"$d/checkpoints")
      val blocked = s.read.orc(s"$d/orders_orc").select("customer")
      val union = s.read.parquet(s"$d/orders").unionByName(s.read.schema("id long, amount long, customer string").json(s"$d/orders_json")).cache()
      val kept = union.join(blocked, Seq("customer"), "left_semi").checkpoint()
      kept.write.mode("overwrite").json(s"$d/out")
      kept.selectExpr("to_json(struct(*)) as value").write.mode("overwrite").text(s"$d/text")
      val q = s.readStream.schema("id long, amount long, customer string").parquet(s"$d/orders").writeStream.format("parquet")
        .option("checkpointLocation", s"$d/stream-state-${System.nanoTime}").option("path", s"$d/streamed").trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow()).start()
      q.awaitTermination()
    }()
  }

  // ---- what upstream may drop

  private val delta = Seq("spark.sql.extensions" -> s"io.delta.sql.DeltaSparkSessionExtension,${classOf[InvaractSparkSessionExtension].getName}",
    "spark.sql.catalog.spark_catalog" -> "org.apache.spark.sql.delta.catalog.DeltaCatalog")

  /** The columns each input of `contract` requires, by its folder's name. */
  private def needed(contract: Contract): Map[String, String] =
    contract.inputs.map(i => i.location.split('/').last -> i.schema.fields.filter(_.required).map(_.name).sorted.mkString(" ")).toMap

  private def wide(s: SparkSession, path: String, without: String*): Unit =
    s.range(6).selectExpr("id", "id as a", "id as b", "id as c", "id as d", "id as e", "id as unused", "array(id) as list", "struct(id as x, id as y) as st").drop(without: _*)
      .write.mode("overwrite").parquet(path)

  test("an input requires the columns the job uses, and no others, however it uses them") {
    import org.apache.spark.sql.expressions.Window
    // each write's name, what it does, and the columns of each input it needs
    val jobs: List[(String, Map[String, String], (SparkSession, String => org.apache.spark.sql.DataFrame) => org.apache.spark.sql.DataFrame)] = List(
      ("copied", Map("t" -> "a b c d e id list st unused"), (_, in) => in("t")),
      ("selected", Map("t" -> "a"), (_, in) => in("t").select("a")),
      ("filtered", Map("t" -> "a b"), (_, in) => in("t").filter("b > 1").select("a")),
      ("sorted", Map("t" -> "a c"), (_, in) => in("t").sort("c").limit(2).select("a")),
      ("latest", Map("t" -> "a b c"), (_, in) => in("t").withColumn("rn", row_number().over(Window.partitionBy("b").orderBy("c"))).filter("rn = 1").select("a")),
      ("summed", Map("t" -> "a b"), (_, in) => in("t").groupBy("b").agg(sum("a").as("s")).drop("b")),
      ("deduplicated", Map("t" -> "a c"), (_, in) => in("t").dropDuplicates("c").select("a")),
      ("exploded", Map("t" -> "a list"), (_, in) => in("t").select(col("a"), explode(col("list")).as("x")).select("a")),
      ("inside", Map("t" -> "st"), (_, in) => in("t").select("st.x")),
      ("either", Map("t" -> "a b"), (_, in) => in("t").select(when(col("b") > 1, col("a")).otherwise(0).as("z"))),
      ("computed", Map("t" -> "a"), (_, in) => in("t").select(udf((x: Long) => x + 1).apply(col("a")).as("z"))),
      ("joined", Map("t" -> "a c", "u" -> "b d"), (_, in) => in("t").as("t").join(in("u").as("u"), col("t.a") === col("u.b")).select("t.c", "u.d")),
      ("twice", Map("t" -> "a b c"), (_, in) => in("t").as("l").join(in("t").as("r"), col("l.a") === col("r.b")).select("l.c")),
      ("together", Map("t" -> "a", "u" -> "a"), (_, in) => in("t").union(in("u")).select("a")),
      ("except", Map("t" -> "a b", "u" -> "c d"), (_, in) => in("t").select("a", "b").except(in("u").select("c", "d"))),
      ("asked", Map("t" -> "a c d e", "u" -> "b c d"), { (s, in) =>
        in("t").createOrReplaceTempView("t"); in("u").createOrReplaceTempView("u")
        s.sql("select a from t where c in (select b from u) and d <= (select max(c) from u) and exists (select 1 from u where u.d = t.e)")
      }),
      ("paths", Map("t" -> "a b", "u" -> "a b"), (s, in) => s.read.parquet(in("t").inputFiles.head.replaceAll("/[^/]*$", ""), in("u").inputFiles.head.replaceAll("/[^/]*$", "")).filter("b > 0").select("a")),
      ("cached", Map("t" -> "a b"), (_, in) => in("t").cache().filter("b > 0").select("a")),
      ("checkpointed", Map("t" -> "a b"), (_, in) => in("t").filter("b > 0").checkpoint().select("a")),
      ("pivoted", Map("t" -> "a b c"), (_, in) => in("t").groupBy("a").pivot("b", Seq(1, 2)).sum("c")),
      ("cubed", Map("t" -> "a b c"), (_, in) => in("t").cube("a", "b").agg(sum("c").as("s")).select("s")),
      ("unpivoted", Map("t" -> "a b id"), (_, in) => in("t").unpivot(Array(col("id")), Array(col("a"), col("b")), "k", "v"))
    )
    val dry = roundTrip()((s, d) => Seq("t", "u").foreach(n => wide(s, s"$d/$n"))) { (s, d) =>
      s.sparkContext.setCheckpointDir(s"$d/checkpoints")
      jobs.foreach { case (name, _, of) => of(s, n => s.read.parquet(s"$d/$n")).write.mode("overwrite").parquet(s"$d/out_$name") }
      s.readStream.schema(s.read.parquet(s"$d/t").schema).parquet(s"$d/t").filter("b > 0").select("a").writeStream.format("parquet")
        .option("checkpointLocation", s"$d/state-${System.nanoTime}").option("path", s"$d/out_streamed").trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow()).start().awaitTermination()
    }()
    val drafts = dry.writes.map(w => ContractParser.parse(w.get("contractYaml").asText))
    val found = drafts.map(d => d.outputs.head.location.replaceAll(".*/out_", "") -> needed(d)).toMap
    (("streamed", Map("t" -> "a b")) :: jobs.map(j => j._1 -> j._2)).foreach { case (name, of) => assert(found(name) == of, name) }
    // the job's own contract requires what any of its writes does
    assert(needed(dry.contract) == Map("t" -> "a b c d e id list st unused", "u" -> "a b c d"))
  }

  test("upstream drops the columns a job does not use, of tables it joins and merges from, and the job's contract still passes") {
    def merge(s: SparkSession, target: String): Unit =
      s.sql(s"merge into $target x using source on x.a = source.b when matched and source.d > 1 then update set c = source.c when not matched then insert (a, b, c) values (source.a, 1, 2)")
    def job(s: SparkSession, d: Path): Unit = {
      s.read.parquet(s"$d/t").select("a", "b", "c").write.format("delta").mode("overwrite").save(s"$d/target")
      s.read.parquet(s"$d/source").createOrReplaceTempView("source")
      merge(s, s"delta.`$d/target`")
      s.sql(s"update delta.`$d/target` set c = 0 where b = 1")
      s.read.parquet(s"$d/t").join(s.read.parquet(s"$d/names"), Seq("id")).select("a", "e").drop("e").write.mode("overwrite").parquet(s"$d/joined")
    }
    def names(s: SparkSession, d: Path, columns: String*): Unit = s.range(6).selectExpr("id" +: columns: _*).write.mode("overwrite").parquet(s"$d/names")
    val dry = upstreamChanges(delta: _*) { (s, d) => wide(s, s"$d/t"); wide(s, s"$d/source"); names(s, d, "id as name") }(job) { (s, d) =>
      wide(s, s"$d/t", "unused", "list", "d"); wide(s, s"$d/source", "unused", "st", "e", "id"); names(s, d, "'x' as other")
    }()
    assert(needed(dry.contract) - "target" == Map("t" -> "a b c id", "source" -> "a b c d", "names" -> "id"))

    val iceberg = Files.createTempDirectory("invaract-round-trip-iceberg")
    val catalog = Seq("spark.sql.catalog.local" -> "org.apache.iceberg.spark.SparkCatalog", "spark.sql.catalog.local.type" -> "hadoop", "spark.sql.catalog.local.warehouse" -> s"$iceberg",
      "spark.sql.extensions" -> s"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,${classOf[InvaractSparkSessionExtension].getName}")
    val merged = upstreamChanges(catalog: _*)((s, d) => wide(s, s"$d/source")) { (s, d) =>
      s.sql("create table if not exists local.db.target (a bigint, b bigint, c bigint) using iceberg")
      s.read.parquet(s"$d/source").createOrReplaceTempView("source")
      merge(s, "local.db.target")
    }((s, d) => wide(s, s"$d/source", "unused", "st", "e", "id"))()
    assert(needed(merged.contract).get("source").contains("a b c d"), merged.describe)
  }

  test("upstream drops a column the job does use, and the contract refuses the write") {
    def refusal(drop: String): String = intercept[org.scalatest.exceptions.TestFailedException] {
      // (an output never written would end the process, and this is the tests')
      upstreamChanges("spark.invaract.failOnMissingOutput" -> "false")((s, d) => wide(s, s"$d/t"))((s, d) => s.read.parquet(s"$d/t").drop("unused").write.mode("overwrite").parquet(s"$d/o"))((s, d) => wide(s, s"$d/t", drop))()
    }.getMessage
    assert(refusal("d").contains("required field 'd' is absent from the actual INPUT schema"))
  }
}
