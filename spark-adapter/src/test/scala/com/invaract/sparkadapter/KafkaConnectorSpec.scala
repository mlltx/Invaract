// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.{Contract, ContractParser}
import com.invaract.ir
import com.invaract.verification.{ContractViolationException, VerificationOptions, ViolationType}
import com.invaract.verification.notification.{ContractValidationEvent, TestNotificationSink}
import com.invaract.verification.openlineage.OpenLineageNaming
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** Kafka topics, read and written through Spark's Kafka connector against a real broker in this process
  * (`KafkaTestBroker`, standing in for the connector's own test broker): each topic is its own dataset, `<servers>/<topic>`, format
  * `kafka` (`KafkaSupport`), on the batch and the streaming side, for enforcement and lineage alike
  * (docs/LINEAGE_PRODUCTION_PLAN.md, item 1). Before, every Kafka read was one dataset and every Kafka write another. */
class KafkaConnectorSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var broker: KafkaTestBroker = _
  private var spark: SparkSession = _
  private def servers = broker.brokerAddress
  private def at(topic: String) = s"$servers/$topic"

  /** The check rule the session runs now: nothing between tests, so set-up is no part of a job under test. */
  @volatile private var rule: LogicalPlan => Unit = (_: LogicalPlan) => ()
  private val captured = new java.util.concurrent.ConcurrentLinkedQueue[LogicalPlan]()

  override def beforeAll(): Unit = {
    broker = new KafkaTestBroker()
    broker.setup()
    Seq("orders", "returns", "out", "elsewhere").foreach(broker.createTopic(_, 1))
    broker.sendMessages("orders", Array("""{"id":1,"amount":10}""", """{"id":2,"amount":20}"""))
    broker.sendMessages("returns", Array("""{"id":3,"amount":30}"""))
    spark = SparkSession.builder().master("local[2]").appName("KafkaConnectorSpec")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
      .withExtensions(_.injectCheckRule(_ => (p: LogicalPlan) => { captured.add(p); rule(p) }))
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
    if (broker != null) broker.teardown()
    captured.clear() // held until the last suite has run otherwise (ConnectorSpecBase)
  }

  private def read(options: (String, String)*): DataFrame =
    spark.read.format("kafka").option("kafka.bootstrap.servers", servers).options(options.toMap).load()

  private def reads(p: ir.Plan): List[String] = p match {
    case r: ir.Read => List(r.dataset.location)
    case other      => other.children.flatMap(reads)
  }

  /** The writes `body` makes, as Invaract sees them, every check rule off. */
  private def writesOf(body: => Unit): List[(LogicalPlan, WriteCommandInfo)] = {
    rule = (_: LogicalPlan) => (); captured.clear()
    scala.util.Try(body)
    import scala.collection.JavaConverters._
    captured.asScala.toList.flatMap(p => WriteCommandSupport.combined.lift(p).map(p -> _))
  }

  private def contract(input: String, output: String, outputFormat: String = "kafka"): Contract = ContractParser.parse(
    s"""id: kafka_job
       |version: "1.0.0"
       |inputs:
       |  - { name: orders, location: $input, format: kafka }
       |outputs:
       |  - { name: out, location: $output, format: $outputFormat }
       |""".stripMargin)

  private def enforcing[T](c: Contract, sink: TestNotificationSink = new TestNotificationSink)(body: => T): T = {
    val installed = ContractEnforcementRule.forContract(c, VerificationOptions(), sink)(spark)
    rule = installed
    try body finally rule = (_: LogicalPlan) => ()
  }

  private def violationOf(e: Throwable): Option[ContractViolationException] =
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collectFirst { case c: ContractViolationException => c }

  // --- where a topic is ------------------------------------------------------------------------------------------------

  test("a topic's location is its servers and its name, as Beam's adapter locates it") {
    assert(KafkaSupport.location(Some("b1:9092,b2:9092"), "orders") == "b1:9092,b2:9092/orders")
    assert(KafkaSupport.location(None, "orders") == "orders")
  }

  test("a read's topics: subscribe's, else assign's, else subscribePattern's pattern") {
    def topics(options: (String, String)*) = KafkaSupport.topicsOf((k: String) => options.toMap.get(k))
    assert(topics("subscribe" -> " orders , returns,,") == List("orders", "returns"), "each topic once, trimmed")
    assert(topics("assign" -> """{"orders":[0,1], "returns" : [0]}""") == List("orders", "returns"))
    assert(topics("subscribePattern" -> " orders-.* ") == List("orders-.*"))
    assert(topics("subscribe" -> "a", "assign" -> """{"b":[0]}""", "subscribePattern" -> "c") == List("a"))
    assert(topics("assign" -> """{"b":[0]}""", "subscribePattern" -> "c") == List("b"))
    assert(topics() == Nil)
    assert(KafkaSupport.assignedTopics("""{"a":[0],"a":[1]}""") == List("a"), "a topic named twice is one topic")
  }

  test("a write's location: its topic option; with none, a place no contract declares, and why") {
    def write(options: (String, String)*) = KafkaSupport.writeLocation((k: String) => options.toMap.get(k))
    assert(write("kafka.bootstrap.servers" -> "b:1", "topic" -> "out") == (("b:1/out", None)))
    val (location, problem) = write("kafka.bootstrap.servers" -> "b:1")
    assert(location == s"b:1/${KafkaSupport.PerRowTopic}" && problem.exists(_.contains("'topic' option")))
  }

  test("a stream's source is located by its options only when it is Kafka's") {
    val options = Map("subscribe" -> "orders", "kafka.bootstrap.servers" -> "b:1")
    assert(KafkaSupport.streamSourceLocations("kafka", options.get) == Some(List("b:1/orders")))
    assert(KafkaSupport.streamSourceLocations("KAFKA", options.get) == Some(List("b:1/orders")))
    assert(KafkaSupport.streamSourceLocations("rate", options.get).isEmpty)
    assert(KafkaSupport.streamSourceLocations("kafka", Map.empty[String, String].get).isEmpty, "no topic: not located")
    assert(KafkaSupport.relationLocations("not a relation").isEmpty && KafkaSupport.microBatchLocations("not a stream").isEmpty)
    assert(!KafkaSupport.isSinkTable("a string") && KafkaSupport.topicsOf("not a strategy": AnyRef).isEmpty)
  }

  // --- batch ------------------------------------------------------------------------------------------------------------

  test("a batch read reads each topic it subscribes to, as format kafka; a write writes its topic") {
    val written = writesOf(read("subscribe" -> "orders,returns").select("key", "value").write.format("kafka")
      .option("kafka.bootstrap.servers", servers).option("topic", "out").save())
    val (plan, info) = written.head
    assert(info.location == at("out") && info.format.contains("kafka") && info.diagnostic.isEmpty)
    assert(reads(SparkPlanAdapter.translate(plan).plan).toSet == Set(at("orders"), at("returns")))
    val relation = info.query.collectFirst { case lr: org.apache.spark.sql.execution.datasources.LogicalRelation => lr }.get
    assert(SparkPlanAdapter.readFormatOf(relation).contains("kafka"))
    assert(SparkPlanAdapter.locationOf(relation) == at("orders"))
    val assigned = writesOf(read("assign" -> """{"returns":[0]}""").write.mode("overwrite").parquet(Files.createTempDirectory("k").toString))
    assert(reads(SparkPlanAdapter.translate(assigned.head._1).plan) == List(at("returns")))
    val pattern = writesOf(read("subscribePattern" -> "ord.*").write.mode("overwrite").parquet(Files.createTempDirectory("k").toString))
    assert(reads(SparkPlanAdapter.translate(pattern.head._1).plan) == List(at("ord.*")), "a pattern, as the job wrote it")
  }

  // Kafka's record compression runs in kafka-clients on libraries this build pins (the at.yawk.lz4 fork, zstd-jni,
  // snappy-java; docs/CVE_REMEDIATION.md 7ae): the producer compresses each batch, the broker validates it, the consumer
  // decompresses it. Nothing else here compresses a record, so a pin kafka-clients could not use would pass every other
  // test.
  test("a write compressed with each codec Kafka offers reads back whole, and is checked as any other write") {
    val sent = read("subscribe" -> "orders").select(col("value").cast("string")).collect().map(_.getString(0)).sorted
    assert(sent.length == 2)
    Seq("gzip", "snappy", "lz4", "zstd").foreach { codec =>
      val topic = s"compressed-$codec"
      broker.createTopic(topic, 1)
      enforcing(contract("orders", at(topic))) {
        read("subscribe" -> "orders").select("key", "value").write.format("kafka")
          .option("kafka.bootstrap.servers", servers).option("kafka.compression.type", codec).option("topic", topic).save()
      }
      val back = read("subscribe" -> topic).select(col("value").cast("string")).collect().map(_.getString(0)).sorted
      assert(back.toSeq == sent.toSeq, codec)
    }
    // the option reaches the producer: a codec Kafka does not know fails the write instead of being ignored
    broker.createTopic("compressed-none", 1)
    assert(scala.util.Try(read("subscribe" -> "orders").select("value").write.format("kafka")
      .option("kafka.bootstrap.servers", servers).option("kafka.compression.type", "no-such-codec")
      .option("topic", "compressed-none").save()).isFailure)
  }

  test("PASS: a contract that declares the topics, by name alone or with their servers") {
    enforcing(contract("orders", at("out"))) {
      read("subscribe" -> "orders").select("key", "value").write.format("kafka")
        .option("kafka.bootstrap.servers", servers).option("topic", "out").save()
    }
  }

  test("FAIL: a write to a topic the contract does not declare is refused, naming the topic") {
    val failure = scala.util.Try(enforcing(contract("orders", "out")) {
      read("subscribe" -> "orders").select("key", "value").write.format("kafka")
        .option("kafka.bootstrap.servers", servers).option("topic", "elsewhere").save()
    }).failed.toOption
    val v = failure.flatMap(violationOf).getOrElse(fail(s"expected a contract violation, got $failure"))
    assert(v.result.violations.map(_.violationType).contains(ViolationType.OutputLocationMismatch))
    assert(v.result.violations.exists(_.message.contains(at("elsewhere"))))
  }

  test("FAIL: a write whose rows choose their topic is refused: no contract can say where it lands") {
    val failure = scala.util.Try(enforcing(contract("orders", "out")) {
      read("subscribe" -> "orders").select(col("value"), lit("out").as("topic")).write.format("kafka")
        .option("kafka.bootstrap.servers", servers).save()
    }).failed.toOption
    assert(failure.flatMap(violationOf).isDefined, s"expected a contract violation, got $failure")
  }

  test("FAIL: reading a topic the contract does not declare is reported as the input it is not") {
    val failure = scala.util.Try(enforcing(contract("returns", "out")) {
      read("subscribe" -> "orders").select("key", "value").write.format("kafka")
        .option("kafka.bootstrap.servers", servers).option("topic", "out").save()
    }).failed.toOption
    val v = failure.flatMap(violationOf).getOrElse(fail(s"expected a contract violation, got $failure"))
    assert(v.result.violations.map(_.violationType).contains(ViolationType.MissingInput))
  }

  test("lineage: a column parsed out of a message's value comes from the topic's value; the topic is named kafka://") {
    val sink = new TestNotificationSink
    val out = Files.createTempDirectory("kafka-lineage").resolve("out").toString
    val parquetContract = ContractParser.parse(
      s"""id: kafka_lineage
         |version: "1.0.0"
         |inputs:
         |  - { name: orders, location: orders, format: kafka }
         |outputs:
         |  - { name: out, location: $out }
         |""".stripMargin)
    enforcing(parquetContract, sink) {
      read("subscribe" -> "orders").select(get_json_object(col("value").cast("string"), "$.amount").as("amount"))
        .write.mode("overwrite").parquet(out)
    }
    val lineage = sink.events.collectFirst { case e: ContractValidationEvent if e.lineage.isDefined => e.lineage.get }.get
    val input = lineage.inputs.find(_.location == at("orders")).getOrElse(fail(s"no orders input: ${lineage.inputs}"))
    assert(input.format.contains("kafka"))
    assert(OpenLineageNaming.dataset(input.location, None, "/", input.format) == com.invaract.verification.openlineage.DatasetId(s"kafka://$servers", "orders"))
    assert(lineage.columnLineage.filter(_.field.contains("amount")).map(e => e.source.location -> e.source.field).toSet == Set(at("orders") -> "value"))
  }

  // --- streaming --------------------------------------------------------------------------------------------------------

  private def stream(topic: String, checkpoint: String): Option[Throwable] = {
    val q = spark.readStream.format("kafka").option("kafka.bootstrap.servers", servers).option("subscribe", "orders")
      .option("startingOffsets", "earliest").load().select("key", "value")
      .writeStream.format("kafka").option("kafka.bootstrap.servers", servers).option("topic", topic)
      .option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow()).start()
    try { q.awaitTermination(); None } catch { case e: Throwable => Some(e) }
  }

  test("a stream from Kafka reads its topics; a stream into Kafka is checked per micro-batch, at its topic") {
    val checkpoint = Files.createTempDirectory("kafka-cp").toString
    val written = writesOf(stream("out", checkpoint))
    assert(written.map(_._1.getClass.getSimpleName) == List("WriteToMicroBatchDataSource"), "the stream itself is no write")
    val (plan, info) = written.head
    assert(info.location == at("out") && info.format.contains("kafka") && info.saveMode.contains("append"))
    assert(reads(SparkPlanAdapter.translate(plan).plan) == List(at("orders")), "the micro-batch reads the topic")
    import scala.collection.JavaConverters._
    val started = captured.asScala.collectFirst { case ws: org.apache.spark.sql.catalyst.streaming.WriteToStream => ws }.get
    assert(WriteCommandSupport.isCheckedPerBatch(started) && !WriteCommandSupport.isForeachBatch(started))
    assert(reads(SparkPlanAdapter.translate(started.inputQuery).plan) == List(at("orders")), "the stream's source too")
  }

  test("a foreachBatch stream from Kafka: each batch's write reads the topic, which a contract can declare") {
    val out = Files.createTempDirectory("kafka-fb").resolve("out").toString
    def run(input: String): Option[Throwable] = enforcing(contract(input, out, "parquet")) {
      val q = spark.readStream.format("kafka").option("kafka.bootstrap.servers", servers).option("subscribe", "orders")
        .option("startingOffsets", "earliest").load().select("key", "value")
        .writeStream.foreachBatch((batch: DataFrame, _: Long) => batch.write.mode("append").parquet(out))
        .option("checkpointLocation", Files.createTempDirectory("kafka-cp").toString).trigger(Trigger.AvailableNow()).start()
      try { q.awaitTermination(); None } catch { case e: Throwable => Some(e) }
    }
    assert(run("orders").isEmpty, "the topic it reads is the declared input")
    val v = run("returns").flatMap(violationOf).getOrElse(fail("expected a contract violation"))
    assert(v.result.violations.map(_.violationType).contains(ViolationType.MissingInput))
  }

  test("a stream into Kafka is reported as it runs at its topic, from the stream's options (StreamingProgressReporter)") {
    val sink = new TestNotificationSink
    val reporter = new StreamingProgressReporter(spark, sink, None, 0L)
    spark.streams.addListener(reporter)
    try stream("out", Files.createTempDirectory("kafka-cp").toString)
    finally spark.streams.removeListener(reporter)
    val deadline = System.currentTimeMillis() + 20000
    while (sink.events.isEmpty && System.currentTimeMillis() < deadline) Thread.sleep(200)
    val reported = sink.events.collect { case w: com.invaract.verification.notification.WriteEvent => w }
    assert(reported.nonEmpty && reported.forall(w => w.location == at("out") && w.format.contains("kafka")), reported)
    assert(reported.flatMap(_.rowCount).sum == 2L, "the two orders")
  }

  test("PASS and FAIL: a stream into Kafka under a contract, to its declared topic and to another") {
    assert(enforcing(contract("orders", "out"))(stream("out", Files.createTempDirectory("kafka-cp").toString)).isEmpty)
    val failure = enforcing(contract("orders", "out"))(stream("elsewhere", Files.createTempDirectory("kafka-cp").toString))
    val v = failure.flatMap(violationOf).getOrElse(fail(s"expected a contract violation, got $failure"))
    assert(v.result.violations.map(_.violationType).contains(ViolationType.OutputLocationMismatch))
  }
}
