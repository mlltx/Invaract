// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import com.invaract.verification.{ConfigSource, ContractViolationException, InvaractConf, ViolationType}
import com.invaract.verification.notification.{ContractInferenceEvent, ContractValidationEvent, DryRunSummaryEvent, InferenceStatus, MergeStatus, NotificationEvent, NotificationSink, SelfCheckStatus}
import org.apache.avro.generic.GenericRecord
import org.apache.beam.sdk.{Pipeline, PipelineResult, PipelineRunner}
import org.apache.beam.sdk.io.{FileIO, GenerateSequence, TextIO}
import org.apache.beam.sdk.io.parquet.ParquetIO
import org.apache.beam.sdk.options.PipelineOptionsFactory
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder
import org.apache.beam.sdk.transforms.{Create, DoFn, MapElements, ParDo, SerializableFunction}
import org.apache.beam.sdk.values.TypeDescriptor
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.mutable.ListBuffer

/** The check itself: what it does with a pipeline whose writes it can and cannot verify, in enforcement and in dry-run mode. */
class BeamCheckSpec extends AnyFunSuite {
  import ExampleJob.OrdersSchema

  private class Capture extends NotificationSink {
    val events = ListBuffer.empty[NotificationEvent]
    var flushedAfter = -1
    override def publish(event: NotificationEvent): Unit = events += event
    override def flush(timeoutMs: Long): Unit = flushedAfter = events.size
  }

  private def pipeline: Pipeline = Pipeline.create(PipelineOptionsFactory.create())

  /** A Windows drive (`D:`) taken off the paths in `text`: a text write's prefix is made absolute, with the drive on Windows. */
  private def withoutDrive(text: String): String = text.replaceAll("(?<![A-Za-z])[A-Za-z]:(?=/)", "")

  private def ordersToParquet(p: Pipeline, dir: String = "/data/out/report"): Unit =
    p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))
      .apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to(dir))

  private def stringsToText(p: Pipeline): Unit =
    p.apply("Lines", Create.of("a", "b")).apply("WriteLines", TextIO.write().to("/data/out/lines"))

  // --- enforcement ---

  test("a write whose data exposes no schema is refused as unverifiable, naming the write, and the refusal is published") {
    val capture = new Capture
    val check = InvaractBeam.enforce(ExampleJob.contract("out/lines"), sink = Some(capture))
    val p = pipeline
    stringsToText(p)
    val e = intercept[ContractViolationException](check.verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(e.result.violations.head.message.contains("/data/out/lines"))
    assert(capture.events.collect { case v: ContractValidationEvent => v.status } == List("FAILED"))
    assert(capture.flushedAfter == 1, "a refusal is likely to end the program: its event is delivered first")
  }

  test("a pipeline let through does not wait for its events; the end of the run does, after the sink has ended it") {
    var ended = false
    var flushedOnceEnded = false
    val capture = new Capture {
      override def endRun(job: Option[com.invaract.verification.notification.JobInfo]): Unit = ended = true
      override def flush(timeoutMs: Long): Unit = { super.flush(timeoutMs); flushedOnceEnded = ended }
    }
    val check = InvaractBeam.enforce(ExampleJob.contract("out/report"), sink = Some(capture))
    val p = pipeline
    ordersToParquet(p)
    check.verify(p)
    assert((capture.events.size, capture.flushedAfter) == (1, -1))
    check.endRun()
    assert(capture.flushedAfter == 1)
    assert(flushedOnceEnded, "what ending the run published is delivered too")
  }

  test("the end of a run delivers its events even when the sink cannot end it") {
    val capture = new Capture {
      override def endRun(job: Option[com.invaract.verification.notification.JobInfo]): Unit = throw new IllegalStateException("down")
    }
    InvaractBeam.enforce(ExampleJob.contract("out/report"), sink = Some(capture)).endRun()
    assert(capture.flushedAfter == 0)
  }

  test("a check built in code joins the OpenLineage sink its settings ask for, beside its own; endRun ends the run") {
    val capture = new Capture
    val dir = java.nio.file.Files.createTempDirectory("beam-openlineage")
    val events = dir.resolve("lineage.jsonl")
    val config = dir.resolve("openlineage.properties")
    java.nio.file.Files.write(config, List("transport=file", s"path=${events.toString.replace('\\', '/')}").mkString("\n").getBytes("UTF-8"))
    val check = InvaractBeam.enforce(ExampleJob.contract("out/lines"), sink = Some(capture),
      config = ConfigSource.fromMap(Map(InvaractConf.OpenLineageConfig -> config.toString)),
      job = com.invaract.verification.notification.JobInfo(runId = Some("beam-in-code"), engine = Some(InvaractBeam.Engine)))
    val p = pipeline
    stringsToText(p)
    intercept[ContractViolationException](check.verify(p))
    check.endRun()
    val deadline = System.nanoTime() + 30L * 1000000000L
    // the sink locks the file while it adds a line, and on Windows a locked file cannot be read: tried again until it can
    def read(): List[String] =
      try {
        if (!java.nio.file.Files.exists(events)) Nil
        else new String(java.nio.file.Files.readAllBytes(events), "UTF-8").split("\n").toList
          .flatMap(l => "\"eventType\":\"(\\w+)\"".r.findFirstMatchIn(l).map(_.group(1)))
      } catch { case _: java.io.IOException => Nil }
    var types = read()
    while (!types.contains("FAIL") && System.nanoTime() < deadline) { Thread.sleep(50); types = read() }
    assert(types == List("START", "RUNNING", "FAIL"), types)
    assert(capture.events.collect { case v: ContractValidationEvent => v.status } == List("FAILED"), "its own sink too")
  }

  test("a write with no columns passes against an output that declares none: its content is not governed (D18)") {
    val capture = new Capture
    val noColumns = com.invaract.contract.ContractParser.parse(
      """id: lines
        |version: "1.0.0"
        |outputs:
        |  - { name: lines, location: out/lines, format: text }
        |""".stripMargin)
    val p = pipeline
    stringsToText(p)
    InvaractBeam.enforce(noColumns, sink = Some(capture)).verify(p)
    assert(capture.events.collect { case v: ContractValidationEvent => v.status } == List("PASSED"))
  }

  test("a pipeline whose branches rejoin many times is checked at once: each shared step is looked at once, not once per path") {
    // 30 times over: the collection goes to two steps whose results are merged again, so 2^30 paths lead from the read to the write
    val capture = new Capture
    val p = pipeline
    val read = p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))
    val merged = (0 until 30).foldLeft(read) { (below, i) =>
      def side(name: String) =
        below.apply(s"$name$i", org.apache.beam.sdk.transforms.MapElements.into(org.apache.beam.sdk.values.TypeDescriptor.of(classOf[GenericRecord])).via(new BeamScenarioJobs.IdentityFn)).setCoder(below.getCoder)
      org.apache.beam.sdk.values.PCollectionList.of(side("Left")).and(side("Right")).apply(s"Merge$i", org.apache.beam.sdk.transforms.Flatten.pCollections[GenericRecord]())
    }
    merged.apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to("/data/out/report"))
    InvaractBeam.enforce(ExampleJob.contract(), sink = Some(capture)).verify(p)
    assert(capture.events.collect { case v: ContractValidationEvent => v.status } == List("PASSED"))
  }

  test("a step that ends the pipeline without a recognised write is refused before any write is judged") {
    val check = InvaractBeam.enforce(ExampleJob.contract())
    val p = pipeline
    ordersToParquet(p)
    p.apply("Counter", GenerateSequence.from(0).to(5)).apply("PushToSomeService", ParDo.of(new BeamScenarioJobs.SideEffectLong))
    val e = intercept[ContractViolationException](check.verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(e.getMessage.contains("PushToSomeService"))
  }

  test("a pipeline that never writes its contract's output is refused with MISSING_OUTPUT, before it runs (D17)") {
    val capture = new Capture
    val check = InvaractBeam.enforce(ExampleJob.contract(), sink = Some(capture))
    val p = pipeline
    p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))
    val e = intercept[ContractViolationException](check.verify(p))
    assert(e.result.violations.map(v => (v.violationType, v.location)) == List((ViolationType.MissingOutput, Some("out/report"))))
    assert(capture.events.collect { case v: ContractValidationEvent => v.status } == List("FAILED"))
  }

  private val reportAndAudit = com.invaract.contract.ContractParser.parse(
    ExampleJob.contractYaml() + "  - { name: audit, location: out/audit, derivedFrom: [] }\n"
  )

  test("a declared output the pipeline never writes refuses it before its writes are checked, publishing one FAILED event") {
    val capture = new Capture
    val p = pipeline
    ordersToParquet(p, "/data/out/report")
    val e = intercept[ContractViolationException](InvaractBeam.enforce(reportAndAudit, sink = Some(capture)).verify(p))
    assert(e.result.violations.map(v => (v.violationType, v.location)) == List((ViolationType.MissingOutput, Some("out/audit"))))
    assert(e.getMessage.contains("the job never writes declared output 'audit' (out/audit)"))
    assert(capture.events.collect { case v: ContractValidationEvent => v.status } == List("FAILED"))
  }

  test("a write with no columns that lands on no declared output is refused for its missing columns, not let off by them") {
    val p = pipeline
    ordersToParquet(p, "/data/out/report")
    p.apply("Lines", Create.of("a")).apply("WriteAudit", TextIO.write().to("/data/out/audit"))
    p.apply("More", Create.of("b")).apply("WriteStray", TextIO.write().to("/data/out/stray"))
    val e = intercept[ContractViolationException](InvaractBeam.enforce(reportAndAudit).verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(e.getMessage.contains("/data/out/stray") && e.getMessage.contains("exposes no schema"))
  }

  test("a pipeline that writes every declared output is checked write by write as before") {
    val capture = new Capture
    val p = pipeline
    ordersToParquet(p, "/data/out/report")
    p.apply("Lines", Create.of("a")).apply("WriteAudit", TextIO.write().to("/data/out/audit"))
    InvaractBeam.enforce(reportAndAudit, sink = Some(capture)).verify(p)
    assert(capture.events.collect { case v: ContractValidationEvent => v.status } == List("PASSED", "PASSED"))
  }

  test("a write that keeps to the contract passes and publishes a PASSED validation naming Beam") {
    val capture = new Capture
    val check = InvaractBeam.enforce(ExampleJob.contract(), sink = Some(capture))
    val p = pipeline
    ordersToParquet(p)
    check.verify(p)
    val validations = capture.events.collect { case v: ContractValidationEvent => v }
    assert(validations.map(_.status) == List("PASSED"))
    assert(validations.head.job.flatMap(_.engine).contains("beam"))
    assert(check.enforces)
  }

  /** The events of a dry run built from `settings` alone, as the front end builds it: they go to the sink the settings name. */
  private def dryRunEvents(options: org.apache.beam.sdk.options.PipelineOptions, settings: (String, String)*): String = {
    val dir = java.nio.file.Files.createTempDirectory("invaract-beam-dry-run")
    val events = dir.resolve("events.jsonl")
    val notify = java.nio.file.Files.write(dir.resolve("notify.properties"),
      s"sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\nsink.property.path=${events.toString.replace("\\", "/")}\n".getBytes("UTF-8"))
    val config = com.invaract.verification.ConfigSource.fromMap(Map("dryRun" -> "true", "notifyConfig" -> notify.toString) ++ settings)
    val p = pipeline
    ordersToParquet(p, "/data/out/anywhere")
    BeamFrontEnd.Java.check(config, InvaractBeam.jobInfoOf(options)).verify(p) // refuses nothing
    new String(java.nio.file.Files.readAllBytes(events), "UTF-8")
  }

  test("--invaractJobId and --invaractJobAttributes name the job in every event, as a platform sets them on the command line") {
    val options = PipelineOptionsFactory.fromArgs("--jobName=orders-1107", "--invaractJobId=orders_nightly", "--invaractJobAttributes=team=orders,dag=orders_daily")
      .as(classOf[InvaractBeamOptions])
    val config = new BeamConfigSource(options)
    val capture = new Capture
    val p = pipeline
    ordersToParquet(p)
    InvaractBeam.enforce(ExampleJob.contract(), sink = Some(capture), config = config, job = InvaractBeam.jobInfoOf(options)).verify(p)
    val Seq(job) = capture.events.collect { case v: ContractValidationEvent => v.job.getOrElse(fail("no job")) }
    assert((job.name, job.jobId, job.attributes) == ((Some("orders-1107"), Some("orders_nightly"), Map("team" -> "orders", "dag" -> "orders_daily"))))
    // in dry-run mode too, which builds its check without a contract: its events go to the sink the settings name
    val written = dryRunEvents(options, "jobId" -> "orders_nightly")
    assert(written.contains("\"CONTRACT_INFERENCE\"") && written.contains("\"jobId\": \"orders_nightly\""))
  }

  test("--invaractContractMetadata goes into every dry-run draft's extensions and every dry-run event, as a platform sets it") {
    val options = PipelineOptionsFactory.fromArgs("--invaractDryRun=true", "--invaractContractMetadata=owner=orders-team, source=erp")
      .as(classOf[InvaractBeamOptions])
    val capture = new Capture
    val p = pipeline
    ordersToParquet(p, "/data/out/anywhere")
    // the front end builds the check from the settings: the sink here is the capture, so it is handed in through a dry-run check
    val metadata = com.invaract.verification.VerificationSetup.contractMetadata(new BeamConfigSource(options))
    assert(metadata == Map("owner" -> "orders-team", "source" -> "erp"))
    new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(options), BeamCapabilities.declared,
      contractMetadata = metadata).verify(p)
    val Seq(inference) = capture.events.collect { case e: ContractInferenceEvent => e }
    val Seq(summary) = capture.events.collect { case e: com.invaract.verification.notification.DryRunSummaryEvent => e }
    assert(inference.metadata == metadata && summary.metadata == metadata)
    assert(inference.contractYaml.exists(y => y.contains("owner: orders-team") && y.contains("source: erp")))
    assert(summary.mergedContractYaml.exists(y => y.contains("owner: orders-team") && y.contains("source: erp")))
    assert(inference.selfCheck.contains(SelfCheckStatus.Passed), "the tagged draft is the one self-checked, and still passes")
    // and through the front end, which reads it from the settings itself (its events go to the sink the settings name)
    val written = dryRunEvents(options, "contractMetadata" -> "owner=orders-team")
    assert(written.contains("\"CONTRACT_INFERENCE\"") && written.contains("\"metadata\": {\"owner\": \"orders-team\"}"))
  }

  // --- dry-run mode ---

  test("dry-run mode holds each draft to the organizational policy the settings name") {
    val policy = java.nio.file.Files.createTempFile("invaract-beam-policy", ".yaml")
    java.nio.file.Files.write(policy, "version: \"1.0\"\npolicies:\n  - id: owner-required\n    type: require_extension\n    key: owner\n".getBytes("UTF-8"))
    val written = dryRunEvents(PipelineOptionsFactory.create(), "orgPolicy" -> policy.toString)
    assert(written.contains("\"selfCheck\": \"FAILED\"") && written.contains("ORG_POLICY_VIOLATION"))
  }

  test("dry-run mode infers a draft contract from each write it can describe, and enforces nothing") {
    val capture = new Capture
    val options = PipelineOptionsFactory.fromArgs("--invaractDryRun=true").create()
    val check = new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(options), BeamCapabilities.declared)
    val p = pipeline
    ordersToParquet(p, "/data/out/anywhere")
    check.verify(p)
    val Seq(event) = capture.events.collect { case e: ContractInferenceEvent => e }
    assert(!check.enforces)
    assert(event.status == InferenceStatus.Inferred)
    assert(event.writeLocation.contains("/data/out/anywhere"))
    assert(event.contractYaml.exists(y => y.contains("anywhere") && y.contains("orders") || y.contains("in/orders")))
    assert(event.job.engine.contains("beam"))
    assert(event.selfCheck.contains(SelfCheckStatus.Passed) && event.selfCheckViolations.isEmpty, "the draft passes against its own write")
  }

  test("the contract a dry run's summary carries lets its own pipeline through when it is enforced, the next day too") {
    def job(day: String)(p: Pipeline): Unit = {
      p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from(s"/data/in/$day/*.parquet"))
        .apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to(s"/data/out/dt=$day"))
      p.apply("ReadAgain", ParquetIO.read(OrdersSchema).from("/data/reference/*.parquet"))
        .apply("WriteCopy", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to("/data/out/it's a: #copy"))
      stringsToText(p)
    }
    val capture = new Capture
    val first = pipeline
    job("2026-12-31")(first)
    new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), BeamCapabilities.declared).verify(first)
    val drafts = capture.events.collect { case e: ContractInferenceEvent => e }
    val Seq(summary) = capture.events.collect { case e: DryRunSummaryEvent => e }
    assert(summary.selfCheckCounts.values.sum == drafts.size && summary.mergeStatus == MergeStatus.Merged, summary)
    val contract = com.invaract.contract.ContractParser.parse(summary.mergedContractYaml.get)
    assert(contract.outputs.map(_.location).contains("/data/out/dt={yyyy-MM-dd}"))
    val next = pipeline
    job("2027-01-01")(next)
    InvaractBeam.enforce(contract).verify(next)
  }

  test("a column the pipeline does not use may go: upstream drops it, and the contract its dry run drafted still passes") {
    def job(read: String)(p: Pipeline): Unit = {
      val schema = new org.apache.avro.Schema.Parser().parse(read)
      val out = new org.apache.avro.Schema.Parser().parse("""{"type":"record","name":"Ids","fields":[{"name":"id","type":"long"}]}""")
      p.apply("ReadOrders", ParquetIO.read(schema).from("/data/in/orders/*.parquet"))
        .apply("KeepIds", ParDo.of(new BeamCheckSpec.KeepIds)).setCoder(AvroCoder.of(out))
        .apply("WriteIds", FileIO.write[GenericRecord]().via(ParquetIO.sink(out)).to("/data/out/ids"))
    }
    val capture = new Capture
    val first = pipeline
    job(OrdersSchema.toString)(first)
    new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), BeamCapabilities.declared).verify(first)
    val Seq(summary) = capture.events.collect { case e: DryRunSummaryEvent => e }
    val contract = com.invaract.contract.ContractParser.parse(summary.mergedContractYaml.get)
    assert(contract.inputs.flatMap(_.schema.fields.map(f => f.name -> f.required)) == List("id" -> true, "amount" -> false))
    val next = pipeline
    job("""{"type":"record","name":"Orders","fields":[{"name":"id","type":"long"}]}""")(next)
    InvaractBeam.enforce(contract).verify(next)
    val broken = pipeline
    job("""{"type":"record","name":"Orders","fields":[{"name":"amount","type":["null","long"]}]}""")(broken)
    assert(intercept[ContractViolationException](InvaractBeam.enforce(contract).verify(broken)).getMessage.contains("required field 'id' is absent"))
  }

  test("dry-run mode drafts a write with no columns as one, and reports rather than guesses at a step it cannot describe") {
    val capture = new Capture
    val check = new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), None)
    val p = pipeline
    stringsToText(p)
    p.apply("Counter", GenerateSequence.from(0).to(5)).apply("PushToSomeService", ParDo.of(new BeamScenarioJobs.SideEffectLong))
    check.verify(p)
    val events = capture.events.collect { case e: ContractInferenceEvent => e }.toList
    assert(events.map(_.status) == List(InferenceStatus.InferredDegraded, InferenceStatus.SkippedUnrecognized))
    // a write with no columns gets a draft that declares none for it, and says so (D18)
    // a text write's prefix is made absolute, so on Windows it carries the drive
    assert(events.head.reason.map(withoutDrive).contains("the write to /data/out/lines exposes no columns, so the draft declares none for it"))
    assert(events.head.contractYaml.map(withoutDrive).exists(y => y.contains("location: /data/out/lines") && !y.contains("schema:")))
    assert(events.head.selfCheck.contains(SelfCheckStatus.Passed))
    assert(events(1).reason.exists(_.contains("PushToSomeService")))
  }

  test("dry-run mode lists a read whose columns the pipeline does not state as an input with none, and says so") {
    val capture = new Capture
    val check = new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), None)
    val p = pipeline
    p.apply("ReadLines", TextIO.read().from("/data/in/lines/*.txt")).apply("WriteLines", TextIO.write().to("/data/out/lines"))
    check.verify(p)
    val Seq(event) = capture.events.collect { case e: ContractInferenceEvent => e }
    assert(event.status == InferenceStatus.InferredDegraded)
    val draft = com.invaract.contract.ContractParser.parse(event.contractYaml.get)
    assert(draft.inputs.map(i => withoutDrive(i.location) -> i.schema.fields) == List("/data/in/lines" -> Nil), "the read is an input, with no columns")
    assert(draft.outputs.flatMap(_.derivedFrom.toList.flatten) == List("input"), "and the output is built from it")
    assert(event.reason.map(withoutDrive).exists(_.contains("the pipeline states no columns for the read of /data/in/lines, so the draft declares none for it")))
    assert(event.selfCheck.contains(SelfCheckStatus.Passed), "the draft still passes against its own write")
  }

  test("dry-run mode ends with one job summary merging every draft, after the per-write events, and flushes the sink") {
    val capture = new Capture
    val options = PipelineOptionsFactory.fromArgs("--invaractDryRun=true", "--jobName=nightly-orders").create()
    val check = new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(options), None)
    val p = pipeline
    p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))
      .apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to("/data/out/a"))
    stringsToText(p)
    check.verify(p)
    assert(capture.events.size == 3 && capture.events.last.isInstanceOf[DryRunSummaryEvent], "the summary comes last")
    assert(capture.flushedAfter == 3, "the sink is flushed once everything is published")
    val summary = capture.events.last.asInstanceOf[DryRunSummaryEvent]
    assert(summary.statusCounts == Map(InferenceStatus.Inferred -> 1L, InferenceStatus.InferredDegraded -> 1L))
    assert(summary.mergeStatus == MergeStatus.Merged)
    val merged = com.invaract.contract.ContractParser.parse(summary.mergedContractYaml.get)
    assert(merged.id == "nightly-orders" && merged.outputs.map(o => withoutDrive(o.location)) == List("/data/out/a", "/data/out/lines"))
    assert(summary.job.engine.contains("beam"))
  }

  test("dry-run mode's summary merges a degraded draft too, and a job with nothing to infer says it saw no writes") {
    val degraded = new Capture
    val p = pipeline
    queryToBigQuery(p, org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
    new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(degraded), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), None).verify(p)
    val Seq(summary) = degraded.events.collect { case e: DryRunSummaryEvent => e }
    assert(summary.statusCounts == Map(InferenceStatus.InferredDegraded -> 1L) && summary.mergeStatus == MergeStatus.Merged)

    val empty = new Capture
    val q = pipeline
    q.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))
    new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(empty), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), None).verify(q)
    val Seq(nothing: DryRunSummaryEvent) = empty.events.toList
    assert(nothing.statusCounts == Map(InferenceStatus.NoWritesObserved -> 1L) && nothing.mergeStatus == MergeStatus.NoDrafts)
  }

  test("dry-run mode does not fail when its sink cannot flush") {
    val failing = new Capture { override def flush(timeoutMs: Long): Unit = throw new IllegalStateException("down") }
    val p = pipeline
    ordersToParquet(p)
    new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(failing), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), None).verify(p)
    assert(failing.events.last.isInstanceOf[DryRunSummaryEvent])
  }

  test("dry-run mode with no sink logs and does not fail") {
    val check = new BeamCheck(None, com.invaract.verification.VerificationOptions(), None, InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), None)
    val p = pipeline
    ordersToParquet(p)
    stringsToText(p)
    check.verify(p)
  }

  // --- the options as settings ---

  test("every neutral setting is read from its --invaract option, and a blank or absent option is no setting") {
    val options = PipelineOptionsFactory
      .fromArgs(
        "--invaractContract=c.yaml", "--invaractDryRun=true", "--invaractNotifyConfig=n.properties", "--invaractRegistryUrl=http://r",
        "--invaractRegistryClientClass=a.B", "--invaractLocationMap=l.properties", "--invaractLocationUrl=http://l",
        "--invaractLocationTokenEnv=LOC_TOKEN", "--invaractOrgPolicy=p.yaml", "--invaractOrgPolicyOverlays=o.yaml",
        "--invaractRejectUndeclaredInputs=true", "--invaractRejectUndeclaredFields=false", "--invaractComputeFingerprint=true",
        "--invaractStaticDataQuality=true", "--invaractRoleConsistency=true", "--invaractDelegate=DirectRunner"
      )
      .create()
    val config = new BeamConfigSource(options.as(classOf[InvaractBeamOptions]))
    val expected = Map(
      InvaractConf.Contract -> "c.yaml", InvaractConf.DryRun -> "true", InvaractConf.NotifyConfig -> "n.properties",
      InvaractConf.RegistryUrl -> "http://r", InvaractConf.RegistryClientClass -> "a.B", InvaractConf.LocationMap -> "l.properties",
      InvaractConf.LocationUrl -> "http://l", InvaractConf.LocationTokenEnv -> "LOC_TOKEN",
      InvaractConf.OrgPolicy -> "p.yaml", InvaractConf.OrgPolicyOverlays -> "o.yaml", InvaractConf.RejectUndeclaredInputs -> "true",
      InvaractConf.RejectUndeclaredFields -> "false", InvaractConf.ComputeFingerprint -> "true", InvaractConf.StaticDataQuality -> "true",
      InvaractConf.RoleConsistency -> "true"
    )
    expected.foreach { case (name, value) => assert(config.get(name).contains(value), name) }
    assert(config.get("nothing") .isEmpty)
    assert(config.describe(InvaractConf.LocationMap) == "--invaractLocationMap")
    assert(config.describe(InvaractConf.RejectUndeclaredInputs) == "--invaractRejectUndeclaredInputs")

    val blank = new BeamConfigSource(PipelineOptionsFactory.fromArgs("--invaractContract=  ").create().as(classOf[InvaractBeamOptions]))
    assert(blank.get(InvaractConf.Contract).isEmpty && blank.get(InvaractConf.DryRun).isEmpty)
  }

  test("the events name Beam, its version and the job") {
    val options = PipelineOptionsFactory.fromArgs("--jobName=nightly-orders").create()
    val job = InvaractBeam.jobInfoOf(options)
    assert(job.engine.contains("beam") && job.name.contains("nightly-orders") && job.runId.contains("nightly-orders"))
    assert(job.engineVersion.exists(_.nonEmpty))
    assert(job.engineDetails.contains("runner"))
    assert(job.startTimeMs.isDefined)
  }

  // --- the runner ---

  private final class CountingRunner extends PipelineRunner[PipelineResult] {
    var runs = 0
    override def run(p: Pipeline): PipelineResult = { runs += 1; null }
  }

  test("the runner hands a pipeline to its delegate only after it passes") {
    val delegate = new CountingRunner
    val runner = InvaractRunner.enforcing(InvaractBeam.enforce(ExampleJob.contract()), delegate)
    val violating = pipeline
    ordersToParquet(violating, "/data/out/elsewhere")
    intercept[ContractViolationException](runner.run(violating))
    assert(delegate.runs == 0, "a pipeline that breaks the contract is never submitted")
    val conforming = pipeline
    ordersToParquet(conforming)
    runner.run(conforming)
    assert(delegate.runs == 1)
  }

  test("the runner takes a delegate named by class, refusing a class that is not a runner without initialising it") {
    val root = java.nio.file.Files.createTempDirectory("beam-delegate-")
    try {
      ExampleJob.withOrders(root, (1L, 10L))
      val contract = root.resolve("contract.yaml")
      java.nio.file.Files.write(contract, ExampleJob.contractYaml().getBytes(java.nio.charset.StandardCharsets.UTF_8))
      val before = NotRegisteredRunner.runs
      new ExampleJob(root).main(Array("--runner=com.invaract.beamadapter.InvaractRunner", s"--invaractContract=$contract", "--invaractDelegate=com.invaract.beamadapter.NotRegisteredRunner"))
      assert(NotRegisteredRunner.runs == before + 1, "the pipeline went to the runner the platform named")

      val e = intercept[IllegalArgumentException](
        new ExampleJob(root).main(Array("--runner=com.invaract.beamadapter.InvaractRunner", s"--invaractContract=$contract", "--invaractDelegate=com.invaract.beamadapter.InitSpy"))
      )
      assert(e.getMessage.contains("not a Beam PipelineRunner"))
      assert(System.getProperty("invaract.initspy.initialised") == null, "a configured class name is checked before it is allowed to run any code")
    } finally BeamConformanceAdapter.deleteQuietly(root)
  }

  test("the runner is registered with Beam, so a command line names it --runner=Invaract, and it refuses itself as its delegate") {
    Seq("Invaract", "InvaractRunner", "invaract").foreach { name =>
      assert(PipelineOptionsFactory.fromArgs(s"--runner=$name").create().getRunner == classOf[InvaractRunner], name)
    }
    val root = java.nio.file.Files.createTempDirectory("beam-short-name-")
    try {
      ExampleJob.withOrders(root, (1L, 10L))
      val contract = root.resolve("contract.yaml")
      java.nio.file.Files.write(contract, ExampleJob.contractYaml().getBytes(java.nio.charset.StandardCharsets.UTF_8))
      val before = NotRegisteredRunner.runs
      new ExampleJob(root).main(Array("--runner=Invaract", s"--invaractContract=$contract", "--invaractDelegate=com.invaract.beamadapter.NotRegisteredRunner"))
      assert(NotRegisteredRunner.runs == before + 1)
      Seq("InvaractRunner", "com.invaract.beamadapter.InvaractRunner").foreach { itself =>
        val e = intercept[IllegalArgumentException](new ExampleJob(root).main(Array("--runner=Invaract", s"--invaractContract=$contract", s"--invaractDelegate=$itself")))
        assert(e.getMessage.contains("names the Invaract runner itself"), itself)
      }
    } finally BeamConformanceAdapter.deleteQuietly(root)
  }

  // --- a text write and the formats a contract can declare for one ---

  private def textWrite(p: Pipeline, dir: String): Unit =
    p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))
      .apply("WriteLines", FileIO.write[GenericRecord]().via(org.apache.beam.sdk.transforms.Contextful.fn[GenericRecord, String](new BeamScenarioJobs.CsvFn), TextIO.sink()).to(dir))

  private def contractWithOutputFormat(format: Option[String]) =
    com.invaract.contract.ContractParser.parse(ExampleJob.contractYaml(outputLocation = "out/lines").replace(
      "    location: out/lines\n    format: parquet\n",
      "    location: out/lines\n" + format.map(f => s"    format: $f\n").getOrElse("")
    ))

  /** The example contract with its `orders` input declared in `format` (none for `None`). */
  private def contractWithInputFormat(format: Option[String]) =
    com.invaract.contract.ContractParser.parse(ExampleJob.contractYaml().replace(
      "    location: in/orders\n    format: parquet\n",
      "    location: in/orders\n" + format.map(f => s"    format: $f\n").getOrElse("")
    ))

  private def linesToParquet(p: Pipeline): Unit =
    p.apply("ReadLines", TextIO.read().from("/data/in/orders/*.csv"))
      .apply("Parse", MapElements.into(TypeDescriptor.of(classOf[GenericRecord])).via(new ParseOrderLine)).setCoder(AvroCoder.of(OrdersSchema))
      .apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to("/data/out/report"))

  test("an input read in the format its contract declares passes; in another, the job is refused naming the read") {
    val p = pipeline
    ordersToParquet(p)
    InvaractBeam.enforce(contractWithInputFormat(Some("PARQUET"))).verify(p) // does not throw
    val q = pipeline
    ordersToParquet(q)
    val e = intercept[ContractViolationException](InvaractBeam.enforce(contractWithInputFormat(Some("csv"))).verify(q))
    assert(e.result.violations.map(v => (v.violationType, v.expected, v.actual)) == List((ViolationType.InputFormatMismatch, Some("csv"), Some("parquet"))))
    val r = pipeline
    ordersToParquet(r)
    InvaractBeam.enforce(contractWithInputFormat(None)).verify(r) // an input that declares no format is not compared
  }

  test("a text read satisfies an input declared csv, json or text, because the graph cannot tell them apart, and no other format") {
    Seq("csv", "json", "text").foreach { declared =>
      val p = pipeline
      linesToParquet(p)
      InvaractBeam.enforce(contractWithInputFormat(Some(declared))).verify(p) // does not throw
    }
    val p = pipeline
    linesToParquet(p)
    val e = intercept[ContractViolationException](InvaractBeam.enforce(contractWithInputFormat(Some("avro"))).verify(p))
    assert(e.result.violations.map(v => (v.violationType, v.actual)) == List((ViolationType.InputFormatMismatch, Some("text"))))
  }

  test("a text read is reported in the declared text-family format only for the input it is, and stays text otherwise") {
    val p = pipeline
    linesToParquet(p)
    val Seq(w) = BeamTranslator.translate(p).writes
    assert(BeamCheck.inputFormatsAsDeclared(contractWithInputFormat(Some("json")), w) == Map("/data/in/orders" -> "json"))
    assert(BeamCheck.inputFormatsAsDeclared(contractWithInputFormat(None), w) == Map("/data/in/orders" -> "text"))
    assert(BeamCheck.inputFormatsAsDeclared(ExampleJob.contract(inputLocation = "in/elsewhere"), w) == Map("/data/in/orders" -> "text"))
    // a read in a format of its own is reported as it is, whatever the input declares
    val q = pipeline
    ordersToParquet(q)
    val Seq(parquet) = BeamTranslator.translate(q).writes
    assert(BeamCheck.inputFormatsAsDeclared(contractWithInputFormat(Some("csv")), parquet) == Map("/data/in/orders" -> "parquet"))
  }

  test("a text write satisfies a declared csv, json or text format, because the graph cannot tell them apart") {
    Seq("csv", "json", "text").foreach { declared =>
      val p = pipeline
      textWrite(p, "/data/out/lines")
      InvaractBeam.enforce(contractWithOutputFormat(Some(declared))).verify(p) // does not throw
    }
  }

  test("a text write does not satisfy any other declared format, and a contract that declares none sees no mismatch") {
    val p = pipeline
    textWrite(p, "/data/out/lines")
    val e = intercept[ContractViolationException](InvaractBeam.enforce(contractWithOutputFormat(Some("parquet"))).verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputFormatMismatch))

    val q = pipeline
    textWrite(q, "/data/out/lines")
    InvaractBeam.enforce(contractWithOutputFormat(None)).verify(q)
  }

  test("a write that is not a text write is reported in its own format, whatever the contract declares") {
    val p = pipeline
    ordersToParquet(p, "/data/out/report")
    val e = intercept[ContractViolationException](
      InvaractBeam.enforce(ExampleJob.contract().copy(outputs = ExampleJob.contract().outputs.map(_.copy(format = Some("csv"))))).verify(p)
    )
    assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputFormatMismatch))
  }

  test("a text write to the wrong place in a single-output contract is reported for its location only, not also for its format") {
    // the declared output is the one the write is checked against even when the location misses (OutputChecker.expectedOutputFor),
    // so the text-family rule must use the same declared output, or a csv contract would also see a format mismatch
    val p = pipeline
    textWrite(p, "/data/elsewhere/lines")
    val e = intercept[ContractViolationException](InvaractBeam.enforce(contractWithOutputFormat(Some("csv"))).verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputLocationMismatch))
  }

  test("a write through a sink whose format cannot be told is refused when the contract declares a format, and checked when it declares none") {
    def otherSinkWrite(p: Pipeline): Unit =
      p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))
        .apply("WriteOther", FileIO.write[GenericRecord]().via(new OtherSink).to("/data/out/lines"))
    val p = pipeline
    otherSinkWrite(p)
    val e = intercept[ContractViolationException](InvaractBeam.enforce(contractWithOutputFormat(Some("parquet"))).verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(e.getMessage.contains("whose file format cannot be told") && e.getMessage.contains("'parquet'"))

    val q = pipeline
    otherSinkWrite(q)
    InvaractBeam.enforce(contractWithOutputFormat(None)).verify(q) // nothing declared, nothing to tell apart
    val r = pipeline
    otherSinkWrite(r)
    InvaractBeam.enforce(contractWithOutputFormat(Some("  "))).verify(r) // a blank format declares nothing
  }

  // --- reads that cannot be located, save modes, BigQuery ---

  private val bigQueryContract = com.invaract.contract.ContractParser.parse(
    """id: orders_report
      |version: "1.0.0"
      |inputs:
      |  - name: orders
      |    location: in/orders
      |    schema:
      |      fields:
      |        - { name: id, type: long }
      |outputs:
      |  - name: report
      |    location: ds/report
      |    saveMode: append
      |    schema:
      |      fields:
      |        - { name: id, type: long, required: true }
      |""".stripMargin
  )

  private def queryToBigQuery(p: Pipeline, disposition: org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition): Unit = {
    val schema = new com.google.api.services.bigquery.model.TableSchema()
      .setFields(java.util.Arrays.asList(new com.google.api.services.bigquery.model.TableFieldSchema().setName("id").setType("INT64").setMode("REQUIRED")))
    p.apply("Query", org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.readTableRows().fromQuery("SELECT id FROM `proj.in.orders`").usingStandardSql())
      .apply("Write", org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.writeTableRows().to("proj:ds.report").withSchema(schema).withWriteDisposition(disposition))
  }

  test("a declared input the job may read through a read that cannot be located is reported unverifiable, not missing") {
    val capture = new Capture
    val p = pipeline
    queryToBigQuery(p, org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
    InvaractBeam.enforce(bigQueryContract, sink = Some(capture)).verify(p) // does not throw: MISSING_INPUT would be a false alarm
    val Seq(passed) = capture.events.collect { case e: ContractValidationEvent => e }
    assert(passed.status == "PASSED")
    assert(passed.unverifiableInputs.map(i => (i.inputName, i.unknownNodeTypes)) == List(("orders", List(BeamTranslator.UnlocatedSourceType))))
  }

  test("files handed to a reader by a step that does not say where they are leave a declared input unverifiable, not missing") {
    import org.apache.beam.sdk.io.fs.MatchResult
    val capture = new Capture
    val p = pipeline
    val file = MatchResult.Metadata.builder().setResourceId(org.apache.beam.sdk.io.FileSystems.matchNewResource("/data/x/part-0.parquet", false))
      .setSizeBytes(1L).setIsReadSeekEfficient(true).setLastModifiedMillis(0L).build()
    p.apply("Files", Create.of(file).withCoder(org.apache.beam.sdk.io.fs.MetadataCoderV2.of())).apply("Open", FileIO.readMatches())
      .apply("Read", ParquetIO.readFiles(OrdersSchema))
      .apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to("/data/out/report"))
    InvaractBeam.enforce(ExampleJob.contract(), sink = Some(capture)).verify(p)
    val Seq(passed) = capture.events.collect { case e: ContractValidationEvent => e }
    assert(passed.status == "PASSED")
    assert(passed.unverifiableInputs.map(i => (i.inputName, i.unknownNodeTypes)) == List(("orders", List(BeamTranslator.UnlocatedSourceType))))
  }

  test("a Kafka job is checked on the key and value it writes, against the same contract a Spark Kafka job would have") {
    import org.apache.beam.sdk.io.kafka.KafkaIO
    import org.apache.kafka.common.serialization.{LongDeserializer, LongSerializer, StringDeserializer, StringSerializer}
    def contract(valueType: String) = com.invaract.contract.ContractParser.parse(
      s"""id: orders_stream
        |version: "1.0.0"
        |inputs:
        |  - { name: orders, location: orders, format: kafka, schema: { fields: [ { name: key, type: long }, { name: value, type: string } ] } }
        |outputs:
        |  - name: report
        |    location: report
        |    format: kafka
        |    schema:
        |      fields:
        |        - { name: key, type: long }
        |        - { name: value, type: $valueType }
        |""".stripMargin)
    // KafkaIO encodes keys and values as nullable, since a Kafka record may have neither
    def job = {
      val p = pipeline
      p.apply("Read", KafkaIO.read[java.lang.Long, String]().withBootstrapServers("broker:9092").withTopic("orders")
          .withKeyDeserializer(classOf[LongDeserializer]).withValueDeserializer(classOf[StringDeserializer]).withoutMetadata())
        .apply("Write", KafkaIO.write[java.lang.Long, String]().withBootstrapServers("broker:9092").withTopic("report")
          .withKeySerializer(classOf[LongSerializer]).withValueSerializer(classOf[StringSerializer]))
      p
    }
    InvaractBeam.enforce(contract("string")).verify(job)
    val e = intercept[ContractViolationException](InvaractBeam.enforce(contract("binary")).verify(job))
    assert(e.result.violations.map(_.violationType).contains(ViolationType.OutputFieldTypeMismatch))
  }

  test("a template that reads from a runtime parameter leaves the declared input unverifiable, and is checked otherwise") {
    val capture = new Capture
    val o = PipelineOptionsFactory.fromArgs().as(classOf[TemplateOptions])
    val p = Pipeline.create(o)
    p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from(o.getInputFile))
      .apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to("/data/out/report"))
    InvaractBeam.enforce(ExampleJob.contract(), sink = Some(capture)).verify(p)
    val Seq(passed) = capture.events.collect { case e: ContractValidationEvent => e }
    assert(passed.unverifiableInputs.map(_.inputName) == List("orders"))
  }

  test("strict about undeclared inputs, a write that depends on a read that cannot be located is refused") {
    val p = pipeline
    queryToBigQuery(p, org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
    val strict = com.invaract.verification.VerificationOptions(rejectUndeclaredInputs = true)
    val e = intercept[ContractViolationException](InvaractBeam.enforce(bigQueryContract, strict).verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(e.getMessage.contains("an undeclared input cannot be ruled out") && e.getMessage.contains("Query: a BigQuery query"))
  }

  test("a BigQuery write's save mode is checked against the declared one") {
    val p = pipeline
    queryToBigQuery(p, org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition.WRITE_TRUNCATE)
    val e = intercept[ContractViolationException](InvaractBeam.enforce(bigQueryContract).verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputSaveModeMismatch))
  }

  test("a file write, which states no save mode, is refused when the contract declares one, and checked when it declares none") {
    val withSaveMode = ExampleJob.contract().copy(outputs = ExampleJob.contract().outputs.map(_.copy(saveMode = Some("append"))))
    val p = pipeline
    ordersToParquet(p)
    val e = intercept[ContractViolationException](InvaractBeam.enforce(withSaveMode).verify(p))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(e.getMessage.contains("states no save mode") && e.getMessage.contains("'append'"))

    val blank = ExampleJob.contract().copy(outputs = ExampleJob.contract().outputs.map(_.copy(saveMode = Some(" "))))
    val q = pipeline
    ordersToParquet(q)
    InvaractBeam.enforce(blank).verify(q) // a blank save mode declares nothing
  }

  test("dry-run mode marks a draft that cannot list every input degraded, naming the read") {
    val capture = new Capture
    val p = pipeline
    queryToBigQuery(p, org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
    new BeamCheck(None, com.invaract.verification.VerificationOptions(), Some(capture), InvaractBeam.jobInfoOf(PipelineOptionsFactory.create()), BeamCapabilities.declared)
      .verify(p)
    val Seq(event) = capture.events.collect { case e: ContractInferenceEvent => e }
    assert(event.status == InferenceStatus.InferredDegraded)
    assert(event.reason.exists(_.contains("Query: a BigQuery query")))
    assert(event.contractYaml.exists(y => y.contains("saveMode: append") && y.contains("location: proj/ds/report")))
    assert(event.selfCheck.contains(SelfCheckStatus.Passed), "a degraded draft still passes against its own write: the unlocated read is a boundary")
  }

  test("column names are compared case-sensitively, as Avro and Beam name them") {
    val upper = new org.apache.avro.Schema.Parser().parse(
      """{"type":"record","name":"Orders","fields":[{"name":"ID","type":"long"},{"name":"amount","type":["null","long"],"default":null}]}"""
    )
    val p = pipeline
    p.apply("ReadOrders", ParquetIO.read(upper).from("/data/in/orders/*.parquet"))
      .apply("WriteReport", FileIO.write[GenericRecord]().via(ParquetIO.sink(upper)).to("/data/out/report"))
    val e = intercept[ContractViolationException](InvaractBeam.enforce(ExampleJob.contract()).verify(p))
    assert(e.result.violations.map(_.violationType).contains(ViolationType.MissingOutputField), "'ID' is not the declared 'id'")
  }
}

/** A line `id,amount` as an order record: a pipeline that reads its orders as text and parses them in its own code. */
final class ParseOrderLine extends SerializableFunction[String, GenericRecord] {
  override def apply(line: String): GenericRecord = {
    val Array(id, amount) = line.split(",")
    val record = new org.apache.avro.generic.GenericData.Record(ExampleJob.OrdersSchema)
    record.put("id", id.toLong)
    record.put("amount", amount.toLong)
    record
  }
}

object BeamCheckSpec {
  /** A step Beam describes as the job's own code, and nothing more. */
  class KeepIds extends DoFn[GenericRecord, GenericRecord] {
    @DoFn.ProcessElement def each(context: DoFn[GenericRecord, GenericRecord]#ProcessContext): Unit = context.output(context.element())
  }
}
