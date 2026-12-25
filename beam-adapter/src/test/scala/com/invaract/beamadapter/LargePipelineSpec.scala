// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import com.invaract.contract.ContractParser
import com.invaract.verification.{ContractViolationException, ViolationType}
import org.apache.avro.generic.GenericRecord
import org.apache.beam.model.pipeline.v1.RunnerApi
import org.apache.beam.sdk.Pipeline
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder
import org.apache.beam.sdk.io.FileIO
import org.apache.beam.sdk.io.parquet.ParquetIO
import org.apache.beam.sdk.options.PipelineOptionsFactory
import org.apache.beam.sdk.transforms.{DoFn, Flatten, ParDo}
import org.apache.beam.sdk.values.{PCollection, PCollectionList}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicReference

/** Pipelines far larger than people write, each checked within a time limit (docs/BEAM_ADAPTER.md, "How long a check takes"): the
  * cost of a check grows with the pipeline, and a walk that visits a step once per path to it, or an explanation drawn in full,
  * shows up here and not in a user's launch. The limit is generous, for a slow CI machine: each takes a second or two. */
class LargePipelineSpec extends AnyFunSuite {
  import ExampleJob.OrdersSchema
  import LargePipelineSpec._

  private def read(p: Pipeline): PCollection[GenericRecord] = p.apply("ReadOrders", ParquetIO.read(OrdersSchema).from("/data/in/orders/*.parquet"))

  private def write(rows: PCollection[GenericRecord], name: String, dir: String): Unit =
    rows.apply(name, FileIO.write[GenericRecord]().via(ParquetIO.sink(OrdersSchema)).to(dir))

  private def step(rows: PCollection[GenericRecord], name: String): PCollection[GenericRecord] =
    rows.apply(name, ParDo.of(new Copy)).setCoder(AvroCoder.of(OrdersSchema))

  private def pipeline: Pipeline = Pipeline.create(PipelineOptionsFactory.create())

  private def contract(outputs: Seq[String]) = ContractParser.parse(
    s"""id: large
       |version: "1.0.0"
       |inputs: [{ name: orders, location: /data/in/orders }]
       |outputs:
       |${outputs.zipWithIndex.map { case (o, i) => s"  - { name: out$i, location: $o }" }.mkString("\n")}
       |""".stripMargin)

  private def refusal(p: Pipeline, outputs: Seq[String]): ContractViolationException =
    intercept[ContractViolationException](InvaractBeam.enforce(contract(outputs)).verify(p))

  test("two thousand steps in a row are checked, and a refusal of them stays short enough to read") {
    val p = pipeline
    write((1 to 2000).foldLeft(read(p))((rows, i) => step(rows, s"Step$i")), "WriteReport", "/data/out/report")
    within(LimitSeconds) {
      InvaractBeam.enforce(contract(Seq("/data/out/report"))).verify(p)
      val e = refusal(p, Seq("/data/out/elsewhere"))
      assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputLocationMismatch))
      assert(e.getMessage.contains("more steps, reading /data/in/orders"))
      assert(e.getMessage.length < 20000)
    }
  }

  test("two hundred outputs are each checked against their own declaration") {
    val p = pipeline
    val rows = read(p)
    (1 to 200).foreach(i => write(step(rows, s"Step$i"), s"Write$i", s"/data/out/report$i"))
    val outputs = (1 to 200).map(i => s"/data/out/report$i")
    within(LimitSeconds) {
      InvaractBeam.enforce(contract(outputs)).verify(p)
      assert(refusal(p, outputs.init :+ "/data/out/elsewhere").getMessage.contains("/data/out/report200"))
    }
  }

  test("a pipeline that splits and rejoins two hundred times in a row is checked once per step, not once per path") {
    val p = pipeline
    val joined = (1 to 200).foldLeft(read(p)) { (rows, i) =>
      PCollectionList.of(step(rows, s"Left$i")).and(step(rows, s"Right$i")).apply(s"Both$i", Flatten.pCollections[GenericRecord]())
    }
    write(joined, "WriteReport", "/data/out/report")
    within(LimitSeconds) {
      InvaractBeam.enforce(contract(Seq("/data/out/report"))).verify(p)
      assert(refusal(p, Seq("/data/out/elsewhere")).getMessage.length < 40000)
    }
  }

  test("a Python pipeline of two thousand steps is checked, passing and refused") {
    val root = PortableCheckSpec.freshRoot()
    val large = withRepeatedStep(RunnerApi.Pipeline.parseFrom(PortablePipelineSpec.fixtureBytes("parquet_job")), "Positive", 2000)
    val file = Files.write(root.resolve("large.pb"), large.toByteArray)
    assert(PortablePipeline.steps(large.toByteArray).size == 2004, "the four of the recording, and two thousand more")
    def check(output: String): (Int, String) = {
      val contractFile = PortableCheckSpec.file(root, "contract.yaml",
        s"id: large\nversion: 1.0.0\ninputs: [{ name: orders, location: data/in/orders }]\noutputs: [{ name: report, location: $output }]\n")
      PortableCheckSpec.check(s"--pipeline=$file", s"--invaract_contract=$contractFile")
    }
    within(LimitSeconds) {
      val (passed, why) = check("data/out/report")
      assert(passed == PortableCheck.Passed, why)
      val (refused, message) = check("data/out/elsewhere")
      assert(refused == PortableCheck.Refused, message)
      assert(message.contains("[OUTPUT_LOCATION_MISMATCH]") && message.contains("more steps, reading data/in/orders"))
      assert(message.length < 20000)
    }
  }
}

object LargePipelineSpec {
  private val LimitSeconds = 60

  private class Copy extends DoFn[GenericRecord, GenericRecord] {
    @DoFn.ProcessElement
    def process(@DoFn.Element row: GenericRecord, out: DoFn.OutputReceiver[GenericRecord]): Unit = out.output(row)
  }

  /** `body`, failing the test when it has not finished in `seconds`, on a thread of its own so that one that never would is left. */
  private def within(seconds: Int)(body: => Unit): Unit = {
    val outcome = new AtomicReference[Option[Throwable]](None)
    val thread = new Thread(() => try body catch { case t: Throwable => outcome.set(Some(t)) }, "large-pipeline")
    thread.setDaemon(true)
    thread.start()
    thread.join(seconds * 1000L)
    assert(!thread.isAlive, s"not checked within $seconds seconds: ${thread.getStackTrace.take(20).mkString("\n")}")
    outcome.get.foreach(throw _)
  }

  /** `pipeline` with its step `name` followed by `times` more like it, each reading what the one before made. */
  private def withRepeatedStep(pipeline: RunnerApi.Pipeline, name: String, times: Int): RunnerApi.Pipeline = {
    import scala.collection.JavaConverters._
    val components = pipeline.getComponents
    val transforms = components.getTransformsMap.asScala
    val (id, step) = transforms.find(_._2.getUniqueName == name).get
    val made = step.getOutputsMap.values.asScala.head
    val copies = (1 to times).map { i =>
      val copy = step.toBuilder.setUniqueName(s"$name$i").clearSubtransforms()
      step.getInputsMap.keySet.asScala.foreach(copy.putInputs(_, if (i == 1) made else s"${made}_${i - 1}"))
      step.getOutputsMap.keySet.asScala.foreach(copy.putOutputs(_, s"${made}_$i"))
      s"${id}_$i" -> copy.build()
    }
    val out = components.toBuilder
    copies.foreach { case (copyId, copy) => out.putTransforms(copyId, copy) }
    (1 to times).foreach(i => out.putPcollections(s"${made}_$i", components.getPcollectionsOrThrow(made).toBuilder.setUniqueName(s"${made}_$i").build()))
    transforms.foreach { case (otherId, other) =>
      val reads = other.getInputsMap.asScala.filter(_._2 == made)
      val parent = other.getSubtransformsList.asScala.contains(id)
      if (reads.nonEmpty || parent) {
        val changed = other.toBuilder
        reads.keys.foreach(changed.putInputs(_, s"${made}_$times"))
        if (parent) changed.addAllSubtransforms(copies.map(_._1).asJava)
        out.putTransforms(otherId, changed.build())
      }
    }
    val roots = pipeline.toBuilder.setComponents(out)
    if (pipeline.getRootTransformIdsList.contains(id)) roots.addAllRootTransformIds(copies.map(_._1).asJava)
    roots.build()
  }
}
