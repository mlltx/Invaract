// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration

/** What Invaract keeps of each write, in an application that never seems to end (LongRun.scala): thousands of writes in one driver,
  * and how much the heap still in use grows with each, beside the same application without Invaract. A server that writes ten times a
  * second makes 26 million writes a month: 10 KB kept of each would be 260 GB.
  *
  * `LONG_RUN_WRITES` makes more of them than the 2,000 that show it. */
class LongRunSpec extends AnyFunSuite {
  private lazy val root = Files.createTempDirectory("long-run")
  private val writes = sys.env.get("LONG_RUN_WRITES").fold(2000)(_.toInt)

  /** How much more may be kept of each write than Spark keeps by itself: what one measurement differs from the next by. */
  private val Allowed = 1024

  /** Invaract with what each `kind` of write needs of a contract, its events sent to OpenLineage and to a file of their own. */
  private def attached(tool: MemoryTool, kind: String): MemoryTool = tool.copy(settings = dir => {
    val out = Harness.slashes(dir.resolve("out"))
    val columns = "schema: { fields: [{ name: id, type: long }, { name: amount, type: long }] }"
    val outputs =
      if (kind == "new") List("{ name: hourly, location: orders }")
      else (List("0", "3", "4", "refused").map(n => s"$out/$n") :+ "default/written").zipWithIndex
        .map { case (location, i) => s"""{ name: out$i, location: "$location", $columns }""" }
    val contract = Files.write(dir.resolve("long.yaml"), s"id: long\nversion: 1.0.0\ninputs:\n  - { name: numbers, location: in }\noutputs:\n${outputs.map("  - " + _ + "\n").mkString}".getBytes(UTF_8))
    val sink = Files.write(dir.resolve("sink.properties"), FingerprintBaseline.notifyConfig(dir.resolve("events.jsonl")).getBytes(UTF_8))
    tool.settings(dir) ++ Map("spark.invaract.notifyConfig" -> sink.toString, "spark.invaract.computeFingerprint" -> "true") ++
      (if (tool.id == MemoryTools.invaractEnforce.id) Map("spark.invaract.contract" -> contract.toString) else Map.empty)
  })

  private def measured(tool: MemoryTool, kind: String): LongRun = {
    val run = LongRunner.run(tool, kind, writes, root).fold(error => fail(s"${tool.id}, $kind: $error"), identity)
    note(f"${tool.id}, $kind: ${run.live.map(b => f"${b / 1048576.0}%.1f").mkString(" -> ")} MB, ${run.bytesPerWrite(writes)}%.0f bytes a write, ${run.refused} refused")
    run
  }

  test("what is kept of each write is what the heap grows by, whichever reading is high for a moment") {
    val writes = 2000
    // kept of every write, once what fills up in the first half has
    def readings(kept: Int) = (1 to LongRun.Readings).toList.map(i => 40000000L + math.min(i, 10) * 1000000L + i * 100L * kept)
    def perWrite(live: List[Long]) = LongRun(live, 0).bytesPerWrite(writes)
    assert(perWrite(readings(1500)) == 1500)
    assert(perWrite(readings(0)) == 0)
    for (high <- 0 until LongRun.Readings) {
      def measured(kept: Int) = perWrite(readings(kept).updated(high, readings(kept)(high) + 1300000))
      assert(math.abs(measured(1500) - 1500) < Allowed / 4, s"reading $high")
      assert(measured(1500 + Allowed + Allowed / 4) > 1500 + Allowed, s"a leak is still one: reading $high")
    }
  }

  for (kind <- LongRunProbe.Kinds) test(s"$kind: after $writes writes, Invaract keeps no more of each than Spark does") {
    val tools = List(MemoryTools.none, attached(MemoryTools.invaractEnforce, kind), attached(MemoryTools.invaractDryRun, kind))
    // side by side: each is a driver of its own, and it is their memory that is compared, not their speed
    val List(none, enforcing, dryRun) = tools.map(t => Future(measured(t, kind))).map(Await.result(_, Duration.Inf))
    // a dry run of writes that all go somewhere new drafts a contract for each, and keeps it for the one it merges them into
    val drafts = if (kind == "new") 3 * 1024 else 0
    assert(enforcing.bytesPerWrite(writes) <= none.bytesPerWrite(writes) + Allowed)
    assert(dryRun.bytesPerWrite(writes) <= none.bytesPerWrite(writes) + Allowed + drafts)
    assert((none.refused, enforcing.refused, dryRun.refused) == ((0, if (kind == "same") writes / 5 else 0, 0)))
  }
}
