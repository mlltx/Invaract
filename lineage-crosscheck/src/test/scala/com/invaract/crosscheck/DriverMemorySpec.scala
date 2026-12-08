// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

/** How much memory a Spark driver needs with Invaract attached (DriverMemory.scala): each workload in a driver JVM of its
  * own, measured beside the same driver with no lineage tool.
  *
  *   - On every run: Invaract's live heap after each workload, enforcing and in dry-run mode, within 32 MB of the driver
  *     with no lineage tool, and the 300-column workload, enforcing, running in a heap 32 MB larger than the smallest
  *     the driver with no lineage tool needs. A tool that kept what it saw of each plan (as Invaract's checkpoint
  *     registry once kept every plan's translation) fails both.
  *   - With `CROSSCHECK_UPDATE=true`: every workload under every tool, the smallest heap of each, and docs-site's
  *     "Driver Memory" page rewritten from the run. The page is not compared otherwise: memory figures differ from
  *     machine to machine.
  */
class DriverMemorySpec extends AnyFunSuite {
  private val update = sys.env.get("CROSSCHECK_UPDATE").contains("true")
  private lazy val root = Files.createTempDirectory("driver-memory")
  private lazy val input = DriverMemoryRunner.input(root)
  private val pageFile = Paths.get("../docs-site/src/content/docs/reference/driver-memory.md")
  private val MarginMB = 32

  private def measured(tool: MemoryTool, workload: String, heapMB: Int = 1024): MemoryRun =
    DriverMemoryRunner.run(tool, workload, heapMB, root, input).fold(error => fail(s"${tool.id} on $workload failed:\n$error"), identity)

  for (workload <- DriverMemoryProbe.Workloads) test(s"$workload: Invaract's driver keeps within $MarginMB MB of the driver with no lineage tool") {
    val none = measured(MemoryTools.none, workload)
    for (tool <- List(MemoryTools.invaractEnforce, MemoryTools.invaractDryRun)) {
      val run = measured(tool, workload)
      info(f"${tool.id}: live ${run.liveHeapMB}%.0f MB, peak heap ${run.peakHeapMB}%.0f MB; no lineage tool: live ${none.liveHeapMB}%.0f MB, peak ${none.peakHeapMB}%.0f MB")
      assert(run.liveHeapMB <= none.liveHeapMB + MarginMB, s"${tool.id} keeps ${run.liveHeapMB} MB after $workload, the driver with no lineage tool ${none.liveHeapMB} MB")
    }
  }

  test(s"wide: enforcing, Invaract's driver runs the 300-column job in $MarginMB MB more heap than the driver with no lineage tool needs") {
    val noneNeeds = DriverMemoryRunner.smallestHeap(MemoryTools.none, "wide", root, input).getOrElse(fail("the driver with no lineage tool needs over 512 MB"))
    val result = DriverMemoryRunner.run(MemoryTools.invaractEnforce, "wide", noneNeeds + MarginMB, root, input)
    assert(result.isRight, s"Invaract did not run in ${noneNeeds + MarginMB} MB (no lineage tool: $noneNeeds MB): ${result.left.getOrElse("")}")
  }

  test("CROSSCHECK_UPDATE: every tool on every workload, and docs-site's Driver Memory page rewritten") {
    assume(update, "CROSSCHECK_UPDATE=true rewrites docs-site's Driver Memory page")
    val results = DriverMemoryProbe.Workloads.map { workload =>
      workload -> MemoryTools.all.map { tool =>
        DriverMemoryPage.Row(tool, measured(tool, workload), DriverMemoryRunner.smallestHeap(tool, workload, root, input))
      }
    }.toMap
    val versions = s"Spark ${org.apache.spark.SPARK_VERSION}, Java ${System.getProperty("java.specification.version")}"
    Files.write(pageFile, DriverMemoryPage.render(results, versions).getBytes(StandardCharsets.UTF_8))
  }
}
