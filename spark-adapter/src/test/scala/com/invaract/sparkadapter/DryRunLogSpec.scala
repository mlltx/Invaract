// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.notification.{ContractInferenceEvent, DryRunSummaryEvent, JobInfo, JobSummaryEvent}
import com.invaract.verification.Violations

import org.scalatest.funsuite.AnyFunSuite

/** What a dry run with no sink says in the log. */
class DryRunLogSpec extends AnyFunSuite {

  private val draft = ContractInferenceEvent("INFERRED", None, Some("/o"), Some("id: x\n"), Some("PASSED"), Nil, Nil, None, JobInfo(), 1L, Map.empty)
  private val heading = "Invaract dry-run mode (spark.invaract.dryRun=true): inferred contract from this session's real inputs/outputs:\nid: x\n"
  private def text(e: com.invaract.verification.notification.NotificationEvent) = DryRunLog.textOf(e)

  test("a draft, and whether enforcing it would let the write through") {
    assert(text(draft).contains(heading + "Enforcing this contract would let the same write through."))
    assert(text(draft.copy(diagnostics = List("a caveat"))).contains(heading + "Enforcing this contract as it is: PASSED\n  - a caveat"))
    assert(text(draft.copy(selfCheck = Some("FAILED"), selfCheckViolations = List(Violations.invalidInferredContract("p", "is wrong"))))
      .contains(heading + "Enforcing this contract as it is: FAILED\n  - [INVALID_CONTRACT] " + Violations.invalidInferredContract("p", "is wrong").message))
  }

  test("a statement with no draft is said on one line, with why") {
    assert(text(draft.copy(status = "SKIPPED_UNRECOGNIZED", contractYaml = None, selfCheck = None, reason = Some("a\nb"))).contains("Invaract dry-run mode: SKIPPED_UNRECOGNIZED: a\\nb"))
    assert(text(draft.copy(status = "INFERENCE_ERROR", contractYaml = None, selfCheck = None)).contains("Invaract dry-run mode: INFERENCE_ERROR"))
  }

  test("the whole job's contract, and what to do with it; nothing to do when there is none; nothing for any other event") {
    val summary = DryRunSummaryEvent(Map("INFERRED" -> 1L), "MERGED", Some("id: y\n"), Nil, JobInfo(), 1L, Map.empty)
    assert(text(summary).contains("Invaract dry run summary: INFERRED=1; merge MERGED\nOne contract for the whole job:\nid: y\n\n" +
      "To enforce it, save that contract to a file, review it, and set spark.invaract.contract to the file in place of spark.invaract.dryRun."))
    assert(text(summary.copy(mergeStatus = "NO_DRAFTS", mergedContractYaml = None)).contains("Invaract dry run summary: INFERRED=1; merge NO_DRAFTS"))
    assert(text(JobSummaryEvent(1L, 1L, 0L, 0L, 1L, 1L, Map.empty)).isEmpty)
  }
}
