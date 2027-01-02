// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.{DryRunReporting, LogText}
import com.invaract.verification.notification.{ContractInferenceEvent, DryRunSummaryEvent, NotificationEvent, NotificationSink, SelfCheckStatus}

import org.slf4j.Logger

/** Where a dry run with no notification sink reports to: the log. Each draft, with what enforcing it would say of the write it is from;
  * each statement there is no draft for; and, as the job ends, the one contract for all of it. At `WARN`, so that a job whose logging is
  * set as Spark's own examples set it shows them. */
private[sparkadapter] final class DryRunLog(logger: Logger) extends NotificationSink {
  override def configure(properties: Map[String, String]): Unit = ()

  override def publish(event: NotificationEvent): Unit = DryRunLog.textOf(event).foreach(logger.warn)
}

private[sparkadapter] object DryRunLog {

  def textOf(event: NotificationEvent): Option[String] = event match {
    case e: ContractInferenceEvent => Some(e.contractYaml.fold(
      LogText.oneLine(s"Invaract dry-run mode: ${e.status}${e.reason.fold("")(": " + _)}")
    ) { yaml =>
      "Invaract dry-run mode (spark.invaract.dryRun=true): inferred contract from this " +
        "session's real inputs/outputs:\n" + yaml +
        (if (e.selfCheck.contains(SelfCheckStatus.Passed) && e.diagnostics.isEmpty) "Enforcing this contract would let the same write through."
         else DryRunReporting.findingsText(s"Enforcing this contract as it is: ${e.selfCheck.getOrElse("not checked")}", e.selfCheckViolations, e.diagnostics).trim)
    })
    case e: DryRunSummaryEvent => Some(DryRunReporting.summaryText(e) + e.mergedContractYaml.fold("")(_ =>
      s"\nTo enforce it, save that contract to a file, review it, and set ${InvaractSparkSessionExtension.ContractConfKey} to the file " +
        s"in place of ${InvaractSparkSessionExtension.DryRunConfKey}."))
    case _ => None
  }
}
