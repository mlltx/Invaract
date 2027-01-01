// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.pythonioadapter

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import scala.collection.JavaConverters._

/** The events a dry run publishes for `requests`, one JSON object each, run from its settings alone (`settings` beside the dry
  * run's own); every request must be answered `ok`. */
private[pythonioadapter] object PythonIoDryRunEvents {

  def of(settings: Map[String, String], requests: String*): List[String] = {
    val dir = Files.createTempDirectory("invaract-dry-run")
    val events = dir.resolve("events.jsonl")
    val notify = Files.write(dir.resolve("notify.properties"),
      s"sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\nsink.property.path=${events.toString.replace("\\", "/")}\n".getBytes(UTF_8))
    val all = Map("dryRun" -> "true", "notifyConfig" -> notify.toString) ++ settings
    val json = all.map { case (k, v) => s""""$k": "${v.replace("\\", "\\\\")}"""" }.mkString("{", ", ", "}")
    val run = new Run
    val open = s"""{"op": "open", "settings": $json, "job": {"name": "dry.main", "runId": "run-1"}}"""
    val replies = (open +: requests :+ """{"op": "finish", "completed": true}""").map(run.answer)
    assert(replies.forall(_("ok") == true), replies.mkString("\n"))
    Files.readAllLines(events, UTF_8).asScala.toList
  }
}
