// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.pythonioadapter

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

/** A dry run holds each draft to the organizational policy its settings name, and refuses nothing for it. */
class PythonIoDryRunPolicySpec extends AnyFunSuite {

  test("a draft the policy would refuse fails its self-check, and the run goes on") {
    val dir = Files.createTempDirectory("invaract-dry-policy")
    val events = dir.resolve("events.jsonl")
    val notify = Files.write(dir.resolve("notify.properties"),
      s"sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\nsink.property.path=$events\n".getBytes(UTF_8))
    val policy = Files.write(dir.resolve("policy.yaml"),
      "version: \"1.0\"\npolicies:\n  - id: owner-required\n    type: require_extension\n    key: owner\n".getBytes(UTF_8))
    val schema = """"schema": [{"name": "id", "type": "int64", "nullable": true, "nulls": 0}]"""
    val run = new Run
    val replies = List(
      s"""{"op": "open", "settings": {"dryRun": "true", "notifyConfig": "$notify", "orgPolicy": "$policy"}, "job": {"name": "policy.main", "runId": "run-1"}}""",
      s"""{"op": "read", "name": "orders", "location": "in/orders", "format": "parquet", $schema}""",
      s"""{"op": "write", "name": "report", "location": "out/report", "format": "parquet", "saveMode": "overwrite", $schema}""",
      """{"op": "written", "name": "report", "nulls": {"id": 0}}""",
      """{"op": "finish", "completed": true}"""
    ).map(run.answer)
    assert(replies.forall(_("ok") == true), replies.mkString("\n"))
    val written = new String(Files.readAllBytes(events), UTF_8)
    assert(written.contains("\"selfCheck\": \"FAILED\"") && written.contains("ORG_POLICY_VIOLATION"), written)
  }
}
