// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.pythonioadapter

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

/** A dry run holds each draft to the organizational policy its settings name, and refuses nothing for it. */
class PythonIoDryRunPolicySpec extends AnyFunSuite {

  test("a draft the policy would refuse fails its self-check, and the run goes on") {
    val policy = Files.write(Files.createTempFile("invaract-policy", ".yaml"),
      "version: \"1.0\"\npolicies:\n  - id: owner-required\n    type: require_extension\n    key: owner\n".getBytes(UTF_8))
    val schema = """"schema": [{"name": "id", "type": "int64", "nullable": true, "nulls": 0}]"""
    val events = PythonIoDryRunEvents.of(
      Map("orgPolicy" -> policy.toString),
      s"""{"op": "read", "name": "orders", "location": "in/orders", "format": "parquet", $schema}""",
      s"""{"op": "write", "name": "report", "location": "out/report", "format": "parquet", "saveMode": "overwrite", $schema}""",
      """{"op": "written", "name": "report", "nulls": {"id": 0}}"""
    )
    assert(events.exists(e => e.contains("\"selfCheck\": \"FAILED\"") && e.contains("ORG_POLICY_VIOLATION")), events.mkString("\n"))
  }
}
