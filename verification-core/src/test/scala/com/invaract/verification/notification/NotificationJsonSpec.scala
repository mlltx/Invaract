// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import com.invaract.contract.DatasetType
import com.invaract.verification.{DataQualityCheckResult, DataQualityVerdict, RoleConformanceCheckResult, RoleConformanceVerdict, UnverifiableInput, Violation}

import org.scalatest.funsuite.AnyFunSuite

class NotificationJsonSpec extends AnyFunSuite {

  test("an event never carries a credential; anyToJson, for what is not published, leaves text as it is") {
    val event = ContractValidationEvent("c@1", "FAILED", Nil, 1L, Map("read" -> "s3a://AKIA1:s3cr3t@bucket/raw", "contract" -> "registry://c@1.0.0"))
    val json = NotificationJson.toJson(event)
    assert(!json.contains("AKIA1") && !json.contains("s3cr3t") && json.contains("\"s3a://bucket/raw\""), json)
    assert(json.contains("\"registry://c@1.0.0\""))
    // a password the Python package already masked is left as it published it: who connects, nothing secret
    val masked = NotificationJson.toJson(event.copy(metadata = Map("target" -> "postgresql://loader:***@db.internal/warehouse")))
    assert(masked.contains("\"postgresql://loader:***@db.internal/warehouse\""), masked)
    assert(json.contains("\"eventId\": \"" + NotificationJson.eventIdOf(event) + "\""))
    assert(NotificationJson.anyToJson(Map("location" -> "postgresql://etl:pw@db/app")) == "{\"location\": \"postgresql://etl:pw@db/app\"}")
  }

  test("anyToJson renders every value shape a NotificationEvent can carry") {
    assert(NotificationJson.anyToJson("hello") == "\"hello\"")
    assert(NotificationJson.anyToJson(42) == "42")
    assert(NotificationJson.anyToJson(42L) == "42")
    assert(NotificationJson.anyToJson(true) == "true")
    assert(NotificationJson.anyToJson(false) == "false")
    assert(NotificationJson.anyToJson(null) == "null")
    assert(NotificationJson.anyToJson(None) == "null")
    assert(NotificationJson.anyToJson(Some("x")) == "\"x\"")
    assert(NotificationJson.anyToJson(List(1, 2, 3)) == "[1, 2, 3]")
    assert(NotificationJson.anyToJson(List.empty[Int]) == "[]")
    assert(NotificationJson.anyToJson(Map("a" -> 1, "b" -> "two")) == """{"a": 1, "b": "two"}""")
    assert(NotificationJson.anyToJson(Map.empty[String, Any]) == "{}")
    // A value with no dedicated case (the `other` fallback) is quoted via toString.
    case class Opaque(x: Int) { override def toString: String = s"opaque($x)" }
    assert(NotificationJson.anyToJson(Opaque(7)) == "\"opaque(7)\"")
  }

  test("anyToJson renders Java maps and lists (what a contract's extensions hold below their first level) as JSON") {
    val inner = new java.util.LinkedHashMap[String, Any]()
    inner.put("purpose", "orders")
    inner.put("audience", java.util.Arrays.asList("finance", "ops"))
    inner.put("reviewed", true)
    // keys in insertion order, not sorted (b before a), as a YAML mapping is read
    val ordered = new java.util.LinkedHashMap[String, Any]()
    ordered.put("b", 2)
    ordered.put("a", inner)
    assert(NotificationJson.anyToJson(ordered) == """{"b": 2, "a": {"purpose": "orders", "audience": ["finance", "ops"], "reviewed": true}}""")
    assert(NotificationJson.anyToJson(new java.util.LinkedHashMap[String, Any]()) == "{}")
    assert(NotificationJson.anyToJson(new java.util.ArrayList[Any]()) == "[]")
    assert(NotificationJson.anyToJson(Map("description" -> inner)) == """{"description": {"purpose": "orders", "audience": ["finance", "ops"], "reviewed": true}}""")
  }

  test("a contract's nested description reaches an event's metadata as JSON, not as a Java map's toString") {
    val contract = com.invaract.contract.ContractParser.parse(
      """id: c
        |version: "1.0.0"
        |description:
        |  purpose: Orders for finance
        |outputs:
        |  - name: out
        |    location: data/out
        |""".stripMargin
    )
    val json = NotificationJson.toJson(ContractValidationEvent("c@1.0.0", "PASSED", Nil, 0L, contract.extensions))
    assert(json.contains(""""metadata": {"description": {"purpose": "Orders for finance"}}"""), json)
  }

  test("eventId does not depend on the key order of a Java map, and does depend on its content") {
    def event(entries: (String, Any)*) = {
      val m = new java.util.LinkedHashMap[String, Any]()
      entries.foreach { case (k, v) => m.put(k, v) }
      ContractValidationEvent("c@1.0.0", "PASSED", Nil, 0L, Map("description" -> m))
    }
    val id = NotificationJson.eventIdOf(event("a" -> 1, "b" -> 2))
    assert(id == NotificationJson.eventIdOf(event("b" -> 2, "a" -> 1)))
    assert(id != NotificationJson.eventIdOf(event("a" -> 1, "b" -> 3)))
  }

  test("anyToJson escapes backslash, quote, newline, carriage return, and tab") {
    val raw = "back\\slash quote\" newline\n cr\r tab\t end"
    val json = NotificationJson.anyToJson(raw)
    assert(json == "\"back\\\\slash quote\\\" newline\\n cr\\r tab\\t end\"")
  }

  test("toJson for ContractValidationEvent includes every field, contract violations as their own maps") {
    val violation = Violation(
      violationType = "MISSING_OUTPUT_FIELD",
      message = "missing 'x'",
      remediation = "add 'x'",
      column = Some("x")
    )
    val event = ContractValidationEvent(
      contract = "demo@1.0.0",
      status = "FAILED",
      violations = List(violation),
      timestamp = 12345L,
      metadata = Map("team" -> "data-platform")
    )
    val json = NotificationJson.toJson(event)

    assert(json.contains("\"eventType\": \"CONTRACT_VALIDATION\""))
    assert(json.contains("\"timestamp\": 12345"))
    assert(json.contains("\"contract\": \"demo@1.0.0\""))
    assert(json.contains("\"status\": \"FAILED\""))
    assert(json.contains("\"type\": \"MISSING_OUTPUT_FIELD\""))
    assert(json.contains("\"column\": \"x\""))
    assert(json.contains("\"team\": \"data-platform\""))
  }

  test("toJson for ContractValidationEvent renders an empty violations list as []") {
    val event = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty)
    val json = NotificationJson.toJson(event)
    assert(json.contains("\"violations\": []"))
    assert(json.contains("\"metadata\": {}"))
  }

  test("toJson for ContractValidationEvent renders runId, None as null and Some as a plain value") {
    val withoutAppId = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(withoutAppId).contains("\"runId\": null"))

    val withAppId = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty, runId = Some("app-123"))
    assert(NotificationJson.toJson(withAppId).contains("\"runId\": \"app-123\""))
  }

  test("toJson for ContractValidationEvent renders fingerprints, None as null and Some via TransformationFingerprint.toMap") {
    val withoutFingerprints = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(withoutFingerprints).contains("\"fingerprints\": null"))

    val orders = com.invaract.ir.Read(com.invaract.ir.DatasetRef("raw.orders"))
    val plan = com.invaract.ir.Write(
      com.invaract.ir.DatasetRef("gold.out"),
      com.invaract.ir.Project(
        orders,
        List(com.invaract.ir.NamedExpr("id", com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("id", Some("raw.orders")))))
      )
    )
    val fingerprints = com.invaract.fingerprint.TransformationFingerprinter.fingerprint(plan)
    val withFingerprints = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty, fingerprints = Some(fingerprints))
    val json = NotificationJson.toJson(withFingerprints)
    assert(json.contains(s""""version": ${fingerprints.version}"""))
    assert(json.contains(s""""value": "${fingerprints.overall.value}""""))
    assert(json.contains("\"outputs\": {"))
  }

  test("toJson for ContractValidationEvent renders dataQuality, Nil as [] and populated entries via DataQualityCheckResult.toMap") {
    val withoutDataQuality = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(withoutDataQuality).contains("\"dataQuality\": []"))

    val withDataQuality = ContractValidationEvent(
      "demo@1.0.0",
      "PASSED",
      Nil,
      0L,
      Map.empty,
      dataQuality = List(
        DataQualityCheckResult("customer_id", "NOT NULL", DataQualityVerdict.Guaranteed),
        DataQualityCheckResult("currency", "= GBP", DataQualityVerdict.NotGuaranteed)
      )
    )
    val json = NotificationJson.toJson(withDataQuality)
    assert(json.contains("\"field\": \"customer_id\""))
    assert(json.contains("\"constraint\": \"NOT NULL\""))
    assert(json.contains("\"verdict\": \"Guaranteed\""))
    assert(json.contains("\"field\": \"currency\""))
    assert(json.contains("\"verdict\": \"NotGuaranteed\""))
  }

  test("toJson for ContractValidationEvent renders roleConformance, Nil as [] and populated entries via RoleConformanceCheckResult.toMap") {
    val withoutRoleConformance = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(withoutRoleConformance).contains("\"roleConformance\": []"))

    val withRoleConformance = ContractValidationEvent(
      "demo@1.0.0",
      "PASSED",
      Nil,
      0L,
      Map.empty,
      roleConformance = List(
        RoleConformanceCheckResult("processing_calendar", DatasetType.Control, RoleConformanceVerdict.Conforms, "observed only in a Filter/Join condition")
      )
    )
    val json = NotificationJson.toJson(withRoleConformance)
    assert(json.contains("\"dataset\": \"processing_calendar\""))
    assert(json.contains("\"datasetType\": \"CONTROL\""))
    assert(json.contains("\"verdict\": \"Conforms\""))
  }

  test("toJson for ContractValidationEvent renders unverifiableInputs, Nil as [] and populated entries via UnverifiableInput.toMap") {
    val withoutUnverifiableInputs = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(withoutUnverifiableInputs).contains("\"unverifiableInputs\": []"))

    val withUnverifiableInputs = ContractValidationEvent(
      "demo@1.0.0",
      "PASSED",
      Nil,
      0L,
      Map.empty,
      unverifiableInputs = List(
        UnverifiableInput("raw", "demo/input/sample.csv", List("InMemoryRelation"))
      )
    )
    val json = NotificationJson.toJson(withUnverifiableInputs)
    assert(json.contains("\"inputName\": \"raw\""))
    assert(json.contains("\"inputLocation\": \"demo/input/sample.csv\""))
    assert(json.contains("\"InMemoryRelation\""))
  }

  test("toJson for WriteEvent includes location/format/saveMode/schema/contract, with None fields as null") {
    val event = WriteEvent(
      contract = None,
      location = "file:/tmp/out.parquet",
      format = None,
      saveMode = None,
      schema = List(WriteFieldInfo("id", "long", nullable = false)),
      timestamp = 999L,
      metadata = Map.empty
    )
    val json = NotificationJson.toJson(event)

    assert(json.contains("\"eventType\": \"WRITE\""))
    assert(json.contains("\"contract\": null"))
    assert(json.contains("\"location\": \"file:/tmp/out.parquet\""))
    assert(json.contains("\"format\": null"))
    assert(json.contains("\"saveMode\": null"))
    assert(json.contains("\"name\": \"id\""))
    assert(json.contains("\"type\": \"long\""))
    assert(json.contains("\"nullable\": false"))
  }

  test("toJson for WriteEvent carries Some(contract)/Some(format)/Some(saveMode) through as plain values, not wrapped") {
    val event = WriteEvent(
      contract = Some("demo@1.0.0"),
      location = "file:/tmp/out.parquet",
      format = Some("parquet"),
      saveMode = Some("overwrite"),
      schema = Nil,
      timestamp = 0L,
      metadata = Map.empty
    )
    val json = NotificationJson.toJson(event)
    assert(json.contains("\"contract\": \"demo@1.0.0\""))
    assert(json.contains("\"format\": \"parquet\""))
    assert(json.contains("\"saveMode\": \"overwrite\""))
    assert(json.contains("\"schema\": []"))
  }

  test("toJson for WriteEvent renders durationMs/rowCount/bytesWritten/fileCount/runId") {
    val withMetrics = WriteEvent(
      contract = None,
      location = "file:/tmp/out.parquet",
      format = None,
      saveMode = None,
      schema = Nil,
      timestamp = 0L,
      metadata = Map.empty,
      durationMs = 42L,
      rowCount = Some(5L),
      bytesWritten = Some(1024L),
      fileCount = Some(2L),
      runId = Some("app-123")
    )
    val json = NotificationJson.toJson(withMetrics)
    assert(json.contains("\"durationMs\": 42"))
    assert(json.contains("\"rowCount\": 5"))
    assert(json.contains("\"bytesWritten\": 1024"))
    assert(json.contains("\"fileCount\": 2"))
    assert(json.contains("\"runId\": \"app-123\""))
  }

  test("toJson for WriteEvent renders default durationMs=0 and None metrics as null, not omitted") {
    val defaults = WriteEvent(None, "file:/tmp/out.parquet", None, None, Nil, 0L, Map.empty)
    val json = NotificationJson.toJson(defaults)
    assert(json.contains("\"durationMs\": 0"))
    assert(json.contains("\"rowCount\": null"))
    assert(json.contains("\"bytesWritten\": null"))
    assert(json.contains("\"fileCount\": null"))
    assert(json.contains("\"runId\": null"))
    assert(json.contains("\"deltaVersion\": null"))
    assert(json.contains("\"icebergSnapshotId\": null"))
    assert(json.contains("\"operation\": null"))
    assert(json.contains("\"catalog\": null"))
  }

  test("toJson for WriteEvent renders a populated catalog as a nested object, only its declared sub-fields") {
    val event = WriteEvent(
      contract = None,
      location = "file:/tmp/out.parquet",
      format = Some("parquet"),
      saveMode = None,
      schema = Nil,
      timestamp = 0L,
      metadata = Map.empty,
      catalog = Some(
        CatalogInfo(
          technology = Some("hive"),
          catalogName = Some("spark_catalog"),
          location = Some("thrift://metastore1.example.com:9083"),
          namespace = List("default"),
          table = Some("sales")
        )
      )
    )
    val json = NotificationJson.toJson(event)
    assert(json.contains("\"technology\": \"hive\""))
    assert(json.contains("\"catalogName\": \"spark_catalog\""))
    assert(json.contains("\"location\": \"thrift://metastore1.example.com:9083\""))
    assert(json.contains("\"namespace\": [\"default\"]"))
    assert(json.contains("\"table\": \"sales\""))
  }

  test("toJson for WriteEvent's catalog omits unset sub-fields entirely rather than rendering them as null") {
    val event = WriteEvent(
      contract = None,
      location = "file:/tmp/out.parquet",
      format = None,
      saveMode = None,
      schema = Nil,
      timestamp = 0L,
      metadata = Map.empty,
      catalog = Some(CatalogInfo(technology = Some("delta")))
    )
    val json = NotificationJson.toJson(event)
    assert(json.contains("\"technology\": \"delta\""))
    assert(!json.contains("\"catalogName\""), s"unset catalogName shouldn't appear at all: $json")
    assert(!json.contains("\"table\""), s"unset table shouldn't appear at all: $json")
    assert(json.contains("\"namespace\": []"), "namespace always renders, even empty - it's the only non-Option field")
  }

  test("toJson for WriteEvent renders operation, None as null and Some as a plain string") {
    val merge = WriteEvent(None, "file:/tmp/out.parquet", Some("delta"), None, Nil, 0L, Map.empty, operation = Some("merge"))
    assert(NotificationJson.toJson(merge).contains("\"operation\": \"merge\""))

    val plainAppend = WriteEvent(None, "file:/tmp/out.parquet", Some("parquet"), Some("append"), Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(plainAppend).contains("\"operation\": null"))
  }

  test("toJson for WriteEvent renders default partitionColumns=Nil as an empty array, not null") {
    val unpartitioned = WriteEvent(None, "file:/tmp/out.parquet", Some("parquet"), Some("overwrite"), Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(unpartitioned).contains("\"partitionColumns\": []"))
  }

  test("toJson for WriteEvent renders a populated partitionColumns as a plain string array") {
    val partitioned = WriteEvent(
      None,
      "file:/tmp/out.parquet",
      Some("parquet"),
      Some("overwrite"),
      Nil,
      0L,
      Map.empty,
      partitionColumns = List("year", "month")
    )
    assert(NotificationJson.toJson(partitioned).contains("\"partitionColumns\": [\"year\", \"month\"]"))
  }

  test("toJson for WriteEvent renders default datasetType=None as null") {
    val untyped = WriteEvent(None, "file:/tmp/out.parquet", Some("parquet"), Some("overwrite"), Nil, 0L, Map.empty)
    assert(NotificationJson.toJson(untyped).contains("\"datasetType\": null"))
  }

  test("toJson for WriteEvent renders a populated datasetType as its bare name, not wrapped") {
    val typed = WriteEvent(
      None,
      "file:/tmp/out.parquet",
      Some("parquet"),
      Some("overwrite"),
      Nil,
      0L,
      Map.empty,
      datasetType = Some(DatasetType.DataAsset)
    )
    assert(NotificationJson.toJson(typed).contains("\"datasetType\": \"DATA_ASSET\""))
  }

  test("toJson for JobSummaryEvent includes every field") {
    val summary = JobSummaryEvent(
      totalWrites = 3L,
      checksPassed = 2L,
      checksFailed = 1L,
      totalViolations = 4L,
      durationMs = 1234L,
      timestamp = 999L,
      metadata = Map("team" -> "data-platform"),
      runId = Some("app-123")
    )
    val json = NotificationJson.toJson(summary)
    assert(json.contains("\"eventType\": \"JOB_SUMMARY\""))
    assert(json.contains("\"timestamp\": 999"))
    assert(json.contains("\"totalWrites\": 3"))
    assert(json.contains("\"checksPassed\": 2"))
    assert(json.contains("\"checksFailed\": 1"))
    assert(json.contains("\"totalViolations\": 4"))
    assert(json.contains("\"durationMs\": 1234"))
    assert(json.contains("\"team\": \"data-platform\""))
    assert(json.contains("\"runId\": \"app-123\""))
  }

  test("toJson for JobSummaryEvent renders a default (no runId) event with null, not omitted") {
    val summary = JobSummaryEvent(0L, 0L, 0L, 0L, 0L, 0L, Map.empty)
    val json = NotificationJson.toJson(summary)
    assert(json.contains("\"totalWrites\": 0"))
    assert(json.contains("\"runId\": null"))
  }

  test("toJson for WriteEvent renders deltaVersion/icebergSnapshotId, None as null and Some as a plain value") {
    val deltaWrite = WriteEvent(None, "file:/tmp/out.parquet", Some("delta"), None, Nil, 0L, Map.empty, deltaVersion = Some(7L))
    val deltaJson = NotificationJson.toJson(deltaWrite)
    assert(deltaJson.contains("\"deltaVersion\": 7"))
    assert(deltaJson.contains("\"icebergSnapshotId\": null"))

    val icebergWrite =
      WriteEvent(None, "file:/tmp/out.parquet", Some("iceberg"), None, Nil, 0L, Map.empty, icebergSnapshotId = Some(123456789L))
    val icebergJson = NotificationJson.toJson(icebergWrite)
    assert(icebergJson.contains("\"icebergSnapshotId\": 123456789"))
    assert(icebergJson.contains("\"deltaVersion\": null"))
  }

  // --- job: which engine and which job produced an enforcement-mode event ---

  private val sparkJob = JobInfo(
    runId = Some("app-1"), name = Some("orders"), jobId = Some("orders_nightly"), engine = Some("spark"), engineVersion = Some("3.5.7"),
    attributes = Map("team" -> "data-eng")
  )

  test("toJson renders job as null when an event carries none, and as the JobInfo object when it does - on all three enforcement events") {
    val validation = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 1L, Map.empty)
    val write = WriteEvent(None, "file:/tmp/out", None, None, Nil, 1L, Map.empty)
    val summary = JobSummaryEvent(0L, 0L, 0L, 0L, 0L, 0L, Map.empty)
    List[NotificationEvent](validation, write, summary).foreach { e =>
      val json = NotificationJson.toJson(e)
      assert(json.contains("\"job\": null"), e.eventType)
      EventSchema.assertValid(json)
    }
    val withJob = List[NotificationEvent](validation.copy(job = Some(sparkJob)), write.copy(job = Some(sparkJob)), summary.copy(job = Some(sparkJob)))
    withJob.foreach { e =>
      val json = NotificationJson.toJson(e)
      assert(json.contains("\"engine\": \"spark\""), e.eventType)
      assert(json.contains("\"engineVersion\": \"3.5.7\""), e.eventType)
      assert(json.contains("\"jobId\": \"orders_nightly\""), e.eventType)
      assert(json.contains("\"attributes\": {\"team\": \"data-eng\"}"), e.eventType)
      assert(!json.contains("\"job\": null"), e.eventType)
      EventSchema.assertValid(json)
    }
  }

  test("job changes an event's id: the same check by two jobs is two different events") {
    val a = ContractValidationEvent("demo@1.0.0", "PASSED", Nil, 1L, Map.empty, job = Some(sparkJob))
    val b = a.copy(job = Some(sparkJob.copy(jobId = Some("another_job"))))
    assert(NotificationJson.eventIdOf(a) != NotificationJson.eventIdOf(b))
    assert(NotificationJson.eventIdOf(a) != NotificationJson.eventIdOf(a.copy(job = None)))
  }

  test("a validation event's writeKey is written as writeKey, and as null when there is none") {
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    val event = ContractValidationEvent("c@1", "PASSED", Nil, 1L, Map.empty)
    assert(mapper.readTree(NotificationJson.toJson(event)).get("writeKey").isNull)
    assert(mapper.readTree(NotificationJson.toJson(event.copy(writeKey = Some("/out#3")))).get("writeKey").asText == "/out#3")
    EventSchema.assertValid(event.copy(writeKey = Some("/out#3")))
  }
}
