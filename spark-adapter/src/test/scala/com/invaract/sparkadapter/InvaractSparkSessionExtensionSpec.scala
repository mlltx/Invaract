// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.{ContractViolationException, ViolationType}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}

/** Proves `InvaractSparkSessionExtension`'s actual claim — that installing
  * Invaract via `spark.sql.extensions` + `spark.invaract.*` conf keys alone
  * genuinely works, with zero code beyond `SparkSession.builder()...` — so
  * this suite builds its own real `SparkSession`s the ordinary
  * `spark-submit`/end-user way (`.config("spark.sql.extensions", ...)`),
  * never touching `ContractEnforcementRule`/`withExtensions` directly the
  * way every other spec in this module does. Each test that needs a
  * session with different conf builds and stops its own — this class's
  * whole point is exercised at session-construction time (see its own
  * doc), so, unlike `ContractEnforcementRuleSpec`'s shared session, one
  * session per conf combination is unavoidable, not merely a convenience.
  */
class InvaractSparkSessionExtensionSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var scratchDir: Path = _

  override def beforeAll(): Unit = {
    scratchDir = Files.createTempDirectory("invaract-extension-test")
  }

  override def afterAll(): Unit = {
    // Best-effort: individual tests already stop their own sessions.
  }

  private def buildSession(confs: (String, String)*): SparkSession = {
    val builder = SparkSession
      .builder()
      .master("local[*]")
      .appName("InvaractSparkSessionExtensionSpec")
      .config("spark.sql.extensions", classOf[InvaractSparkSessionExtension].getName)
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
    val withConfs = confs.foldLeft(builder) { case (b, (k, v)) => b.config(k, v) }
    val session = withConfs.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    session
  }

  private val passingContractYaml =
    """id: extension_demo
      |version: "1.0.0"
      |outputs:
      |  - name: out
      |    location: OUTPUT_PATH
      |    schema:
      |      fields:
      |        - name: id
      |          type: long
      |          required: true
      |        - name: doubled
      |          type: long
      |          required: true
      |""".stripMargin

  test("a write satisfying its conf-attached contract executes normally, with zero code beyond building the session") {
    val outputPath = scratchDir.resolve("pass.parquet").toString
    val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
    Files.write(contractFile, passingContractYaml.replace("OUTPUT_PATH", outputPath).getBytes("UTF-8"))

    val spark = buildSession(
      InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString
    )
    try {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath) // must not throw
      assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally {
      spark.stop()
    }
  }

  test("a write violating its conf-attached contract is aborted before any data is written") {
    val outputPath = scratchDir.resolve("fail.parquet").toString
    val yaml =
      s"""id: extension_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin
    val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
    Files.write(contractFile, yaml.getBytes("UTF-8"))

    val spark = buildSession(
      InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString
    )
    try {
      val df = spark.range(5).withColumn("doubled", col("id") * 2) // no customer_name
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
      assert(!Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally {
      spark.stop()
    }
  }

  test("spark.invaract.dryRun=true never blocks a write, with no contract conf set at all") {
    val outputPath = scratchDir.resolve("dry_run.parquet").toString

    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true"
    )
    try {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath) // must not throw - nothing to violate
      assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally {
      spark.stop()
    }
  }

  test("spark.invaract.guaranteedRules lists the rules a job's code guarantees from configuration alone: in a dry run's logged draft, and in enforcement's events") {
    def write(spark: SparkSession, out: String): Unit =
      spark.range(5).filter("id > 0").select(col("id"), lit("GBP").as("currency")).write.mode("overwrite").parquet(out)

    val dry = buildSession(InvaractSparkSessionExtension.DryRunConfKey -> "true", ContractEnforcementRule.GuaranteedRulesConfKey -> "true")
    val drafts = try LogCapture.messages(classOf[InvaractSparkSessionExtension].getName, org.apache.logging.log4j.Level.WARN) {
      write(dry, scratchDir.resolve("ruled_dry").toString)
    }._2.mkString finally dry.stop()
    assert(drafts.contains("type: range") && drafts.contains("gte: 1") && drafts.contains("value: GBP"), drafts)

    val out = scratchDir.resolve("ruled").toString.replace('\\', '/') // a backslash is an escape in the YAML below
    val contract = Files.write(scratchDir.resolve("ruled.yaml"),
      s"""id: ruled
         |version: "1.0.0"
         |outputs:
         |  - { name: out, location: "$out", schema: { fields: [ { name: id, type: long, nullable: false }, { name: currency, type: string, nullable: false } ] } }
         |""".stripMargin.getBytes("UTF-8"))
    val events = scratchDir.resolve("ruled-events.jsonl")
    val notify = Files.write(scratchDir.resolve("ruled.properties"),
      s"sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\nsink.property.path=$events\n".replace('\\', '/').getBytes("UTF-8"))
    val enforced = buildSession(InvaractSparkSessionExtension.ContractConfKey -> contract.toString, "spark.invaract.notifyConfig" -> notify.toString,
      ContractEnforcementRule.GuaranteedRulesConfKey -> "true", "spark.invaract.rejectUndeclaredInputs" -> "false")
    try write(enforced, out) finally enforced.stop()
    val published = new String(Files.readAllBytes(events), "UTF-8")
    assert(published.contains("{ type: range, gte: 1 }") && published.contains("{ type: equals, value: GBP }"), published)

    // with no sink, in the driver's log: once, however often the write is checked or repeated
    def logged(confs: (String, String)*): List[String] = {
      val spark = buildSession(Seq(InvaractSparkSessionExtension.ContractConfKey -> contract.toString, "spark.invaract.rejectUndeclaredInputs" -> "false") ++ confs: _*)
      try LogCapture.messages("com.invaract.verification.VerificationPipeline$", org.apache.logging.log4j.Level.WARN) { write(spark, out); write(spark, out) }._2
        .filter(_.contains("does not declare")) finally spark.stop()
    }
    val on = ContractEnforcementRule.GuaranteedRulesConfKey -> "true"
    assert(logged(on, "spark.invaract.notifyConfig" -> notify.toString).isEmpty, "the sink has them")
    assert(logged().isEmpty, "not asked for")
    val List(line) = logged(on)
    assert(line.contains("contract ruled@1.0.0") && line.contains("id: { type: range, gte: 1 }; currency: { type: equals, value: GBP }"), line)
  }

  test("a dry run holds each draft to the organizational policy from configuration alone, in the log and in a sink's events, and blocks nothing") {
    val policy = Files.write(Files.createTempFile(scratchDir, "policy", ".yaml"),
      "version: \"1.0\"\npolicies:\n  - id: owner-required\n    type: require_extension\n    key: owner\n".getBytes("UTF-8"))
    val events = scratchDir.resolve("policy-events.jsonl")
    val dryRun = Seq(InvaractSparkSessionExtension.DryRunConfKey -> "true", ContractEnforcementRule.OrgPolicyConfKey -> policy.toString)
    def run(name: String, confs: (String, String)*): String = {
      val spark = buildSession(dryRun ++ confs: _*)
      val out = scratchDir.resolve(name).toString
      try LogCapture.messages(classOf[InvaractSparkSessionExtension].getName, org.apache.logging.log4j.Level.WARN) {
        spark.range(5).write.mode("overwrite").parquet(out)
        assert(Files.exists(java.nio.file.Paths.get(out)))
        spark.stop() // the job's summary is said as it ends
      }._2.mkString("\n")
      finally spark.stop()
    }
    val logged = run("policy_logged.parquet")
    assert(logged.contains("Enforcing this contract as it is: FAILED\n  - [ORG_POLICY_VIOLATION] ") && logged.contains("owner") && logged.contains("self-checks FAILED=1"))
    val owned = run("policy_owned.parquet", InvaractSparkSessionExtension.ContractMetadataConfPrefix + "owner" -> "orders")
    assert(owned.contains("owner: orders") && !owned.contains("ORG_POLICY") && owned.contains("Enforcing this contract would let the same write through."))
    // the whole job's contract, as it ends, and what to do with it
    assert(owned.contains("Invaract dry run summary: INFERRED=1; self-checks PASSED=1; merge MERGED\nOne contract for the whole job:\nid: "), owned)
    assert(owned.contains("set spark.invaract.contract to the file in place of spark.invaract.dryRun."))
    run("policy_sink.parquet", InvaractSparkSessionExtension.NotifyConfigConfKey -> fileSinkProps(events).toString)
    val published = new String(Files.readAllBytes(events), "UTF-8")
    assert(published.contains("\"selfCheck\": \"FAILED\"") && published.contains("ORG_POLICY_VIOLATION"))
  }

  test("neither spark.invaract.contract nor spark.invaract.dryRun set fails closed with a clear message") {
    val spark = buildSession() // no Invaract conf keys at all
    try {
      val ex = intercept[IllegalStateException] {
        spark.range(5).count() // any analyzed plan triggers the check rule
      }
      assert(ex.getMessage.contains(InvaractSparkSessionExtension.ContractConfKey))
      assert(ex.getMessage.contains(InvaractSparkSessionExtension.DryRunConfKey))
    } finally {
      spark.stop()
    }
  }

  test("a misspelt spark.invaract.* setting is refused with the setting it was probably meant to be") {
    val outputPath = scratchDir.resolve("typo.parquet").toString
    val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
    Files.write(contractFile, passingContractYaml.replace("OUTPUT_PATH", outputPath).getBytes("UTF-8"))
    val spark = buildSession(
      InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString,
      "spark.invaract.rejectUndeclaredInput" -> "true"
    )
    try {
      val ex = intercept[IllegalArgumentException](spark.range(5).count())
      assert(ex.getMessage.contains("'spark.invaract.rejectUndeclaredInput'"))
      assert(ex.getMessage.contains("Did you mean 'spark.invaract.rejectUndeclaredInputs'?"))
      // Still refused on the next query: a refusal is not remembered as "checked".
      intercept[IllegalArgumentException](spark.range(5).count())
    } finally {
      spark.stop()
    }
  }

  test("a dryRun that is not true or false counts as enforcing for the typo check: a misspelt setting next to it is refused") {
    val spark = buildSession("spark.invaract.dryRun" -> "yes", "spark.invaract.rejectUndeclaredInput" -> "true")
    try {
      val ex = intercept[IllegalArgumentException](spark.range(5).count())
      assert(ex.getMessage.contains("Did you mean 'spark.invaract.rejectUndeclaredInputs'?"), ex.getMessage)
    } finally {
      spark.stop()
    }
  }

  test("a misspelt dryRun is reported as the typo it is, not as a missing contract") {
    val spark = buildSession("spark.invaract.dryrun" -> "true")
    try {
      val ex = intercept[IllegalArgumentException](spark.range(5).count())
      assert(ex.getMessage.contains("Did you mean 'spark.invaract.dryRun'?"))
    } finally {
      spark.stop()
    }
  }

  test("in dry-run mode a misspelt setting is only warned about: the job is never stopped") {
    val outputPath = scratchDir.resolve("dry_run_typo.parquet").toString
    val spark = buildSession(InvaractSparkSessionExtension.DryRunConfKey -> "true", "spark.invaract.rejectUndeclaredInput" -> "true")
    try {
      spark.range(5).write.mode("overwrite").parquet(outputPath) // must not throw
      assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally {
      spark.stop()
    }
  }

  test("spark.invaract.notifyConfig attaches a real sink and listener purely via conf") {
    val outputPath = scratchDir.resolve("with_sink.parquet").toString
    val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
    Files.write(contractFile, passingContractYaml.replace("OUTPUT_PATH", outputPath).getBytes("UTF-8"))

    val eventsFile = scratchDir.resolve("events.jsonl")
    val notifyPropsFile = Files.createTempFile(scratchDir, "notify", ".properties")
    // java.util.Properties.load treats a bare backslash as the start of an
    // escape sequence, so interpolating eventsFile's raw path into the file
    // bytes corrupts it on Windows (a Windows temp path is full of them) -
    // the sink then silently writes somewhere other than eventsFile, and
    // this test's own read of eventsFile never finds it. Properties.store
    // escapes it correctly, the same fix applied to
    // ContractEnforcementRuleSpec's location-map fixtures for the same
    // reason.
    val notifyProps = new java.util.Properties()
    notifyProps.setProperty("sink.enabled", "true")
    notifyProps.setProperty("sink.class", "com.invaract.verification.notification.FileNotificationSink")
    notifyProps.setProperty("sink.property.path", eventsFile.toString)
    val notifyPropsOut = new java.io.FileOutputStream(notifyPropsFile.toFile)
    try notifyProps.store(notifyPropsOut, null)
    finally notifyPropsOut.close()

    val spark = buildSession(
      InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString,
      InvaractSparkSessionExtension.NotifyConfigConfKey -> notifyPropsFile.toString
    )
    try {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath)

      // QueryExecutionListener callbacks (the WriteEvent below) run
      // asynchronously on Spark's own listener thread - same brief poll
      // DemoJobHarness's own waitForTranslation uses for the same reason.
      val deadline = System.currentTimeMillis() + 15000
      while ((!Files.exists(eventsFile) || !new String(Files.readAllBytes(eventsFile), "UTF-8").contains("\"eventType\": \"WRITE\"")) && System.currentTimeMillis() < deadline) {
        Thread.sleep(100)
      }

      val events = new String(Files.readAllBytes(eventsFile), "UTF-8")
      assert(events.contains("\"eventType\": \"CONTRACT_VALIDATION\""), "sink attached purely via conf must receive the check's event")
      assert(events.contains("\"eventType\": \"WRITE\""), "the listener registered purely via conf must observe the completed write")
    } finally {
      spark.stop()
    }
  }

  test("spark.invaract.requireEventDelivery: a write whose event the sink cannot deliver, or with no sink, is refused and not written; one it delivers goes on") {
    val contractFor = (out: String) => {
      val file = Files.createTempFile(scratchDir, "contract", ".yaml")
      Files.write(file, passingContractYaml.replace("OUTPUT_PATH", out).getBytes("UTF-8"))
      file.toString
    }
    // Nothing listens on port 1: every attempt is refused at once, and retry.maxAttempts=1 gives up after the first.
    val unreachable = writeNotifyProps(
      "sink.enabled" -> "true",
      "sink.class" -> "com.invaract.verification.notification.HttpNotificationSink",
      "sink.property.url" -> "http://127.0.0.1:1/events",
      "sink.property.retry.maxAttempts" -> "1"
    )
    def refusal(out: String, confs: (String, String)*): ContractViolationException = {
      val spark = buildSession(Seq(InvaractSparkSessionExtension.ContractConfKey -> contractFor(out), "spark.invaract.requireEventDelivery" -> "true") ++ confs: _*)
      try intercept[ContractViolationException](spark.range(5).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(out))
      finally spark.stop()
    }

    val undelivered = scratchDir.resolve("undelivered.parquet").toString
    val ex = refusal(undelivered, InvaractSparkSessionExtension.NotifyConfigConfKey -> unreachable.toString)
    assert(ex.result.violations.map(v => (v.violationType, v.actual)) ==
      List(("EVENT_NOT_DELIVERED", Some("HttpNotificationSink could not deliver a CONTRACT_VALIDATION event to http://127.0.0.1:1/events"))))
    assert(!Files.exists(java.nio.file.Paths.get(undelivered)), "the refused write never ran")

    val unsunk = scratchDir.resolve("no_sink.parquet").toString
    assert(refusal(unsunk).result.violations.flatMap(_.actual) == List("no notification sink is configured"))
    assert(!Files.exists(java.nio.file.Paths.get(unsunk)))

    val delivered = scratchDir.resolve("delivered.parquet").toString
    val eventsFile = scratchDir.resolve("delivered_events.jsonl")
    val spark = buildSession(
      InvaractSparkSessionExtension.ContractConfKey -> contractFor(delivered),
      "spark.invaract.requireEventDelivery" -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> fileSinkProps(eventsFile).toString
    )
    try spark.range(5).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(delivered)
    finally spark.stop()
    assert(Files.exists(java.nio.file.Paths.get(delivered)))
    assert(eventLines(eventsFile).exists(l => l.contains("\"eventType\": \"CONTRACT_VALIDATION\"") && l.contains("\"status\": \"PASSED\"")))
  }

  test("the contract, the org policy, its overlays and the location map may each be named by a file: URI") {
    val out = scratchDir.resolve("uri_out.parquet").toString
    val locations = new java.util.Properties()
    locations.setProperty("report", out)
    val locationsFile = Files.createTempFile(scratchDir, "locations", ".properties")
    val locationsOut = Files.newOutputStream(locationsFile)
    try locations.store(locationsOut, null)
    finally locationsOut.close()
    def policy(id: String) =
      Files.write(
        Files.createTempFile(scratchDir, id, ".yaml"),
        s"""version: "1.0"
           |policies:
           |  - id: $id
           |    type: require_dataset_description
           |    scope: outputs
           |    description: "$id"
           |""".stripMargin.getBytes("UTF-8")
      ).toUri.toString
    val (base, overlayA, overlayB) = (policy("base-policy"), policy("overlay-a"), policy("overlay-b"))
    def contract(description: Boolean) = {
      val yaml = passingContractYaml.replace("OUTPUT_PATH", "ref://report")
      val described = if (description) yaml.replace("  - name: out\n", "  - name: out\n    description: the report\n") else yaml
      Files.write(Files.createTempFile(scratchDir, "contract", ".yaml"), described.getBytes("UTF-8")).toUri.toString
    }
    def write(contractUri: String): Unit = {
      val spark = buildSession(
        InvaractSparkSessionExtension.ContractConfKey -> contractUri,
        ContractEnforcementRule.OrgPolicyConfKey -> base,
        ContractEnforcementRule.OrgPolicyOverlaysConfKey -> s"$overlayA, $overlayB",
        ContractEnforcementRule.LocationMapConfKey -> locationsFile.toUri.toString
      )
      try spark.range(5).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(out)
      finally spark.stop()
    }
    assert(contract(description = true).startsWith("file:"))
    write(contract(description = true)) // must not throw: every file was read, the ref:// location resolved
    assert(Files.exists(java.nio.file.Paths.get(out)))
    val e = intercept[ContractViolationException](write(contract(description = false)))
    val refusedBy = e.result.violations.map(_.message).flatMap(m => List("base-policy", "overlay-a", "overlay-b").filter(id => m.contains(s"'$id'")))
    assert(refusedBy.toSet == Set("base-policy", "overlay-a", "overlay-b"), e.getMessage)
  }

  test("listed twice in spark.sql.extensions, Invaract checks each write once") {
    def validationsFor(extensions: String): Int = {
      val outputPath = scratchDir.resolve(s"twice_${extensions.count(_ == ',')}.parquet").toString
      val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
      Files.write(contractFile, passingContractYaml.replace("OUTPUT_PATH", outputPath).getBytes("UTF-8"))
      val eventsFile = Files.createTempDirectory(scratchDir, "events").resolve("events.jsonl")
      val notifyProps = new java.util.Properties()
      notifyProps.setProperty("sink.enabled", "true")
      notifyProps.setProperty("sink.class", "com.invaract.verification.notification.FileNotificationSink")
      notifyProps.setProperty("sink.property.path", eventsFile.toString)
      val notifyPropsFile = Files.createTempFile(scratchDir, "notify", ".properties")
      val notifyOut = new java.io.FileOutputStream(notifyPropsFile.toFile)
      try notifyProps.store(notifyOut, null)
      finally notifyOut.close()
      val spark = buildSession(
        "spark.sql.extensions" -> extensions,
        InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString,
        InvaractSparkSessionExtension.NotifyConfigConfKey -> notifyPropsFile.toString
      )
      try spark.range(5).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath)
      finally spark.stop()
      "\"eventType\": \"CONTRACT_VALIDATION\"".r.findAllMatchIn(new String(Files.readAllBytes(eventsFile), "UTF-8")).size
    }
    val name = classOf[InvaractSparkSessionExtension].getName
    assert(validationsFor(name) == 1)
    assert(validationsFor(s"$name, $name") == 1)
  }

  test("checkRuleFor: a contract satisfied still runs cleanly when accessed directly (no SparkSessionExtensions indirection)") {
    val outputPath = scratchDir.resolve("direct.parquet").toString
    val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
    Files.write(contractFile, passingContractYaml.replace("OUTPUT_PATH", outputPath).getBytes("UTF-8"))

    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("InvaractSparkSessionExtensionSpec-direct")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .config(InvaractSparkSessionExtension.ContractConfKey, contractFile.toString)
      .getOrCreate()
    try {
      spark.sparkContext.setLogLevel("ERROR")
      val rule = InvaractSparkSessionExtension.checkRuleFor
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath) // unchecked - no extension installed on this session
      rule(spark)(df.queryExecution.analyzed) // no write node in this captured plan -> no-op, must not throw
    } finally {
      spark.stop()
    }
  }

  private def writeNotifyProps(entries: (String, String)*): Path = {
    val file = Files.createTempFile(scratchDir, "notify", ".properties")
    val props = new java.util.Properties()
    entries.foreach { case (k, v) => props.setProperty(k, v) }
    val out = new java.io.FileOutputStream(file.toFile)
    try props.store(out, null)
    finally out.close()
    file
  }

  private def fileSinkProps(eventsFile: Path): Path =
    writeNotifyProps(
      "sink.enabled" -> "true",
      "sink.class" -> "com.invaract.verification.notification.FileNotificationSink",
      "sink.property.path" -> eventsFile.toString
    )

  private def eventLines(eventsFile: Path): List[String] =
    if (Files.exists(eventsFile)) new String(Files.readAllBytes(eventsFile), "UTF-8").split("\n").toList.filter(_.nonEmpty)
    else Nil

  test("dry-run + spark.invaract.notifyConfig reports every write and a job summary at application end, purely via conf") {
    val outputPath = scratchDir.resolve("dry_run_reporting.parquet").toString
    val eventsFile = scratchDir.resolve("dry_run_events.jsonl")

    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> fileSinkProps(eventsFile).toString,
      InvaractSparkSessionExtension.JobIdConfKey -> "e2e_job",
      InvaractSparkSessionExtension.JobMetadataConfPrefix + "team" -> "orders",
      InvaractSparkSessionExtension.ContractMetadataConfPrefix + "owner" -> "orders-team"
    )
    try {
      spark.range(5).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath)
      assert(Files.exists(java.nio.file.Paths.get(outputPath)), "dry-run never blocks the write")
    } finally {
      spark.stop() // posts SparkListenerApplicationEnd: this is what publishes the summary
    }

    val lines = eventLines(eventsFile)
    val inference = lines.filter(_.contains("\"eventType\": \"CONTRACT_INFERENCE\""))
    val summary = lines.filter(_.contains("\"eventType\": \"DRY_RUN_SUMMARY\""))
    assert(inference.size == 1, s"expected one inference event, got: $lines")
    assert(inference.head.contains("\"status\": \"INFERRED\""))
    assert(inference.head.contains("\"selfCheck\": \"PASSED\""))
    assert(inference.head.contains("\"jobId\": \"e2e_job\""))
    assert(inference.head.contains("\"team\": \"orders\""))
    assert(inference.head.contains("owner: orders-team"), "the published draft is tagged: its YAML carries an extensions block")
    assert(inference.head.contains("\"metadata\": {\"owner\": \"orders-team\"}"), "and the event's metadata is the contract's")
    assert(inference.head.contains("\"attributes\": {\"team\": \"orders\"}"), "while the run's own facts stay on job.attributes")
    assert(inference.head.contains("dry_run_reporting.parquet"))
    assert(summary.size == 1, s"expected exactly one summary at application end, got: $lines")
    assert(summary.head.contains("\"mergeStatus\": \"MERGED\""))
    assert(summary.head.contains("owner: orders-team"), "the merged contract keeps the tag")
    assert(summary.head.contains("\"statusCounts\": {\"INFERRED\": 1}"))
    assert(lines.indexWhere(_.contains("CONTRACT_INFERENCE")) < lines.indexWhere(_.contains("DRY_RUN_SUMMARY")))
  }

  test("dry-run + notifyConfig on a job that writes nothing still reports NO_WRITES_OBSERVED at application end") {
    val eventsFile = scratchDir.resolve("dry_run_no_writes.jsonl")
    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> fileSinkProps(eventsFile).toString
    )
    try assert(spark.range(5).count() == 5L)
    finally spark.stop()

    val lines = eventLines(eventsFile)
    assert(lines.size == 1, s"only the summary expected, got: $lines")
    assert(lines.head.contains("\"eventType\": \"DRY_RUN_SUMMARY\""))
    assert(lines.head.contains("\"NO_WRITES_OBSERVED\": 1"))
    assert(lines.head.contains("\"mergeStatus\": \"NO_DRAFTS\""))
  }

  test("dry-run with a disabled notifyConfig keeps the log-only behavior: no events, write still goes through") {
    val outputPath = scratchDir.resolve("dry_run_disabled_sink.parquet").toString
    val eventsFile = scratchDir.resolve("dry_run_disabled_events.jsonl")
    val disabled = writeNotifyProps("sink.enabled" -> "false", "sink.property.path" -> eventsFile.toString)
    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> disabled.toString
    )
    try spark.range(3).write.mode("overwrite").parquet(outputPath)
    finally spark.stop()
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    assert(eventLines(eventsFile).isEmpty)
  }

  test("a fan-out sink named in notifyConfig delivers dry-run events to every target, purely via conf") {
    val outputPath = scratchDir.resolve("dry_run_fanout.parquet").toString
    val everything = scratchDir.resolve("fanout_everything.jsonl")
    val problems = scratchDir.resolve("fanout_problems.jsonl")
    val notify = writeNotifyProps(
      "sink.enabled" -> "true",
      "sink.class" -> "com.invaract.verification.notification.FanOutNotificationSink",
      "sink.property.sinks" -> "all,problems",
      "sink.property.all.class" -> "com.invaract.verification.notification.FileNotificationSink",
      "sink.property.all.property.path" -> everything.toString,
      "sink.property.problems.class" -> "com.invaract.verification.notification.FileNotificationSink",
      "sink.property.problems.property.path" -> problems.toString,
      "sink.property.problems.statuses" -> "INFERRED_DEGRADED,SKIPPED_UNSUPPORTED,SKIPPED_UNRECOGNIZED,INFERENCE_ERROR"
    )
    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> notify.toString
    )
    try spark.range(3).write.mode("overwrite").parquet(outputPath)
    finally spark.stop()

    val all = eventLines(everything)
    assert(all.exists(_.contains("CONTRACT_INFERENCE")) && all.exists(_.contains("DRY_RUN_SUMMARY")))
    val onlyProblems = eventLines(problems)
    assert(!onlyProblems.exists(_.contains("CONTRACT_INFERENCE")), "a clean INFERRED draft is not a problem")
    assert(onlyProblems.exists(_.contains("DRY_RUN_SUMMARY")), "the end-of-job summary always passes")
  }

  test("dry-run with a notifyConfig that cannot be loaded warns and falls back to log-only instead of failing the job") {
    val outputPath = scratchDir.resolve("dry_run_bad_config.parquet").toString
    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> scratchDir.resolve("does-not-exist.properties").toString
    )
    try {
      spark.range(3).write.mode("overwrite").parquet(outputPath) // must not throw
      assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally spark.stop()
  }

  test("launched with a contract, a running job cannot switch to dry run or name its own contract to get a write through") {
    val declared = scratchDir.resolve("held_declared.parquet").toString
    val elsewhere = scratchDir.resolve("held_elsewhere.parquet").toString
    val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
    Files.write(contractFile, passingContractYaml.replace("OUTPUT_PATH", declared).getBytes("UTF-8"))
    val ownContract = Files.createTempFile(scratchDir, "own", ".yaml")
    Files.write(ownContract, passingContractYaml.replace("OUTPUT_PATH", elsewhere).getBytes("UTF-8"))
    val spark = buildSession(InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString)
    try {
      def refuses(session: SparkSession, settings: (String, String)*): Unit = {
        settings.foreach { case (k, v) => session.conf.set(k, v) }
        intercept[ContractViolationException](
          session.range(3).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(elsewhere)
        )
        assert(!Files.exists(java.nio.file.Paths.get(elsewhere)))
      }
      // Set before the session's first query, when its rule has not been built yet, and on sessions of their own.
      refuses(spark, InvaractSparkSessionExtension.DryRunConfKey -> "true")
      refuses(spark.newSession(), InvaractSparkSessionExtension.DryRunConfKey -> "true")
      refuses(spark.newSession(), InvaractSparkSessionExtension.ContractConfKey -> ownContract.toString)
    } finally spark.stop()
  }

  test("a dry run's sessions report as one job: one reporter and one summary, a draft of each write once; other settings, another job") {
    val events = scratchDir.resolve("sessions.jsonl")
    val out = scratchDir.resolve("sessions.parquet").toString
    val spark = buildSession(InvaractSparkSessionExtension.DryRunConfKey -> "true", InvaractSparkSessionExtension.NotifyConfigConfKey -> fileSinkProps(events).toString)
    try {
      val other = spark.newSession()
      other.conf.set(InvaractSparkSessionExtension.JobIdConfKey, "another")
      for (session <- List(spark, spark.newSession(), spark.newSession(), other)) session.range(3).write.mode("overwrite").parquet(out)
      assert(DryRunReporter.reportersOf(spark.sparkContext) == 2)
    } finally spark.stop()
    assert(DryRunReporter.reportersOf(spark.sparkContext) == 0, "nothing of an application that has ended is kept")
    val published = eventLines(events)
    for (kind <- List("CONTRACT_INFERENCE", "DRY_RUN_SUMMARY")) {
      val (others, shared) = published.filter(_.contains("\"eventType\": \"" + kind)).partition(_.contains("another"))
      assert(others.size == 1 && shared.size == 1, s"$kind: $published")
    }
  }

  test("a session's streams are asked for only when it reads one: Spark keeps a session it was asked them of until the application ends") {
    val events = scratchDir.resolve("streams.jsonl")
    val out = scratchDir.resolve("streams_out").toString
    val contract = Files.createTempFile(scratchDir, "streams", ".yaml")
    Files.write(contract, s"""id: streams
         |version: "1.0.0"
         |outputs:
         |  - { name: batch, location: "${out.replace('\\', '/')}/batch" }
         |  - { name: stream, location: "${out.replace('\\', '/')}/stream" }
         |""".stripMargin.getBytes("UTF-8"))
    val spark = buildSession(InvaractSparkSessionExtension.ContractConfKey -> contract.toString, "spark.invaract.rejectUndeclaredInputs" -> "false",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> fileSinkProps(events).toString)
    try {
      def kept = org.apache.spark.TestListenerBus.listening(spark.sparkContext).count(_ == "StreamingQueryListenerBus")
      for (_ <- 1 to 3) spark.newSession().range(3).write.mode("overwrite").parquet(s"$out/batch")
      assert(kept == 0)
      spark.newSession().readStream.schema("id long").parquet(s"$out/batch").writeStream.format("parquet").option("checkpointLocation", s"$out/checkpoint")
        .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow()).start(s"$out/stream").awaitTermination()
      org.apache.spark.TestListenerBus.drain(spark.sparkContext)
      assert(kept >= 1)
      val streamed = eventLines(events).filter(l => l.contains("\"eventType\": \"WRITE\"") && l.contains("\"streaming\": true"))
      assert(streamed.size == 1 && streamed.head.contains("\"rowCount\": 3"), eventLines(events))
    } finally spark.stop()
  }

  test("attached with a contract alone, an undeclared column and an unproven constraint each refuse a write; a setting relaxes each") {
    val output = scratchDir.resolve("strict_out.parquet").toString
    val contractFile = Files.createTempFile(scratchDir, "strict", ".yaml")
    Files.write(
      contractFile,
      passingContractYaml
        .replace("OUTPUT_PATH", output)
        .replace("- name: doubled\n          type: long\n          required: true",
          "- name: doubled\n          type: long\n          required: true\n          constraints:\n            - {type: range, lte: 5}")
        .getBytes("UTF-8")
    )
    def violations(confs: (String, String)*)(extra: Boolean, where: String = "true"): List[String] = {
      val spark = buildSession((InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString) +: confs: _*)
      try {
        val base = spark.range(3).withColumn("doubled", col("id") * 2)
        val written = (if (extra) base.withColumn("extra", col("id")) else base).where(where)
        written.write.mode("overwrite").parquet(output)
        Nil
      } catch {
        case e: ContractViolationException => e.result.violations.map(_.violationType)
      } finally spark.stop()
    }
    assert(violations()(extra = false) == List(ViolationType.DataQualityUnproven))
    assert(violations()(extra = false, "doubled <= 5L") == Nil, "a filter proves it")
    assert(violations()(extra = false, "doubled BETWEEN 0L AND 5L") == Nil, "and so does BETWEEN, however Spark plans it")
    assert(violations()(extra = false, "doubled BETWEEN 0L AND 6L") == List(ViolationType.DataQualityUnproven), "6 may or may not occur")
    assert(violations()(extra = false, "doubled > 5L") == List(ViolationType.DataQualityViolation), "nothing left can meet it")
    val unproven = ContractEnforcementRule.RequireProvenConstraintsConfKey -> "false"
    assert(violations(unproven)(extra = false) == Nil)
    assert(violations(unproven)(extra = true) == List(ViolationType.UndeclaredOutputColumn))
    assert(violations(unproven, ContractEnforcementRule.RejectUndeclaredFieldsConfKey -> "false")(extra = true) == Nil)
  }

  test("attached with a contract alone: an undeclared read is refused, and an undeclared column is refused when written, not when read") {
    val input = scratchDir.resolve("scope_in").toString
    val other = scratchDir.resolve("scope_other").toString
    val output = scratchDir.resolve("scope_out.parquet").toString
    val setup = SparkSession.builder().master("local[1]").appName("setup").config("spark.ui.enabled", "false").getOrCreate()
    try {
      setup.range(3).withColumn("unused", col("id")).write.mode("overwrite").parquet(input)
      setup.range(3).write.mode("overwrite").parquet(other)
    } finally setup.stop()
    val contractFile = Files.createTempFile(scratchDir, "scope", ".yaml")
    Files.write(
      contractFile,
      s"""id: scope
         |version: "1.0.0"
         |status: active
         |inputs:
         |  - { name: in, location: $input, schema: { fields: [ { name: id, type: long } ] } }
         |outputs:
         |  - { name: out, location: $output, schema: { fields: [ { name: id, type: long } ] } }
         |""".stripMargin.getBytes("UTF-8")
    )
    def violations(confs: (String, String)*)(job: SparkSession => org.apache.spark.sql.DataFrame): List[String] = {
      val spark = buildSession((InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString) +: confs: _*)
      try { job(spark).write.mode("overwrite").parquet(output); Nil }
      catch { case e: ContractViolationException => e.result.violations.map(_.violationType) }
      finally spark.stop()
    }
    def declaredOnly(s: SparkSession) = s.read.parquet(input).select("id")
    def joined(s: SparkSession) = declaredOnly(s).join(s.read.parquet(other), Seq("id"))
    def fromRdd(s: SparkSession) = { val df = declaredOnly(s); s.createDataFrame(df.rdd, df.schema) }

    assert(violations()(declaredOnly) == Nil, "the input's undeclared column 'unused' is only read")
    assert(violations(ContractEnforcementRule.RejectUndeclaredFieldsConfKey -> "true")(declaredOnly) == List(ViolationType.UndeclaredInputColumn))
    assert(violations()(s => s.read.parquet(input)) == List(ViolationType.UndeclaredOutputColumn), "written, it is refused")
    assert(violations()(joined) == List(ViolationType.UndeclaredInput))
    assert(violations(ContractEnforcementRule.RejectUndeclaredInputsConfKey -> "false")(joined) == Nil)
    assert(violations()(fromRdd) == List(ViolationType.UnverifiableWrite), "what an RDD was computed from cannot be seen")
  }

  test("dry-run with a sink.class that cannot be built falls back the same way") {
    val outputPath = scratchDir.resolve("dry_run_bad_class.parquet").toString
    val badClass = writeNotifyProps("sink.enabled" -> "true", "sink.class" -> "com.example.NoSuchSink")
    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> badClass.toString
    )
    try {
      spark.range(3).write.mode("overwrite").parquet(outputPath) // must not throw
      assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally spark.stop()
  }

  test("dry-run with a sink whose own configuration is invalid (a missing required property) falls back too") {
    val outputPath = scratchDir.resolve("dry_run_bad_sink_props.parquet").toString
    val noPath = writeNotifyProps(
      "sink.enabled" -> "true",
      "sink.class" -> "com.invaract.verification.notification.FileNotificationSink" // requires sink.property.path
    )
    val spark = buildSession(
      InvaractSparkSessionExtension.DryRunConfKey -> "true",
      InvaractSparkSessionExtension.NotifyConfigConfKey -> noPath.toString
    )
    try {
      spark.range(3).write.mode("overwrite").parquet(outputPath) // must not throw
      assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally spark.stop()
  }

  test("dryRunSink: none when notifyConfig is unset or disabled, a sink when it is valid, none when it is not") {
    val spark = buildSession(InvaractSparkSessionExtension.DryRunConfKey -> "true")
    try {
      assert(InvaractSparkSessionExtension.dryRunSink(spark).isEmpty)

      spark.conf.set(InvaractSparkSessionExtension.NotifyConfigConfKey, writeNotifyProps("sink.enabled" -> "false").toString)
      assert(InvaractSparkSessionExtension.dryRunSink(spark).isEmpty)

      spark.conf.set(InvaractSparkSessionExtension.NotifyConfigConfKey, fileSinkProps(scratchDir.resolve("sink_probe.jsonl")).toString)
      assert(InvaractSparkSessionExtension.dryRunSink(spark).isDefined)

      spark.conf.set(InvaractSparkSessionExtension.NotifyConfigConfKey, scratchDir.resolve("missing.properties").toString)
      assert(InvaractSparkSessionExtension.dryRunSink(spark).isEmpty)
    } finally spark.stop()
  }

  test("enforcement mode still fails loudly on a notifyConfig that cannot be loaded (only dry-run is lenient)") {
    val outputPath = scratchDir.resolve("enforce_bad_config.parquet").toString
    val contractFile = Files.createTempFile(scratchDir, "contract", ".yaml")
    Files.write(contractFile, passingContractYaml.replace("OUTPUT_PATH", outputPath).getBytes("UTF-8"))
    val spark = buildSession(
      InvaractSparkSessionExtension.ContractConfKey -> contractFile.toString,
      InvaractSparkSessionExtension.NotifyConfigConfKey -> scratchDir.resolve("does-not-exist.properties").toString
    )
    try {
      intercept[Exception] {
        spark.range(3).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath)
      }
      assert(!Files.exists(java.nio.file.Paths.get(outputPath)))
    } finally spark.stop()
  }
}
