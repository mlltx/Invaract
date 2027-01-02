// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.{ContractViolationException, RoleConformanceVerdict, StructuralVerifier, UnverifiableInput, VerificationOptions, VerificationPipeline, VerificationResult, Violation, ViolationType}
import com.invaract.verification.notification.ContractValidationEvent
import com.invaract.contract.ContractParser
import com.invaract.verification.notification.{NotificationSink, TestNotificationSink}

import io.delta.tables.DeltaTable
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DateType, TimestampType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.{Seconds, Span}

import java.nio.file.{Files, Path}

class ContractEnforcementRuleSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private var scratchDir: Path = _

  // The check rule is fixed at SparkSession construction time, but which
  // contract it enforces needs to vary per test. injectCheckRule's function
  // is invoked fresh on every analyzed plan, so a mutable cell it reads at
  // call time — not a value captured once at registration — lets one
  // session serve every test in this suite without the overhead of
  // stopping and rebuilding a SparkSession (and its SparkContext) per case.
  @volatile private var activeContract: Option[com.invaract.contract.Contract] = None
  @volatile private var activeOptions: VerificationOptions = ConnectorSpecBase.lenient
  @volatile private var activeSink: Option[NotificationSink] = None

  // Not read by any enforcement test above — a raw capture of every
  // analyzed plan the session produces, so a test can inspect
  // WriteCommandSupport's translation directly (e.g. its format
  // detection) without going through StructuralVerifier, which only
  // checks format when the contract *also* declares one and both sides
  // are known, and so wouldn't surface a wrong-format bug as a test
  // failure on its own.
  private val capturedPlans = scala.collection.mutable.ListBuffer.empty[LogicalPlan]

  // One per shared session, the same "one registry for the session's whole
  // lifetime" wiring forContract does for real (see that method's own doc).
  // Entries accumulate across tests harmlessly: a checkpoint only ever
  // resolves to a plan recorded under its own output attribute ids, which
  // are unique per Dataset.
  private val checkpointRegistry = new CheckpointRegistry

  override def beforeAll(): Unit = {
    scratchDir = Files.createTempDirectory("invaract-enforcement-test")

    spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("ContractEnforcementRuleSpec")
      .config("spark.sql.ansi.enabled", "false") // Spark 3's default, not Spark 4's
      // See SparkPlanAdapterSpec's beforeAll for why this is safe to add
      // to a session every other test in this suite also shares.
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", scratchDir.resolve("warehouse").toString)
      // Spark's default (200) is tuned for real clusters; every shuffle
      // (a MERGE's join included) against these few-row local fixtures
      // would otherwise spin up 200 tasks for no benefit - real,
      // measured overhead in a suite this size. Purely a physical-
      // execution parallelism knob, invisible to query results.
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .withExtensions { ext =>
        ext.injectCheckRule { _ => (plan: LogicalPlan) =>
          capturedPlans += plan
          activeContract.foreach(c =>
            ContractEnforcementRule.verifyOrThrow(c, plan, activeOptions, activeSink, checkpointRegistry = Some(checkpointRegistry))
          )
        }
      }
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    spark.stop()
    capturedPlans.clear() // held until the last suite has run otherwise (ConnectorSpecBase)
  }

  private def parseContract(yaml: String) = ContractParser.parse(yaml)

  private def withContract[T](yaml: String, options: VerificationOptions = ConnectorSpecBase.lenient, sink: Option[NotificationSink] = None)(
      body: => T
  ): T = {
    activeContract = Some(parseContract(yaml))
    activeOptions = options
    activeSink = sink
    try body
    finally {
      activeContract = None
      activeSink = None
    }
  }

  private val passingContractYaml =
    """id: enforcement_demo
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

  test("PASS: a write satisfying its contract executes normally, output file created") {
    val outputPath = scratchDir.resolve("pass.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)

    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("FAIL: a write violating its contract is aborted before any data is written") {
    val outputPath = scratchDir.resolve("fail_missing_column.parquet").toString
    val yaml =
      s"""id: enforcement_demo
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

    val ex = withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
  }

  test("FAIL: the refusal's message shows the plan without the text, dates and classified values the job compares with") {
    val outputPath = scratchDir.resolve("fail_hidden_literals.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath).replace("          type: long\n          required: true\n        - name: doubled", "          type: long\n          required: true\n          sensitivityTags: [pii]\n        - name: doubled")
    val ex = withContract(yaml, ConnectorSpecBase.lenient.copy(rejectUndeclaredFields = true)) {
      val df = spark.range(5)
        .filter(col("id") =!= lit("SSN-123-45-6789").cast("long"))
        .filter(col("id") < 4)
        .withColumn("label", lit("internal-secret"))
        .withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException](df.write.mode("overwrite").parquet(outputPath))
    }
    val message = ex.getMessage
    assert(ex.result.violations.exists(_.violationType == ViolationType.UndeclaredOutputColumn), message)
    assert(!message.contains("SSN-123-45-6789") && !message.contains("internal-secret"), message)
    assert(message.contains("label = <hidden string>"), message)
    assert(message.contains("Filter(id < CAST(<hidden integer> AS bigint))"), "a number next to a classified output column: " + message)
    assert(message.contains("Filter(NOT id = CAST(<hidden string> AS bigint))"), message)
  }

  test("FAIL: the refusal's message hides a number compared with a column computed from a tagged input field") {
    val inputPath = scratchDir.resolve("staff.parquet").toString
    val outputPath = scratchDir.resolve("fail_hidden_computed.parquet").toString
    spark.range(5).select(col("id"), (col("id") * 1000).as("salary")).write.mode("overwrite").parquet(inputPath)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: staff
         |    location: $inputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |        - name: salary
         |          type: long
         |          sensitivityTags: [pii]
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |        - name: missing
         |          type: string
         |          required: true
         |""".stripMargin
    val ex = withContract(yaml) {
      val df = spark.read.parquet(inputPath)
        .withColumn("doubled", col("salary") * 2)
        .filter(col("doubled") > 171717)
        .groupBy(col("id")).agg(org.apache.spark.sql.functions.max(col("doubled")).as("top"))
        .filter(col("top") < 181818)
        .filter(col("id") > 191919)
        .select("id")
      intercept[ContractViolationException](df.write.mode("overwrite").parquet(outputPath))
    }
    val message = ex.getMessage
    assert(!message.contains("171717") && !message.contains("181818"), message)
    assert(message.contains("<hidden integer>"), message)
    assert(message.contains("191919"), "a number next to an untagged column is shown: " + message)
  }

  // The notification sink's PASS/FAIL pair for verifyOrThrow's write
  // branch: a ContractValidationEvent must be published for *every* check
  // (mirroring the PASS/FAIL tests above), not just failures - a caller
  // wiring up a sink cares about "the contract was evaluated," including
  // every time it was satisfied, not only when it's about to reject a
  // write.
  test("PASS: a satisfied contract still publishes a ContractValidationEvent, with status PASSED and no violations") {
    val outputPath = scratchDir.resolve("pass_notify.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)
    val sink = new TestNotificationSink

    withContract(yaml, sink = Some(sink)) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath)
    }

    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
    assert(events.nonEmpty, "expected at least one ContractValidationEvent")
    val event = events.last
    assert(event.status == "PASSED")
    assert(event.violations.isEmpty)
    assert(event.contract == "enforcement_demo@1.0.0")
    // This suite's shared check rule calls verifyOrThrow directly (not
    // through forContract), so no runId is ever supplied - None
    // is the correct default, not an oversight, confirmed alongside the
    // forContract(contract, options, sink) test below which does thread a
    // real one through.
    assert(event.runId.isEmpty)
  }

  test("FAIL: a violated contract publishes a ContractValidationEvent (status FAILED, carrying the violation) before throwing") {
    val outputPath = scratchDir.resolve("fail_notify.parquet").toString
    val yaml =
      s"""id: enforcement_demo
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
    val sink = new TestNotificationSink

    withContract(yaml, sink = Some(sink)) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
    assert(events.nonEmpty, "expected at least one ContractValidationEvent, even though the write was rejected")
    val event = events.last
    assert(event.status == "FAILED")
    assert(event.violations.exists(_.violationType == ViolationType.MissingOutputField))
  }

  test("no sink configured: verifyOrThrow behaves exactly as before, publishing nothing and still enforcing") {
    val outputPath = scratchDir.resolve("no_sink.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)

    // activeSink defaults to None via withContract - this is the existing
    // PASS path, just re-asserted under the new 4-arg verifyOrThrow to
    // prove the added sink parameter changes nothing when absent.
    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  // A real Spark .checkpoint() call between reading a declared input and
  // the checked write. Confirmed directly (not assumed) which of
  // .cache()/.checkpoint() actually reaches ContractEnforcementRule this
  // way: injectCheckRule fires during Spark's own checkAnalysis, which
  // happens BEFORE QueryExecution.withCachedData ever substitutes a cached
  // subtree with InMemoryRelation - so a bare .cache()/.persist() alone
  // never actually shows InMemoryRelation to this check rule; captured a
  // real checked plan's tree to confirm (still `Relation ... csv`, not
  // InMemoryRelation, after .cache().count()). .checkpoint() is different:
  // it eagerly rebuilds the returned Dataset's own analyzed plan as a
  // LogicalRDD immediately, before any later action's analysis even
  // begins, so it genuinely reaches the check rule this way - confirmed
  // the same way (a captured real checked plan showing `LogicalRDD [...]`
  // in place of the original Read). Proves the fix end-to-end against a
  // real SparkSession, real checkpointing, and a real published
  // notification event - not just the hand-constructed ir.Plan trees
  // StructuralVerifierSpec exercises the same StructuralVerifier logic
  // against. SparkPlanAdapterSpec separately covers InMemoryRelation
  // translation directly (bypassing ContractEnforcementRule, the same way
  // a caller other than it could still hand SparkPlanAdapter a
  // post-cache-substitution plan).
  test("PASS: a declared input read through a real .checkpoint() boundary is not falsely reported as MISSING_INPUT") {
    val inputPath = scratchDir.resolve("cache_input.csv").toString
    val outputPath = scratchDir.resolve("cache_output.parquet").toString
    Files.write(java.nio.file.Paths.get(inputPath), "id,value\n1,10\n2,20\n".getBytes)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: raw
         |    location: $inputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: integer
         |          required: true
         |          nullable: true
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: integer
         |          required: true
         |          nullable: true
         |        - name: doubled
         |          type: integer
         |          required: true
         |          nullable: true
         |""".stripMargin
    val sink = new TestNotificationSink

    spark.sparkContext.setCheckpointDir(scratchDir.resolve("checkpoints").toString)
    withContract(yaml, sink = Some(sink)) {
      val raw = spark.read.option("header", "true").option("inferSchema", "true").csv(inputPath)
      val checkpointed = raw.checkpoint()
      val df = checkpointed.withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)), "the write must not be blocked by a false-positive MISSING_INPUT")

    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
    assert(events.nonEmpty, "expected at least one ContractValidationEvent")
    val event = events.last
    assert(event.status == "PASSED", s"expected PASSED, got violations: ${event.violations}")
    assert(!event.violations.exists(_.violationType == ViolationType.MissingInput))
    // Resolved, not merely excused: the checkpoint's real pre-image was
    // spliced back in, so 'raw' was simply read.
    assert(event.unverifiableInputs.isEmpty, s"expected the checkpoint to resolve, got: ${event.unverifiableInputs}")
  }

  // A checkpoint following a JOIN of two declared inputs, with a
  // column-dropping .select() before it (a normal, even encouraged pattern
  // - shrinking what gets persisted): the checkpoint's own output columns
  // (order_id, name) cover neither input's full declared field set, so
  // nothing about its *shape* identifies what fed it. CheckpointRegistry
  // resolves it by attribute id instead - synchronously, so the write is
  // checked immediately after .checkpoint() with no waiting.
  test("PASS: both inputs of a multi-input join survive a column-dropping .select() + .checkpoint() boundary, not falsely reported as MISSING_INPUT") {
    val ordersPath = scratchDir.resolve("join_checkpoint_orders.csv").toString
    val customersPath = scratchDir.resolve("join_checkpoint_customers.csv").toString
    val outputPath = scratchDir.resolve("join_checkpoint_output.parquet").toString
    Files.write(java.nio.file.Paths.get(ordersPath), "order_id,customer_id,amount\n1,a,100\n2,b,200\n".getBytes)
    Files.write(java.nio.file.Paths.get(customersPath), "customer_id,name,state\na,Alice,NY\nb,Bob,CA\n".getBytes)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: orders
         |    location: $ordersPath
         |    schema:
         |      fields:
         |        - name: order_id
         |          type: integer
         |          required: true
         |          nullable: true
         |        - name: customer_id
         |          type: string
         |          required: true
         |          nullable: true
         |        - name: amount
         |          type: integer
         |          required: true
         |          nullable: true
         |  - name: customers
         |    location: $customersPath
         |    schema:
         |      fields:
         |        - name: customer_id
         |          type: string
         |          required: true
         |          nullable: true
         |        - name: name
         |          type: string
         |          required: true
         |          nullable: true
         |        - name: state
         |          type: string
         |          required: true
         |          nullable: true
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: order_id
         |          type: integer
         |          required: true
         |          nullable: true
         |        - name: name
         |          type: string
         |          required: true
         |          nullable: true
         |""".stripMargin
    val sink = new TestNotificationSink

    spark.sparkContext.setCheckpointDir(scratchDir.resolve("join_checkpoints").toString)
    withContract(yaml, sink = Some(sink)) {
      val orders = spark.read.option("header", "true").option("inferSchema", "true").csv(ordersPath)
      val customers = spark.read.option("header", "true").option("inferSchema", "true").csv(customersPath)
      val joined = orders.join(customers, "customer_id").select(orders("order_id"), customers("name"))
      val checkpointed = joined.checkpoint(true)

      checkpointed.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)), "the write must not be blocked by a false-positive MISSING_INPUT")

    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
    assert(events.nonEmpty, "expected at least one ContractValidationEvent")
    val event = events.last
    assert(event.status == "PASSED", s"expected PASSED, got violations: ${event.violations}")
    assert(!event.violations.exists(_.violationType == ViolationType.MissingInput), s"expected no MISSING_INPUT, got: ${event.violations}")
    assert(event.unverifiableInputs.isEmpty, s"both inputs should be plainly read through the resolved checkpoint, got: ${event.unverifiableInputs}")
  }

  test("FAIL: a genuinely missing input is still blocked even when the job checkpoints (and reads) another input - a resolved checkpoint excuses nothing") {
    val realPath = scratchDir.resolve("precise_real.csv").toString
    val missingPath = scratchDir.resolve("precise_never_read.csv").toString
    val outputPath = scratchDir.resolve("precise_output.parquet").toString
    Files.write(java.nio.file.Paths.get(realPath), "id\n1\n2\n".getBytes)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: real
         |    location: $realPath
         |    schema: {fields: [{name: id, type: integer, nullable: true}]}
         |  - name: never_read
         |    location: $missingPath
         |    schema: {fields: [{name: id, type: integer, nullable: true}]}
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: id, type: integer, nullable: true}]}
         |""".stripMargin

    spark.sparkContext.setCheckpointDir(scratchDir.resolve("precise_checkpoints").toString)
    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.read.option("header", "true").option("inferSchema", "true").csv(realPath).checkpoint(true)
          .write.mode("overwrite").parquet(outputPath)
      }
    }

    val missing = ex.result.violations.filter(_.violationType == ViolationType.MissingInput)
    assert(missing.map(_.location) == List(Some(missingPath)), ex.result.violations.toString)
    assert(ex.result.unverifiableInputs.isEmpty)
    assert(!Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  // A self-join of a checkpointed Dataset: Spark gives the second reference a
  // copy of the checkpoint's LogicalRDD with fresh attribute ids (same rdd).
  // The first reference still carries the origin's ids, so the declared inputs
  // were always *found* - what broke was the copy staying an opaque boundary,
  // which turned a genuinely unread input from a blocking MISSING_INPUT into a
  // report-only UnverifiableInput (and made the fingerprint differ from the
  // un-checkpointed twin's).
  private val selfJoinInputSchema =
    "{fields: [{name: order_id, type: integer, nullable: true}, {name: customer_id, type: string, nullable: true}, {name: amount, type: integer, nullable: true}]}"

  test("PASS: inputs read through a self-join of a checkpointed Dataset are found on both sides - nothing is unverifiable") {
    val ordersPath = scratchDir.resolve("selfjoin_orders.csv").toString
    val customersPath = scratchDir.resolve("selfjoin_customers.csv").toString
    val outputPath = scratchDir.resolve("selfjoin_output.parquet").toString
    Files.write(java.nio.file.Paths.get(ordersPath), "order_id,customer_id,amount\n1,a,100\n2,b,200\n".getBytes)
    Files.write(java.nio.file.Paths.get(customersPath), "customer_id,name,state\na,Alice,NY\nb,Bob,CA\n".getBytes)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: orders
         |    location: $ordersPath
         |    schema: $selfJoinInputSchema
         |  - name: customers
         |    location: $customersPath
         |    schema: {fields: [{name: customer_id, type: string, nullable: true}, {name: name, type: string, nullable: true}, {name: state, type: string, nullable: true}]}
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: order_id, type: integer, nullable: true}, {name: name, type: string, nullable: true}]}
         |""".stripMargin
    val sink = new TestNotificationSink

    spark.sparkContext.setCheckpointDir(scratchDir.resolve("selfjoin_checkpoints").toString)
    withContract(yaml, sink = Some(sink)) {
      val orders = spark.read.option("header", "true").option("inferSchema", "true").csv(ordersPath)
      val customers = spark.read.option("header", "true").option("inferSchema", "true").csv(customersPath)
      val ck = orders.join(customers, "customer_id").select(orders("order_id"), customers("name")).checkpoint(true)
      ck.as("l").join(ck.as("r"), col("l.order_id") === col("r.order_id"))
        .select(col("l.order_id"), col("r.name")).write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
    val event = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
    assert(event.status == "PASSED", event.violations.toString)
    assert(event.unverifiableInputs.isEmpty, event.unverifiableInputs.toString)
  }

  test("FAIL: a genuinely unread input is still BLOCKED when the job self-joins a checkpoint - the copy's boundary no longer makes it 'unverifiable'") {
    val realPath = scratchDir.resolve("selfjoin_typo_real.csv").toString
    val typoPath = scratchDir.resolve("selfjoin_typo_never_read.csv").toString
    val outputPath = scratchDir.resolve("selfjoin_typo_output.parquet").toString
    Files.write(java.nio.file.Paths.get(realPath), "order_id,customer_id,amount\n1,a,100\n2,b,200\n".getBytes)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: real
         |    location: $realPath
         |    schema: $selfJoinInputSchema
         |  - name: typo
         |    location: $typoPath
         |    schema: $selfJoinInputSchema
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: order_id, type: integer, nullable: true}, {name: amount, type: integer, nullable: true}]}
         |""".stripMargin

    spark.sparkContext.setCheckpointDir(scratchDir.resolve("selfjoin_typo_checkpoints").toString)
    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        val ck = spark.read.option("header", "true").option("inferSchema", "true").csv(realPath).checkpoint(true)
        ck.as("l").join(ck.as("r"), col("l.order_id") === col("r.order_id"))
          .select(col("l.order_id"), col("r.amount")).write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(ex.result.violations.filter(_.violationType == ViolationType.MissingInput).map(_.location) == List(Some(typoPath)), ex.result.violations.toString)
    assert(ex.result.unverifiableInputs.isEmpty, ex.result.unverifiableInputs.toString)
    assert(!Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("PASS with UnverifiableInput: a checkpoint whose origin the rule never saw stays opaque, and the unread input is reported unverifiable, not missing") {
    val inputPath = scratchDir.resolve("unseen_origin.csv").toString
    val outputPath = scratchDir.resolve("unseen_origin_output.parquet").toString
    Files.write(java.nio.file.Paths.get(inputPath), "id\n1\n2\n".getBytes)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: raw
         |    location: $inputPath
         |    schema: {fields: [{name: id, type: integer, nullable: true}]}
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: id, type: integer, nullable: true}]}
         |""".stripMargin
    val sink = new TestNotificationSink

    spark.sparkContext.setCheckpointDir(scratchDir.resolve("unseen_checkpoints").toString)
    // Created while NO contract is active, so the check rule never records the origin.
    val checkpointed = spark.read.option("header", "true").option("inferSchema", "true").csv(inputPath).checkpoint(true)
    withContract(yaml, sink = Some(sink)) {
      checkpointed.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    val event = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
    assert(event.status == "PASSED", event.violations.toString)
    assert(event.unverifiableInputs.map(_.inputName) == List("raw"))
    assert(event.unverifiableInputs.head.unknownNodeTypes == List("LogicalRDD"))
  }

  // SparkAdapterListener.lastWrite is the one place a listener exposes a translated
  // plan (a WriteEvent carries no lineage). It must describe the same, resolved plan
  // the ContractValidationEvent for that write was built from.
  private def onlyWritesTo(name: String)(r: TranslationResult): Boolean =
    r.plan match {
      case w: com.invaract.ir.Write => w.dataset.location.contains(name)
      case _ => false
    }

  private def checkpointContractYaml(inputPath: String, outputPath: String) =
    s"""id: enforcement_demo
       |version: "1.0.0"
       |inputs:
       |  - name: raw
       |    location: $inputPath
       |    schema: {fields: [{name: id, type: integer, nullable: true}]}
       |outputs:
       |  - name: out
       |    location: $outputPath
       |    schema: {fields: [{name: id, type: integer, nullable: true}]}
       |""".stripMargin

  test("read, checkpoint, write: lastWrite shows the real Read (no LogicalRDD), agreeing with the ContractValidationEvent") {
    val inputPath = scratchDir.resolve("lw_resolved_in.csv").toString
    val outputPath = scratchDir.resolve("lw_resolved_out.parquet").toString
    Files.write(java.nio.file.Paths.get(inputPath), "id\n1\n2\n".getBytes)
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("lw_resolved_ckpt").toString)
    val sink = new TestNotificationSink
    val listener = new SparkAdapterListener(Some(sink), None)
    spark.listenerManager.register(listener)
    try {
      withContract(checkpointContractYaml(inputPath, outputPath), sink = Some(sink)) {
        spark.read.option("header", "true").option("inferSchema", "true").csv(inputPath).checkpoint(true)
          .write.mode("overwrite").parquet(outputPath)
      }

      val translation = eventually(timeout(Span(5, Seconds))) {
        listener.lastWrite.filter(onlyWritesTo("lw_resolved_out")).getOrElse(fail("listener has not captured the write yet"))
      }
      assert(StructuralVerifier.collectReads(translation.plan).map(_.dataset.location.split('/').last) == List("lw_resolved_in.csv"))
      assert(StructuralVerifier.collectUnknownPlans(translation.plan).isEmpty, com.invaract.ir.PlanPrinter.render(translation.plan))
      val validation = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
      assert(validation.status == "PASSED" && validation.unverifiableInputs.isEmpty, validation.toString)
    } finally spark.listenerManager.unregister(listener)
  }

  test("read, checkpoint, write with a checkpoint the rule never saw: lastWrite keeps the opaque LogicalRDD, matching the event's UnverifiableInput") {
    val inputPath = scratchDir.resolve("lw_unseen_in.csv").toString
    val outputPath = scratchDir.resolve("lw_unseen_out.parquet").toString
    Files.write(java.nio.file.Paths.get(inputPath), "id\n1\n2\n".getBytes)
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("lw_unseen_ckpt").toString)
    val sink = new TestNotificationSink
    val listener = new SparkAdapterListener(Some(sink), None)
    spark.listenerManager.register(listener)
    try {
      val checkpointed = spark.read.option("header", "true").option("inferSchema", "true").csv(inputPath).checkpoint(true) // no contract active
      withContract(checkpointContractYaml(inputPath, outputPath), sink = Some(sink)) {
        checkpointed.write.mode("overwrite").parquet(outputPath)
      }

      val translation = eventually(timeout(Span(5, Seconds))) {
        listener.lastWrite.filter(onlyWritesTo("lw_unseen_out")).getOrElse(fail("listener has not captured the write yet"))
      }
      assert(StructuralVerifier.collectUnknownPlans(translation.plan).map(_.sourceType) == List("LogicalRDD"))
      val validation = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
      assert(validation.unverifiableInputs.map(_.inputName) == List("raw"))
    } finally spark.listenerManager.unregister(listener)
  }

  // Runs `write` (a checkpointed read) under an active contract and returns every write plan the
  // listener receives, each with what the listener reports for it. A CTAS/RTAS-style write reaches
  // it as TWO analyzed plans (the outer command and the write it runs) - both seen by the rule.
  // Waits until the listener has been handed every plan class in `expectedRoots`: its callbacks
  // arrive asynchronously, in no guaranteed order.
  private def writesSeenAfterCheckpoint(label: String, outputName: String, expectedRoots: Set[String], declaredOutput: Option[String] = None)(
      write: (org.apache.spark.sql.DataFrame, String) => Unit
  ): List[(LogicalPlan, TranslationResult)] = {
    val inputPath = scratchDir.resolve(s"${label}_in.csv").toString
    val outputPath = scratchDir.resolve(outputName).toString
    Files.write(java.nio.file.Paths.get(inputPath), "id\n1\n2\n".getBytes)
    spark.sparkContext.setCheckpointDir(scratchDir.resolve(s"${label}_ckpt").toString)
    val seen = new java.util.concurrent.CopyOnWriteArrayList[(LogicalPlan, TranslationResult)]()
    val listener = new org.apache.spark.sql.util.QueryExecutionListener {
      override def onSuccess(funcName: String, qe: org.apache.spark.sql.execution.QueryExecution, durationNs: Long): Unit =
        if (WriteCommandSupport.combined.isDefinedAt(qe.analyzed)) seen.add((qe.analyzed, SparkAdapterListener.translationFor(qe.analyzed)))
      override def onFailure(funcName: String, qe: org.apache.spark.sql.execution.QueryExecution, exception: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    try {
      withContract(checkpointContractYaml(inputPath, declaredOutput.getOrElse(outputPath))) {
        write(spark.read.option("header", "true").option("inferSchema", "true").csv(inputPath).checkpoint(true), outputPath)
      }
      eventually(timeout(Span(5, Seconds))) {
        val w = seen.toArray.toList.asInstanceOf[List[(LogicalPlan, TranslationResult)]].filter(_._2.plan.toString.contains(declaredOutput.getOrElse(outputName)))
        assert(expectedRoots.subsetOf(w.map(_._1.getClass.getSimpleName).toSet), s"the listener has only seen ${w.map(_._1.getClass.getSimpleName)} of $expectedRoots so far")
        w
      }
    } finally spark.listenerManager.unregister(listener)
  }

  private def assertEveryWritePlanResolved(writes: List[(LogicalPlan, TranslationResult)]): Unit =
    writes.foreach { case (analyzed, reported) =>
      val root = analyzed.getClass.getSimpleName
      assert(StructuralVerifier.collectReads(reported.plan).size == 1, s"$root: ${com.invaract.ir.PlanPrinter.render(reported.plan)}")
      assert(StructuralVerifier.collectUnknownPlans(reported.plan).isEmpty, root)
      // ... and it is exactly what the rule itself saw for that plan: its translation, where the insert inside a
      // new-table create also names the table it fills (TableCreations), which its own plan cannot.
      val fresh = SparkPlanAdapter.translate(checkpointRegistry.substitute(analyzed).plan).plan
      val withoutClaim = (reported.plan, fresh) match {
        case (w: com.invaract.ir.Write, f: com.invaract.ir.Write) if f.catalog.isEmpty => w.copy(catalog = None)
        case (p, _)                                                                     => p
      }
      assert(withoutClaim == fresh, root)
    }

  test("a CTAS-style .saveAsTable() after a checkpoint: BOTH write plans (outer CreateDataSourceTableAsSelectCommand, inner insert) are resolved") {
    val writes = writesSeenAfterCheckpoint("lw_ctas", "lw_ctas_out", Set("CreateDataSourceTableAsSelectCommand", "InsertIntoHadoopFsRelationCommand")) { (df, out) =>
      df.write.option("path", out).mode("overwrite").saveAsTable("lw_ctas_tbl")
    }
    assertEveryWritePlanResolved(writes)
    // Both name the table: the outer from its own plan, the inner insert through TableCreations.
    writes.foreach { case (analyzed, reported) =>
      val table = reported.plan match { case w: com.invaract.ir.Write => w.catalog.flatMap(_.table); case _ => None }
      assert(table.contains("lw_ctas_tbl"), analyzed.getClass.getSimpleName)
    }
  }

  test("a .format(\"delta\").save() after a checkpoint (SaveIntoDataSourceCommand): the write plan is resolved") {
    val writes = writesSeenAfterCheckpoint("lw_delta_save", "lw_delta_save_out", Set("SaveIntoDataSourceCommand")) { (df, out) =>
      df.write.format("delta").mode("overwrite").save(out)
    }
    assertEveryWritePlanResolved(writes)
  }

  test("a Delta .saveAsTable() overwrite after a checkpoint (ReplaceTableAsSelect): BOTH write plans are resolved") {
    val writes = writesSeenAfterCheckpoint(
      "lw_delta_rtas", "lw_delta_rtas_out", Set("ReplaceTableAsSelect", "OverwriteByExpression"), Some("spark_catalog.default.lw_delta_rtas_tbl")
    ) { (df, out) =>
      df.write.format("delta").option("path", out).mode("overwrite").saveAsTable("lw_delta_rtas_tbl")
    }
    assertEveryWritePlanResolved(writes)
  }

  private val deltaSaveInputSchema = "{fields: [{name: id, type: integer, nullable: true}]}"

  test("PASS: a declared input read, checkpointed, then written with .format(\"delta\").save() is found - nothing unverifiable") {
    val inputPath = scratchDir.resolve("delta_ck_in.csv").toString
    val outputPath = scratchDir.resolve("delta_ck_out").toString
    Files.write(java.nio.file.Paths.get(inputPath), "id\n1\n2\n".getBytes)
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("delta_ck_ckpt").toString)
    val sink = new TestNotificationSink

    withContract(checkpointContractYaml(inputPath, outputPath), sink = Some(sink)) {
      spark.read.option("header", "true").option("inferSchema", "true").csv(inputPath).checkpoint(true)
        .write.format("delta").mode("overwrite").save(outputPath) // must not throw
    }

    val event = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
    assert(event.status == "PASSED", event.violations.toString)
    assert(event.unverifiableInputs.isEmpty, event.unverifiableInputs.toString)
  }

  test("FAIL: a typo'd input is BLOCKED for a checkpointed .format(\"delta\").save() - it used to be a report-only UnverifiableInput") {
    val realPath = scratchDir.resolve("delta_typo_real.csv").toString
    val typoPath = scratchDir.resolve("delta_typo_never_read.csv").toString
    val outputPath = scratchDir.resolve("delta_typo_out").toString
    Files.write(java.nio.file.Paths.get(realPath), "id\n1\n2\n".getBytes)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: real
         |    location: $realPath
         |    schema: $deltaSaveInputSchema
         |  - name: typo
         |    location: $typoPath
         |    schema: $deltaSaveInputSchema
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: $deltaSaveInputSchema
         |""".stripMargin
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("delta_typo_ckpt").toString)

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.read.option("header", "true").option("inferSchema", "true").csv(realPath).checkpoint(true)
          .write.format("delta").mode("overwrite").save(outputPath)
      }
    }

    assert(ex.result.violations.filter(_.violationType == ViolationType.MissingInput).map(_.location) == List(Some(typoPath)), ex.result.violations.toString)
    assert(ex.result.unverifiableInputs.isEmpty, ex.result.unverifiableInputs.toString)
  }

  test("computeFingerprint = true: a checkpointed .format(\"delta\").save() fingerprints like the un-checkpointed one, with no fingerprint warning") {
    val outputPath = scratchDir.resolve("delta_fp_out").toString
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("delta_fp_ckpt").toString)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: id, type: long, required: true}, {name: doubled, type: long, required: true}]}
         |""".stripMargin

    def fingerprintJob(checkpoint: Boolean): (com.invaract.fingerprint.TransformationFingerprint, List[String]) = {
      val sink = new TestNotificationSink
      val (_, warnings) = enforcementRuleWarnings {
        withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
          val base = spark.range(5)
          (if (checkpoint) base.checkpoint(true) else base).withColumn("doubled", col("id") * 2)
            .write.format("delta").mode("overwrite").save(outputPath)
        }
      }
      val fp = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
        .getOrElse(fail("computeFingerprint = true must populate a fingerprint"))
      (fp, fingerprintingWarnings(warnings))
    }

    val (withCheckpoint, warnings) = fingerprintJob(checkpoint = true)
    val (without, _) = fingerprintJob(checkpoint = false)
    assert(withCheckpoint.overall == without.overall)
    assert(withCheckpoint.outputs == without.outputs)
    assert(warnings.isEmpty, warnings.toString)
  }

  test("oncePerSession: a rule is built once for a session however often Spark asks, and again for another session") {
    val built = scala.collection.mutable.ListBuffer.empty[org.apache.spark.sql.SparkSession]
    val rule = ContractEnforcementRule.oncePerSession { session => built += session; (_: LogicalPlan) => assert(session != null) }
    val other = spark.newSession()
    val (first, second, third) = (rule(spark), rule(spark), rule(other))
    assert((first eq second) && !(first eq third))
    assert(built.toList.map(_ eq spark) == List(true, false))
  }

  test("computeFingerprint = true: a UDF's body edited moves the published code fingerprint, and nothing else") {
    val outputPath = scratchDir.resolve("code_fp_out").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: id, type: long, required: true}, {name: v, type: long, required: false}]}
         |""".stripMargin
    def fingerprintOf(f: org.apache.spark.sql.expressions.UserDefinedFunction, computeFingerprint: Boolean = true) = {
      val sink = new TestNotificationSink
      withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = computeFingerprint), sink = Some(sink)) {
        spark.range(3).withColumn("v", f(col("id"))).write.mode("overwrite").parquet(outputPath)
      }
      sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
    }
    val twice = fingerprintOf(udf((x: Long) => x * 2)).getOrElse(fail("computeFingerprint = true must populate a fingerprint"))
    val thrice = fingerprintOf(udf((x: Long) => x * 3)).get
    val twiceAgain = fingerprintOf(udf((x: Long) => x * 2)).get
    def combinedByOutput(f: com.invaract.fingerprint.TransformationFingerprint) = f.outputs.map { case (name, output) => name -> output.combined }
    assert(twice.logic == thrice.logic && twice.overall == thrice.overall && combinedByOutput(twice) == combinedByOutput(thrice))
    assert(twice.code.get.fingerprint != thrice.code.get.fingerprint)
    assert(twice.outputs("v").code != thrice.outputs("v").code && twice.outputs("id").code == thrice.outputs("id").code)
    assert(twice.code == twiceAgain.code)
    assert(fingerprintOf(udf((x: Long) => x * 2), computeFingerprint = false).isEmpty)
  }

  test("MISSING_INPUT: a DataFrame built directly from a plain RDD is NOT a lineage boundary - an unread declared input still blocks") {
    val missingPath = scratchDir.resolve("rdd_never_read.csv").toString
    val outputPath = scratchDir.resolve("rdd_sourced_output.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: never_read
         |    location: $missingPath
         |    schema: {fields: [{name: id, type: integer, nullable: true}]}
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: id, type: integer, nullable: true}]}
         |""".stripMargin
    val rdd = spark.sparkContext.parallelize(Seq(org.apache.spark.sql.Row(1), org.apache.spark.sql.Row(2)))
    val fromRdd = spark.createDataFrame(rdd, org.apache.spark.sql.types.StructType(Seq(org.apache.spark.sql.types.StructField("id", org.apache.spark.sql.types.IntegerType))))

    val ex = withContract(yaml) {
      intercept[ContractViolationException](fromRdd.write.mode("overwrite").parquet(outputPath))
    }

    assert(ex.result.violations.exists(v => v.violationType == ViolationType.MissingInput && v.location.contains(missingPath)), ex.result.violations.toString)
    assert(ex.result.unverifiableInputs.isEmpty, "an RDD-backed relation hides no upstream lineage")
    assert(!Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("a failure inside the CheckpointRegistry degrades to 'not resolved' with a WARN - it never fails the job's own analysis") {
    val throwing = new CheckpointRegistry {
      override def bind(plan: LogicalPlan): Unit = throw new IllegalStateException("bind boom")
      override def record(plan: LogicalPlan, translated: com.invaract.ir.Plan): Unit = throw new StackOverflowError("record boom")
    }
    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", scratchDir.resolve("failsafe.parquet").toString))

    val (_, warnings) = enforcementRuleWarnings {
      // a plain query is not a write, so the only thing that can throw here is the registry
      ContractEnforcementRule.verifyOrThrow(contract, spark.range(3).queryExecution.analyzed, ConnectorSpecBase.lenient, checkpointRegistry = Some(throwing))
    }

    val registryWarnings = warnings.filter(_.contains("CheckpointRegistry could not"))
    assert(registryWarnings.size == 2, warnings.toString)
    assert(registryWarnings.exists(w => w.contains("resolve") && w.contains("bind boom")), registryWarnings.toString)
    assert(registryWarnings.exists(w => w.contains("record") && w.contains("record boom")), registryWarnings.toString)
  }

  // Output-to-input lineage (Dataset.derivedFrom), end to end through the
  // real installed check rule: ONE job reads three datasets (a, b, c),
  // writes out1 from a+b and out2 from c alone. Without derivedFrom, a
  // contract with both outputs could only assume every write reads every
  // input - so out2's write (never touching a or b) would be rejected with a
  // false-positive MISSING_INPUT for both.
  private def lineageYaml(paths: Map[String, String], out1Path: String, out2Path: String, out1Derived: String, out2Derived: String): String = {
    def input(name: String): String =
      s"""  - name: $name
         |    location: ${paths(name)}
         |    schema:
         |      fields:
         |        - name: id
         |          type: integer
         |          required: true
         |          nullable: true
         |""".stripMargin
    s"""id: lineage_demo
       |version: "1.0.0"
       |inputs:
       |${input("a")}${input("b")}${input("c")}outputs:
       |  - name: out1
       |    location: $out1Path$out1Derived
       |    schema:
       |      fields:
       |        - name: id
       |          type: integer
       |          required: true
       |          nullable: true
       |  - name: out2
       |    location: $out2Path$out2Derived
       |    schema:
       |      fields:
       |        - name: id
       |          type: integer
       |          required: true
       |          nullable: true
       |""".stripMargin
  }

  private def lineageFixture(prefix: String): (Map[String, String], String, String) = {
    val paths = List("a", "b", "c").map { n =>
      val path = scratchDir.resolve(s"${prefix}_$n.csv").toString
      Files.write(java.nio.file.Paths.get(path), "id\n1\n2\n".getBytes)
      n -> path
    }.toMap
    (paths, scratchDir.resolve(s"${prefix}_out1.parquet").toString, scratchDir.resolve(s"${prefix}_out2.parquet").toString)
  }

  private def readCsv(path: String) = spark.read.option("header", "true").option("inferSchema", "true").csv(path)

  test("PASS: one job reads three inputs, writes out1 from two and out2 from one - each write checked only against its own derivedFrom inputs") {
    val (paths, out1, out2) = lineageFixture("lineage_pass")
    val yaml = lineageYaml(paths, out1, out2, "\n    derivedFrom: [a, b]", "\n    derivedFrom: [c]")

    withContract(yaml) {
      val a = readCsv(paths("a")).withColumnRenamed("id", "a_id")
      val b = readCsv(paths("b")).withColumnRenamed("id", "b_id")
      val c = readCsv(paths("c"))
      a.join(b, a("a_id") === b("b_id")).select(a("a_id").as("id")).write.mode("overwrite").parquet(out1) // must not throw
      c.write.mode("overwrite").parquet(out2) // must not throw: never reads a or b
    }

    assert(Files.exists(java.nio.file.Paths.get(out1)))
    assert(Files.exists(java.nio.file.Paths.get(out2)))
  }

  test("FAIL: without derivedFrom, the same job is rejected - out2's write never reads a or b, and the message points at derivedFrom") {
    val (paths, out1, out2) = lineageFixture("lineage_unmapped")
    val yaml = lineageYaml(paths, out1, out2, "", "")

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        readCsv(paths("c")).write.mode("overwrite").parquet(out2)
      }
    }

    val missing = ex.result.violations.filter(_.violationType == ViolationType.MissingInput)
    assert(missing.size == 2, ex.result.violations.toString)
    assert(missing.forall(_.remediation.contains("'derivedFrom'")))
    assert(!Files.exists(java.nio.file.Paths.get(out2)), "the write must be blocked")
  }

  test("FAIL: a write that skips an input its OWN output is derivedFrom is still rejected with MISSING_INPUT for exactly that input") {
    val (paths, out1, out2) = lineageFixture("lineage_skips")
    val yaml = lineageYaml(paths, out1, out2, "\n    derivedFrom: [a, b]", "\n    derivedFrom: [c]")

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        readCsv(paths("a")).write.mode("overwrite").parquet(out1) // out1 is derivedFrom a AND b
      }
    }

    val missing = ex.result.violations.filter(_.violationType == ViolationType.MissingInput)
    assert(missing.map(_.location) == List(Some(paths("b"))), ex.result.violations.toString)
    assert(!Files.exists(java.nio.file.Paths.get(out1)))
  }

  test("FAIL under rejectUndeclaredInputs: out2 reading input a, which the contract declares but not for out2, is UNDECLARED_INPUT") {
    val (paths, out1, out2) = lineageFixture("lineage_extra")
    val yaml = lineageYaml(paths, out1, out2, "\n    derivedFrom: [a, b]", "\n    derivedFrom: [c]")

    val ex = withContract(yaml, options = ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true)) {
      intercept[ContractViolationException] {
        readCsv(paths("c")).union(readCsv(paths("a"))).write.mode("overwrite").parquet(out2)
      }
    }

    val undeclared = ex.result.violations.filter(_.violationType == ViolationType.UndeclaredInput)
    assert(undeclared.size == 1, ex.result.violations.toString)
    assert(undeclared.head.message.contains("input 'a'") && undeclared.head.message.contains("output 'out2'"))
    assert(!Files.exists(java.nio.file.Paths.get(out2)))
  }

  test("ContractViolationException's 'what the contract expects' shows each output's derivedFrom inputs") {
    val (paths, out1, out2) = lineageFixture("lineage_explain")
    val yaml = lineageYaml(paths, out1, out2, "\n    derivedFrom: [a, b]", "\n    derivedFrom: []")

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        readCsv(paths("a")).write.mode("overwrite").parquet(out1)
      }
    }

    assert(ex.getMessage.contains("output 'out1' at " + out1 + " (derived from a, b)"), ex.getMessage)
    assert(ex.getMessage.contains("output 'out2' at " + out2 + " (derived from no declared input)"), ex.getMessage)
  }

  // com.invaract.verification.location - resolving a contract's ref://<id>
  // locations from Spark configuration (spark.invaract.locationMap), so a
  // platform invoking spark-submit can attach this without the job's own
  // code calling ContractLocationResolution.resolve itself. resolveContractLocations
  // is exercised directly (widened to private[sparkadapter] for exactly this,
  // matching verifyOrThrow's own doc) against the suite's real SparkSession,
  // setting/unsetting the conf key around each case so it can't leak into
  // any other test sharing this session.
  private def withLocationMapConf[T](path: String)(body: => T): T = {
    spark.conf.set(ContractEnforcementRule.LocationMapConfKey, path)
    try body
    finally spark.conf.unset(ContractEnforcementRule.LocationMapConfKey)
  }

  // java.util.Properties.load treats a bare backslash as the start of an
  // escape sequence, so writing a raw path via string interpolation (as
  // opposed to Properties.store, which escapes it) corrupts any Windows
  // path containing one - e.g. "C:\Users\..." silently loses every
  // backslash. Building the fixture through a real Properties instance,
  // the same way a well-behaved config-management tool would, keeps these
  // tests correct on every OS instead of only the ones whose paths happen
  // not to contain backslashes.
  private def writePropertiesFile(path: Path, entries: (String, String)*): Unit = {
    val props = new java.util.Properties()
    entries.foreach { case (k, v) => props.setProperty(k, v) }
    val out = new java.io.FileOutputStream(path.toFile)
    try props.store(out, null)
    finally out.close()
  }

  test("resolveContractLocations: a contract with no ref:// locations is unchanged, conf unset") {
    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", "literal/path.parquet"))
    val resolved = ContractEnforcementRule.resolveContractLocations(contract, spark)
    assert(resolved == contract)
  }

  test("resolveContractLocations: a contract with no ref:// locations is unchanged even with a conf set") {
    val propsFile = Files.createTempFile(scratchDir, "unused-location-map", ".properties")
    Files.write(propsFile, "some-id=some/path".getBytes("UTF-8"))

    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", "literal/path.parquet"))
    val resolved = withLocationMapConf(propsFile.toString) {
      ContractEnforcementRule.resolveContractLocations(contract, spark)
    }
    assert(resolved == contract)
  }

  test("resolveContractLocations: resolves a ref:// output location from spark.invaract.locationMap") {
    val outputPath = scratchDir.resolve("conf_resolved.parquet").toString
    val propsFile = Files.createTempFile(scratchDir, "location-map", ".properties")
    writePropertiesFile(propsFile, "result-output" -> outputPath)

    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", "ref://result-output"))
    val resolved = withLocationMapConf(propsFile.toString) {
      ContractEnforcementRule.resolveContractLocations(contract, spark)
    }
    assert(resolved.outputs.map(_.location) == List(outputPath))
  }

  test("resolveContractLocations: a ref:// location with the conf unset fails closed with a clear message") {
    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", "ref://result-output"))
    val ex = intercept[com.invaract.verification.location.LocationResolutionException] {
      ContractEnforcementRule.resolveContractLocations(contract, spark)
    }
    assert(ex.getMessage.contains("ref://result-output"))
  }

  // resolveVerificationOptions - the same "attachable via spark-submit
  // --conf, not only a Scala constructor argument" mechanism as
  // resolveContractLocations above, applied to VerificationOptions's three
  // Boolean flags. A generic conf helper (unlike withLocationMapConf,
  // reusable for any key) since these tests set/unset three different keys.
  private def withConf[T](key: String, value: String)(body: => T): T = {
    spark.conf.set(key, value)
    try body
    finally spark.conf.unset(key)
  }

  test("resolveVerificationOptions: no conf set leaves options exactly as the caller passed them") {
    val options = ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true)
    assert(ContractEnforcementRule.resolveVerificationOptions(options, spark) == options)
    assert(ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient, spark) == ConnectorSpecBase.lenient)
  }

  test("resolveVerificationOptions: a conf key of 'false' does not turn its flag on") {
    val resolved = withConf(ContractEnforcementRule.RejectUndeclaredInputsConfKey, "false") {
      ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient, spark)
    }
    assert(!resolved.rejectUndeclaredInputs)
  }

  test("resolveVerificationOptions: spark.invaract.rejectUndeclaredInputs=true turns the flag on even when the caller left it false") {
    val resolved = withConf(ContractEnforcementRule.RejectUndeclaredInputsConfKey, "true") {
      ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient, spark)
    }
    assert(resolved.rejectUndeclaredInputs)
    // Only this one flag moves - the other two stay at their defaults.
    assert(!resolved.rejectUndeclaredFields)
    assert(!resolved.computeFingerprint)
  }

  test("resolveVerificationOptions: spark.invaract.rejectUndeclaredFields=true turns the flag on even when the caller left it false") {
    val resolved = withConf(ContractEnforcementRule.RejectUndeclaredFieldsConfKey, "true") {
      ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient, spark)
    }
    assert(resolved.rejectUndeclaredFields)
  }

  test("resolveVerificationOptions: spark.invaract.computeFingerprint=true turns the flag on even when the caller left it false") {
    val resolved = withConf(ContractEnforcementRule.ComputeFingerprintConfKey, "true") {
      ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient, spark)
    }
    assert(resolved.computeFingerprint)
  }

  test("resolveVerificationOptions: a flag the caller already set true stays true even if its conf key is unset") {
    val resolved = ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient.copy(computeFingerprint = true), spark)
    assert(resolved.computeFingerprint)
  }

  test("forContract end-to-end: rejectUndeclaredFields attached purely via conf rejects a write that would otherwise pass") {
    // Mirrors the ref:// end-to-end test above: calling rule(spark) directly
    // rather than standing up a second SparkSession, for the same
    // documented reason (getOrCreate() mid-suite reuses this suite's
    // already-active session/extensions).
    val outputPath = scratchDir.resolve("conf_reject_undeclared.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)
    val contract = parseContract(yaml)

    // A plain, unchecked write with an extra, undeclared column - permitted
    // by the contract's own default (rejectUndeclaredFields = false), which
    // is exactly what this test needs to distinguish "conf turned the
    // stricter check on" from "the write would have failed anyway".
    val df = spark.range(5).withColumn("doubled", col("id") * 2).withColumn("extra", col("id") + 1)
    df.write.mode("overwrite").parquet(outputPath)
    val writePlan = capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(
      fail("no analyzed write plan was captured to reuse")
    )

    val rule = ContractEnforcementRule.forContract(contract) // options left at every default
    withConf(ContractEnforcementRule.RejectUndeclaredFieldsConfKey, "true") {
      intercept[ContractViolationException] {
        rule(spark)(writePlan)
      }
    }
  }

  test("forContract end-to-end: spark.invaract.fingerprintManifest alone publishes fingerprints with a manifest two runs can be compared by") {
    val outputPath = scratchDir.resolve("conf_fingerprint_manifest.parquet").toString
    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", outputPath))
    def eventFor(factor: Int, policy: String) = {
      capturedPlans.clear()
      val bump = org.apache.spark.sql.functions.udf((x: Long) => x + 1)
      spark.range(5).withColumn("doubled", col("id") * factor).withColumn("bumped", bump(col("id"))).write.mode("overwrite").parquet(outputPath)
      val writePlan = capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(fail("no write plan captured"))
      val sink = new TestNotificationSink
      withConf("spark.invaract.fingerprintManifest", policy) {
        ContractEnforcementRule.forContract(contract, ConnectorSpecBase.lenient, sink)(spark)(writePlan) // nothing in code turns fingerprints on
      }
      sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
    }
    def fingerprintsFor(factor: Int, policy: String) = eventFor(factor, policy).getOrElse(fail("the setting alone must turn fingerprinting on"))
    val before = fingerprintsFor(2, "numeric")
    val manifest = before.manifest.getOrElse(fail("no manifest published"))
    assert(before.code.exists(c => c.functions.size == 1 && c.unidentified.isEmpty), "the manifest alone has the functions' code read too")
    assert(manifest.literals == com.invaract.fingerprint.LiteralPolicy.Numeric)
    assert(manifest.node(before.overall.value).isDefined && manifest.roots("overall") == before.overall.value.take(16), "the root is the fingerprint's own node")
    val printer = new com.invaract.fingerprint.ManifestPrinter(manifest)
    assert(printer.render(manifest.roots("output/doubled/expression")) == "id * CAST(2 AS bigint)")

    val report = com.invaract.fingerprint.FingerprintDiff.diff(before, fingerprintsFor(3, "numeric"))
    assert(report.columns.map(c => (c.column, c.kind)) == List("doubled" -> com.invaract.fingerprint.ColumnChangeKind.ValueChanged))
    assert(report.columns.head.edits.map(e => (e.before, e.after)) == List(Some("CAST(2 AS bigint)") -> Some("CAST(3 AS bigint)")))
    assert(report.unchangedColumns == List("bumped", "id"))

    assert(fingerprintsFor(2, "hidden").manifest.exists(_.literals == com.invaract.fingerprint.LiteralPolicy.NoLiterals))
    assert(eventFor(2, "false").isEmpty, "false: off")
    val refused = intercept[IllegalArgumentException](eventFor(2, "bogus"))
    assert(refused.getMessage == "'spark.invaract.fingerprintManifest' must be numeric, all, hidden, true or false, not 'bogus'.")
  }

  test("forContract end-to-end: a real write against a ref:// output is resolved via spark.invaract.locationMap") {
    // Same "call the returned function directly, rather than a second
    // SparkSession" approach the "forContract builds a usable check-rule
    // function directly" test below uses, and for the same documented
    // reason: getOrCreate() mid-suite would just reuse this suite's
    // already-active session/extensions, silently never installing a
    // different check rule. forContract's own outer `session => {...}`
    // closure is exactly where resolveContractLocations runs (see its
    // doc) - calling `rule(spark)` with the conf key set on the real
    // shared session genuinely exercises that read, not just
    // resolveContractLocations in isolation.
    val outputPath = scratchDir.resolve("conf_end_to_end.parquet").toString
    val propsFile = Files.createTempFile(scratchDir, "e2e-location-map", ".properties")
    writePropertiesFile(propsFile, "e2e-output" -> outputPath)
    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", "ref://e2e-output"))

    // A plain, unchecked write (activeContract is None outside withContract)
    // - only to capture a real analyzed write plan at outputPath, the same
    // off-the-shelf-plan technique the sink-overload test above uses.
    val df = spark.range(5).withColumn("doubled", col("id") * 2)
    df.write.mode("overwrite").parquet(outputPath)
    val writePlan = capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(
      fail("no analyzed write plan was captured to reuse")
    )

    // The conf has to be set around invoking `rule(spark)` specifically,
    // not around building `rule` itself: forContract(contract) merely
    // returns the SparkSession => LogicalPlan => Unit function value -
    // its body (where resolveContractLocations actually reads
    // session.conf) only runs once that function is applied to a session.
    val rule = ContractEnforcementRule.forContract(contract)
    withLocationMapConf(propsFile.toString) {
      rule(spark)(writePlan) // must not throw: ref://e2e-output resolved to outputPath, matching the real write's actual location
    }
  }

  test("forContract end-to-end: a real write against a ref:// output is resolved via spark.invaract.locationUrl") {
    // a location service on a free local port, answering as HttpLocationResolver asks:
    // GET /locations/<id> -> {"location": ...}; every path it was asked is kept
    val outputPath = scratchDir.resolve("service_end_to_end.parquet").toString
    val asked = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val service = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0)
    service.createContext("/", (exchange: com.sun.net.httpserver.HttpExchange) => {
      asked.add(exchange.getRequestURI.getRawPath)
      val known = exchange.getRequestURI.getRawPath == "/locations/service-output"
      // JSON-escaped, so a Windows path's backslashes survive
      val body = (if (known) s"""{"location": "${outputPath.replace("\\", "\\\\")}"}""" else "").getBytes("UTF-8")
      exchange.sendResponseHeaders(if (known) 200 else 404, if (body.isEmpty) -1 else body.length.toLong)
      if (body.nonEmpty) exchange.getResponseBody.write(body)
      exchange.close()
    })
    service.start()
    try {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath)
      val writePlan = capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(
        fail("no analyzed write plan was captured to reuse")
      )
      val rule = ContractEnforcementRule.forContract(parseContract(passingContractYaml.replace("OUTPUT_PATH", "ref://service-output")))
      spark.conf.set(ContractEnforcementRule.LocationUrlConfKey, s"http://127.0.0.1:${service.getAddress.getPort}")
      try {
        rule(spark)(writePlan) // must not throw: the service resolved ref://service-output to the real write's location
        val unknown = ContractEnforcementRule.forContract(parseContract(passingContractYaml.replace("OUTPUT_PATH", "ref://nobody-knows")))
        val e = intercept[com.invaract.verification.location.LocationResolutionException](unknown(spark))
        assert(e.getMessage.contains("could not resolve 'ref://nobody-knows'") && e.getMessage.endsWith("it has no location for that id"))
      } finally spark.conf.unset(ContractEnforcementRule.LocationUrlConfKey)
      assert(asked.toArray.toList == List("/locations/service-output", "/locations/nobody-knows"))
    } finally service.stop(0)
  }

  // docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §14 - the Spark contract
  // extension surfacing a computed fingerprint through its two existing
  // output channels, opt-in via VerificationOptions.computeFingerprint.
  test("computeFingerprint defaults to false: no Fingerprints section printed, nothing attached to the result or a published event") {
    val outputPath = scratchDir.resolve("fail_no_fingerprint.parquet").toString
    val yaml =
      s"""id: enforcement_demo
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
    val sink = new TestNotificationSink

    val ex = withContract(yaml, sink = Some(sink)) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(ex.result.fingerprints.isEmpty)
    assert(!ex.getMessage.contains("Fingerprints"))
    val event = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
    assert(event.fingerprints.isEmpty)
  }

  test("computeFingerprint = true: a rejected write's message and published event carry the correct TransformationFingerprint") {
    val outputPath = scratchDir.resolve("fail_with_fingerprint.parquet").toString
    val yaml =
      s"""id: enforcement_demo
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
    val sink = new TestNotificationSink
    capturedPlans.clear()

    val ex = withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    val expected = com.invaract.fingerprint.TransformationFingerprinter.fingerprint(SparkPlanAdapter.translate(capturedPlans.last).plan, None,
      Some(ExpressionParameters.configurationOf(capturedPlans.last)))

    assert(ex.result.fingerprints.contains(expected), "the attached fingerprint must match the plan actually checked, not merely be present")
    assert(expected.configuration.get.settings == List("evalMode=LEGACY"), "id * 2: ANSI mode, off in this session")
    assert(ex.getMessage.contains(s"  configuration: ${expected.configuration.get.fingerprint.value} (evalMode=LEGACY)"))
    assert(ex.getMessage.contains("Fingerprints"))
    assert(ex.getMessage.contains(expected.overall.value))

    val event = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
    assert(event.fingerprints.contains(expected))
  }

  // A real, confirmed false positive: Spark's own analyzer
  // (Catalyst's ResolveRandomSeed rule) bakes a fresh random Long into an
  // unseeded rand()/random()/randn() call as a genuine child expression,
  // confirmed directly by analyzing the identical .withColumn("r", rand())
  // twice in one JVM and observing two different seed literals every time.
  // Without Canonicalizer's seed exclusion (see its own SeedBearingFunctionNames
  // doc), this would make the fingerprint of the exact same, unchanged code
  // different on every single run - the "same model -> same fingerprint"
  // guarantee this whole module exists to provide, broken for what is
  // likely the single most common non-deterministic construct in practice.
  test("computeFingerprint = true: an unseeded rand() call fingerprints identically across separate analyses of the identical code") {
    val outputPath = scratchDir.resolve("rand_fp.parquet").toString
    def fingerprintOfRandColumn(): com.invaract.fingerprint.TransformationFingerprint = {
      val yaml =
        s"""id: enforcement_demo
           |version: "1.0.0"
           |outputs:
           |  - name: out
           |    location: $outputPath
           |    schema:
           |      fields:
           |        - name: id
           |          type: long
           |          required: true
           |""".stripMargin
      val sink = new TestNotificationSink
      withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
        val df = spark.range(5).withColumn("r", rand())
        df.write.mode("overwrite").parquet(outputPath) // must not throw - this contract declares no rule
      }
      sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
        .getOrElse(fail("computeFingerprint = true must always populate a fingerprint on a PASSing write too"))
    }

    val fp1 = fingerprintOfRandColumn()
    val fp2 = fingerprintOfRandColumn()
    assert(fp1.overall == fp2.overall, "rand()'s analyzer-assigned seed must never leak into the fingerprint")
    assert(fp1.outputs("r") == fp2.outputs("r"))
  }

  // The fingerprint side of the same mechanism: a checkpoint CheckpointRegistry
  // resolves is fingerprinted as the real transformation it stands for, so a
  // job's fingerprint doesn't change just because it checkpoints. Two runs of
  // identical code must still fingerprint identically (deterministic), and
  // the checkpointed and un-checkpointed variants must agree with each other.
  test("computeFingerprint = true: a job fingerprints identically with and without a (resolved) checkpoint, and deterministically across runs") {
    val outputPath = scratchDir.resolve("checkpoint_fp.parquet").toString
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("checkpoint_fp_checkpoints").toString)

    def fingerprintJob(checkpoint: Boolean): com.invaract.fingerprint.TransformationFingerprint = {
      val yaml =
        s"""id: enforcement_demo
           |version: "1.0.0"
           |outputs:
           |  - name: out
           |    location: $outputPath
           |    schema:
           |      fields:
           |        - name: id
           |          type: long
           |          required: true
           |        - name: doubled
           |          type: long
           |          required: true
           |""".stripMargin
      val sink = new TestNotificationSink
      withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
        val base = spark.range(5)
        val checkpointed = if (checkpoint) base.checkpoint(true) else base
        val df = checkpointed.withColumn("doubled", col("id") * 2)
        df.write.mode("overwrite").parquet(outputPath) // must not throw
      }
      sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
        .getOrElse(fail("computeFingerprint = true must always populate a fingerprint on a PASSing write too"))
    }

    val withCheckpoint1 = fingerprintJob(checkpoint = true)
    val withCheckpoint2 = fingerprintJob(checkpoint = true)
    val without = fingerprintJob(checkpoint = false)
    assert(withCheckpoint1.overall == withCheckpoint2.overall, "identical code must fingerprint identically across separate analyses")
    assert(withCheckpoint1.outputs("doubled") == withCheckpoint2.outputs("doubled"))
    assert(withCheckpoint1.overall == without.overall, "resolving the checkpoint must make it invisible to the fingerprint")
  }

  test("computeFingerprint = true: a self-join of a checkpoint fingerprints like the un-checkpointed self-join, with no fingerprint warning") {
    val outputPath = scratchDir.resolve("selfjoin_fp.parquet").toString
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("selfjoin_fp_checkpoints").toString)
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema: {fields: [{name: id, type: long, required: true}, {name: doubled, type: long, required: true}]}
         |""".stripMargin

    def fingerprintJob(checkpoint: Boolean): (com.invaract.fingerprint.TransformationFingerprint, List[String]) = {
      val sink = new TestNotificationSink
      val (_, warnings) = enforcementRuleWarnings {
        withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
          val base = spark.range(5).withColumn("k", col("id") % 2)
          val ck = if (checkpoint) base.checkpoint(true) else base
          ck.as("l").join(ck.as("r"), col("l.k") === col("r.k"))
            .select(col("l.id"), (col("r.id") * 2).as("doubled")).write.mode("overwrite").parquet(outputPath)
        }
      }
      val fp = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
        .getOrElse(fail("computeFingerprint = true must populate a fingerprint"))
      (fp, fingerprintingWarnings(warnings))
    }

    val (withCheckpoint, warnings) = fingerprintJob(checkpoint = true)
    val (again, _) = fingerprintJob(checkpoint = true)
    val (without, _) = fingerprintJob(checkpoint = false)
    assert(withCheckpoint.overall == again.overall, "fresh attribute ids per run must not leak into the hash")
    assert(withCheckpoint.overall == without.overall)
    assert(withCheckpoint.outputs == without.outputs)
    assert(warnings.isEmpty, warnings.toString)
  }

  /** Runs `body`, capturing every WARN-or-worse message the enforcement path logs while it runs - from
    * `ContractEnforcementRule` itself and from `VerificationPipeline`, the engine-neutral half that now
    * owns the fingerprint-disclosure WARN. This suite raises Spark's log level to ERROR, so a dedicated
    * logger config for just those loggers is installed for the duration (and removed afterwards) rather
    * than relying on the ambient level.
    */
  private def enforcementRuleWarnings[T](body: => T): (T, List[String]) = {
    import org.apache.logging.log4j.{Level, LogManager}
    import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
    import org.apache.logging.log4j.core.appender.AbstractAppender
    import org.apache.logging.log4j.core.config.{LoggerConfig, Property}

    val captured = new java.util.concurrent.CopyOnWriteArrayList[String]()
    val context = LogManager.getContext(false).asInstanceOf[LoggerContext]
    val config = context.getConfiguration
    val loggerNames = List(ContractEnforcementRule.getClass.getName, VerificationPipeline.getClass.getName)
    val appender = new AbstractAppender("enforcement-rule-warnings", null, null, true, Property.EMPTY_ARRAY) {
      override def append(event: LogEvent): Unit = captured.add(event.getMessage.getFormattedMessage)
    }
    appender.start()
    loggerNames.foreach { loggerName =>
      val loggerConfig = new LoggerConfig(loggerName, Level.WARN, false)
      loggerConfig.addAppender(appender, null, null)
      config.addLogger(loggerName, loggerConfig)
    }
    context.updateLoggers()
    try {
      val result = body
      (result, captured.toArray.toList.map(_.toString))
    } finally {
      loggerNames.foreach(config.removeLogger)
      appender.stop()
      context.updateLoggers()
    }
  }

  private def fingerprintingWarnings(warnings: List[String]): List[String] = warnings.filter(_.startsWith("computeFingerprint:"))

  private def fingerprintedRangeWrite(outputName: String)(dataset: => org.apache.spark.sql.DataFrame): (List[String], Boolean) = {
    val outputPath = scratchDir.resolve(outputName).toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)
    val sink = new TestNotificationSink
    val (_, warnings) = enforcementRuleWarnings {
      withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
        dataset.withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath) // must not throw
      }
    }
    val fingerprinted = sink.events
      .collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
      .lastOption.exists(_.fingerprints.isDefined)
    (fingerprintingWarnings(warnings), fingerprinted)
  }

  test("computeFingerprint = true: a fingerprint that crosses an UNRESOLVED checkpoint boundary logs a WARN naming it, and the write still passes") {
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("fp_warn_unresolved_checkpoints").toString)
    // Created while NO contract is active, so the check rule never sees its origin and can't resolve it.
    val unseenOrigin = spark.range(5).checkpoint(true).toDF()

    val (warnings, fingerprinted) = fingerprintedRangeWrite("fp_warn_unresolved.parquet")(unseenOrigin)

    assert(fingerprinted, "the write passes and still carries a fingerprint")
    assert(warnings.size == 1, warnings.toString)
    assert(warnings.head.contains("unresolved boundary: LogicalRDD"), warnings.head)
    assert(warnings.head.contains("stable and deterministic"), warnings.head)
    assert(!warnings.head.contains("most recently created"), "no assumed resolution was involved")
  }

  test("computeFingerprint = true: a resolution that had to pick the most recent of several same-source plans is disclosed in the WARN") {
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("fp_warn_assumed_checkpoints").toString)
    val outputPath = scratchDir.resolve("fp_warn_assumed.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)
    val sink = new TestNotificationSink
    val (_, captured) = enforcementRuleWarnings {
      withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
        val base = spark.range(5)
        val filtered = base.filter(col("id") > 0) // a filter shares its input's output attribute ids
        filtered.checkpoint(true).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath)
      }
    }
    val warnings = fingerprintingWarnings(captured)
    val fingerprinted = sink.events
      .collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
      .lastOption.exists(_.fingerprints.isDefined)

    assert(fingerprinted)
    assert(warnings.size == 1, warnings.toString)
    assert(warnings.head.contains("most recently created of several plans"), warnings.head)
    assert(!warnings.head.contains("unresolved boundary"), "the boundary was resolved - only the assumption is disclosed")
  }

  test("computeFingerprint = true: a fingerprint that crossed nothing unresolved logs no WARN at all") {
    spark.sparkContext.setCheckpointDir(scratchDir.resolve("fp_warn_none_checkpoints").toString)
    val outputPath = scratchDir.resolve("fp_warn_none.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)
    val (_, captured) = enforcementRuleWarnings {
      withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true)) {
        // A cleanly resolved checkpoint, and a plain job with none.
        spark.range(5).checkpoint(true).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath)
        spark.range(5).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath)
      }
    }
    assert(fingerprintingWarnings(captured).isEmpty, captured.toString)
  }

  // A real, confirmed false NEGATIVE, now fixed by
  // SparkPlanAdapter.computeAliasDisambiguation (see that method's own
  // doc for the full mechanism): an unaliased DataFrame-API self-join of
  // the same catalog table (`spark.table("t")` on both sides, no `.as()`
  // anywhere) makes Spark's analyzer wrap BOTH physical Read occurrences
  // in a `SubqueryAlias` using the table's own name - the identical
  // string on both sides, confirmed directly by printing the analyzed
  // plan (`SubqueryAlias spark_catalog.default.t` appears twice,
  // verbatim). Before the fix, `translateNonWritePlan`'s SubqueryAlias
  // case carried that identical string into both `ir.Read.alias` fields,
  // and every `ColumnRef.qualifier` reaching a join condition or output
  // expression was *also* just that same repeated string - collapsing a
  // genuine two-occurrence join into what looked like a degenerate
  // self-comparison (`t.id = t.id`) once `Canonicalizer.buildScopeInfo`
  // ran over it.
  //
  // `.toDF(...)` (a purely positional rename over the join's own already-
  // exprId-distinct output attributes - Spark's `Dataset.join` internally
  // deduplicates the right side's exprIds specifically to make self-joins
  // usable at all, confirmed via the analyzed plan below) is the concrete,
  // always-reachable repro used here, deliberately *not* a `.select()`
  // built from `left(...)`/`right(...)` Dataset-column handles: those
  // handles are captured from each side's own *pre-join*, *pre-
  // deduplication* resolution, so Spark's own column lookup collapses
  // `right("value")` to the exact same exprId as `left("value")` once
  // Spark's `DetectAmbiguousSelfJoin` guard is turned off to allow it -
  // confirmed empirically (not assumed) by executing both "variants" and
  // observing byte-identical output rows for what looks like two
  // different queries. That is not a reachable false negative (there is
  // no genuinely different query being conflated - Spark itself cannot
  // tell the two apart via that API), so it is deliberately not asserted
  // here. `.toDF(...)`'s positional rename needs no such handle and no
  // Spark config change - it reproduces (and, after the fix, correctly
  // resolves) the real, ordinary case: a self-join whose *own* output
  // columns are read normally.
  test("an unaliased self-join of the same catalog table translates the two physical occurrences distinctly") {
    val tableName = "self_join_alias_fix_tbl"
    spark.sql(s"DROP TABLE IF EXISTS $tableName")
    spark.range(5).withColumn("value", col("id") * 10).write.saveAsTable(tableName)
    val outputPath = scratchDir.resolve("self_join_alias_fix.parquet").toString

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: lid
         |          type: long
         |          required: false
         |""".stripMargin
    val sink = new TestNotificationSink
    capturedPlans.clear()

    withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
      val left = spark.table(tableName)
      val right = spark.table(tableName)
      val joined = left.join(right, left("id") === right("id"))
      val renamed = joined.toDF("lid", "lvalue", "rid", "rvalue")
      renamed.write.mode("overwrite").parquet(outputPath) // must not throw - this contract declares no rule
    }

    val translated = SparkPlanAdapter.translate(capturedPlans.last).plan
    def findJoin(plan: com.invaract.ir.Plan): Option[com.invaract.ir.Join] = plan match {
      case j: com.invaract.ir.Join => Some(j)
      case other                     => other.children.flatMap(findJoin).headOption
    }
    val join = findJoin(translated).getOrElse(fail(s"no Join node found in $translated"))

    val leftRead = join.left.asInstanceOf[com.invaract.ir.Read]
    val rightRead = join.right.asInstanceOf[com.invaract.ir.Read]
    // Exact expected suffixes, not just "the two differ" - catches an
    // off-by-one or sign-flipped index (e.g. `index + 1` mutated to
    // `index - 1`) that would still produce two *distinct* strings
    // ("tbl#0"/"tbl#-1") but the wrong ones; asserting the precise
    // "<name>#<index>" value for each occurrence, in encounter order,
    // pins the actual arithmetic, not merely that it varies.
    assert(leftRead.alias == Some(s"$tableName#0"), s"expected the first occurrence's alias to be '$tableName#0', got ${leftRead.alias}")
    assert(rightRead.alias == Some(s"$tableName#1"), s"expected the second occurrence's alias to be '$tableName#1', got ${rightRead.alias}")

    val condition = join.condition.getOrElse(fail("expected a join condition"))
    condition match {
      case com.invaract.ir.Comparison(
            "=",
            com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef(_, leftQualifier, _)),
            com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef(_, rightQualifier, _))
          ) =>
        assert(leftQualifier != rightQualifier, "the join condition's two sides must resolve to distinct qualifiers")
        assert(leftQualifier == leftRead.alias)
        assert(rightQualifier == rightRead.alias)
      case other => fail(s"unexpected join condition shape: $other")
    }

    val fp = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
      .getOrElse(fail("computeFingerprint = true must always populate a fingerprint on a PASSing write too"))
    assert(
      fp.outputs("lvalue") != fp.outputs("rvalue"),
      "lvalue and rvalue are genuinely different physical columns (left vs. right side of the self-join) - " +
        "before the fix, both collapsed to the same colliding qualifier and fingerprinted identically"
    )
  }

  // Found via the ClickHouse connector pass's Phase 8, but not
  // ClickHouse-specific - reproduces with any connector, since it's a
  // contract/spark-adapter boundary issue, not a translation one. A
  // contract YAML missing its top-level 'outputs:' key used to parse
  // without error (ContractParser.parse never validates on its own) and
  // then crash verifyOrThrow with an unguarded
  // NoSuchElementException("head of empty list") at contract.outputs.head,
  // instead of a clean, actionable rejection - even though
  // ContractValidator already has an "outputs must be non-empty" check
  // that would have caught it. Fixed by validating the contract first.
  test("FAIL: a contract missing 'outputs' is rejected cleanly, not with an unguarded crash") {
    val outputPath = scratchDir.resolve("invalid_contract_no_outputs.parquet").toString
    val yaml =
      s"""id: invalid_contract
         |version: "1.0.0"
         |""".stripMargin // deliberately no 'outputs:' key at all

    val ex = withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(v =>
      v.violationType == ViolationType.InvalidContract && v.message.contains("outputs")))
  }

  // Closes the enforcement half of the gap SparkPlanAdapterSpec's Delta
  // translation test documents: before SparkPlanAdapter recognized
  // SaveIntoDataSourceCommand, a Delta write translated to UnknownPlan,
  // and ContractEnforcementRule only gates plans that translate to
  // ir.Write — meaning a Delta write passed through completely
  // unverified, silently, contract or no contract. These two tests are
  // the same PASS/FAIL pair as the Parquet tests above, proving real
  // enforcement now applies to a real Delta write end to end, not just
  // that translation produces the right IR shape in isolation.
  test("PASS: a Delta write satisfying its contract executes normally, output written") {
    val outputPath = scratchDir.resolve("pass_delta").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)

    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.format("delta").mode("overwrite").save(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("FAIL: a Delta write violating its contract is aborted before any data is written") {
    val outputPath = scratchDir.resolve("fail_delta").toString
    val yaml =
      s"""id: enforcement_demo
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

    val ex = withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.format("delta").mode("overwrite").save(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the Delta write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
  }

  // Closes the same kind of gap as the Delta pair above, for a third write
  // shape: `.saveAsTable(...)` against a *new* table analyzes to
  // CreateDataSourceTableAsSelectCommand, not InsertIntoHadoopFsRelationCommand
  // or SaveIntoDataSourceCommand — confirmed empirically, see
  // docs/SPARK_ADAPTER.md's "Fail-closed on unverifiable writes" section.
  test("PASS: a .saveAsTable() write satisfying its contract executes normally, output written") {
    val outputPath = scratchDir.resolve("pass_saveAsTable").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)

    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.option("path", outputPath).mode("overwrite").saveAsTable("pass_save_as_table_tbl") // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("FAIL: a .saveAsTable() write violating its contract is aborted before any data is written") {
    val outputPath = scratchDir.resolve("fail_saveAsTable").toString
    val yaml =
      s"""id: enforcement_demo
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

    val ex = withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.option("path", outputPath).mode("overwrite").saveAsTable("fail_save_as_table_tbl")
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the .saveAsTable() write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
  }

  // A contract can name a catalog table (`default/<table>`) rather than where its files are. Spark reports the two
  // writes a new-table `.saveAsTable()` makes differently - the outer create by the table's qualified name
  // (`spark_catalog.default.<table>`), the inner insert by its files under the warehouse - and an append to the existing
  // table by its files again. Each carries the table's catalog identity - the inner insert of a new table through
  // `TableCreations` - so the table name matches all three.
  private def tableContract(location: String, input: Option[String] = None) =
    s"""id: table_names
       |version: "1.0.0"
       |${input.fold("")(in => s"inputs:\n  - name: src\n    location: $in\n")}outputs:
       |  - name: out
       |    location: $location
       |    schema:
       |      fields:
       |        - name: id
       |          type: long
       |""".stripMargin

  test("PASS: a contract naming a table as default/<table> governs its creation and a later append, however Spark reports each") {
    spark.sql("DROP TABLE IF EXISTS named_out_tbl")
    withContract(tableContract("default/named_out_tbl")) {
      spark.range(3).write.mode("overwrite").saveAsTable("named_out_tbl") // a new table: must not throw
      spark.range(3, 5).write.mode("append").saveAsTable("named_out_tbl") // the existing table: must not throw
    }
    assert(spark.table("named_out_tbl").count() == 5)
  }

  test("PASS: a contract naming a Delta table as default/<table> governs the write that creates it, reported by its qualified name") {
    spark.sql("DROP TABLE IF EXISTS named_delta_tbl")
    withContract(tableContract("default/named_delta_tbl")) {
      spark.range(3).write.format("delta").mode("overwrite").saveAsTable("named_delta_tbl") // a new table: must not throw
      spark.range(3, 5).write.format("delta").mode("append").saveAsTable("named_delta_tbl") // the existing table: must not throw
    }
    assert(spark.table("named_delta_tbl").count() == 5)
  }

  test("FAIL: a write to a table other than the one the contract names is rejected as a location mismatch") {
    spark.sql("DROP TABLE IF EXISTS unnamed_out_tbl")
    val ex = withContract(tableContract("default/named_out_tbl")) {
      intercept[ContractViolationException](spark.range(3).write.mode("overwrite").saveAsTable("unnamed_out_tbl"))
    }
    assert(ex.result.violations.map(_.violationType).contains(ViolationType.OutputLocationMismatch))
    assert(!spark.catalog.tableExists("unnamed_out_tbl"), "the write must be aborted before the table exists")
  }

  test("PASS: an input named as default/<table> is found when the job reads that table") {
    spark.sql("DROP TABLE IF EXISTS named_in_tbl")
    spark.range(3).write.saveAsTable("named_in_tbl")
    val outputPath = scratchDir.resolve("named_in_out").toString
    withContract(tableContract(outputPath, Some("default/named_in_tbl")), ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true)) {
      spark.table("named_in_tbl").write.mode("overwrite").parquet(outputPath) // must not throw: read, and declared
    }
    val ex = withContract(tableContract(outputPath, Some("default/other_in_tbl")), ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true)) {
      intercept[ContractViolationException](spark.table("named_in_tbl").write.mode("overwrite").parquet(outputPath))
    }
    assert(ex.result.violations.map(_.violationType).toSet == Set(ViolationType.MissingInput, ViolationType.UndeclaredInput))
  }

  // Delta as an INPUT, not an output — a different code path from every
  // Delta test above. verifyOrThrow collects input schemas via its own
  // `plan.collect { case lr: LogicalRelation => ... }`, independent of
  // SparkPlanAdapter.translate; investigated empirically (see
  // docs/SPARK_ADAPTER.md's "Delta Lake reads" section) that this needs no
  // change: Delta's read relation (`DeltaLog$$anon$2`) is an anonymous
  // subclass of Spark's own HadoopFsRelation, not a distinct type, so both
  // this collection and translation already match it as a normal
  // HadoopFsRelation via ordinary subtyping. This PASS/FAIL pair proves
  // that through real enforcement, not just translation in isolation — a
  // contract's declared input schema is genuinely checked against a real
  // Delta read's actual schema, both when it matches and when it doesn't.
  test("PASS: a contract's declared Delta input schema is genuinely checked against a real Delta read") {
    val deltaInputPath = scratchDir.resolve("delta_input_pass").toString
    val outputPath = scratchDir.resolve("pass_delta_input").toString
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(deltaInputPath)

    // required: false throughout - Delta reports every column nullable on
    // read-back regardless of what was written (a real, separate Delta
    // behavior, not something this test is about); nullability itself
    // already has its own dedicated coverage in StructuralVerifierSpec.
    // This test is specifically about field existence/type, checked
    // against a real Delta read's real schema.
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: orders
         |    location: $deltaInputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      val df = spark.read.format("delta").load(deltaInputPath).select("id")
      df.write.mode("overwrite").parquet(outputPath) // must not throw
    }
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("FAIL: a contract requiring an input field genuinely absent from a real Delta read is rejected") {
    val deltaInputPath = scratchDir.resolve("delta_input_fail").toString
    val outputPath = scratchDir.resolve("fail_delta_input").toString
    // Only id/doubled actually exist in this Delta table.
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(deltaInputPath)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: orders
         |    location: $deltaInputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: customer_name
         |          type: string
         |          required: true
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    val ex = withContract(yaml) {
      val df = spark.read.format("delta").load(deltaInputPath).select("id")
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted, not merely reported as failed")
    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.MissingInputField && v.column.contains("customer_name")),
      s"expected a MISSING_INPUT_FIELD violation naming 'customer_name', got ${ex.result.violations}"
    )
  }

  // Closes the last coverage-ledger gap: a streaming source is not a
  // LogicalRelation, so a contract declaring it as a required `input`
  // used to always report MISSING_INPUT even though data was genuinely
  // being read - not a silent-pass risk (a MISSING_INPUT rejection is
  // safe, just wrong), but a real false-positive gap. This PASS/FAIL pair
  // proves it through real enforcement of a real streaming Delta source,
  // not just that the false MISSING_INPUT stops firing.
  test("PASS: a contract declaring a streaming Delta source as its input is genuinely recognized") {
    val sourcePath = scratchDir.resolve("stream_input_pass_source").toString
    val sinkPath = scratchDir.resolve("stream_input_pass_sink").toString
    val checkpointPath = scratchDir.resolve("stream_input_pass_checkpoint").toString
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(sourcePath)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: source
         |    location: $sourcePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |outputs:
         |  - name: out
         |    location: $sinkPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      val streamDf = spark.readStream.format("delta").load(sourcePath)
      val query = streamDf.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
        .start(sinkPath) // must not throw MISSING_INPUT
      query.awaitTermination()
    }

    assert(Files.exists(java.nio.file.Paths.get(sinkPath)))
  }

  test("FAIL: a contract requiring an input field genuinely absent from a real streaming Delta source is rejected") {
    val sourcePath = scratchDir.resolve("stream_input_fail_source").toString
    val sinkPath = scratchDir.resolve("stream_input_fail_sink").toString
    val checkpointPath = scratchDir.resolve("stream_input_fail_checkpoint").toString
    // Only id/doubled actually exist in this Delta table.
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(sourcePath)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: source
         |    location: $sourcePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: customer_name
         |          type: string
         |          required: true
         |outputs:
         |  - name: out
         |    location: $sinkPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    val ex = withContract(yaml) {
      val streamDf = spark.readStream.format("delta").load(sourcePath).select("id")
      intercept[ContractViolationException] {
        val query = streamDf.writeStream
          .format("delta")
          .option("checkpointLocation", checkpointPath)
          .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
          .start(sinkPath)
        query.awaitTermination()
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(sinkPath)), "the streaming write must be aborted before the query ever starts, not merely reported as failed")
    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.MissingInputField && v.column.contains("customer_name")),
      s"expected a MISSING_INPUT_FIELD violation naming 'customer_name', got ${ex.result.violations}"
    )
  }

  // Delta's row-level DML - MERGE INTO / UPDATE / DELETE - used to be a
  // real, concrete example of the fail-closed policy itself: MERGE INTO
  // analyzes to org.apache.spark.sql.delta.commands.MergeIntoCommand,
  // previously neither a recognized write nor on the known-safe list, so
  // it was rejected outright (safely, but unverified). Now
  // WriteCommandSupport's deltaRowLevelDml case recognizes all three
  // Delta-internal DML commands by reflection, checking the operation's
  // *target* against the contract's declared output location and current
  // schema - not the row-level merge/update/delete logic itself, which
  // there is no contract vocabulary to check yet (see that case's own doc
  // comment, and ROADMAP.md's "Full semantic DML verification" item).
  // This PASS/FAIL trio proves that structural check through real
  // enforcement: a satisfying MERGE actually executes (rows genuinely
  // merged, not just "didn't throw"), a schema-violating one is aborted
  // before touching the table, and - proving the "source is a contract
  // input" claim through enforcement, not just code reading - a MERGE
  // whose *source* doesn't satisfy a declared input schema is also
  // aborted, with no special-casing needed for that in this case at all
  // (ContractEnforcementRule's input-schema collection already walks the
  // whole analyzed plan, target and source alike).
  test("PASS: a MERGE INTO satisfying its contract's declared output executes normally, rows genuinely merged") {
    val tablePath = scratchDir.resolve("merge_pass_target").toString
    val tableName = "merge_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    // required: false throughout - Delta reports every column nullable on
    // read-back regardless of what was written (see the existing Delta
    // input-read PASS test above for the same, already-documented
    // behavior) - this case's outputSchema comes from the *target's*
    // read-back schema (target.schema), not a freshly-written query's
    // pre-write schema the way every other write shape's does, so it hits
    // this quirk where those don't.
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(
        s"""MERGE INTO $tableName t
           |USING (SELECT 99L as id, 198L as doubled) s
           |ON t.id = s.id
           |WHEN NOT MATCHED THEN INSERT *
           |""".stripMargin).collect() // must not throw
    }

    assert(spark.table(tableName).count() == 6, "the MERGE must actually have run: 5 original rows + 1 inserted")
  }

  test("FAIL: a MERGE INTO whose target violates its contract's declared output schema is aborted before touching the table") {
    val tablePath = scratchDir.resolve("merge_fail_target").toString
    val tableName = "merge_fail_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    val beforeRows = spark.read.format("delta").load(tablePath).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled) s
             |ON t.id = s.id
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    val afterRows = spark.read.format("delta").load(tablePath).collect().toSet
    assert(beforeRows == afterRows, "the MERGE must be aborted before touching the table, not merely reported as failed")
  }

  test("FAIL: a MERGE INTO whose source violates a contract's declared input schema is aborted before touching the table") {
    val tablePath = scratchDir.resolve("merge_fail_input_target").toString
    val tableName = "merge_fail_input_tbl"
    val sourcePath = scratchDir.resolve("merge_fail_input_source").toString
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    // A real file-backed source, not a temp view over an in-memory
    // DataFrame - a temp view resolves to whatever underlying plan it
    // wraps (here, not a LogicalRelation at all), so it would never be
    // recognized as a read to begin with, reporting MISSING_INPUT (the
    // declared input was never read) rather than the MISSING_INPUT_FIELD
    // this test is actually about (recognized as read, but missing a
    // required field) - confirmed the hard way by a real test failure.
    spark.createDataFrame(Seq((99L, 198L))).toDF("id", "doubled").write.mode("overwrite").parquet(sourcePath)
    val beforeRows = spark.read.format("delta").load(tablePath).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |inputs:
         |  - name: merge_source
         |    location: $sourcePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: customer_name
         |          type: string
         |          required: true
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING parquet.`${sourcePath.replace('\\', '/')}` s
             |ON t.id = s.id
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect()
      }
    }

    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.MissingInputField && v.column.contains("customer_name")),
      s"expected a MISSING_INPUT_FIELD violation naming 'customer_name', got ${ex.result.violations}"
    )
    val afterRows = spark.read.format("delta").load(tablePath).collect().toSet
    assert(beforeRows == afterRows, "the MERGE must be aborted before touching the table, not merely reported as failed")
  }

  // A real bug, found by writing this test rather than assumed away: a
  // contract requiring a field that a schema-evolving MERGE is about to
  // add would previously be rejected with MISSING_OUTPUT_FIELD, even
  // though the merge would have satisfied it - because outputSchema came
  // from target.schema at analysis time (pre-merge), confirmed empirically
  // to not yet include columns schema evolution is about to add.
  // deltaRowLevelDml now detects MergeIntoCommand.schemaEvolutionEnabled()
  // and unions in the source's new fields as a best-effort approximation.
  test("PASS: a MERGE INTO with schema evolution enabled, satisfying a contract requiring the newly-added column") {
    val tablePath = scratchDir.resolve("merge_schema_evo_target").toString
    val tableName = "merge_schema_evo_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |        - name: extra_col
         |          type: string
         |          required: true
         |""".stripMargin

    // The session (and its SQL conf) is shared across this whole spec, so
    // this must not leak "enabled = true" to later tests even if the MERGE
    // itself throws unexpectedly.
    withContract(yaml) {
      spark.sql("SET spark.databricks.delta.schema.autoMerge.enabled = true")
      try {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled, 'new' as extra_col) s
             |ON t.id = s.id
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect() // must not throw - extra_col is about to be added by evolution
      } finally {
        spark.sql("SET spark.databricks.delta.schema.autoMerge.enabled = false")
      }
    }

    assert(spark.table(tableName).schema.fieldNames.contains("extra_col"), "the merge must actually have evolved the schema")
    assert(spark.table(tableName).count() == 6)
  }

  // Confirmed empirically (MergeNoEvoExtraFieldProbeSpec, since deleted):
  // with autoMerge disabled, a MERGE's source can carry a column the target
  // doesn't have - INSERT * silently drops it, the commit succeeds, and the
  // table's schema never gains it. So when schemaEvolutionEnabled() is
  // false, outputSchema must come from target.schema alone; unioning in the
  // source's extra fields regardless (as if evolution were always active)
  // would report a column as written that never actually was. This is
  // exactly the case rejectUndeclaredFields is designed to catch, so it's
  // used here as the tripwire: real code passes (extra_col was never
  // written, contract doesn't mention it); a build that ignored
  // schemaEvolutionEnabled()'s actual value would wrongly add extra_col to
  // outputSchema and abort this write.
  test("PASS: a MERGE INTO without schema evolution enabled ignores the source's extra column, not just the target's") {
    val tablePath = scratchDir.resolve("merge_no_evo_extra_target").toString
    val tableName = "merge_no_evo_extra_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml, ConnectorSpecBase.lenient.copy(rejectUndeclaredFields = true)) {
      spark.sql(
        s"""MERGE INTO $tableName t
           |USING (SELECT 99L as id, 198L as doubled, 'new' as extra_col) s
           |ON t.id = s.id
           |WHEN NOT MATCHED THEN INSERT *
           |""".stripMargin).collect() // must not throw - extra_col is silently dropped, never evolution-added
    }

    assert(!spark.table(tableName).schema.fieldNames.contains("extra_col"), "extra_col must not actually have been written")
    assert(spark.table(tableName).count() == 6)
  }

  // A real bug, the same class as the MERGE schema-evolution one above,
  // found the same way (real probes, not assumed): Delta generated columns
  // (GENERATED ALWAYS AS (...)) are computed by Delta itself at commit
  // time, never supplied by the writer, so AppendData's outputSchema
  // (previously always cmd.query.schema) never included them - a contract
  // requiring a generated column would be wrongly MISSING_OUTPUT_FIELD-
  // rejected for an append that would actually satisfy it once Delta
  // computed the column. Confirmed empirically that this can't be detected
  // from any DataFrame-facing schema (read-back, catalog table, or the
  // DSv2 Table handle's own .schema()) - only Delta's internal
  // Snapshot.schema() carries the delta.generationExpression metadata
  // GeneratedColumn.isGeneratedColumn actually checks -
  // outputSchemaWithGeneratedColumns/deltaGeneratedFields now read that
  // reflectively and union in the target's generated-only columns.
  test("PASS: appending to a Delta table with a generated column, satisfying a contract requiring it") {
    val tablePath = scratchDir.resolve("gen_col_target").toString
    val tableName = "gen_col_append_tbl"
    DeltaTable.create(spark)
      .tableName(tableName)
      .location(tablePath)
      .addColumn("id", org.apache.spark.sql.types.LongType)
      .addColumn("event_time", TimestampType)
      .addColumn(
        DeltaTable.columnBuilder(spark, "event_date")
          .dataType(DateType)
          .generatedAlwaysAs("CAST(event_time AS DATE)")
          .build()
      )
      .execute()

    // id/event_time: required: false - Delta reports every column nullable
    // on read-back (see the existing Delta input-read PASS test for the
    // same documented quirk). event_date: deliberately required: true -
    // this is the field under test, never supplied by this write's own
    // DataFrame (id, event_time only); required: false here would make
    // this test pass identically whether or not the generated-column fix
    // exists (a missing non-required field isn't flagged at all - see
    // "an absent field is only flagged when the contract marks it
    // required" in StructuralVerifierSpec), silently proving nothing.
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: event_time
         |          type: timestamp
         |          required: false
         |        - name: event_date
         |          type: date
         |          required: true
         |          nullable: true
         |""".stripMargin

    withContract(yaml) {
      val df = spark.createDataFrame(Seq((1L, java.sql.Timestamp.valueOf("2024-01-01 00:00:00"))))
        .toDF("id", "event_time")
      df.writeTo(tableName).append() // must not throw - event_date is about to be Delta-computed
    }

    val written = spark.table(tableName).collect()
    assert(written.length == 1)
    assert(written.head.getAs[java.sql.Date]("event_date") != null, "event_date must actually have been Delta-computed")
  }

  // Direct-inspection companion to the PASS test above, same pattern as
  // the path-based DML test elsewhere in this file: an AppendData against
  // a Delta table with NO generated columns must resolve outputSchema
  // via the ordinary query.schema path, with no diagnostic attached -
  // proving outputSchemaWithGeneratedColumns's "nothing found" branch
  // stays silent, not just that the schema value happens to come out the
  // same either way.
  test("WriteCommandSupport reports no diagnostic for AppendData into a Delta table with no generated columns") {
    val tablePath = scratchDir.resolve("no_gen_col_target").toString
    val tableName = "no_gen_col_append_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    capturedPlans.clear()

    spark.range(5, 6).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val append = capturedPlans.collectFirst { case p: org.apache.spark.sql.catalyst.plans.logical.AppendData => p }
      .getOrElse(fail("no AppendData plan observed"))
    val info = WriteCommandSupport.combined.lift(append).getOrElse(fail("AppendData should be recognized"))
    assert(info.outputSchema.fieldNames.toSet == Set("id", "doubled"))
    assert(info.diagnostic.isEmpty, "a table with no generated columns must not get a generated-columns diagnostic")
  }

  test("PASS: an UPDATE satisfying its contract's declared output executes normally") {
    val tablePath = scratchDir.resolve("update_pass_target").toString
    val tableName = "update_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    // required: false - see the MERGE PASS test above for why (Delta
    // reports every column nullable on read-back, and this case's
    // outputSchema comes from the target's read-back schema).
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 5, "the UPDATE must actually have run against all 5 original rows")
  }

  test("PASS: a DELETE satisfying its contract's declared output executes normally") {
    val tablePath = scratchDir.resolve("delete_pass_target").toString
    val tableName = "delete_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    // required: false - see the MERGE PASS test above for why.
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"DELETE FROM $tableName WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 3, "the DELETE must actually have run, leaving only id <= 2")
  }

  // The four tests below lock in findings from a real probing pass over
  // Delta features not otherwise exercised by this file (throwaway probes,
  // since deleted, not assumed from documentation): each is confirmed
  // transparent to Invaract - a real write against a table with the
  // feature enabled is recognized exactly the same way as one without it,
  // no special-casing needed in WriteCommandSupport. Unlike schema
  // evolution and generated columns above, none of these needed a fix.

  test("PASS: a DELETE against a table with deletion vectors enabled executes normally") {
    val tablePath = scratchDir.resolve("dv_target").toString
    val tableName = "dv_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    spark.sql(s"ALTER TABLE $tableName SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"DELETE FROM $tableName WHERE id > 2").collect() // must not throw
      spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id <= 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 3, "the DELETE must actually have run, leaving only id <= 2")
  }

  test("PASS: writes and DML against a table with column mapping mode 'name' execute normally") {
    val tablePath = scratchDir.resolve("colmap_target").toString
    val tableName = "colmap_pass_tbl"
    spark.sql(
      s"""CREATE TABLE $tableName (id LONG, doubled LONG) USING delta
         |LOCATION '${tablePath.replace('\\', '/')}'
         |TBLPROPERTIES (
         |  'delta.columnMapping.mode' = 'name',
         |  'delta.minReaderVersion' = '2',
         |  'delta.minWriterVersion' = '5'
         |)
         |""".stripMargin)
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("append").saveAsTable(tableName)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5, 6).withColumn("doubled", col("id") * 2)
      df.write.format("delta").mode("append").saveAsTable(tableName) // must not throw
      spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id = 5").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 6)
  }

  test("PASS: appending to a table with liquid clustering (CLUSTER BY) executes normally") {
    val tablePath = scratchDir.resolve("cluster_target").toString
    val tableName = "cluster_pass_tbl"
    spark.sql(
      s"""CREATE TABLE $tableName (id LONG, doubled LONG) USING delta
         |CLUSTER BY (id)
         |LOCATION '${tablePath.replace('\\', '/')}'
         |""".stripMargin)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.format("delta").mode("append").saveAsTable(tableName) // must not throw
    }

    assert(spark.table(tableName).count() == 5)
  }

  // CHECK constraints are enforced independently by Delta itself, at
  // commit time - Invaract's structural checks and Delta's own constraint
  // enforcement operate orthogonally, with no interaction/gap: a violating
  // write is recognized by Invaract identically to a satisfying one (no
  // diagnostic, no violation - Invaract has no vocabulary for row-level
  // constraints, only schema/location/format/save-mode), but Delta itself
  // then rejects it before commit. Confirmed empirically, not assumed.
  test("PASS: a write satisfying a Delta CHECK constraint executes normally; a violating one is rejected by Delta itself, not Invaract") {
    val tablePath = scratchDir.resolve("check_target").toString
    val tableName = "check_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    spark.sql(s"ALTER TABLE $tableName ADD CONSTRAINT id_positive CHECK (id >= 0)")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      val satisfying = spark.range(5, 6).withColumn("doubled", col("id") * 2)
      satisfying.write.format("delta").mode("append").saveAsTable(tableName) // must not throw - Invaract passes, constraint satisfied

      val violating = spark.createDataFrame(Seq((-2L, -4L))).toDF("id", "doubled")
      intercept[org.apache.spark.sql.delta.schema.DeltaInvariantViolationException] {
        violating.write.format("delta").mode("append").saveAsTable(tableName)
        // Invaract itself raises nothing here (no ContractViolationException) - the row that
        // gets rejected is rejected by Delta's own commit-time constraint enforcement, not by
        // Invaract, which has no rule vocabulary for a CHECK constraint's condition.
      }
    }

    assert(spark.table(tableName).count() == 6, "only the satisfying row (plus the original 5) was ever committed")
  }

  // Every DML PASS/FAIL pair above targets a catalog table, where
  // catalogTable is always populated - real, but not the only shape.
  // `UPDATE delta.\`path\`` (and `MERGE INTO delta.\`path\``, `DeltaTable.forPath`) operates directly on a path with
  // no catalog entry at all (catalogTable is None). Its target is still a relation over the table's directory, whose
  // file index reports that directory as its root path: that is the write's location, the same one a read of the table
  // gets. Before, it was the target plan's canonicalized toString (`Relation [none#0L,none#1L] parquet`) - a location
  // no contract could sensibly declare, so a correct MERGE was refused, and the same string for any two tables of one
  // shape, so a contract for one table matched DML against another. The lineage cross-check found it (a path MERGE
  // refused for OUTPUT_LOCATION_MISMATCH).
  test("a path-based Delta UPDATE or MERGE writes to the table's own path, each table its own, with no fallback") {
    def dml(sql: String, command: String) = {
      capturedPlans.clear()
      spark.sql(sql).collect()
      val plan = capturedPlans.collectFirst { case p if p.getClass.getSimpleName == command => p }.getOrElse(fail(s"no $command observed"))
      WriteCommandSupport.combined.lift(plan).getOrElse(fail(s"path-based $command should be recognized"))
    }
    val tablePath = scratchDir.resolve("path_dml_target").toString.replace('\\', '/')
    val tablePath2 = scratchDir.resolve("path_dml_target_2").toString.replace('\\', '/')
    for (path <- List(tablePath, tablePath2))
      spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(path)
    val info = dml(s"UPDATE delta.`$tablePath` SET doubled = doubled + 1 WHERE id > 2", "UpdateCommand")
    assert(info.format.contains("delta"))
    assert(info.diagnostic.isEmpty, s"the path is known: no fallback diagnostic, got ${info.diagnostic}")
    assert(info.location.stripSuffix("/").endsWith("/path_dml_target"), info.location)
    val info2 = dml(s"UPDATE delta.`$tablePath2` SET doubled = doubled + 1 WHERE id > 2", "UpdateCommand")
    assert(info2.location.stripSuffix("/").endsWith("/path_dml_target_2") && info.location != info2.location)
    spark.range(3).withColumn("doubled", col("id")).createOrReplaceTempView("path_dml_source")
    val merge = dml(s"MERGE INTO delta.`$tablePath` t USING path_dml_source s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.doubled = s.doubled", "MergeIntoCommand")
    assert(merge.location == info.location && merge.diagnostic.isEmpty)
  }

  // The session catalog's half of IcebergConnectorSpec's created-table test: a table a Delta write creates in it is
  // stored at the catalog's default table path, which lineage names it by; the write's own location stays its name.
  test("a table a write creates in the session catalog: where it will be stored, as Delta then stores it") {
    import com.invaract.verification.openlineage.OpenLineageNaming
    def created(create: => Unit) = {
      capturedPlans.clear()
      create
      capturedPlans.toList.flatMap(p => WriteCommandSupport.combined.lift(p).toList).find(_.createdAt.isDefined).getOrElse(fail("no created table seen"))
    }
    def storedAt(table: String) = spark.sql(s"DESCRIBE DETAIL $table").select("location").head().getString(0)
    val viaSql = created(spark.sql("CREATE TABLE created_by_ctas_tbl USING delta AS SELECT 1L AS id"))
    assert(viaSql.createdAt.map(OpenLineageNaming.dataset).contains(OpenLineageNaming.dataset(storedAt("created_by_ctas_tbl"))),
      s"${viaSql.createdAt} vs ${storedAt("created_by_ctas_tbl")}")
    assert(!viaSql.location.contains("/"), s"the write's own location stays the table's name: ${viaSql.location}")
    val viaSave = created(spark.range(2).write.format("delta").saveAsTable("created_by_save_tbl"))
    assert(viaSave.createdAt.map(OpenLineageNaming.dataset).contains(OpenLineageNaming.dataset(storedAt("created_by_save_tbl"))))
  }

  // A MERGE's checked plan is its source (what the contract's inputs are checked against); its lineage is traced through
  // its clauses (WriteCommandSupport.mergeClauses), which the lineage cross-check found missing: a column an UPDATE
  // leaves keeps the target's own value, an INSERT's comes from what it inserts.
  test("a Delta MERGE's column lineage follows its clauses; the plan it is checked against stays its source") {
    val tablePath = scratchDir.resolve("merge_lineage_target").toString.replace('\\', '/')
    val sourcePath = scratchDir.resolve("merge_lineage_source").toString.replace('\\', '/')
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.range(3).withColumn("doubled", col("id")).write.mode("overwrite").parquet(sourcePath)
    spark.read.parquet(sourcePath).createOrReplaceTempView("merge_lineage_source")
    def traced(clauses: String) = {
      capturedPlans.clear()
      spark.sql(s"MERGE INTO delta.`$tablePath` t USING merge_lineage_source s ON t.id = s.id $clauses").collect()
      val plan = capturedPlans.collectFirst { case p if p.getClass.getSimpleName == "MergeIntoCommand" => p }.getOrElse(fail("no MERGE observed"))
      val info = WriteCommandSupport.combined.lift(plan).getOrElse(fail("MERGE not recognized"))
      val checked = SparkPlanAdapter.translate(plan).plan
      val lineage = ContractEnforcementRule.lineagePlanOf(info, checked, Nil).getOrElse(fail("no lineage plan"))
      val detailed = com.invaract.ir.Lineage.traceDetailed(lineage)
      def side(r: com.invaract.ir.ColumnRef) = s"${if (r.qualifier.exists(_.contains("merge_lineage_source")) || r.qualifier.contains("s")) "s" else "t"}.${r.name}"
      val values = detailed.columns.map(c => c.lineage.output.name -> c.values.map(side)).toMap
      val conditions = detailed.columns.flatMap(_.indirect.map(i => s"${i.kind}:${side(i.source)}")).toSet
      val joined = detailed.indirect.map(i => s"${i.kind}:${side(i.source)}").toSet
      val derivations = detailed.columns.map(c => c.lineage.output.name -> c.lineage.derivation).toMap
      (values, conditions, joined, checked, derivations)
    }
    val (values, conditions, joined, checked, derivations) = traced(
      "WHEN MATCHED AND s.id = 0 THEN DELETE " +
        "WHEN MATCHED AND s.doubled > 0 THEN UPDATE SET t.doubled = s.doubled " +
        "WHEN NOT MATCHED THEN INSERT (id, doubled) VALUES (s.id, s.doubled + 1) " +
        "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t.doubled = 0")
    assert(values("id") == Set("t.id", "s.id"), "an UPDATE leaves id: the row's own; an INSERT's from the source")
    assert(values("doubled") == Set("t.doubled", "s.doubled"), "assigned from the source; a constant adds none; the rows no clause writes keep their own")
    assert(derivations("id") == com.invaract.ir.DerivationKind.Direct, "copied as it is by every clause: IDENTITY, not a computation")
    assert(derivations("doubled") == com.invaract.ir.DerivationKind.Computed, "an INSERT computes it")
    assert(conditions.isEmpty, "a clause's condition decides which rows it writes, not a column's value")
    assert(joined == Set("Join:t.id", "Join:s.id", "Filter:s.doubled", "Filter:s.id"), "the MERGE's condition joins the two; a clause's keeps rows; a DELETE's removes them")
    def reads(p: com.invaract.ir.Plan): List[String] = p match {
      case r: com.invaract.ir.Read => List(r.dataset.location)
      case other                   => other.children.flatMap(reads)
    }
    assert(reads(checked).nonEmpty && reads(checked).forall(_.contains("merge_lineage_source")), s"checked as before, its source alone: ${reads(checked)}")
    val (inserted, _, _, _, _) = traced("WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)")
    assert(inserted("id") == Set("t.id", "s.id") && inserted("doubled") == Set("t.doubled"), "a column an INSERT does not name is null; the table's other rows keep theirs")
    val (deleted, _, deletedRows, _, _) = traced("WHEN MATCHED AND s.doubled > 1 THEN DELETE")
    assert(deleted == Map("id" -> Set("t.id"), "doubled" -> Set("t.doubled")), "a MERGE that only deletes keeps the table's other rows as they are")
    assert(deletedRows.contains("Filter:s.doubled"), "the DELETE's condition decides which rows are removed")
  }

  test("a column a schema-evolving Delta MERGE adds is traced from each clause that assigns it, and from nothing else") {
    val tablePath = scratchDir.resolve("merge_evolution_target").toString.replace('\\', '/')
    val sourcePath = scratchDir.resolve("merge_evolution_source").toString.replace('\\', '/')
    def reset(): Unit = spark.range(3).withColumn("amount", col("id") * 10).write.format("delta").mode("overwrite")
      .option("overwriteSchema", "true").save(tablePath)
    spark.range(4).withColumn("amount", col("id") * 20).withColumn("status", lit("paid")).write.mode("overwrite").parquet(sourcePath)
    spark.read.parquet(sourcePath).createOrReplaceTempView("merge_evolution_source")
    def traced(clauses: String, evolve: Boolean): Map[String, Set[String]] = {
      reset()
      spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", evolve.toString)
      try {
        capturedPlans.clear()
        spark.sql(s"MERGE INTO delta.`$tablePath` t USING merge_evolution_source s ON t.id = s.id $clauses").collect()
      } finally spark.conf.unset("spark.databricks.delta.schema.autoMerge.enabled")
      val plan = capturedPlans.collectFirst { case p if p.getClass.getSimpleName == "MergeIntoCommand" => p }.getOrElse(fail("no MERGE observed"))
      val info = WriteCommandSupport.combined.lift(plan).getOrElse(fail("MERGE not recognized"))
      val lineage = ContractEnforcementRule.lineagePlanOf(info, SparkPlanAdapter.translate(plan).plan, Nil).getOrElse(fail("no lineage plan"))
      def side(r: com.invaract.ir.ColumnRef) = s"${if (r.qualifier.exists(_.contains("merge_evolution_source")) || r.qualifier.contains("s")) "s" else "t"}.${r.name}"
      com.invaract.ir.Lineage.traceDetailed(lineage).columns.map(c => c.lineage.output.name -> c.values.map(side)).toMap
    }
    val star = traced("WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *", evolve = true)
    assert(star.keySet == Set("id", "amount", "status"), "the added column is one of the table's")
    assert(star("status") == Set("s.status"), "assigned by both clauses from the source; the table had no value of its own")
    assert(star("amount") == Set("t.amount", "s.amount"), "an existing column as before: the rows no clause writes keep theirs")
    val insertOnly = traced("WHEN MATCHED THEN UPDATE SET t.amount = s.amount WHEN NOT MATCHED THEN INSERT *", evolve = true)
    assert(insertOnly("status") == Set("s.status"), "the INSERT assigns it; the UPDATE leaves it null, which comes from no column")
    val unevolved = traced("WHEN MATCHED THEN UPDATE SET t.amount = s.amount WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.amount)", evolve = false)
    assert(unevolved.keySet == Set("id", "amount"), "no schema evolution: no column added")
  }

  test("a Delta table's generated column is traced through its generation expression; the checked plan is the query") {
    io.delta.tables.DeltaTable.createOrReplace(spark).tableName("generated_lineage_tbl").addColumn("id", "BIGINT").addColumn("amount", "BIGINT")
      .addColumn(io.delta.tables.DeltaTable.columnBuilder("doubled").dataType("BIGINT").generatedAlwaysAs("amount * 2").build())
      .addColumn(io.delta.tables.DeltaTable.columnBuilder("yr").dataType("INT").generatedAlwaysAs("YEAR(CAST(ID AS TIMESTAMP))").build())
      .execute()
    val sourcePath = scratchDir.resolve("generated_lineage_source").toString.replace('\\', '/')
    spark.range(3).withColumn("amount", col("id") * 10).write.mode("overwrite").parquet(sourcePath)
    spark.read.parquet(sourcePath).createOrReplaceTempView("generated_lineage_source")
    def traced(write: => Unit): (Map[String, (Set[String], com.invaract.ir.DerivationKind)], com.invaract.ir.Plan, Option[com.invaract.ir.Plan]) = {
      capturedPlans.clear()
      write
      val plan = capturedPlans.collectFirst { case p if WriteCommandSupport.combined.isDefinedAt(p) => p }.getOrElse(fail("no write observed"))
      val info = WriteCommandSupport.combined.lift(plan).get
      val checked = SparkPlanAdapter.translate(plan).plan
      val lineage = ContractEnforcementRule.lineagePlanOf(info, checked, Nil, Some(plan))
      val columns = lineage.toList.flatMap(com.invaract.ir.Lineage.traceDetailed(_).columns)
        .map(c => c.lineage.output.name -> (c.values.map(_.name), c.lineage.derivation)).toMap
      (columns, checked, lineage)
    }
    val (sql, checked, _) = traced(spark.sql("INSERT INTO generated_lineage_tbl (id, amount) SELECT id, amount FROM generated_lineage_source"))
    assert(sql("doubled") == (Set("amount"), com.invaract.ir.DerivationKind.Computed), "its expression's column, computed")
    assert(sql("yr") == (Set("id"), com.invaract.ir.DerivationKind.Computed), "a name in another case is the query's column")
    assert(sql("id") == (Set("id"), com.invaract.ir.DerivationKind.Direct) && sql("amount")._1 == Set("amount"))
    assert(com.invaract.ir.Lineage.trace(checked).map(_.output.name).toSet == Set("id", "amount"), "checked as before: the query")
    val location = spark.sql("DESCRIBE DETAIL generated_lineage_tbl").select("location").head.getString(0)
    val (byPath, _, _) = traced(spark.read.parquet(sourcePath).write.format("delta").mode("append").save(location))
    assert(byPath("doubled")._1 == Set("amount"), "an append by path too")
    val (_, _, given) = traced(spark.sql(
      "INSERT INTO generated_lineage_tbl SELECT id, amount, amount + amount, YEAR(CAST(id AS TIMESTAMP)) FROM generated_lineage_source"))
    assert(given.isEmpty, "a query that gives the generated columns itself: its own values, and no lineage plan of its own")
    val (partial, _, _) = traced(spark.sql("INSERT INTO generated_lineage_tbl (id) SELECT id FROM generated_lineage_source"))
    assert(partial("yr")._1 == Set("id") && !partial.contains("doubled"), "an expression over a column the query does not give is left out")
    val (plain, _, none) = traced(spark.read.parquet(sourcePath).write.format("delta").mode("overwrite").save(scratchDir.resolve("generated_lineage_plain").toString))
    assert(none.isEmpty && plain.isEmpty, "a Delta table without generated columns: no lineage plan")
    assert(WriteCommandSupport.deltaGeneratedColumns(sourcePath).isEmpty, "not a Delta table: none")
  }

  test("a DataFrame built from an RDD is traced, for lineage only, to the files the RDD read; it is checked as the opaque source it is") {
    val sourcePath = scratchDir.resolve("rdd_lineage_source").toString.replace('\\', '/')
    spark.range(3).withColumn("amount", col("id") * 10).write.mode("overwrite").parquet(sourcePath)
    val read = spark.read.parquet(sourcePath)
    capturedPlans.clear()
    spark.createDataFrame(read.rdd, read.schema).select("id").write.mode("overwrite").parquet(scratchDir.resolve("rdd_lineage_out").toString)
    val plan = capturedPlans.collectFirst { case p if WriteCommandSupport.combined.isDefinedAt(p) => p }.getOrElse(fail("no write observed"))
    val checked = SparkPlanAdapter.translate(plan).plan
    assert(StructuralVerifier.collectUnknownPlans(checked).exists(_.sourceType == SparkPlanAdapter.RddRelationSourceType), "checked as before")
    val info = WriteCommandSupport.combined.lift(plan).get
    val lineage = ContractEnforcementRule.lineagePlanOf(info, checked, Nil, Some(plan)).getOrElse(fail("no lineage plan"))
    val id = com.invaract.ir.Lineage.traceDetailed(lineage).columns.find(_.lineage.output.name == "id").get
    assert(id.values.map(_.name) == Set("id", "amount") && id.lineage.derivation == com.invaract.ir.DerivationKind.Opaque,
      "every column the RDD read, through code Invaract cannot see into")
    assert(ContractEnforcementRule.lineagePlanOf(info, checked, Nil).isEmpty, "without the plan it was translated from, no lineage plan")
    capturedPlans.clear()
    read.select("id").write.mode("overwrite").parquet(scratchDir.resolve("rdd_lineage_plain").toString)
    val plain = capturedPlans.collectFirst { case p if WriteCommandSupport.combined.isDefinedAt(p) => p }.get
    assert(ContractEnforcementRule.lineagePlanOf(WriteCommandSupport.combined.lift(plain).get, SparkPlanAdapter.translate(plain).plan, Nil, Some(plain)).isEmpty,
      "no RDD, no lineage plan")
  }

  test("a Delta UPDATE's lineage is its assignments where its condition holds; a DELETE's the rows its condition keeps") {
    val tablePath = scratchDir.resolve("dml_lineage_target").toString.replace('\\', '/')
    spark.range(3).withColumn("amount", col("id") * 10).withColumn("status", lit("paid")).write.format("delta").mode("overwrite").save(tablePath)
    def traced(sql: String) = {
      capturedPlans.clear()
      spark.sql(sql).collect()
      val plan = capturedPlans.collectFirst { case p if Set("UpdateCommand", "DeleteCommand")(p.getClass.getSimpleName) => p }.getOrElse(fail("no DML observed"))
      val info = WriteCommandSupport.combined.lift(plan).getOrElse(fail("DML not recognized"))
      val lineage = ContractEnforcementRule.lineagePlanOf(info, SparkPlanAdapter.translate(plan).plan, Nil).getOrElse(fail("no lineage plan"))
      val detailed = com.invaract.ir.Lineage.traceDetailed(lineage)
      val columns = detailed.columns.map(c => c.lineage.output.name -> c).toMap
      (columns, detailed.indirect.map(i => s"${i.kind}:${i.source.name}").toSet)
    }
    val (updated, updatedRows) = traced(s"UPDATE delta.`$tablePath` SET amount = amount * 2 WHERE status = 'paid'")
    assert(updated("amount").values.map(_.name) == Set("amount") && updated("amount").transformed.map(_.name) == Set("amount"), "computed")
    assert(updated("amount").indirect.map(i => s"${i.kind}:${i.source.name}") == Set("Conditional:status"), "the condition decides which")
    assert(updated("id").lineage.derivation == com.invaract.ir.DerivationKind.Direct && updated("id").indirect.isEmpty, "a column it leaves is copied")
    assert(updatedRows.isEmpty, "an UPDATE keeps every row")
    val (everywhere, _) = traced(s"UPDATE delta.`$tablePath` SET amount = 0")
    assert(everywhere("amount").values.isEmpty && everywhere("amount").indirect.isEmpty, "no condition: the new value everywhere")
    val (kept, keptRows) = traced(s"DELETE FROM delta.`$tablePath` WHERE status = 'open'")
    assert(kept("amount").lineage.derivation == com.invaract.ir.DerivationKind.Direct && kept("amount").values.map(_.name) == Set("amount"))
    assert(keptRows == Set("Filter:status"), "the condition decides which rows are kept")
    val (none, noneRows) = traced(s"DELETE FROM delta.`$tablePath`")
    assert(noneRows.isEmpty && none("id").values.map(_.name) == Set("id"), "an unconditional DELETE keeps no row; its plan names the table's columns")
  }

  // --- Feature surface: WriteCommandInfo.partitionColumns across Delta's
  // own write shapes - `.save()` (SaveIntoDataSourceCommand, sourced from
  // DataSourceUtils.PARTITIONING_COLUMNS_KEY), `.saveAsTable()` on a new
  // table (ReplaceTableAsSelect's own `partitioning: Seq[Transform]`
  // field), and row-level DML against an existing catalog table
  // (CatalogTable.partitionColumnNames, the same field deltaRowLevelDml
  // already extracts for `catalogIdentity`). ---

  test("feature surface: a partitioned Delta .save() reports partitionColumns via the __partition_columns option") {
    capturedPlans.clear()
    val tablePath = scratchDir.resolve("save_part_feature").toString
    spark.createDataFrame(Seq((1L, 10L, "a"), (2L, 20L, "b"))).toDF("id", "value", "part")
      .write.format("delta").mode("overwrite").partitionBy("part").save(tablePath)
    val cmd = capturedPlans.collectFirst { case p if p.getClass.getSimpleName == "SaveIntoDataSourceCommand" => p }
      .getOrElse(fail("no SaveIntoDataSourceCommand plan observed"))
    val info = WriteCommandSupport.combined.lift(cmd).getOrElse(fail("SaveIntoDataSourceCommand should be recognized"))
    assert(info.partitionColumns == List("part"))
  }

  test("feature surface: an unpartitioned Delta .save() reports partitionColumns as Nil") {
    capturedPlans.clear()
    val tablePath = scratchDir.resolve("save_no_part_feature").toString
    spark.createDataFrame(Seq((1L, 10L))).toDF("id", "value").write.format("delta").mode("overwrite").save(tablePath)
    val cmd = capturedPlans.collectFirst { case p if p.getClass.getSimpleName == "SaveIntoDataSourceCommand" => p }
      .getOrElse(fail("no SaveIntoDataSourceCommand plan observed"))
    val info = WriteCommandSupport.combined.lift(cmd).getOrElse(fail("SaveIntoDataSourceCommand should be recognized"))
    assert(info.partitionColumns == Nil)
  }

  test("feature surface: a new partitioned Delta table via .saveAsTable() reports partitionColumns via ReplaceTableAsSelect.partitioning") {
    capturedPlans.clear()
    val tableName = "delta_ctas_part_feature_tbl"
    spark.createDataFrame(Seq((1L, 10L, "a"), (2L, 20L, "b"))).toDF("id", "value", "part")
      .write.format("delta").mode("overwrite").partitionBy("part").saveAsTable(tableName)
    val rtas = capturedPlans.collectFirst { case p: org.apache.spark.sql.catalyst.plans.logical.ReplaceTableAsSelect => p }
      .getOrElse(fail("no ReplaceTableAsSelect plan observed"))
    val info = WriteCommandSupport.combined.lift(rtas).getOrElse(fail("ReplaceTableAsSelect should be recognized"))
    assert(info.partitionColumns == List("part"))
  }

  test("feature surface: a MERGE against a partitioned catalog Delta table reports partitionColumns via Delta's own metadata") {
    val tableName = "delta_merge_part_feature_tbl"
    spark.createDataFrame(Seq((1L, 10L, "a"))).toDF("id", "doubled", "region")
      .write.format("delta").mode("overwrite").partitionBy("region").saveAsTable(tableName)
    capturedPlans.clear()

    spark.sql(
      s"""MERGE INTO $tableName t
         |USING (SELECT 1L AS id, 99L AS doubled, 'a' AS region) s
         |ON t.id = s.id
         |WHEN MATCHED THEN UPDATE SET t.doubled = s.doubled
         |WHEN NOT MATCHED THEN INSERT *
         |""".stripMargin
    ).collect()

    val merge = capturedPlans.collectFirst { case p if p.getClass.getSimpleName == "MergeIntoCommand" => p }
      .getOrElse(fail("no MergeIntoCommand plan observed"))
    val info = WriteCommandSupport.combined.lift(merge).getOrElse(fail("MergeIntoCommand should be recognized"))
    assert(info.partitionColumns == List("region"))
  }

  // deleteFromTable's own "no NamedRelation found" fallback - reached only
  // when DeleteFromTable.table's subtree contains no NamedRelation at all,
  // a shape real Spark analysis apparently never produces (every DELETE
  // FROM test above, catalog- or path-based, resolves to a NamedRelation),
  // so this is exercised by constructing the real Catalyst node directly
  // rather than a mock - LocalRelation is a genuine Spark LogicalPlan, not
  // a NamedRelation, so wrapping one in DeleteFromTable hits exactly the
  // branch under test.
  //
  // This is the regression test for a real, fixed instability: that
  // fallback used to report `cmd.table.toString` (raw LogicalPlan.toString,
  // which renders any attribute reference as "name#<exprId>", a per-JVM-
  // session counter, not a property of the query) as the write's location.
  // Confirmed directly: constructing the identical LocalRelation shape
  // twice (each AttributeReference("id", LongType)() call mints its own
  // fresh exprId) produces two different raw strings but the identical
  // canonicalized one, since Spark's own `.canonicalized` (built for
  // exactly this kind of structural/semantic plan comparison) normalizes
  // exprIds away. Fixed by switching to `cmd.table.canonicalized.toString`.
  test("WriteCommandSupport's deleteFromTable fallback location is stable across separate exprId allocations") {
    def targetWithNoNamedRelation(): org.apache.spark.sql.catalyst.plans.logical.LogicalPlan =
      org.apache.spark.sql.catalyst.plans.logical.LocalRelation(
        Seq(org.apache.spark.sql.catalyst.expressions.AttributeReference("id", org.apache.spark.sql.types.LongType)())
      )

    def deleteFromTableInfo(): WriteCommandInfo = {
      val cmd = org.apache.spark.sql.catalyst.plans.logical.DeleteFromTable(
        targetWithNoNamedRelation(),
        org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
      )
      WriteCommandSupport.combined.lift(cmd).getOrElse(fail("DeleteFromTable must always be recognized, even with no NamedRelation under its target"))
    }

    val info1 = deleteFromTableInfo()
    val info2 = deleteFromTableInfo()
    assert(info1.diagnostic.isDefined, "the no-NamedRelation fallback must report a diagnostic, not resolve a clean location silently")
    assert(
      info1.location == info2.location,
      s"the fallback location must be stable across separate exprId allocations for the identical target shape, " +
        s"got '${info1.location}' vs '${info2.location}'"
    )
  }

  // RuleVerifier: the three DML rule types (com.invaract.contract.RuleType)
  // checked against RowMutationSupport's extraction, per PASS/FAIL pair -
  // exercised against real Delta MERGE/UPDATE/DELETE, the same "must
  // actually execute, or must be aborted before touching the table"
  // discipline as every other DML test in this file.

  test("PASS: a MERGE INTO satisfying its contract's merge_condition rule executes normally") {
    val tablePath = scratchDir.resolve("rule_merge_pass_target").toString
    val tableName = "rule_merge_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id]
         |""".stripMargin

    withContract(yaml) {
      spark.sql(
        s"""MERGE INTO $tableName t
           |USING (SELECT 99L as id, 198L as doubled) s
           |ON t.id = s.id
           |WHEN NOT MATCHED THEN INSERT *
           |""".stripMargin).collect() // must not throw
    }

    assert(spark.table(tableName).count() == 6, "the MERGE must actually have run: 5 original rows + 1 inserted")
  }

  test("FAIL: a MERGE INTO whose ON condition doesn't match its contract's merge_condition rule is aborted before touching the table") {
    val tablePath = scratchDir.resolve("rule_merge_fail_target").toString
    val tableName = "rule_merge_fail_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    val beforeRows = spark.read.format("delta").load(tablePath).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id, region]
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled) s
             |ON t.id = s.id
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect()
      }
    }

    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.RuleMergeConditionViolation && v.message.contains("region")),
      s"expected a RULE_MERGE_CONDITION_VIOLATION naming 'region', got ${ex.result.violations}"
    )
    val afterRows = spark.read.format("delta").load(tablePath).collect().toSet
    assert(beforeRows == afterRows, "the MERGE must be aborted before touching the table, not merely reported as failed")
  }

  // A real regression test for the predicate-logic upgrade: before it, a
  // declared column that was merely *referenced* anywhere in the ON
  // condition satisfied merge_condition, even via a range check that
  // never actually matches target against source on it. This MERGE's
  // condition references 'region' (in a `>` comparison) without an
  // equality pairing for it at all - this must now be rejected, where it
  // would previously have wrongly passed.
  test("FAIL: a MERGE INTO whose ON condition only range-checks a declared column, never equality-matching it, is aborted") {
    val tablePath = scratchDir.resolve("rule_merge_range_check_target").toString
    val tableName = "rule_merge_range_check_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).withColumn("region", lit("us")).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    val beforeRows = spark.read.format("delta").load(tablePath).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |        - name: region
         |          type: string
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id, region]
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled, 'us' as region) s
             |ON t.id = s.id AND t.region > 'a'
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect()
      }
    }

    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.RuleMergeConditionViolation && v.message.contains("region")),
      s"expected a RULE_MERGE_CONDITION_VIOLATION naming 'region', got ${ex.result.violations}"
    )
    val afterRows = spark.read.format("delta").load(tablePath).collect().toSet
    assert(beforeRows == afterRows, "the MERGE must be aborted before touching the table, not merely reported as failed")
  }

  test("PASS: a MERGE INTO satisfying merge_condition via a differently-named source column executes normally") {
    val tablePath = scratchDir.resolve("rule_merge_crossname_target").toString
    val tableName = "rule_merge_crossname_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id]
         |""".stripMargin

    withContract(yaml) {
      spark.sql(
        s"""MERGE INTO $tableName t
           |USING (SELECT 99L as source_id, 198L as doubled) s
           |ON t.id = s.source_id
           |WHEN NOT MATCHED THEN INSERT (id, doubled) VALUES (s.source_id, s.doubled)
           |""".stripMargin).collect() // must not throw
    }

    assert(spark.table(tableName).count() == 6, "the MERGE must actually have run: 5 original rows + 1 inserted")
  }

  // Real regression test for the De Morgan/NOT upgrade to
  // RuleVerifier.equalityPairedColumns: before it, an ON condition
  // written as `NOT (t.id != s.id)` - logically identical to `t.id =
  // s.id`, and genuinely how Spark's own SQL parser represents `!=`
  // (always `Not(EqualTo(...))`, never a native "not equal" comparison
  // node) - would have been wrongly rejected, since the old
  // equalityPairedColumns didn't descend into NOT at all. Uses real
  // `spark.sql` parsing, not a hand-built IR node, so this proves Spark
  // genuinely produces the doubly-negated shape this fix targets.
  test("PASS: a MERGE INTO whose ON condition is written as NOT(!=) satisfies merge_condition") {
    val tablePath = scratchDir.resolve("rule_merge_not_ne_target").toString
    val tableName = "rule_merge_not_ne_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id]
         |""".stripMargin

    withContract(yaml) {
      spark.sql(
        s"""MERGE INTO $tableName t
           |USING (SELECT 99L as id, 198L as doubled) s
           |ON NOT (t.id != s.id)
           |WHEN NOT MATCHED THEN INSERT *
           |""".stripMargin).collect() // must not throw
    }

    assert(spark.table(tableName).count() == 6, "the MERGE must actually have run: 5 original rows + 1 inserted")
  }

  // Real regression test for the target-/source-side qualifier fix: before
  // it, a same-side tautology like `ON t.id = t.id` (matching every row
  // against itself, never actually comparing target to source) was wrongly
  // accepted as satisfying merge_condition: [id], purely because the
  // declared column name appeared in an equality. Uses real spark.sql
  // parsing to confirm Spark genuinely preserves each side's own qualifier
  // ("t" on both operands here) all the way through to the analyzed plan
  // this module translates.
  test("FAIL: a MERGE INTO whose ON condition compares a target column to ITSELF (same-side tautology) is aborted") {
    val tablePath = scratchDir.resolve("rule_merge_same_side_target").toString
    val tableName = "rule_merge_same_side_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    val beforeRows = spark.read.format("delta").load(tablePath).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id]
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled) s
             |ON t.id = t.id
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect()
      }
    }

    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.RuleMergeConditionViolation && v.message.contains("id")),
      s"expected a RULE_MERGE_CONDITION_VIOLATION naming 'id', got ${ex.result.violations}"
    )
    val afterRows = spark.read.format("delta").load(tablePath).collect().toSet
    assert(beforeRows == afterRows, "the MERGE must be aborted before touching the table, not merely reported as failed")
  }

  // docs/SEMANTIC_LINEAGE_FINGERPRINTING.md's RowMutation section: a MERGE's
  // ON condition (or a conditional DELETE's predicate) is real
  // transformation-defining behavior that ir.Plan alone never captures -
  // WriteCommandSupport's own doc notes `query = source` for MERGE, never
  // the ON condition. Proven here end to end through the real check rule,
  // not just at the fingerprint module's own unit-test level: the SAME
  // target/source shape, differing only in the MERGE's ON condition, must
  // still produce different published fingerprints.
  test("computeFingerprint = true: a MERGE's ON condition changing moves the published fingerprint, even though the plan shape is unchanged") {
    def runMerge(onClause: String, tableSuffix: String): com.invaract.fingerprint.TransformationFingerprint = {
      val tablePath = scratchDir.resolve(s"rule_merge_fingerprint_target_$tableSuffix").toString
      val tableName = s"rule_merge_fingerprint_tbl_$tableSuffix"
      spark.range(5).withColumn("doubled", col("id") * 2).withColumn("region", lit("us")).write.format("delta").mode("overwrite").save(tablePath)
      spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

      val yaml =
        s"""id: enforcement_demo
           |version: "1.0.0"
           |outputs:
           |  - name: out
           |    location: $tablePath
           |    schema:
           |      fields:
           |        - name: id
           |          type: long
           |          required: false
           |        - name: doubled
           |          type: long
           |          required: false
           |        - name: region
           |          type: string
           |          required: false
           |""".stripMargin
      val sink = new TestNotificationSink

      withContract(yaml, options = ConnectorSpecBase.lenient.copy(computeFingerprint = true), sink = Some(sink)) {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled, 'us' as region) s
             |ON $onClause
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect() // must not throw - this contract declares no rule
      }

      sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last.fingerprints
        .getOrElse(fail("computeFingerprint = true must always populate a fingerprint on a PASSing MERGE too"))
    }

    val byId = runMerge("t.id = s.id", "by_id")
    val byIdAndRegion = runMerge("t.id = s.id AND t.region = s.region", "by_id_and_region")

    assert(byId.overall != byIdAndRegion.overall, "the ON condition is real behavior - it must move the fingerprint")
    assert(byId.rowMutation.isDefined && byIdAndRegion.rowMutation.isDefined)
    assert(byId.rowMutation != byIdAndRegion.rowMutation)
    // Neither MERGE's target/source shape itself changed - only the ON
    // condition - so the plan-only pieces must stay identical.
    assert(byId.inputs.keySet == byIdAndRegion.inputs.keySet)
    assert(byId.outputs == byIdAndRegion.outputs)
  }

  test("PASS: a DELETE with a filtering predicate satisfies its contract's forbid_unconditional_delete rule") {
    val tablePath = scratchDir.resolve("rule_delete_pass_target").toString
    val tableName = "rule_delete_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: forbid_unconditional_delete
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"DELETE FROM $tableName WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 3, "the DELETE must actually have run, leaving only id <= 2")
  }

  test("FAIL: an unconditional DELETE violates its contract's forbid_unconditional_delete rule and is aborted before touching the table") {
    val tablePath = scratchDir.resolve("rule_delete_fail_target").toString
    val tableName = "rule_delete_fail_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    val beforeRows = spark.read.format("delta").load(tablePath).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: forbid_unconditional_delete
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"DELETE FROM $tableName").collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.RuleUnconditionalDelete))

    // a predicate that filters nothing is no predicate: as Spark translates each of these for a real Delta table
    List("1 = 1", "true", "1 = 1.0", "'a' = 'a'", "2 > 1", "1 <> 2", "id = 3 OR 1 = 1", "NOT (1 = 2)", "id <=> id", "CAST(1 AS BIGINT) = 1").foreach { predicate =>
      withClue(s"WHERE $predicate: ") {
        val refused = withContract(yaml)(intercept[ContractViolationException](spark.sql(s"DELETE FROM $tableName WHERE $predicate").collect()))
        assert(refused.result.violations.map(_.violationType) == List(ViolationType.RuleUnconditionalDelete))
      }
    }

    val afterRows = spark.read.format("delta").load(tablePath).collect().toSet
    assert(beforeRows == afterRows, "the DELETE must be aborted before touching the table, not merely reported as failed")
  }

  test("PASS: an UPDATE assigning only allowed columns satisfies its contract's allowed_update_columns rule") {
    val tablePath = scratchDir.resolve("rule_update_pass_target").toString
    val tableName = "rule_update_pass_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: allowed_update_columns
         |    columns: [doubled]
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 5, "the UPDATE must actually have run against all 5 original rows")
  }

  test("FAIL: an UPDATE assigning a disallowed column violates its contract's allowed_update_columns rule and is aborted before touching the table") {
    val tablePath = scratchDir.resolve("rule_update_fail_target").toString
    val tableName = "rule_update_fail_tbl"
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").mode("overwrite").save(tablePath)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $tableName USING delta LOCATION '${tablePath.replace('\\', '/')}'")
    val beforeRows = spark.read.format("delta").load(tablePath).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tablePath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: allowed_update_columns
         |    columns: [doubled]
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"UPDATE $tableName SET id = id + 100 WHERE id > 2").collect()
      }
    }

    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.RuleDisallowedUpdateColumn && v.message.contains("id")),
      s"expected a RULE_DISALLOWED_UPDATE_COLUMN naming 'id', got ${ex.result.violations}"
    )
    val afterRows = spark.read.format("delta").load(tablePath).collect().toSet
    assert(beforeRows == afterRows, "the UPDATE must be aborted before touching the table, not merely reported as failed")
  }

  // --- Plan-shape rules (PlanRuleVerifier): required_group_by,
  // forbid_cross_join, required_join_columns, required_filter_columns -
  // checked against the whole translated ir.Plan, independent of whether
  // the write is DML at all. Full PlanRuleVerifierSpec coverage of each
  // rule's own logic is pure-Scala; these prove the wiring through
  // ContractEnforcementRule actually blocks a real Spark write, the same
  // end-to-end proof every other rule family gets here.

  test("PASS: a groupBy().agg() write satisfying its contract's required_group_by rule executes normally") {
    val outputPath = scratchDir.resolve("rule_group_by_pass.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: customer_id
         |          type: long
         |          required: true
         |          nullable: true
         |        - name: total
         |          type: long
         |          required: true
         |          nullable: true
         |rules:
         |  - type: required_group_by
         |    columns: [customer_id]
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(10).withColumn("customer_id", col("id") % 3)
      val grouped = df.groupBy("customer_id").agg(sum("id").as("total"))
      grouped.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("FAIL: a plain (non-grouped) write violates its contract's required_group_by rule and is aborted before any data is written") {
    val outputPath = scratchDir.resolve("rule_group_by_fail.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |rules:
         |  - type: required_group_by
         |    columns: [id]
         |""".stripMargin

    val ex = withContract(yaml) {
      val df = spark.range(5)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.RuleRequiredGroupByViolation))
    // the finding says which rule and which write it is about
    val v = ex.result.violations.find(_.violationType == ViolationType.RuleRequiredGroupByViolation).get
    assert(v.rule.contains("required_group_by"))
    // by file name with a forward slash: Spark reports a file: URI, while outputPath is OS-native (backslashes on Windows)
    assert(v.location.exists(_.endsWith("/rule_group_by_fail.parquet")), s"location was ${v.location}")
  }

  test("PASS: a conditioned join satisfying its contract's forbid_cross_join rule executes normally") {
    val outputPath = scratchDir.resolve("rule_no_cross_join_pass.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |rules:
         |  - type: forbid_cross_join
         |""".stripMargin

    withContract(yaml) {
      val left = spark.range(5).toDF("id")
      val right = spark.range(5).toDF("id2")
      val joined = left.join(right, left("id") === right("id2")).select(left("id"))
      joined.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("FAIL: an unconditioned (cartesian-product) join violates its contract's forbid_cross_join rule and is aborted before any data is written") {
    val outputPath = scratchDir.resolve("rule_cross_join_fail.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |rules:
         |  - type: forbid_cross_join
         |""".stripMargin

    val ex = withContract(yaml) {
      val left = spark.range(3).toDF("id")
      val right = spark.range(3).toDF("id2")
      intercept[ContractViolationException] {
        left.crossJoin(right).select(left("id")).write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.RuleCrossJoinViolation))
  }

  test("FAIL: a join violating its contract's required_join_columns rule is aborted before any data is written") {
    val outputPath = scratchDir.resolve("rule_join_columns_fail.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |rules:
         |  - type: required_join_columns
         |    columns: [region]
         |""".stripMargin

    val ex = withContract(yaml) {
      val left = spark.range(5).toDF("id").withColumn("region", col("id") % 2)
      val right = spark.range(5).toDF("id2").withColumn("region2", col("id2") % 2)
      intercept[ContractViolationException] {
        left.join(right, left("id") === right("id2")).select(left("id")).write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.RuleRequiredJoinColumnsViolation))
  }

  test("PASS: a filter satisfying its contract's required_filter_columns rule executes normally") {
    val outputPath = scratchDir.resolve("rule_filter_columns_pass.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |rules:
         |  - type: required_filter_columns
         |    columns: [is_deleted]
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5).withColumn("is_deleted", lit(false)).filter(!col("is_deleted")).select(col("id"))
      df.write.mode("overwrite").parquet(outputPath) // must not throw
    }

    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("FAIL: a write with no filter on the declared column violates its contract's required_filter_columns rule and is aborted before any data is written") {
    val outputPath = scratchDir.resolve("rule_filter_columns_fail.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |rules:
         |  - type: required_filter_columns
         |    columns: [is_deleted]
         |""".stripMargin

    val ex = withContract(yaml) {
      val df = spark.range(5)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.RuleRequiredFilterColumnsViolation))
  }

  // Closes the "operation surface" gaps docs/ADDING_A_SPARK_CONNECTOR.md's
  // coverage ledger flagged: .format("delta").saveAsTable() on a NEW
  // table, .saveAsTable()/.insertInto() appending to an EXISTING table,
  // and DataFrameWriterV2 (.writeTo()) all analyze to V2 write commands
  // (ReplaceTableAsSelect/AppendData/OverwriteByExpression) - confirmed
  // empirically via injectCheckRule, not assumed. These used to only
  // fail closed (safely rejected, but never actually checked against a
  // contract) - now WriteCommandSupport recognizes all three, so they're
  // genuinely verified, the same as every other write shape. Location
  // differs between the two, confirmed empirically: ReplaceTableAsSelect
  // (a table that doesn't exist yet) has no physical path to resolve, so
  // it uses the qualified catalog identifier ("spark_catalog.default.
  // <table>"); AppendData/OverwriteByExpression target an *existing*
  // table, whose resolved DataSourceV2 Table reports a physical
  // warehouse path via properties() - the same "prefer a real path,
  // fall back to the identifier" asymmetry createDataSourceTableAsSelect
  // already has for V1 new-table writes.
  test("PASS: .format(\"delta\").saveAsTable() on a new table, satisfying its contract, executes normally") {
    val tableName = "pass_rtas_new_tbl"
    val expectedLocation = s"spark_catalog.default.$tableName"
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    format: delta
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: doubled
         |          type: long
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.format("delta").mode("overwrite").saveAsTable(tableName) // must not throw
    }

    assert(spark.catalog.tableExists(tableName))
  }

  test("FAIL: .format(\"delta\").saveAsTable() on a new table, violating its contract, is aborted before any table is created") {
    val tableName = "fail_rtas_new_tbl"
    val expectedLocation = s"spark_catalog.default.$tableName"
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.format("delta").mode("overwrite").saveAsTable(tableName)
      }
    }

    assert(!spark.catalog.tableExists(tableName), "the new table must never be created, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
  }

  test("PASS: appending to an existing Delta table via .saveAsTable()/.insertInto()/.writeTo(), satisfying its contract, executes normally") {
    val tableName = "pass_append_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve(tableName).toString
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").saveAsTable(tableName)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: doubled
         |          type: long
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5, 6).withColumn("doubled", col("id") * 2)
      df.write.format("delta").mode("append").saveAsTable(tableName) // must not throw
      df.write.insertInto(tableName) // must not throw
      df.writeTo(tableName).append() // must not throw
      df.writeTo(tableName).overwrite(org.apache.spark.sql.functions.lit(true)) // must not throw
    }

    assert(spark.table(tableName).count() > 0)
  }

  test("FAIL: appending to an existing Delta table via .saveAsTable()/.insertInto()/.writeTo(), violating its contract, is aborted before anything is written") {
    val tableName = "fail_append_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve(tableName).toString
    spark.range(5).withColumn("doubled", col("id") * 2).write.format("delta").saveAsTable(tableName)
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5, 6).withColumn("doubled", col("id") * 2)

      val exSaveAsTable = intercept[ContractViolationException](df.write.format("delta").mode("append").saveAsTable(tableName))
      assert(exSaveAsTable.result.violations.exists(_.violationType == ViolationType.MissingOutputField))

      val exInsertInto = intercept[ContractViolationException](df.write.insertInto(tableName))
      assert(exInsertInto.result.violations.exists(_.violationType == ViolationType.MissingOutputField))

      val exWriteToAppend = intercept[ContractViolationException](df.writeTo(tableName).append())
      assert(exWriteToAppend.result.violations.exists(_.violationType == ViolationType.MissingOutputField))

      val exWriteToOverwrite = intercept[ContractViolationException](df.writeTo(tableName).overwrite(org.apache.spark.sql.functions.lit(true)))
      assert(exWriteToOverwrite.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    }

    val afterRows = spark.table(tableName).collect().toSet
    assert(beforeRows == afterRows, "none of the rejected attempts may have actually written anything")
  }

  // Closes the most significant coverage-ledger gap found investigating
  // Delta support: a streaming write's top-level plan (WriteToStream)
  // isn't Command-shaped, so it was invisible to the fail-closed policy
  // entirely - not "fails closed, unverified" like the V2 write commands
  // above, but genuinely unenforced (confirmed via a real probe: zero of
  // the plans injectCheckRule saw during a real streaming Delta write were
  // Command-shaped, and via javap confirming WriteToStream doesn't
  // implement Command - see docs/SPARK_ADAPTER.md's "Streaming writes"
  // section). Recognizing WriteToStream in WriteCommandSupport - the same
  // registry every other write shape goes through, rather than a
  // special-cased check here - means it's genuinely verified, not merely
  // allowed or blocked wholesale. This PASS/FAIL pair proves that through
  // real enforcement of a real streaming Delta write, not just translation
  // in isolation.
  test("PASS: a streaming Delta write satisfying its contract starts and writes normally") {
    val sinkPath = scratchDir.resolve("pass_stream").toString
    val checkpointPath = scratchDir.resolve("pass_stream_checkpoint").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $sinkPath
         |    schema:
         |      fields:
         |        - name: timestamp
         |          type: timestamp
         |          required: false
         |        - name: value
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      val streamDf = spark.readStream.format("rate").option("rowsPerSecond", 5).load()
      val query = streamDf.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
        .start(sinkPath) // must not throw
      query.awaitTermination()
    }

    assert(Files.exists(java.nio.file.Paths.get(sinkPath)))
  }

  test("FAIL: a streaming Delta write violating its contract is aborted before the query starts, nothing written") {
    val sinkPath = scratchDir.resolve("fail_stream").toString
    val checkpointPath = scratchDir.resolve("fail_stream_checkpoint").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $sinkPath
         |    schema:
         |      fields:
         |        - name: timestamp
         |          type: timestamp
         |          required: false
         |        - name: value
         |          type: long
         |          required: false
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      val streamDf = spark.readStream.format("rate").option("rowsPerSecond", 5).load()
      intercept[ContractViolationException] {
        streamDf.writeStream
          .format("delta")
          .option("checkpointLocation", checkpointPath)
          .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
          .start(sinkPath)
      }
    }

    assert(!Files.exists(java.nio.file.Paths.get(sinkPath)), "the streaming write must be rejected before the query ever starts, not merely reported as failed")
    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
  }

  // A second, distinct WriteToStream shape: `.toTable(...)` resolves a
  // real `catalogTable` (confirmed empirically - unlike the path-based
  // `.start(path)` pair above, where it's None and the sink's own
  // reflectively-read `path()` is used instead). Exercises the other half
  // of `streamSinkLocationAndFormat`'s branching, the same way
  // `createDataSourceTableAsSelect`'s catalog-table path is exercised
  // separately from `saveIntoDataSource`'s options-map path above.
  test("PASS: a streaming Delta .toTable() write satisfying its contract starts and writes normally") {
    val tableName = "pass_stream_to_table_tbl"
    val checkpointPath = scratchDir.resolve("pass_stream_to_table_checkpoint").toString
    val expectedLocation = scratchDir.resolve("warehouse").resolve(tableName).toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: timestamp
         |          type: timestamp
         |          required: false
         |        - name: value
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      val streamDf = spark.readStream.format("rate").option("rowsPerSecond", 5).load()
      val query = streamDf.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
        .toTable(tableName) // must not throw
      query.awaitTermination()
    }

    assert(spark.catalog.tableExists(tableName))
  }

  // The PASS/FAIL pair above proves end-to-end enforcement, but never
  // directly inspects the format WriteCommandSupport detected for a
  // streaming Delta write - StructuralVerifier only compares format when
  // the contract also declares one and both sides are known, so a bug in
  // `streamSinkFormatOf` (returning the wrong format, or "delta" for a
  // non-Delta sink) wouldn't necessarily surface as a PASS/FAIL test
  // failure on its own. Inspects WriteCommandInfo directly instead, no
  // active contract needed - the write completes normally either way.
  test("WriteCommandSupport detects format \"delta\" for a real streaming Delta write") {
    val sinkPath = scratchDir.resolve("format_detection_stream").toString
    val checkpointPath = scratchDir.resolve("format_detection_stream_checkpoint").toString
    capturedPlans.clear()

    val streamDf = spark.readStream.format("rate").option("rowsPerSecond", 5).load()
    val query = streamDf.writeStream
      .format("delta")
      .option("checkpointLocation", checkpointPath)
      .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
      .start(sinkPath)
    query.awaitTermination()

    val ws = capturedPlans.collectFirst { case w: org.apache.spark.sql.catalyst.streaming.WriteToStream => w }
      .getOrElse(fail("no WriteToStream plan observed"))
    val info = WriteCommandSupport.combined.lift(ws).getOrElse(fail("WriteToStream should be recognized by WriteCommandSupport"))
    assert(info.format.contains("delta"), s"expected format 'delta' for a real Delta streaming sink, got ${info.format}")
    assert(info.location.contains("format_detection_stream"))
  }

  // Before WriteCommandSupport recognized WriteToStream, this test
  // documented the accidental consequence of streaming being entirely
  // invisible to enforcement: starting ANY streaming query while a
  // mismatched contract was active never threw, because WriteToStream fell
  // into the untranslated-and-not-Command-shaped silent no-op. Now that a
  // streaming write is a real, recognized write, it's checked against
  // whatever contract is active the same way every batch write always has
  // been - `forContract`'s own doc says "verifies any write this session
  // performs against contract", not "any write whose location happens to
  // match". A streaming write to an unrelated location under an active,
  // unrelated contract is therefore correctly rejected
  // (OUTPUT_LOCATION_MISMATCH), consistent with batch writes, not silently
  // allowed through the way it used to be. Uses the "memory" sink
  // (a genuine V2 Table, unlike Delta's legacy-wrapped one - confirmed via
  // javap) to exercise the other branch of location resolution:
  // `sink.name()` succeeding directly, no reflection needed.
  test("a streaming write to a location unrelated to the active contract is rejected, consistent with batch writes") {
    val yaml =
      """id: enforcement_demo
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: some/other/contract/output
        |    schema:
        |      fields:
        |        - name: id
        |          type: long
        |          required: true
        |""".stripMargin

    val ex = withContract(yaml) {
      val streamDf = spark.readStream.format("rate").option("rowsPerSecond", 1).load()
      intercept[ContractViolationException] {
        val query = streamDf.writeStream
          .format("memory")
          .queryName("unrelated_stream_q")
          .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
          .start()
        query.awaitTermination()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.OutputLocationMismatch))
  }

  // Regression guard for the fail-closed policy's biggest risk: it must
  // NOT reject ordinary catalog/DDL operations just because they're
  // Command-shaped and untranslated — only FailClosedCommands' known-safe
  // list stands between "legitimate DDL" and "rejected as unverifiable",
  // so this proves that list actually works for real commands, not just
  // that it type-checks.
  test("non-data DDL commands (CREATE TABLE, ANALYZE TABLE) are never blocked by the fail-closed policy") {
    val yaml =
      """id: would_always_fail
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: nonexistent/location
        |    schema:
        |      fields:
        |        - name: impossible_field
        |          type: string
        |          required: true
        |""".stripMargin

    withContract(yaml) {
      spark.sql("CREATE TABLE IF NOT EXISTS ddl_regression_tbl (id INT) USING parquet").collect()
      spark.sql("ANALYZE TABLE ddl_regression_tbl COMPUTE STATISTICS").collect()
      spark.sql("SHOW TABLES").collect()
    }
    // no exception means every DDL/administrative statement completed
    succeed
  }

  test("the abort exception explains what/what/why/how — all four, not just a bare violation code") {
    val outputPath = scratchDir.resolve("fail_explain.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "2.1.0"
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

    val ex = withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    val message = ex.getMessage

    // What the contract expected
    assert(message.contains("What the contract expects"))
    assert(message.contains("customer_name"))
    assert(message.contains("enforcement_demo@2.1.0"))

    // What the plan contains
    assert(message.contains("What the plan contains"))
    assert(message.contains("Write("))

    // Why it violates
    assert(message.contains("Why it violates the contract"))
    assert(message.contains("MISSING_OUTPUT_FIELD"))

    // How to correct it
    assert(message.contains("How to correct it"))
    assert(message.contains("Add a 'customer_name' column"))
  }

  test("the same violation produces a byte-identical explanation every time (deterministic)") {
    val outputPath = scratchDir.resolve("fail_deterministic.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: missing_a
         |          type: string
         |          required: true
         |        - name: missing_b
         |          type: string
         |          required: true
         |""".stripMargin

    def attempt(): String = withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }.getMessage
    }

    val first = attempt()
    val second = attempt()
    val third = attempt()

    assert(first == second)
    assert(second == third)
  }

  test("non-write queries (reads, counts) never trigger verification, even against a contract they'd violate") {
    // A contract that would fail immediately if applied to *any* plan --
    // proves the check rule really does gate on "is this a Write", not on
    // "is a contract active".
    val yaml =
      """id: would_always_fail
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: nonexistent/location
        |    schema:
        |      fields:
        |        - name: impossible_field
        |          type: string
        |          required: true
        |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.count() // triggers analysis of Range/Project plans, not a Write
      df.collect()
    }
    // no exception means both actions completed successfully
    succeed
  }

  test("VerificationOptions thread through to enforcement: rejectUndeclaredFields turns an extra column into an abort") {
    val outputPath = scratchDir.resolve("fail_undeclared.parquet").toString
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $outputPath
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2) // 'doubled' is undeclared
      df.write.mode("overwrite").parquet(outputPath) // permissive default: passes
    }
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))

    val strictOutputPath = scratchDir.resolve("fail_undeclared_strict.parquet").toString
    val strictYaml = yaml.replace(outputPath, strictOutputPath)
    withContract(strictYaml, ConnectorSpecBase.lenient.copy(rejectUndeclaredFields = true)) {
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(strictOutputPath)
      }
    }
    assert(!Files.exists(java.nio.file.Paths.get(strictOutputPath)))
  }

  test("forContract builds a usable check-rule function directly") {
    val outputPath = scratchDir.resolve("for_contract.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)
    val contract = parseContract(yaml)
    val rule = ContractEnforcementRule.forContract(contract)

    // Exercise the built function directly against a translated plan,
    // independent of SparkSession wiring: same shape injectCheckRule wants.
    val df = spark.range(5).withColumn("doubled", col("id") * 2)
    rule(spark)(df.queryExecution.analyzed) // no write command in this plan -> no-op, must not throw
  }

  // Exercises the public forContract(contract, options, sink) overload
  // directly — the same "call the returned function without going through
  // SparkSession/injectCheckRule wiring" approach the plain forContract
  // test above uses, rather than standing up a second SparkSession with
  // different extensions mid-suite (Spark's getOrCreate() reuses the
  // already-active session/SparkContext, so a second withExtensions call
  // wouldn't actually take effect here). capturedPlans (populated by this
  // suite's own shared check rule) already holds a real analyzed write
  // plan from any prior test in this file — reused here purely as an
  // off-the-shelf LogicalPlan value, not to re-verify it.
  test("forContract(contract, options, sink) — the public 3-arg overload — publishes to the given sink") {
    val outputPath = scratchDir.resolve("for_contract_with_sink.parquet").toString
    val yaml = passingContractYaml.replace("OUTPUT_PATH", outputPath)
    val contract = parseContract(yaml)
    val sink = new TestNotificationSink
    val rule = ContractEnforcementRule.forContract(contract, ConnectorSpecBase.lenient, sink)

    withContract(yaml) {
      // Populates capturedPlans with a real analyzed write plan, verified
      // by this suite's own shared check rule as normal.
      val df = spark.range(5).withColumn("doubled", col("id") * 2)
      df.write.mode("overwrite").parquet(outputPath)
    }
    val writePlan = capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(
      fail("no analyzed write plan was captured to reuse")
    )

    rule(spark)(writePlan) // must not throw - it's the same passing contract

    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
    assert(events.nonEmpty)
    assert(events.last.status == "PASSED")
    assert(events.last.runId.contains(spark.sparkContext.applicationId))
  }

  // Added while raising the module's mutation-testing score (see
  // ROADMAP.md Phase 1c / CLAUDE.md): explain() is private[sparkadapter],
  // so it can be exercised directly with a synthetic result — no need to
  // provoke a real Spark abort just to check its text formatting.
  test("explain pluralizes the violation count and marks optional fields distinctly") {
    val contractYaml =
      """id: explain_demo
        |version: "1.0.0"
        |inputs:
        |  - name: orders
        |    location: raw.orders
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |        - name: note
        |          type: string
        |          required: false
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |""".stripMargin
    val contract = parseContract(contractYaml)
    val plan = com.invaract.ir.Write(com.invaract.ir.DatasetRef("gold.out"), com.invaract.ir.Read(com.invaract.ir.DatasetRef("raw.orders")))

    val oneViolation = VerificationResult.of(
      s"${contract.id}@${contract.version}",
      List(Violation(ViolationType.MissingOutputField, "msg", "remediation", column = Some("id")))
    )
    val oneText = ContractEnforcementRule.explain(contract, plan, oneViolation)
    assert(oneText.contains("(1 violation):"), oneText)
    assert(!oneText.contains("(1 violations):"), oneText)

    val twoViolations = VerificationResult.of(
      s"${contract.id}@${contract.version}",
      List(
        Violation(ViolationType.MissingOutputField, "msg1", "remediation1", column = Some("id")),
        Violation(ViolationType.MissingInputField, "msg2", "remediation2", column = Some("note"))
      )
    )
    val twoText = ContractEnforcementRule.explain(contract, plan, twoViolations)
    assert(twoText.contains("(2 violations):"), twoText)

    // "note" is declared optional (required: false); "id" is required.
    // Only the optional field's description should carry "(optional)".
    assert(oneText.contains("id: integer") && !oneText.contains("id: integer (optional)"), oneText)
    assert(oneText.contains("note: string (optional)"), oneText)
  }

  // docs/STATIC_DATA_QUALITY_VERIFICATION.md - the Spark contract extension
  // actually proving (or declining to prove) a contract-declared static
  // data-quality property against a real write, opt-in via
  // VerificationOptions.staticDataQuality. StaticDataQualityVerifierSpec
  // already covers the underlying per-verdict logic directly against
  // hand-built plans; these prove the real end-to-end wiring: default-off,
  // a genuine Violated abort, the NotGuaranteed non-blocking case, and
  // spark.invaract.staticDataQuality attached purely via conf.
  private val dataQualityContractYaml =
    """id: dq_demo
      |version: "1.0.0"
      |outputs:
      |  - name: out
      |    location: OUTPUT_PATH
      |    schema:
      |      fields:
      |        - name: id
      |          type: long
      |          required: true
      |        - name: currency
      |          type: string
      |          required: true
      |          constraints:
      |            - type: equals
      |              value: GBP
      |""".stripMargin

  test("staticDataQuality defaults to false: a write the transformation's own semantics violate still PASSES") {
    val outputPath = scratchDir.resolve("dq_default_off.parquet").toString
    val yaml = dataQualityContractYaml.replace("OUTPUT_PATH", outputPath)

    // The transformation always produces "USD", never "GBP" - a real,
    // provable Violated under the constraint above - yet with the flag
    // left at its default, this must behave exactly as before this
    // capability existed: no data-quality analysis runs at all.
    withContract(yaml) {
      val df = spark.range(5).withColumn("currency", lit("USD"))
      df.write.mode("overwrite").parquet(outputPath) // must not throw
    }
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("staticDataQuality = true: a Guaranteed constant satisfying the contract's equals constraint PASSES") {
    val outputPath = scratchDir.resolve("dq_guaranteed_pass.parquet").toString
    val yaml = dataQualityContractYaml.replace("OUTPUT_PATH", outputPath)

    withContract(yaml, options = ConnectorSpecBase.lenient.copy(staticDataQuality = true)) {
      val df = spark.range(5).withColumn("currency", lit("GBP"))
      df.write.mode("overwrite").parquet(outputPath) // must not throw: the transformation provably always writes "GBP"
    }
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("staticDataQuality = true: a proven Violated constant aborts the write with a DATA_QUALITY_VIOLATION") {
    val outputPath = scratchDir.resolve("dq_violated.parquet").toString
    val yaml = dataQualityContractYaml.replace("OUTPUT_PATH", outputPath)
    val sink = new TestNotificationSink

    val ex = withContract(yaml, options = ConnectorSpecBase.lenient.copy(staticDataQuality = true), sink = Some(sink)) {
      val df = spark.range(5).withColumn("currency", lit("USD"))
      intercept[ContractViolationException] {
        df.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(ex.result.violations.exists(v => v.violationType == ViolationType.DataQualityViolation && v.column.contains("currency")))
    val dq = ex.result.violations.find(_.violationType == ViolationType.DataQualityViolation).get
    assert(dq.location.exists(_.endsWith("/dq_violated.parquet")), s"location was ${dq.location}")
    assert(dq.expected.exists(_.nonEmpty), s"expected was ${dq.expected}")
    assert(ex.getMessage.contains("DATA_QUALITY_VIOLATION"))
    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted before any data is written")

    val event = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
    assert(event.status == "FAILED")
    assert(event.violations.exists(_.violationType == ViolationType.DataQualityViolation))
  }

  test("staticDataQuality = true: a NotGuaranteed column (no axiom, no proof either way) never blocks the write") {
    val outputPath = scratchDir.resolve("dq_not_guaranteed.parquet").toString
    // No `inputs:` declared at all, so the plain passthrough column below
    // has no seeded axiom - PropertyAnalysis correctly proves nothing, in
    // either direction, and NotGuaranteed must never behave like Violated.
    val yaml = dataQualityContractYaml.replace("OUTPUT_PATH", outputPath)

    withContract(yaml, options = ConnectorSpecBase.lenient.copy(staticDataQuality = true)) {
      // A plain Cast of an unaxiomed column: Cast preserves NotNull only, never
      // EqualsConstant/OneOf/Range (see PropertyAnalysis's Cast handling), so
      // neither the NOT NULL nor the `= GBP` check is proven in either
      // direction - genuinely NotGuaranteed, not a disguised Violated.
      val df = spark.range(5).withColumn("currency", col("id").cast("string"))
      df.write.mode("overwrite").parquet(outputPath) // must not throw: neither Guaranteed nor Violated, so it doesn't block
    }
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("resolveVerificationOptions: spark.invaract.staticDataQuality=true turns the flag on even when the caller left it false") {
    val resolved = withConf(ContractEnforcementRule.StaticDataQualityConfKey, "true") {
      ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient, spark)
    }
    assert(resolved.staticDataQuality)
    // Only this one flag moves - the others stay at their defaults.
    assert(!resolved.computeFingerprint)
  }

  test("forContract end-to-end: staticDataQuality attached purely via conf aborts a write that would otherwise pass") {
    val outputPath = scratchDir.resolve("dq_conf_attached.parquet").toString
    val yaml = dataQualityContractYaml.replace("OUTPUT_PATH", outputPath)
    val contract = parseContract(yaml)

    // A plain, unchecked write (activeContract is None outside withContract)
    // producing "USD" - a real, provable Violated - captured purely to
    // reuse its real analyzed plan, the same off-the-shelf-plan technique
    // the rejectUndeclaredFields conf test above uses.
    val df = spark.range(5).withColumn("currency", lit("USD"))
    df.write.mode("overwrite").parquet(outputPath)
    val writePlan = capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(
      fail("no analyzed write plan was captured to reuse")
    )

    // the proof requirement off, and staticDataQuality at its default (false)
    val rule = ContractEnforcementRule.forContract(contract, ConnectorSpecBase.lenient)
    rule(spark)(writePlan) // must not throw: neither asks for data-quality analysis

    withConf(ContractEnforcementRule.StaticDataQualityConfKey, "true") {
      intercept[ContractViolationException] {
        rule(spark)(writePlan)
      }
    }
  }

  // docs/CONTRACT_MODEL.md's "Input and Output Types" section - role-
  // consistency checking, opt-in via VerificationOptions.roleConsistency.
  // RoleConsistencyVerifierSpec already covers the underlying per-verdict
  // logic directly against hand-built plans; these prove the real
  // end-to-end wiring: default-off, a genuine Contradicts abort, the
  // Conforms non-blocking case, and spark.invaract.roleConsistency
  // attached purely via conf.
  // required: false throughout - Parquet reports every column nullable on
  // read-back regardless of what was written (the same real,
  // separate-from-role-consistency behavior the Delta input/output fixtures
  // above document); nullability itself already has its own dedicated
  // coverage in StructuralVerifierSpec. These tests are specifically about
  // role-consistency, checked against a real read's real schema.
  private val roleConsistencyContractYaml =
    """id: role_demo
      |version: "1.0.0"
      |inputs:
      |  - name: calendar
      |    location: CALENDAR_PATH
      |    type: CONTROL
      |    schema:
      |      fields:
      |        - name: gate
      |          type: long
      |          required: false
      |  - name: data
      |    location: DATA_PATH
      |    schema:
      |      fields:
      |        - name: id
      |          type: long
      |          required: false
      |outputs:
      |  - name: out
      |    location: OUTPUT_PATH
      |    type: DATA_ASSET
      |    schema:
      |      fields:
      |        - name: id
      |          type: long
      |          required: false
      |""".stripMargin

  test("roleConsistency defaults to false: a CONTROL input whose data reaches a produced output column still PASSES") {
    val calendarPath = scratchDir.resolve("role_default_off_calendar.parquet").toString
    val dataPath = scratchDir.resolve("role_default_off_data.parquet").toString
    val outputPath = scratchDir.resolve("role_default_off_out.parquet").toString
    val yaml = roleConsistencyContractYaml
      .replace("CALENDAR_PATH", calendarPath)
      .replace("DATA_PATH", dataPath)
      .replace("OUTPUT_PATH", outputPath)
    spark.range(1).withColumnRenamed("id", "gate").write.mode("overwrite").parquet(calendarPath)
    spark.range(5).write.mode("overwrite").parquet(dataPath)

    // "gate" (declared CONTROL) is selected straight into the output - a
    // real, high-confidence role contradiction - yet with the flag left at
    // its default, this must PASS: no role-consistency analysis runs at all.
    withContract(yaml) {
      val calendar = spark.read.parquet(calendarPath)
      val data = spark.read.parquet(dataPath)
      val joined = data.crossJoin(calendar).select(calendar("gate").as("id"))
      joined.write.mode("overwrite").parquet(outputPath) // must not throw
    }
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("roleConsistency = true: a CONTROL input whose data reaches a produced output column aborts the write with ROLE_CONSISTENCY_VIOLATION") {
    val calendarPath = scratchDir.resolve("role_contradicts_calendar.parquet").toString
    val dataPath = scratchDir.resolve("role_contradicts_data.parquet").toString
    val outputPath = scratchDir.resolve("role_contradicts_out.parquet").toString
    val yaml = roleConsistencyContractYaml
      .replace("CALENDAR_PATH", calendarPath)
      .replace("DATA_PATH", dataPath)
      .replace("OUTPUT_PATH", outputPath)
    val sink = new TestNotificationSink
    spark.range(1).withColumnRenamed("id", "gate").write.mode("overwrite").parquet(calendarPath)
    spark.range(5).write.mode("overwrite").parquet(dataPath)

    val ex = withContract(yaml, options = ConnectorSpecBase.lenient.copy(roleConsistency = true), sink = Some(sink)) {
      val calendar = spark.read.parquet(calendarPath)
      val data = spark.read.parquet(dataPath)
      val joined = data.crossJoin(calendar).select(calendar("gate").as("id"))
      intercept[ContractViolationException] {
        joined.write.mode("overwrite").parquet(outputPath)
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.RoleConsistencyViolation))
    assert(ex.getMessage.contains("ROLE_CONSISTENCY_VIOLATION"))
    assert(!Files.exists(java.nio.file.Paths.get(outputPath)), "the write must be aborted before any data is written")

    val event = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }.last
    assert(event.status == "FAILED")
    assert(event.roleConformance.exists(_.verdict == RoleConformanceVerdict.Contradicts))
  }

  test("roleConsistency = true: a CONTROL input referenced only in a filter, output data derived from the other input, PASSES") {
    val calendarPath = scratchDir.resolve("role_conforms_calendar.parquet").toString
    val dataPath = scratchDir.resolve("role_conforms_data.parquet").toString
    val outputPath = scratchDir.resolve("role_conforms_out.parquet").toString
    val yaml = roleConsistencyContractYaml
      .replace("CALENDAR_PATH", calendarPath)
      .replace("DATA_PATH", dataPath)
      .replace("OUTPUT_PATH", outputPath)
    spark.range(1, 2).withColumnRenamed("id", "gate").write.mode("overwrite").parquet(calendarPath)
    spark.range(5).write.mode("overwrite").parquet(dataPath)

    withContract(yaml, options = ConnectorSpecBase.lenient.copy(roleConsistency = true)) {
      val calendar = spark.read.parquet(calendarPath)
      val data = spark.read.parquet(dataPath)
      // "gate" only ever appears in the Filter condition - the final
      // select keeps only data's own column, so calendar's column never
      // reaches a produced output column, consistent with its declared
      // CONTROL role.
      val joined = data.crossJoin(calendar).filter(calendar("gate") >= 1).select(data("id"))
      joined.write.mode("overwrite").parquet(outputPath) // must not throw
    }
    assert(Files.exists(java.nio.file.Paths.get(outputPath)))
  }

  test("resolveVerificationOptions: spark.invaract.roleConsistency=true turns the flag on even when the caller left it false") {
    val resolved = withConf(ContractEnforcementRule.RoleConsistencyConfKey, "true") {
      ContractEnforcementRule.resolveVerificationOptions(ConnectorSpecBase.lenient, spark)
    }
    assert(resolved.roleConsistency)
    // Only this one flag moves - the others stay at their defaults.
    assert(!resolved.staticDataQuality)
  }

  test("forContract end-to-end: roleConsistency attached purely via conf aborts a write that would otherwise pass") {
    val calendarPath = scratchDir.resolve("role_conf_attached_calendar.parquet").toString
    val dataPath = scratchDir.resolve("role_conf_attached_data.parquet").toString
    val outputPath = scratchDir.resolve("role_conf_attached_out.parquet").toString
    val yaml = roleConsistencyContractYaml
      .replace("CALENDAR_PATH", calendarPath)
      .replace("DATA_PATH", dataPath)
      .replace("OUTPUT_PATH", outputPath)
    val contract = parseContract(yaml)
    spark.range(1).withColumnRenamed("id", "gate").write.mode("overwrite").parquet(calendarPath)
    spark.range(5).write.mode("overwrite").parquet(dataPath)

    // A plain, unchecked write (activeContract is None outside withContract)
    // whose output is literally the CONTROL input's own column - captured
    // purely to reuse its real analyzed plan, the same off-the-shelf-plan
    // technique the staticDataQuality conf test above uses.
    val calendar = spark.read.parquet(calendarPath)
    val data = spark.read.parquet(dataPath)
    data.crossJoin(calendar).select(calendar("gate").as("id")).write.mode("overwrite").parquet(outputPath)
    val writePlan = capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(
      fail("no analyzed write plan was captured to reuse")
    )

    val rule = ContractEnforcementRule.forContract(contract) // options left at every default: roleConsistency = false
    rule(spark)(writePlan) // must not throw: the flag is off, so no role-consistency analysis runs at all

    withConf(ContractEnforcementRule.RoleConsistencyConfKey, "true") {
      intercept[ContractViolationException] {
        rule(spark)(writePlan)
      }
    }
  }

  // --- job: the events name the engine and the job that produced them ------------------------

  /** A write plan Spark really analyzed, to hand to a rule built by `forContract` (see the 3-arg test above). */
  private def capturedWritePlan(outputName: String): LogicalPlan = {
    val outputPath = scratchDir.resolve(outputName).toString
    withContract(passingContractYaml.replace("OUTPUT_PATH", outputPath)) {
      spark.range(5).withColumn("doubled", col("id") * 2).write.mode("overwrite").parquet(outputPath)
    }
    capturedPlans.reverseIterator.find(WriteCommandSupport.combined.isDefinedAt).getOrElse(fail("no analyzed write plan was captured"))
  }

  private def validationEventsOf(sink: TestNotificationSink): List[ContractValidationEvent] =
    sink.events.collect { case e: ContractValidationEvent => e }

  test("job: forContract(..., sink) publishes events naming the engine, its version, the run and the configured job") {
    val plan = capturedWritePlan("job_pass.parquet")
    val outputPath = scratchDir.resolve("job_pass.parquet").toString
    val sink = new TestNotificationSink
    spark.conf.set(DryRunReporter.JobIdConfKey, "orders_nightly")
    spark.conf.set(DryRunReporter.JobMetadataConfPrefix + "team", "data-eng")
    try {
      val rule = ContractEnforcementRule.forContract(parseContract(passingContractYaml.replace("OUTPUT_PATH", outputPath)), ConnectorSpecBase.lenient, sink)
      rule(spark)(plan)
    } finally {
      spark.conf.unset(DryRunReporter.JobIdConfKey)
      spark.conf.unset(DryRunReporter.JobMetadataConfPrefix + "team")
    }
    val event = validationEventsOf(sink).last
    val job = event.job.getOrElse(fail("the event carries no job"))
    assert(event.status == "PASSED")
    assert(job.engine.contains("spark"))
    assert(job.engineVersion.contains(spark.sparkContext.version))
    assert(job.jobId.contains("orders_nightly"))
    assert(job.runId.contains(spark.sparkContext.applicationId))
    assert(job.attributes == Map("team" -> "data-eng"))
    assert(event.runId == job.runId)
  }

  test("job: spark.invaract.jobAttributes adds the platform's facts to every event; a per-key job.metadata setting wins") {
    val plan = capturedWritePlan("job_attributes.parquet")
    val outputPath = scratchDir.resolve("job_attributes.parquet").toString
    val sink = new TestNotificationSink
    spark.conf.set("spark.invaract.jobAttributes", "team=orders, dag=orders_daily")
    spark.conf.set(DryRunReporter.JobMetadataConfPrefix + "team", "data-eng")
    try {
      val rule = ContractEnforcementRule.forContract(parseContract(passingContractYaml.replace("OUTPUT_PATH", outputPath)), ConnectorSpecBase.lenient, sink)
      rule(spark)(plan)
    } finally {
      spark.conf.unset("spark.invaract.jobAttributes")
      spark.conf.unset(DryRunReporter.JobMetadataConfPrefix + "team")
    }
    assert(validationEventsOf(sink).last.job.map(_.attributes) == Some(Map("team" -> "data-eng", "dag" -> "orders_daily")))
  }

  test("job: a rejected write's FAILED event names the job as well") {
    val plan = capturedWritePlan("job_fail.parquet")
    val outputPath = scratchDir.resolve("job_fail.parquet").toString
    val sink = new TestNotificationSink
    val rule = ContractEnforcementRule.forContract(
      parseContract(passingContractYaml.replace("OUTPUT_PATH", outputPath).replace("doubled", "not_produced")), ConnectorSpecBase.lenient, sink
    )
    intercept[ContractViolationException](rule(spark)(plan))
    val event = validationEventsOf(sink).last
    assert(event.status == "FAILED")
    assert(event.job.flatMap(_.engine).contains("spark"))
  }

  test("job: verifyOrThrow passes the job to the event of a write it fails closed on") {
    val sink = new TestNotificationSink
    val job = com.invaract.verification.notification.JobInfo(engine = Some("spark"), jobId = Some("closed"))
    val contract = parseContract(passingContractYaml.replace("OUTPUT_PATH", scratchDir.resolve("job_closed.parquet").toString))
    intercept[ContractViolationException] {
      ContractEnforcementRule.verifyOrThrow(contract, ContractEnforcementRuleSpec.UnmodelledCommand(), ConnectorSpecBase.lenient, Some(sink), None, job = Some(job))
    }
    assert(validationEventsOf(sink).map(e => e.status -> e.job) == List("FAILED" -> Some(job)))
    assert(validationEventsOf(sink).head.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
  }

  test("job: with no sink there is nothing to name a job in, and forContract still enforces") {
    val plan = capturedWritePlan("job_nosink.parquet")
    val outputPath = scratchDir.resolve("job_nosink.parquet").toString
    ContractEnforcementRule.forContract(parseContract(passingContractYaml.replace("OUTPUT_PATH", outputPath)))(spark)(plan) // must not throw
  }
}

object ContractEnforcementRuleSpec {

  /** A Catalyst command Invaract has no translation for and does not know to be safe. */
  final case class UnmodelledCommand() extends org.apache.spark.sql.catalyst.plans.logical.LeafCommand {
    override def output: Seq[org.apache.spark.sql.catalyst.expressions.Attribute] = Nil
  }
}
