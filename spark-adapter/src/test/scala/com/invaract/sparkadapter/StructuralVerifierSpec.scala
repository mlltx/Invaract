// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.{StructuralVerifier, UnverifiableInput, VerificationOptions, VerificationResult, Violation, ViolationType}
import com.invaract.contract.ContractParser
import com.invaract.ir.{DatasetRef, Lineage, Read}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.File

class StructuralVerifierSpec extends AnyFunSuite with BeforeAndAfterAll with SparkSchemaConversions {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[*]").appName("StructuralVerifierSpec")
      // See ContractEnforcementRuleSpec's beforeAll for why.
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()

  // `StructuralVerifier` is engine-neutral: the lineage-boundary node types are the adapter's to declare.
  // These specs exercise the Spark adapter, so every check declares Spark's own (checkpoint / cached relation).
  private def verifyOnSpark(
      contract: com.invaract.contract.Contract,
      plan: com.invaract.ir.Plan,
      inputSchemas: List[(String, com.invaract.contract.LogicalSchema)],
      outputSchema: com.invaract.contract.LogicalSchema,
      options: VerificationOptions = ConnectorSpecBase.lenient,
      caseSensitive: Boolean = false
  ): VerificationResult =
    StructuralVerifier.verify(contract, plan, inputSchemas, outputSchema, options, caseSensitive, CheckpointRegistry.BoundarySourceTypes)


  private def realDemoContract() =
    ContractParser.parseFile(new File("../demo/contracts/invaract_output.yaml"))

  private def realDemoInput() =
    spark.read.option("header", "true").option("inferSchema", "true").csv("../demo/input/sample.csv")

  // Mirrors InvaractPlugin.process's real output shape exactly (see
  // plugin/src/main/scala/com/invaract/plugin/InvaractPlugin.scala) - both
  // computed columns, not just value_squared - since the real demo
  // contract (loaded by realDemoContract() above) declares both as
  // required outputs.
  private def realDemoOutput(inputDf: org.apache.spark.sql.DataFrame) =
    inputDf
      .withColumn("value_squared", col("value") * col("value"))
      .withColumn("value_tier", when(col("value") > 50, lit("high")).otherwise(lit("low")))

  private def realDemoPlan(outputDf: org.apache.spark.sql.DataFrame, outputLocation: String = "demo/output/result.parquet") =
    SparkPlanAdapter.translateAsWrite(outputDf.queryExecution.analyzed, DatasetRef(outputLocation)).plan

  test("PASSES against the real demo pipeline: real inputs, real output, real lineage, real contract") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val plan = realDemoPlan(outputDf)

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )

    assert(result.passed, s"expected PASSED, got violations: ${result.violations}")
    assert(result.status == "PASSED")
    assert(result.contract == "invaract_demo_output@1.0.0")
    assert(result.violations.isEmpty)
  }

  test("MISSING_INPUT: contract declares an input the plan never reads") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    // Build the plan from a Read at a location that does not match the
    // contract's declared input at all. realDemoOutput chains two
    // .withColumn calls, and SparkPlanAdapter translates the *analyzed*
    // plan (not the optimized one - see docs/SPARK_ADAPTER.md's
    // "Integration point" for why), so this is a nested Project(Project(
    // Read, ...), ...) rather than one flat Project - the rewrite has to
    // recurse to the base Read wherever it actually sits, not assume it's
    // the immediate child of the top-level node.
    def rewriteBaseRead(p: com.invaract.ir.Plan): com.invaract.ir.Plan = p match {
      case r: Read                        => r.copy(dataset = DatasetRef("demo/input/other_source.csv"))
      case proj: com.invaract.ir.Project => proj.copy(input = rewriteBaseRead(proj.input))
      case other                          => other
    }
    val plan = com.invaract.ir.Write(
      DatasetRef("demo/output/result.parquet"),
      rewriteBaseRead(SparkPlanAdapter.translate(outputDf.queryExecution.analyzed).plan)
    )

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(!result.passed)
    assert(result.violations.exists(v => v.violationType == ViolationType.MissingInput && v.location.contains("demo/input/sample.csv")))
  }

  // --- Inputs behind an UNRESOLVED lineage boundary -------------------------
  //
  // A resolved checkpoint never reaches StructuralVerifier as an UnknownPlan
  // (SparkPlanAdapter splices the real pre-checkpoint plan in - see
  // CheckpointRegistry and its specs). What is left for verify is a boundary
  // that stayed unresolved, and only those excuse an unread input.

  /** The demo plan with its base `Read` replaced by `replacement` (recursing through the nested Projects). */
  private def demoPlanWithBaseRead(outputDf: org.apache.spark.sql.DataFrame, replacement: com.invaract.ir.Plan) = {
    def rewrite(p: com.invaract.ir.Plan): com.invaract.ir.Plan = p match {
      case _: Read                       => replacement
      case proj: com.invaract.ir.Project => proj.copy(input = rewrite(proj.input))
      case other                         => other
    }
    com.invaract.ir.Write(DatasetRef("demo/output/result.parquet"), rewrite(SparkPlanAdapter.translate(outputDf.queryExecution.analyzed).plan))
  }

  private def boundary(sourceType: String) = com.invaract.ir.UnknownPlan(s"$sourceType(unresolved)", sourceType)

  test("UNVERIFIABLE_INPUT (not MISSING_INPUT): an unread input with an unresolved checkpoint boundary in the plan can't be confidently reported missing") {
    val contract = realDemoContract()
    val outputDf = realDemoOutput(realDemoInput())
    val plan = demoPlanWithBaseRead(outputDf, boundary("LogicalRDD"))

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(!result.violations.exists(_.violationType == ViolationType.MissingInput), s"expected no MISSING_INPUT, got: ${result.violations}")
    val entry = result.unverifiableInputs.find(_.inputName == "orders")
      .getOrElse(fail(s"expected an UnverifiableInput for 'orders', got: ${result.unverifiableInputs}"))
    assert(entry.inputLocation == "demo/input/sample.csv")
    assert(entry.unknownNodeTypes == List("LogicalRDD"))
    // Report-only: never a Violation, never affects `passed`.
    assert(result.passed, s"expected PASSED, got: ${result.violations}")
  }

  test("an unresolved cached-relation boundary (InMemoryRelation) is a lineage boundary too") {
    val contract = realDemoContract()
    val outputDf = realDemoOutput(realDemoInput())
    val result = verifyOnSpark(contract, demoPlanWithBaseRead(outputDf, boundary("InMemoryRelation")), Nil, outputDf.schema)
    assert(result.unverifiableInputs.map(_.unknownNodeTypes) == List(List("InMemoryRelation")))
    assert(!result.violations.exists(_.violationType == ViolationType.MissingInput))
  }

  test("an input that IS actually read produces neither MISSING_INPUT nor UnverifiableInput, even with an unresolved boundary elsewhere in the plan") {
    val contract = realDemoContract()
    val outputDf = realDemoOutput(realDemoInput())
    val realPlan = SparkPlanAdapter.translate(outputDf.queryExecution.analyzed).plan
    val plan = com.invaract.ir.Write(DatasetRef("demo/output/result.parquet"), com.invaract.ir.Union(List(realPlan, boundary("LogicalRDD"))))

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(!result.violations.exists(_.violationType == ViolationType.MissingInput))
    assert(result.unverifiableInputs.isEmpty)
  }

  test("an unread input with NO lineage boundary in the plan is still a blocking MISSING_INPUT, even when an unsupported-node UnknownPlan is present") {
    // 'Generate' is a node the translator merely has no case for - not
    // evidence that a *read* is hidden behind it.
    val contract = realDemoContract()
    val outputDf = realDemoOutput(realDemoInput())
    val plan = demoPlanWithBaseRead(outputDf, com.invaract.ir.UnknownPlan("Generate(explode)", "Generate"))

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(result.violations.exists(v => v.violationType == ViolationType.MissingInput && v.location.contains("demo/input/sample.csv")))
    assert(result.unverifiableInputs.isEmpty)
  }

  test("a blank sourceType is not a lineage boundary") {
    val contract = realDemoContract()
    val outputDf = realDemoOutput(realDemoInput())
    val result = verifyOnSpark(contract, demoPlanWithBaseRead(outputDf, boundary("")), Nil, outputDf.schema)
    assert(result.violations.exists(_.violationType == ViolationType.MissingInput))
    assert(result.unverifiableInputs.isEmpty)
  }

  test("unknownNodeTypes lists each distinct boundary type once, in first-seen order, and omits non-boundary unknown nodes") {
    val contract = realDemoContract()
    val outputDf = realDemoOutput(realDemoInput())
    val replacement = com.invaract.ir.Union(List(
      boundary("LogicalRDD"),
      boundary("InMemoryRelation"),
      boundary("LogicalRDD"),
      com.invaract.ir.UnknownPlan("Generate(explode)", "Generate")
    ))
    val result = verifyOnSpark(contract, demoPlanWithBaseRead(outputDf, replacement), Nil, outputDf.schema)
    assert(result.unverifiableInputs.map(_.unknownNodeTypes) == List(List("LogicalRDD", "InMemoryRelation")))
  }

  test("with an unresolved boundary in the plan, EVERY unread scoped input is unverifiable - the boundary hides all earlier reads") {
    val contract = lineageContract(None, None) // inputs a, b, c; two outputs, no derivedFrom
    val plan = com.invaract.ir.Write(DatasetRef("gold/out1.parquet"), boundary("LogicalRDD"))
    val result = verifyOnSpark(contract, plan, Nil, new StructType().add("id", IntegerType))
    assert(result.unverifiableInputs.map(_.inputName) == List("a", "b", "c"))
    assert(!result.violations.exists(_.violationType == ViolationType.MissingInput))
  }

  test("UNDECLARED_INPUT is reported only when rejectUndeclaredInputs is enabled") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val extraRead = Read(DatasetRef("demo/input/extra_lookup.csv"))
    val joined = com.invaract.ir.Join(
      Read(DatasetRef("demo/input/sample.csv")),
      extraRead,
      com.invaract.ir.JoinType.Inner
    )
    val plan = com.invaract.ir.Write(DatasetRef("demo/output/result.parquet"), joined)

    val permissive = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = inputDf.schema)
    assert(!permissive.violations.exists(_.violationType == ViolationType.UndeclaredInput))

    val strict = verifyOnSpark(
      contract,
      plan,
      inputSchemas = Nil,
      outputSchema = inputDf.schema,
      options = ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true)
    )
    assert(strict.violations.exists(v => v.violationType == ViolationType.UndeclaredInput && v.location.contains("demo/input/extra_lookup.csv")))
  }

  test("MISSING_OUTPUT: the plan does not produce a write at all") {
    val contract = realDemoContract()
    val bareProject = com.invaract.ir.Project(
      Read(DatasetRef("demo/input/sample.csv")),
      List(com.invaract.ir.NamedExpr("id", com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("id"))))
    )

    val result = verifyOnSpark(
      contract,
      bareProject,
      inputSchemas = Nil,
      outputSchema = new StructType().add("id", IntegerType)
    )

    assert(!result.passed)
    assert(result.violations.exists(_.violationType == ViolationType.MissingOutput))
  }

  test("OUTPUT_LOCATION_MISMATCH: the plan writes somewhere other than the contract's declared location") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val plan = realDemoPlan(outputDf, outputLocation = "demo/output/somewhere_else.parquet")

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputLocationMismatch).get
    assert(violation.expected.contains("demo/output/result.parquet"))
    assert(violation.actual.contains("demo/output/somewhere_else.parquet"))
  }

  // --- Multi-output contracts: a contract declaring several outputs, and
  // matching a plan's single actual write against whichever declared
  // output its location corresponds to - see StructuralVerifier.verify's
  // own "Multi-output contracts" doc.

  private def twoOutputContract(): com.invaract.contract.Contract =
    ContractParser.parse(
      """id: multi_output_demo
        |version: "1.0.0"
        |outputs:
        |  - name: silver
        |    location: warehouse/silver.parquet
        |    format: parquet
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |          nullable: false
        |  - name: gold
        |    location: warehouse/gold.parquet
        |    format: delta
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |          nullable: false
        |        - name: total
        |          type: integer
        |          required: true
        |          nullable: false
        |""".stripMargin
    )

  private def writePlan(location: String, format: Option[String] = None): com.invaract.ir.Write =
    com.invaract.ir.Write(
      DatasetRef(location),
      com.invaract.ir.Project(
        Read(DatasetRef("raw.source")),
        List(com.invaract.ir.NamedExpr("id", com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("id"))))
      ),
      format = format
    )

  test("multi-output PASS: a write matching the second declared output is checked against that output, not the first") {
    val contract = twoOutputContract()
    val plan = writePlan("warehouse/gold.parquet", format = Some("delta"))
    val outputSchema = new StructType().add("id", IntegerType, nullable = false).add("total", IntegerType, nullable = false)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputSchema)

    assert(result.passed, s"expected PASSED, got violations: ${result.violations}")
  }

  test("multi-output PASS: a write matching the first declared output is checked against that output") {
    val contract = twoOutputContract()
    val plan = writePlan("warehouse/silver.parquet", format = Some("parquet"))
    val outputSchema = new StructType().add("id", IntegerType, nullable = false)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputSchema)

    assert(result.passed, s"expected PASSED, got violations: ${result.violations}")
  }

  test("multi-output: schema violations are reported against the matched output specifically, not every declared output") {
    val contract = twoOutputContract()
    // Matches 'gold', which requires both 'id' and 'total' - only 'id' is
    // actually present. Must report MISSING_OUTPUT_FIELD for 'total' (gold's
    // own requirement), and must NOT report anything about 'silver' (whose
    // own schema - just 'id' - this actual output already satisfies).
    val plan = writePlan("warehouse/gold.parquet")
    val outputSchema = new StructType().add("id", IntegerType, nullable = false)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputSchema)

    assert(!result.passed)
    assert(result.violations.exists(v => v.violationType == ViolationType.MissingOutputField && v.column.contains("total")))
  }

  test("multi-output: format is checked against the matched output's own declared format") {
    val contract = twoOutputContract()
    // Matches 'gold' (format: delta), but actually written as parquet -
    // must report the mismatch against 'delta', not 'silver's parquet.
    val plan = writePlan("warehouse/gold.parquet", format = Some("parquet"))
    val outputSchema = new StructType().add("id", IntegerType, nullable = false).add("total", IntegerType, nullable = false)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputFormatMismatch).get
    assert(violation.expected.contains("delta"))
    assert(violation.actual.contains("parquet"))
  }

  test("multi-output OUTPUT_LOCATION_MISMATCH: a write matching none of the declared outputs names every candidate location") {
    val contract = twoOutputContract()
    val plan = writePlan("warehouse/somewhere_else.parquet")
    val outputSchema = new StructType().add("id", IntegerType, nullable = false)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputLocationMismatch).get
    assert(violation.actual.contains("warehouse/somewhere_else.parquet"))
    assert(violation.expected.exists(_.contains("warehouse/silver.parquet")))
    assert(violation.expected.exists(_.contains("warehouse/gold.parquet")))
    // No schema check is possible against an ambiguous/unmatched target.
    assert(!result.violations.exists(v => v.violationType == ViolationType.MissingOutputField))
  }

  test("multi-output MISSING_OUTPUT: a plan with no write at all reports one violation per declared output") {
    val contract = twoOutputContract()
    val bareProject = com.invaract.ir.Project(
      Read(DatasetRef("raw.source")),
      List(com.invaract.ir.NamedExpr("id", com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("id"))))
    )

    val result = verifyOnSpark(
      contract,
      bareProject,
      inputSchemas = Nil,
      outputSchema = new StructType().add("id", IntegerType, nullable = false)
    )

    assert(!result.passed)
    val missing = result.violations.filter(_.violationType == ViolationType.MissingOutput)
    assert(missing.size == 2, s"expected one MISSING_OUTPUT per declared output, got: $missing")
    assert(missing.exists(_.location.contains("warehouse/silver.parquet")))
    assert(missing.exists(_.location.contains("warehouse/gold.parquet")))
  }

  test("multi-output verifyStateChange: a state-changing operation is scoped against whichever declared output its location matches") {
    val contract = twoOutputContract()

    val matchesGold = StructuralVerifier.verifyStateChange(
      contract,
      location = "warehouse/gold.parquet",
      resultingSchema = new StructType().add("id", IntegerType, nullable = false) // missing 'total', which only 'gold' requires
    )
    assert(!matchesGold.passed)
    assert(matchesGold.violations.exists(v => v.violationType == ViolationType.MissingOutputField && v.column.contains("total")))

    val matchesSilver = StructuralVerifier.verifyStateChange(
      contract,
      location = "warehouse/silver.parquet",
      resultingSchema = new StructType().add("id", IntegerType, nullable = false) // satisfies 'silver' exactly
    )
    assert(matchesSilver.passed, s"expected PASSED, got violations: ${matchesSilver.violations}")

    val matchesNeither = StructuralVerifier.verifyStateChange(
      contract,
      location = "warehouse/unrelated_table",
      resultingSchema = new StructType() // would fail every declared output's schema if checked
    )
    assert(matchesNeither.passed, "a location matching no declared output must not be this contract's concern")
  }

  test("MISSING_OUTPUT_FIELD: a required output field the contract declares is absent from the actual output") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = inputDf // no value_squared column added
    val plan = realDemoPlan(outputDf)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.MissingOutputField).get
    assert(violation.column.contains("value_squared"))
  }

  test("golden example: UNDECLARED_OUTPUT_COLUMN, matching the spec's exact violation shape") {
    // Reproduces the worked example from the Phase 4 spec: a customer_orders
    // contract, an actual output with an extra undeclared 'country' column.
    val contractYaml =
      """id: customer_orders
        |version: "1.2.0"
        |outputs:
        |  - name: customer_orders
        |    location: gold.customer_orders
        |    schema:
        |      fields:
        |        - name: customer_id
        |          type: string
        |          required: true
        |          nullable: false
        |""".stripMargin
    val contract = ContractParser.parse(contractYaml)

    val plan = com.invaract.ir.Write(
      DatasetRef("gold.customer_orders"),
      com.invaract.ir.Project(
        Read(DatasetRef("raw.orders")),
        List(
          com.invaract.ir.NamedExpr("customer_id", com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("customer_id"))),
          com.invaract.ir.NamedExpr("country", com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("country")))
        )
      )
    )
    val actualOutputSchema = new StructType()
      .add("customer_id", StringType, nullable = false)
      .add("country", StringType, nullable = true)

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = Nil,
      outputSchema = actualOutputSchema,
      options = ConnectorSpecBase.lenient.copy(rejectUndeclaredFields = true)
    )

    assert(result.status == "FAILED")
    assert(result.contract == "customer_orders@1.2.0")
    assert(
      result.violations == List(
        Violation(
          ViolationType.UndeclaredOutputColumn,
          result.violations.head.message,
          result.violations.head.remediation,
          column = Some("country"),
          location = Some("gold.customer_orders"), // the write this finding is about (the spec's example had none)
          actual = Some("string") // the stray column's type
        )
      )
    )
    assert(result.violations.head.toMap("type") == "UNDECLARED_OUTPUT_COLUMN")
    assert(result.violations.head.toMap("column") == "country")
    assert(result.violations.head.remediation.nonEmpty)
  }

  test("UNDECLARED_OUTPUT_COLUMN is not reported when rejectUndeclaredFields is left at the default") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
      .withColumn("extra_column", lit("unexpected"))
    val plan = realDemoPlan(outputDf)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(result.passed)
  }

  test("OUTPUT_FIELD_TYPE_MISMATCH: actual output has the wrong type for a declared field") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = inputDf.withColumn("value_squared", (col("value") * col("value")).cast("string"))
    val plan = realDemoPlan(outputDf)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputDf.schema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputFieldTypeMismatch).get
    assert(violation.column.contains("value_squared"))
    assert(violation.expected.contains("integer"))
    assert(violation.actual.contains("string"))
  }

  test("OUTPUT_FIELD_NULLABILITY_MISMATCH: contract requires non-null but the actual schema permits nulls") {
    val contract = ContractParser.parse(
      """id: strict_nulls
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |          nullable: false
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in"))
    )
    val actualSchema = new StructType().add("id", IntegerType, nullable = true)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputFieldNullabilityMismatch).get
    assert(violation.column.contains("id"))
  }

  test("a stricter-than-required actual nullability (non-null where contract allows null) is not a violation") {
    val contract = ContractParser.parse(
      """id: lenient_nulls
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |          nullable: true
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), Read(DatasetRef("raw.in")))
    val actualSchema = new StructType().add("id", IntegerType, nullable = false)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed)
  }

  test("input schema checks (MISSING_INPUT_FIELD, INPUT_FIELD_TYPE_MISMATCH) mirror the output checks") {
    val contract = ContractParser.parse(
      """id: input_schema_check
        |version: "1.0.0"
        |inputs:
        |  - name: orders
        |    location: raw.orders
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |        - name: customer_id
        |          type: string
        |          required: true
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), Read(DatasetRef("raw.orders")))
    // actual input schema: id is a string (type mismatch), customer_id absent (missing field)
    val actualInputSchema = new StructType().add("id", StringType)
    val outputSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("raw.orders" -> actualInputSchema),
      outputSchema = outputSchema
    )

    assert(!result.passed)
    assert(result.violations.exists(v => v.violationType == ViolationType.MissingInputField && v.column.contains("customer_id")))
    assert(result.violations.exists(v => v.violationType == ViolationType.InputFieldTypeMismatch && v.column.contains("id")))
  }

  test("location matching bridges a contract's relative path and Spark's absolute file: URI") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    // realDemoPlan translates via SparkPlanAdapter against the real, absolute
    // file: URI Spark reports for a locally-read CSV — the contract declares
    // the relative "demo/input/sample.csv" / "demo/output/result.parquet".
    val plan = realDemoPlan(outputDf)

    val reads = {
      def collect(p: com.invaract.ir.Plan): List[Read] = p match {
        case r: Read => List(r)
        case other    => other.children.flatMap(collect)
      }
      collect(plan)
    }
    assert(reads.head.dataset.location.startsWith("file:"), "sanity check: Spark does report an absolute file: URI")

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )
    assert(result.passed, s"expected the relative contract location to match the absolute runtime path: ${result.violations}")
  }

  // Previously a KNOWN GAP (see git history / ROADMAP.md Phase 1c): a
  // contract's declared `format` was parsed into the object model but
  // never checked against what the plan actually did — `ir.Write` didn't
  // even carry a format field to compare against. SparkPlanAdapter now
  // populates it (via Spark's DataSourceRegister.shortName() on the
  // write's FileFormat) and StructuralVerifier checks it; these tests
  // replace the old characterization test that documented the gap.

  test("OUTPUT_FORMAT_MISMATCH: contract declares one format but the plan writes in another") {
    val contract = realDemoContract()
    assert(contract.outputs.head.format.contains("parquet"), "sanity check: the real demo contract does declare a format")

    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val bareWrite = realDemoPlan(outputDf)
    val plan = bareWrite.asInstanceOf[com.invaract.ir.Write].copy(format = Some("csv"))

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputFormatMismatch)
      .getOrElse(fail(s"expected an OUTPUT_FORMAT_MISMATCH violation, got: ${result.violations}"))
    assert(violation.expected.contains("parquet"))
    assert(violation.actual.contains("csv"))
  }

  test("format matches (case-insensitively): no violation when contract and actual format agree") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val bareWrite = realDemoPlan(outputDf)
    // Contract declares "parquet"; Spark's own shortName() for the format
    // this real demo actually writes is lowercase too, but the check is
    // explicitly case-insensitive — prove that, not just the exact-match case.
    val plan = bareWrite.asInstanceOf[com.invaract.ir.Write].copy(format = Some("PARQUET"))

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )

    assert(result.passed, s"expected matching formats to pass: ${result.violations}")
  }

  test("format is not checked when the contract doesn't declare one, or the actual format is unknown") {
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val bareWrite = realDemoPlan(outputDf)

    // Contract declares no format at all.
    val contractNoFormat = realDemoContract().copy(
      outputs = realDemoContract().outputs.map(_.copy(format = None))
    )
    val planWithFormat = bareWrite.asInstanceOf[com.invaract.ir.Write].copy(format = Some("csv"))
    val resultA = verifyOnSpark(
      contractNoFormat,
      planWithFormat,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )
    assert(resultA.passed, s"a contract with no declared format shouldn't check it at all: ${resultA.violations}")

    // Contract declares a format, but the adapter couldn't determine the
    // actual one (format = None, same as realDemoPlan's default synthetic wrap).
    val resultB = verifyOnSpark(
      realDemoContract(),
      bareWrite,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )
    assert(resultB.passed, s"an unknown actual format shouldn't be treated as a mismatch: ${resultB.violations}")
  }

  // Previously a KNOWN GAP (see ROADMAP.md Phase 1c): SaveMode
  // (append/overwrite/ignore/error) wasn't captured by `ir.Write` at all —
  // a contract couldn't express or verify "this output must be
  // overwritten, not appended to." SparkPlanAdapter now populates it (via
  // InsertIntoHadoopFsRelationCommand.mode) and StructuralVerifier checks
  // it, mirroring the format check above exactly.

  test("OUTPUT_SAVE_MODE_MISMATCH: contract declares one save mode but the plan writes with another") {
    val contract = realDemoContract()
    assert(contract.outputs.head.saveMode.contains("overwrite"), "sanity check: the real demo contract does declare a saveMode")

    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val bareWrite = realDemoPlan(outputDf)
    val plan = bareWrite.asInstanceOf[com.invaract.ir.Write].copy(saveMode = Some("append"))

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputSaveModeMismatch)
      .getOrElse(fail(s"expected an OUTPUT_SAVE_MODE_MISMATCH violation, got: ${result.violations}"))
    assert(violation.expected.contains("overwrite"))
    assert(violation.actual.contains("append"))
  }

  test("save mode matches (case-insensitively): no violation when contract and actual save mode agree") {
    val contract = realDemoContract()
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val bareWrite = realDemoPlan(outputDf)
    val plan = bareWrite.asInstanceOf[com.invaract.ir.Write].copy(saveMode = Some("OVERWRITE"))

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )

    assert(result.passed, s"expected matching save modes to pass: ${result.violations}")
  }

  test("save mode is not checked when the contract doesn't declare one, or the actual save mode is unknown") {
    val inputDf = realDemoInput()
    val outputDf = realDemoOutput(inputDf)
    val bareWrite = realDemoPlan(outputDf)

    // Contract declares no saveMode at all.
    val contractNoSaveMode = realDemoContract().copy(
      outputs = realDemoContract().outputs.map(_.copy(saveMode = None))
    )
    val planWithSaveMode = bareWrite.asInstanceOf[com.invaract.ir.Write].copy(saveMode = Some("append"))
    val resultA = verifyOnSpark(
      contractNoSaveMode,
      planWithSaveMode,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )
    assert(resultA.passed, s"a contract with no declared saveMode shouldn't check it at all: ${resultA.violations}")

    // Contract declares a saveMode, but the adapter couldn't determine the
    // actual one (saveMode = None, same as realDemoPlan's default synthetic wrap).
    val resultB = verifyOnSpark(
      realDemoContract(),
      bareWrite,
      inputSchemas = List("demo/input/sample.csv" -> inputDf.schema),
      outputSchema = outputDf.schema
    )
    assert(resultB.passed, s"an unknown actual saveMode shouldn't be treated as a mismatch: ${resultB.violations}")
  }

  // Catalog registration checks (docs/CONTRACT_MODEL.md's `catalog` field,
  // ROADMAP.md's catalog-registration addendum). Mirrors the format/saveMode
  // sections above exactly: opt-in per dataset (contract declares
  // `catalog:` at all), checked only when `required: true`, and only the
  // sub-fields the contract actually declares are compared. Applies to
  // both `outputs` and `inputs` — the real motivating gap (a `CREATE
  // EXTERNAL TABLE` whose declared schema doesn't match the underlying
  // data, silently unverified — see docs/connectors/hive.md's "External
  // tables" section) is a catalog-*identity* check, not a schema check by
  // itself, so these tests exercise identity mismatches specifically.

  test("MISSING_OUTPUT_CATALOG_REGISTRATION: contract requires catalog registration but the plan's write has none") {
    val contract = ContractParser.parse(
      """id: catalog_required_output
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), Read(DatasetRef("raw.in")))
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.MissingOutputCatalogRegistration)
      .getOrElse(fail(s"expected a MISSING_OUTPUT_CATALOG_REGISTRATION violation, got: ${result.violations}"))
    assert(violation.location.contains("gold.out"))
  }

  test("OUTPUT_CATALOG_MISMATCH: actual catalog registration disagrees with the contract's declared technology/table") {
    val contract = ContractParser.parse(
      """id: catalog_mismatch_output
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |      table: sales
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("delta"), table = Some("sales")))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputCatalogMismatch)
      .getOrElse(fail(s"expected an OUTPUT_CATALOG_MISMATCH violation, got: ${result.violations}"))
    assert(violation.expected.exists(_.contains("technology=hive")))
    assert(violation.actual.exists(_.contains("technology=delta")))
    // table matches on both sides - only technology should be named as a mismatch.
    assert(!violation.message.contains("table (expected"), s"table matched on both sides, shouldn't be reported: ${violation.message}")
  }

  test("catalog matches: no violation when every declared sub-field agrees with the actual registration") {
    val contract = ContractParser.parse(
      """id: catalog_match_output
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |      catalogName: spark_catalog
        |      location: thrift://metastore1.example.com:9083
        |      namespace: [default]
        |      table: sales
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      catalog = Some(
        com.invaract.ir.CatalogIdentity(
          technology = Some("hive"),
          catalogName = Some("spark_catalog"),
          location = Some("thrift://metastore1.example.com:9083"),
          namespace = List("default"),
          table = Some("sales")
        )
      )
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed, s"expected a fully matching catalog registration to pass: ${result.violations}")
  }

  test("catalog is not checked at all when the contract's output doesn't declare a catalog block") {
    // Bare-path write, no catalog identity whatsoever - and the contract
    // never opted into this check, so it's not a violation, exactly like a
    // contract that doesn't declare `format`/`saveMode`.
    val contract = ContractParser.parse(
      """id: no_catalog_declared
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), Read(DatasetRef("raw.in")))
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed, s"a contract with no declared catalog block shouldn't check it at all: ${result.violations}")
  }

  test("catalog required: false is informational only - a declared-but-mismatched shape is not a violation") {
    val contract = ContractParser.parse(
      """id: catalog_optional_output
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: false
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    // No catalog registration at all, and even if there were one, required
    // is false - neither MISSING nor MISMATCH should fire.
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("delta")))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed, s"required: false shouldn't gate anything: ${result.violations}")
  }

  test("catalog check compares only the sub-fields the contract actually declares") {
    // Contract only pins `technology` - a different `table` on the actual
    // side must not be reported, the same both-sides-known convention
    // format/saveMode already use.
    val contract = ContractParser.parse(
      """id: catalog_partial_output
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("hive"), table = Some("whatever_this_is")))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed, s"only technology was declared and it matched: ${result.violations}")
  }

  // Regression test for a real bug caught by a HiveConnectorSpec
  // enforcement test, not found by inspection: a sub-field can be
  // "unknown" in two different ways - the contract didn't declare it
  // (already covered above), or the contract DID declare it but the
  // actual side has no value to compare against (e.g. `location` for
  // every DSv2 connector today - see CatalogIdentitySupport.fromV2's own
  // doc). The first commit of this check compared unconditionally once a
  // sub-field was declared, which meant declaring `catalog.location`
  // against a Delta/Iceberg/JDBC output could NEVER be satisfied - every
  // future write would fail, regardless of the value chosen, since the
  // actual side is permanently `None` for those. Fixed to treat an
  // unknown actual sub-field the same way `formatViolation`'s own doc
  // already treats an unknown actual format: no comparison, no violation.
  test("catalog check does not flag a sub-field the contract declares when the actual identity has no value for it") {
    val contract = ContractParser.parse(
      """id: catalog_location_unknown_actual
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: delta
        |      location: thrift://this-can-never-be-observed:9083
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      // technology matches; location is None, the real shape every DSv2
      // catalog identity has today - not "declared and disagreeing", but
      // "declared and unobservable".
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("delta"), location = None, table = Some("out")))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed, s"declaring a location the actual side can't report at all must not be treated as a mismatch: ${result.violations}")
  }

  // A scoped Stryker run against StructuralVerifier.scala (see CLAUDE.md's
  // Mutation Testing Requirement) found `namespace`'s own comparison -
  // structurally different from every other catalog sub-field, since it's
  // a `List`, not an `Option` - genuinely undercovered: every existing
  // catalog test above either declares no namespace at all, or declares
  // namespaces that already match. The three tests below isolate
  // namespace as the only varying field, so each one exercises exactly
  // one of `catalogFieldMismatches`'/`describeCatalogRequirement`'s/
  // `describeCatalogIdentity`'s three independent `nonEmpty` guards.
  test("OUTPUT_CATALOG_MISMATCH: namespace itself differs when both contract and actual declare a non-empty namespace") {
    val contract = ContractParser.parse(
      """id: catalog_namespace_mismatch
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |      namespace: [prod]
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      // technology matches; only namespace disagrees.
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("hive"), namespace = List("default")))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputCatalogMismatch)
      .getOrElse(fail(s"expected an OUTPUT_CATALOG_MISMATCH violation, got: ${result.violations}"))
    assert(violation.message.contains("namespace (expected 'prod', actual 'default')"), violation.message)
    assert(!violation.message.contains("technology (expected"), s"technology matched on both sides, shouldn't be reported: ${violation.message}")
    assert(violation.expected.exists(_.contains("namespace=prod")), violation.expected.getOrElse(""))
    assert(violation.actual.exists(_.contains("namespace=default")), violation.actual.getOrElse(""))
  }

  test("catalog check does not flag namespace when the contract doesn't declare one, even though the actual registration has one") {
    val contract = ContractParser.parse(
      """id: catalog_namespace_not_declared
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("hive"), namespace = List("default")))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed, s"namespace wasn't declared, so the actual registration having one must not be flagged: ${result.violations}")
  }

  test("a catalog mismatch's 'actual' descriptor omits namespace when the actual registration has none") {
    val contract = ContractParser.parse(
      """id: catalog_actual_namespace_absent
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |      namespace: [default]
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      // technology disagrees (so a violation is raised at all); namespace
      // is genuinely unknown on the actual side (e.g. a DSv2 catalog,
      // which never resolves one - see CatalogIdentitySupport.fromV2's
      // own doc) - "unknown", not "empty and matching", so it must not be
      // echoed into the actual descriptor at all.
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("delta"), namespace = Nil))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputCatalogMismatch)
      .getOrElse(fail(s"expected an OUTPUT_CATALOG_MISMATCH violation, got: ${result.violations}"))
    assert(!violation.actual.exists(_.contains("namespace=")), violation.actual.getOrElse(""))
    assert(violation.expected.exists(_.contains("namespace=default")), violation.expected.getOrElse(""))
  }

  // Mirror of the test above, for the other side: a targeted Stryker
  // re-run against StructuralVerifier.scala confirmed the mismatch-
  // condition mutants above don't reach describeCatalogRequirement's own
  // `if (req.namespace.nonEmpty) ...` guard at all when the contract
  // simply never declares a namespace - that code path only runs once
  // some OTHER field triggers a violation, which none of the earlier
  // tests do while also leaving namespace undeclared.
  test("a catalog mismatch's 'expected' descriptor omits namespace when the contract doesn't declare one") {
    val contract = ContractParser.parse(
      """id: catalog_expected_namespace_absent
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(
      DatasetRef("gold.out"),
      Read(DatasetRef("raw.in")),
      // technology disagrees (so a violation is raised at all); namespace
      // was never declared in the contract, so the "expected" descriptor
      // must not claim one either, even though the actual registration
      // happens to have one.
      catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("delta"), namespace = List("default")))
    )
    val actualSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(!result.passed)
    val violation = result.violations.find(_.violationType == ViolationType.OutputCatalogMismatch)
      .getOrElse(fail(s"expected an OUTPUT_CATALOG_MISMATCH violation, got: ${result.violations}"))
    assert(!violation.expected.exists(_.contains("namespace=")), violation.expected.getOrElse(""))
    assert(violation.actual.exists(_.contains("namespace=default")), violation.actual.getOrElse(""))
  }

  test("MISSING_INPUT_CATALOG_REGISTRATION and INPUT_CATALOG_MISMATCH mirror the output-side checks") {
    val contract = ContractParser.parse(
      """id: catalog_input_checks
        |version: "1.0.0"
        |inputs:
        |  - name: orders
        |    location: raw.orders
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |  - name: customers
        |    location: raw.customers
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val joined = com.invaract.ir.Join(
      Read(DatasetRef("raw.orders")), // no catalog at all -> MISSING
      Read(DatasetRef("raw.customers"), catalog = Some(com.invaract.ir.CatalogIdentity(technology = Some("delta")))), // wrong technology -> MISMATCH
      com.invaract.ir.JoinType.Inner
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), joined)
    val outputSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputSchema)

    assert(!result.passed)
    val missing = result.violations.find(_.violationType == ViolationType.MissingInputCatalogRegistration)
      .getOrElse(fail(s"expected a MISSING_INPUT_CATALOG_REGISTRATION violation, got: ${result.violations}"))
    assert(missing.location.contains("raw.orders"))
    val mismatch = result.violations.find(_.violationType == ViolationType.InputCatalogMismatch)
      .getOrElse(fail(s"expected an INPUT_CATALOG_MISMATCH violation, got: ${result.violations}"))
    assert(mismatch.location.contains("raw.customers"))
    assert(mismatch.expected.exists(_.contains("technology=hive")))
    assert(mismatch.actual.exists(_.contains("technology=delta")))
  }

  test("input catalog check is skipped (not a false MISSING_INPUT_CATALOG_REGISTRATION) when the declared input isn't read at all") {
    // MISSING_INPUT already reports the absent read; piling on a second,
    // less useful violation about its catalog identity would be noise.
    val contract = ContractParser.parse(
      """id: catalog_input_not_read
        |version: "1.0.0"
        |inputs:
        |  - name: orders
        |    location: raw.orders
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), Read(DatasetRef("raw.other")))
    val outputSchema = new StructType().add("id", IntegerType)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = outputSchema)

    assert(result.violations.exists(_.violationType == ViolationType.MissingInput))
    assert(!result.violations.exists(_.violationType == ViolationType.MissingInputCatalogRegistration))
  }

  // The tests below were added while raising the module's mutation-testing
  // score (see ROADMAP.md Phase 1c and CLAUDE.md's mutation-score
  // requirement): each targets a specific predicate that was previously
  // *covered* by other tests but not *pinned down* by their assertions.

  test("MISSING_INPUT and UNDECLARED_INPUT check each location independently, not requiring universal agreement") {
    // Existing tests only ever declare/read a single input, which can't
    // distinguish `exists` (correct: at least one match) from `forall`
    // (wrong: every actual location must match every declared one, or
    // vice versa) — both give the same answer when there's only one item
    // to compare. This uses two declared inputs and two actual reads,
    // overlapping on exactly one location, which the two quantifiers
    // disagree about.
    val contract = ContractParser.parse(
      """id: multi_input_demo
        |version: "1.0.0"
        |inputs:
        |  - name: orders
        |    location: raw.orders
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |  - name: customers
        |    location: raw.customers
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |""".stripMargin
    )
    // Reads raw.orders (declared) and raw.extra (undeclared); never reads
    // raw.customers (declared).
    val joined = com.invaract.ir.Join(Read(DatasetRef("raw.orders")), Read(DatasetRef("raw.extra")), com.invaract.ir.JoinType.Inner)
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), joined)

    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = Nil,
      outputSchema = new StructType().add("id", IntegerType),
      options = ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true)
    )

    assert(
      !result.violations.exists(v => v.violationType == ViolationType.MissingInput && v.location.contains("raw.orders")),
      s"raw.orders is declared AND read, so it must not be flagged missing: ${result.violations}"
    )
    assert(
      result.violations.exists(v => v.violationType == ViolationType.MissingInput && v.location.contains("raw.customers")),
      s"raw.customers is declared but never read, so it must be flagged missing: ${result.violations}"
    )
    assert(
      result.violations.exists(v => v.violationType == ViolationType.UndeclaredInput && v.location.contains("raw.extra")),
      s"raw.extra is read but undeclared, so it must be flagged: ${result.violations}"
    )
    assert(
      !result.violations.exists(v => v.violationType == ViolationType.UndeclaredInput && v.location.contains("raw.orders")),
      s"raw.orders is read AND declared, so it must not be flagged undeclared: ${result.violations}"
    )
  }

  test("an absent field is only flagged when the contract marks it required") {
    val contract = ContractParser.parse(
      """id: optional_field_demo
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |        - name: notes
        |          type: string
        |          required: false
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), Read(DatasetRef("raw.in")))
    // "notes" is absent from the actual schema, but it's optional. "id" is
    // explicitly non-nullable to match the contract's required = true (which
    // implies nullable = false) - otherwise this would also trip an
    // unrelated OUTPUT_FIELD_NULLABILITY_MISMATCH.
    val actualSchema = new StructType().add("id", IntegerType, nullable = false)

    val result = verifyOnSpark(contract, plan, inputSchemas = Nil, outputSchema = actualSchema)

    assert(result.passed, s"an absent optional field should not be a violation: ${result.violations}")
  }

  test("MISSING_INPUT_FIELD and MISSING_OUTPUT_FIELD remediations name the correct side") {
    val contract = ContractParser.parse(
      """id: side_naming_demo
        |version: "1.0.0"
        |inputs:
        |  - name: orders
        |    location: raw.orders
        |    schema:
        |      fields:
        |        - name: id
        |          type: integer
        |          required: true
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: total
        |          type: integer
        |          required: true
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold.out"), Read(DatasetRef("raw.orders")))
    val result = verifyOnSpark(
      contract,
      plan,
      inputSchemas = List("raw.orders" -> new StructType()), // "id" absent from the actual input
      outputSchema = new StructType() // "total" absent from the actual output
    )

    // `datasetNoun` ("input"/"output", lowercase) only appears in the
    // remediation text, not `message` (which uses `contextPrefix`,
    // "INPUT"/"OUTPUT" uppercase, directly).
    val inputViolation = result.violations.find(_.violationType == ViolationType.MissingInputField).get
    assert(inputViolation.remediation.contains("to the input,"), inputViolation.remediation)
    val outputViolation = result.violations.find(_.violationType == ViolationType.MissingOutputField).get
    assert(outputViolation.remediation.contains("to the output,"), outputViolation.remediation)
  }

  // A contract with no declared outputs is now rejected before it ever
  // reaches this method at all - see ContractEnforcementRule.verifyOrThrow's
  // ContractValidator.validate guard, and ContractEnforcementRuleSpec's
  // "FAIL: a contract missing 'outputs' is rejected cleanly..." test for
  // the real, end-to-end regression test. StructuralVerifier.verify itself
  // still assumes a structurally valid contract on input, by design -
  // validating one is ContractEnforcementRule's responsibility, not this
  // method's, the same single-responsibility split every other caller of
  // this method (StateChangingCallSupport's tests included) already relies on.

  // --- Output-to-input lineage: Dataset.derivedFrom scopes which declared
  // inputs a write is checked against - see StructuralVerifier's "Which
  // inputs a write is checked against" doc. The scenario throughout: a job
  // reads THREE datasets (a, b, c), uses a+b for output 'out1' and only c
  // for output 'out2'.

  private def lineageContract(
    out1DerivedFrom: Option[List[String]],
    out2DerivedFrom: Option[List[String]]
  ): com.invaract.contract.Contract = {
    def derivedYaml(df: Option[List[String]]): String =
      df.map(names => s"\n    derivedFrom: [${names.mkString(", ")}]").getOrElse("")
    def input(name: String): String =
      s"""  - name: $name
         |    location: bronze/$name.parquet
         |    schema:
         |      fields:
         |        - name: id
         |          type: integer
         |""".stripMargin
    ContractParser.parse(
      s"""id: lineage_demo
         |version: "1.0.0"
         |inputs:
         |${input("a")}${input("b")}${input("c")}outputs:
         |  - name: out1
         |    location: gold/out1.parquet${derivedYaml(out1DerivedFrom)}
         |    schema:
         |      fields:
         |        - name: id
         |          type: integer
         |  - name: out2
         |    location: gold/out2.parquet${derivedYaml(out2DerivedFrom)}
         |    schema:
         |      fields:
         |        - name: id
         |          type: integer
         |""".stripMargin
    )
  }

  private def readOf(name: String): Read = Read(DatasetRef(s"bronze/$name.parquet"))

  /** A write of `out` reading exactly the named inputs (joined together when more than one). */
  private def writeReading(out: String, inputs: String*): com.invaract.ir.Write = {
    val joined = inputs.map(readOf(_): com.invaract.ir.Plan).reduce((l, r) =>
      com.invaract.ir.Join(l, r, com.invaract.ir.JoinType.Inner)
    )
    com.invaract.ir.Write(
      DatasetRef(s"gold/$out.parquet"),
      com.invaract.ir.Project(
        joined,
        List(com.invaract.ir.NamedExpr("id", com.invaract.ir.ColumnReference(com.invaract.ir.ColumnRef("id"))))
      )
    )
  }

  private val idOnly = new StructType().add("id", IntegerType)

  private def verifyLineage(
    contract: com.invaract.contract.Contract,
    plan: com.invaract.ir.Write,
    options: VerificationOptions = ConnectorSpecBase.lenient
  ) = verifyOnSpark(contract, plan, Nil, idOnly, options)

  test("derivedFrom: read 3 inputs, out1 uses two and out2 uses one - each write passes without reading the inputs it isn't derived from") {
    val contract = lineageContract(Some(List("a", "b")), Some(List("c")))

    val first = verifyLineage(contract, writeReading("out1", "a", "b"))
    assert(first.passed, s"out1 reads exactly a+b, got: ${first.violations}")

    val second = verifyLineage(contract, writeReading("out2", "c"))
    assert(second.passed, s"out2 reads exactly c, got: ${second.violations}")
  }

  test("derivedFrom: many-to-many - an input may feed several outputs") {
    val contract = lineageContract(Some(List("a", "b")), Some(List("b", "c")))
    assert(verifyLineage(contract, writeReading("out1", "a", "b")).passed)
    assert(verifyLineage(contract, writeReading("out2", "b", "c")).passed)
  }

  test("derivedFrom: an input the write's OWN output derives from is still required - MISSING_INPUT names it") {
    val contract = lineageContract(Some(List("a", "b")), Some(List("c")))

    val result = verifyLineage(contract, writeReading("out1", "a")) // forgot b

    val missing = result.violations.filter(_.violationType == ViolationType.MissingInput)
    assert(missing.size == 1, s"only b should be missing, got: ${result.violations}")
    assert(missing.head.message.contains("'b'"))
    // An output that declares derivedFrom already knows exactly which inputs feed it, so no nudge to add one.
    assert(!missing.head.remediation.contains("derivedFrom"))
  }

  test("derivedFrom: an input another output derives from is NOT required of this write, even though the contract declares it") {
    val contract = lineageContract(Some(List("a")), Some(List("c")))
    val result = verifyLineage(contract, writeReading("out1", "a"))
    assert(!result.violations.exists(_.violationType == ViolationType.MissingInput), result.violations.toString)
    assert(result.unverifiableInputs.isEmpty)
  }

  test("derivedFrom: without it, a multi-output contract still requires every input of every write - and the remediation points at derivedFrom") {
    val contract = lineageContract(None, None) // the original, pre-mapping behavior
    val result = verifyLineage(contract, writeReading("out2", "c"))

    val missing = result.violations.filter(_.violationType == ViolationType.MissingInput)
    assert(missing.map(_.location) == List(Some("bronze/a.parquet"), Some("bronze/b.parquet")))
    assert(missing.forall(_.remediation.contains("'derivedFrom'")), missing.map(_.remediation).toString)
  }

  test("derivedFrom: an output that omits it keeps requiring every input even when a sibling output declares it") {
    val contract = lineageContract(Some(List("a", "b")), None)
    assert(verifyLineage(contract, writeReading("out1", "a", "b")).passed)
    val result = verifyLineage(contract, writeReading("out2", "c"))
    assert(result.violations.count(_.violationType == ViolationType.MissingInput) == 2) // a and b
  }

  test("derivedFrom: a single-output contract's remediation does not nudge toward derivedFrom") {
    val contract = realDemoContract()
    val plan = com.invaract.ir.Write(DatasetRef("demo/output/result.parquet"), Read(DatasetRef("demo/input/other.csv")))
    val result = verifyOnSpark(contract, plan, Nil, new StructType().add("id", IntegerType))
    val missing = result.violations.filter(_.violationType == ViolationType.MissingInput)
    assert(missing.nonEmpty)
    assert(!missing.exists(_.remediation.contains("derivedFrom")))
  }

  test("derivedFrom: an empty list means the output needs no declared input, and any declared input read is UNDECLARED under rejectUndeclaredInputs") {
    val contract = lineageContract(Some(Nil), Some(List("c")))
    val noReads = com.invaract.ir.Write(DatasetRef("gold/out1.parquet"), com.invaract.ir.Project(
      com.invaract.ir.UnknownPlan("literal rows", "LocalRelation"), Nil))
    assert(!verifyLineage(contract, noReads).violations.exists(_.violationType == ViolationType.MissingInput))

    val reads = verifyLineage(contract, writeReading("out1", "a"), ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true))
    val undeclared = reads.violations.filter(_.violationType == ViolationType.UndeclaredInput)
    assert(undeclared.size == 1)
    assert(undeclared.head.message.contains("input 'a'"))
    assert(undeclared.head.message.contains("output 'out1'"))
    assert(undeclared.head.message.contains("no inputs"))
  }

  test("derivedFrom: under rejectUndeclaredInputs, reading a declared input outside the output's derivedFrom is UNDECLARED_INPUT naming both") {
    val contract = lineageContract(Some(List("a", "b")), Some(List("c")))

    val result = verifyLineage(contract, writeReading("out2", "c", "a"), ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true))

    val undeclared = result.violations.filter(_.violationType == ViolationType.UndeclaredInput)
    assert(undeclared.size == 1, result.violations.toString)
    assert(undeclared.head.location.contains("bronze/a.parquet"))
    assert(undeclared.head.message.contains("input 'a'"))
    assert(undeclared.head.message.contains("output 'out2'"))
    assert(undeclared.head.message.contains("derivedFrom lists 'c'"))
    assert(undeclared.head.remediation.contains("Add 'a' to output 'out2''s derivedFrom"))
  }

  test("derivedFrom: a read outside the derivedFrom set is NOT flagged unless rejectUndeclaredInputs is on") {
    val contract = lineageContract(Some(List("a", "b")), Some(List("c")))
    val result = verifyLineage(contract, writeReading("out2", "c", "a"))
    assert(!result.violations.exists(_.violationType == ViolationType.UndeclaredInput))
  }

  test("derivedFrom: a wholly undeclared read keeps the original wording, not the derivedFrom one") {
    val contract = lineageContract(Some(List("a", "b")), Some(List("c")))
    val plan = com.invaract.ir.Write(
      DatasetRef("gold/out2.parquet"),
      com.invaract.ir.Join(readOf("c"), Read(DatasetRef("bronze/stranger.parquet")), com.invaract.ir.JoinType.Inner)
    )
    val result = verifyLineage(contract, plan, ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true))
    val undeclared = result.violations.filter(_.violationType == ViolationType.UndeclaredInput)
    assert(undeclared.map(_.message) == List("plan reads 'bronze/stranger.parquet' which is not declared as a contract input"))
    assert(undeclared.head.remediation.startsWith("Declare 'bronze/stranger.parquet' as an input"))
  }

  test("derivedFrom: without a mapping, every declared input read is fine under rejectUndeclaredInputs - unchanged behavior") {
    val contract = lineageContract(None, None)
    val result = verifyLineage(contract, writeReading("out1", "a", "b", "c"), ConnectorSpecBase.lenient.copy(rejectUndeclaredInputs = true))
    assert(result.passed, result.violations.toString)
  }

  test("derivedFrom scopes the unresolved-boundary evidence too: only this output's own inputs are ever classified") {
    // out1 is derived from a and b only. Its plan has an unresolved
    // boundary, so a and b are unverifiable - but c belongs to out2 and is
    // simply not this write's business: neither MISSING_INPUT nor
    // UnverifiableInput for it.
    val contract = lineageContract(Some(List("a", "b")), Some(List("c")))
    val plan = com.invaract.ir.Write(DatasetRef("gold/out1.parquet"), com.invaract.ir.UnknownPlan("LogicalRDD(unresolved)", "LogicalRDD"))
    val result = verifyLineage(contract, plan)
    assert(!result.violations.exists(_.violationType == ViolationType.MissingInput), result.violations.toString)
    assert(result.unverifiableInputs.map(_.inputName).toSet == Set("a", "b"))
  }

  test("derivedFrom: a multi-output write matching no declared output keeps every input in scope (its own OUTPUT_LOCATION_MISMATCH already reports the real problem)") {
    val contract = lineageContract(Some(List("a")), Some(List("c")))
    val plan = com.invaract.ir.Write(DatasetRef("gold/unknown.parquet"), readOf("a"))
    val result = verifyLineage(contract, plan)
    assert(result.violations.exists(_.violationType == ViolationType.OutputLocationMismatch))
    assert(result.violations.count(_.violationType == ViolationType.MissingInput) == 2) // b and c: all inputs still in scope
  }

  test("derivedFrom: a plan with no Write keeps every input in scope") {
    val contract = lineageContract(Some(List("a")), Some(List("c")))
    val result = verifyOnSpark(contract, readOf("a"), Nil, idOnly)
    assert(result.violations.count(_.violationType == ViolationType.MissingInput) == 2) // b and c
  }

  test("derivedFrom: a single-output contract is scoped by its only output regardless of the write's location") {
    val contract = ContractParser.parse(
      """id: single
        |version: "1.0.0"
        |inputs:
        |  - name: a
        |    location: bronze/a.parquet
        |    schema: {fields: [{name: id, type: integer}]}
        |  - name: b
        |    location: bronze/b.parquet
        |    schema: {fields: [{name: id, type: integer}]}
        |outputs:
        |  - name: only
        |    location: gold/only.parquet
        |    derivedFrom: [a]
        |    schema: {fields: [{name: id, type: integer}]}
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("somewhere/else.parquet"), readOf("a"))
    val result = verifyOnSpark(contract, plan, Nil, idOnly)
    assert(!result.violations.exists(_.violationType == ViolationType.MissingInput), result.violations.toString)
  }

  // --- A single-output contract checks its only output whatever the write's location --------
  //
  // Deliberate, and pinned here rather than by any connector spec: with one declared
  // output there is no ambiguity about which output the author meant, so a write that
  // missed the location (a typo, a moved path) is reported with every finding at once.

  private def singleOutputContract() =
    ContractParser.parse(
      """id: single_output
        |version: "1.0.0"
        |outputs:
        |  - name: only
        |    location: warehouse/only.parquet
        |    format: parquet
        |    saveMode: overwrite
        |    catalog: {required: true, technology: iceberg}
        |    schema:
        |      fields:
        |        - {name: id, type: integer, required: true, nullable: false}
        |        - {name: total, type: integer, required: true}
        |""".stripMargin
    )

  test("single-output: a write to the wrong location is reported together with its format, save mode, catalog and schema findings") {
    val plan = com.invaract.ir.Write(
      DatasetRef("warehouse/typo.parquet"),
      readOf("raw.source"),
      format = Some("csv"),
      saveMode = Some("append"),
      catalog = None
    )
    val result = verifyOnSpark(singleOutputContract(), plan, Nil, new StructType().add("id", IntegerType))
    assert(
      result.violations.map(_.violationType).toSet == Set(
        ViolationType.OutputLocationMismatch,
        ViolationType.OutputFormatMismatch,
        ViolationType.OutputSaveModeMismatch,
        ViolationType.MissingOutputCatalogRegistration,
        ViolationType.MissingOutputField,
        ViolationType.OutputFieldNullabilityMismatch
      ),
      result.violations.toString
    )
  }

  test("single-output: the same write at the declared location has no location finding - the other findings are location-independent") {
    val plan = com.invaract.ir.Write(DatasetRef("warehouse/only.parquet"), readOf("raw.source"), format = Some("csv"))
    val result = verifyOnSpark(singleOutputContract(), plan, Nil, new StructType().add("id", IntegerType))
    assert(!result.violations.exists(_.violationType == ViolationType.OutputLocationMismatch))
    assert(result.violations.exists(_.violationType == ViolationType.OutputFormatMismatch))
  }

  test("multi-output: a write matching no declared output gets only the location finding - there is no output to check the rest against") {
    val plan = com.invaract.ir.Write(DatasetRef("warehouse/typo.parquet"), readOf("raw.source"), format = Some("csv"))
    val result = verifyOnSpark(twoOutputContract(), plan, Nil, new StructType().add("id", IntegerType))
    assert(result.violations.map(_.violationType) == List(ViolationType.OutputLocationMismatch))
  }

  // --- Field names follow spark.sql.caseSensitive -----------------------------------------

  private def caseContract() =
    ContractParser.parse(
      """id: case_demo
        |version: "1.0.0"
        |inputs:
        |  - name: src
        |    location: bronze/src.parquet
        |    schema: {fields: [{name: ORDER_ID, type: integer, required: true}]}
        |outputs:
        |  - name: out
        |    location: gold/out.parquet
        |    schema: {fields: [{name: Total, type: integer, required: true}]}
        |""".stripMargin
    )

  private def caseWrite() = com.invaract.ir.Write(DatasetRef("gold/out.parquet"), Read(DatasetRef("bronze/src.parquet")))

  test("verify: declared names match actual columns case-insensitively by default, on both the input and output side") {
    val result = verifyOnSpark(
      caseContract(),
      caseWrite(),
      List("bronze/src.parquet" -> new StructType().add("order_id", IntegerType, nullable = false)),
      new StructType().add("total", IntegerType, nullable = false)
    )
    assert(result.passed, result.violations.toString)
  }

  test("verify: caseSensitive = true turns the same names into missing fields (input and output)") {
    val result = verifyOnSpark(
      caseContract(),
      caseWrite(),
      List("bronze/src.parquet" -> new StructType().add("order_id", IntegerType, nullable = false)),
      new StructType().add("total", IntegerType, nullable = false),
      caseSensitive = true
    )
    assert(result.violations.map(_.violationType).toSet == Set(ViolationType.MissingInputField, ViolationType.MissingOutputField), result.violations.toString)
  }

  test("verifyStateChange follows the case rule as well") {
    val contract = caseContract()
    val schema = new StructType().add("total", IntegerType, nullable = false)
    assert(StructuralVerifier.verifyStateChange(contract, "gold/out.parquet", schema).passed)
    assert(!StructuralVerifier.verifyStateChange(contract, "gold/out.parquet", schema, caseSensitive = true).passed)
  }

  // --- Bulk matching: many declared inputs against many reads ---------------------------------

  test("verify at scale: 600 declared inputs, 600 reads - results are exact and in declaration order") {
    val n = 600
    val inputs = (0 until n).map(i => s"""  - name: in$i
                                        |    location: warehouse/db/table$i
                                        |    schema: {fields: [{name: id, type: integer, required: true}]}""".stripMargin).mkString("\n")
    val contract = ContractParser.parse(
      s"""id: big
         |version: "1.0.0"
         |inputs:
         |$inputs
         |outputs:
         |  - name: out
         |    location: gold/out
         |    schema: {fields: [{name: id, type: integer}]}
         |""".stripMargin
    )
    // read every table except the multiples of 50, under an absolute s3 path
    val read = (0 until n).filterNot(_ % 50 == 0)
    val plan = com.invaract.ir.Write(DatasetRef("gold/out"), com.invaract.ir.Union(read.map(i => Read(DatasetRef(s"s3://bkt/warehouse/db/table$i"))).toList))
    val result = verifyOnSpark(contract, plan, Nil, idOnly)
    val missing = result.violations.filter(_.violationType == ViolationType.MissingInput).flatMap(_.location)
    assert(missing == (0 until n).filter(_ % 50 == 0).map(i => s"warehouse/db/table$i").toList)
    assert(result.violations.size == missing.size)
  }

  // --- Bulk matching, tie-breaks: the FIRST supplied schema / the FIRST read wins -------------

  private def twoInputContract(catalog: String = "") =
    ContractParser.parse(
      s"""id: ties
         |version: "1.0.0"
         |inputs:
         |  - name: src
         |    location: bronze/src
         |    $catalog
         |    schema: {fields: [{name: id, type: integer, required: true, nullable: false}]}
         |outputs:
         |  - name: out
         |    location: gold/out
         |    schema: {fields: [{name: id, type: integer}]}
         |""".stripMargin
    )

  test("verify: when several supplied schemas match one declared input, the first one is the one checked") {
    val good = new StructType().add("id", IntegerType, nullable = false)
    val bad = new StructType().add("id", StringType, nullable = false)
    val plan = com.invaract.ir.Write(DatasetRef("gold/out"), Read(DatasetRef("bronze/src")))
    // `file:/a/bronze/src` and `s3://b/bronze/src` both match "bronze/src"; the caller's order decides.
    val goodFirst = verifyOnSpark(twoInputContract(), plan, List("file:/a/bronze/src" -> good, "s3://b/bronze/src" -> bad), idOnly)
    assert(!goodFirst.violations.exists(_.violationType == ViolationType.InputFieldTypeMismatch), goodFirst.violations.toString)
    val badFirst = verifyOnSpark(twoInputContract(), plan, List("s3://b/bronze/src" -> bad, "file:/a/bronze/src" -> good), idOnly)
    assert(badFirst.violations.exists(_.violationType == ViolationType.InputFieldTypeMismatch), badFirst.violations.toString)
  }

  test("verify: when several reads match one declared input, the first read's catalog identity is the one checked") {
    import com.invaract.ir.CatalogIdentity
    val contract = twoInputContract("catalog: {required: true, technology: iceberg}")
    def plan(first: Option[CatalogIdentity], second: Option[CatalogIdentity]) =
      com.invaract.ir.Write(
        DatasetRef("gold/out"),
        com.invaract.ir.Union(List(Read(DatasetRef("file:/a/bronze/src"), catalog = first), Read(DatasetRef("s3://b/bronze/src"), catalog = second)))
      )
    val iceberg = Some(CatalogIdentity(technology = Some("iceberg")))
    val hive = Some(CatalogIdentity(technology = Some("hive")))
    val okFirst = verifyOnSpark(contract, plan(iceberg, hive), Nil, idOnly)
    assert(!okFirst.violations.exists(v => v.violationType == ViolationType.InputCatalogMismatch || v.violationType == ViolationType.MissingInputCatalogRegistration), okFirst.violations.toString)
    val badFirst = verifyOnSpark(contract, plan(hive, iceberg), Nil, idOnly)
    assert(badFirst.violations.exists(_.violationType == ViolationType.InputCatalogMismatch), badFirst.violations.toString)
    val noneFirst = verifyOnSpark(contract, plan(None, iceberg), Nil, idOnly)
    assert(noneFirst.violations.exists(_.violationType == ViolationType.MissingInputCatalogRegistration), noneFirst.violations.toString)
  }

  test("verify: an unmatched multi-output write keeps every input in scope, so its MISSING_INPUT remediation does not point at derivedFrom") {
    val contract = ContractParser.parse(
      """id: unmatched
        |version: "1.0.0"
        |inputs:
        |  - name: a
        |    location: bronze/a
        |    schema: {fields: [{name: id, type: integer}]}
        |outputs:
        |  - name: x
        |    location: gold/x
        |    schema: {fields: [{name: id, type: integer}]}
        |  - name: y
        |    location: gold/y
        |    schema: {fields: [{name: id, type: integer}]}
        |""".stripMargin
    )
    val plan = com.invaract.ir.Write(DatasetRef("gold/elsewhere"), Read(DatasetRef("bronze/other")))
    val result = verifyOnSpark(contract, plan, Nil, idOnly)
    val missing = result.violations.find(_.violationType == ViolationType.MissingInput).get
    assert(!missing.remediation.contains("derivedFrom"), missing.remediation)
    // while a write that DOES land on an output without derivedFrom gets the nudge:
    val matched = verifyOnSpark(contract, com.invaract.ir.Write(DatasetRef("gold/x"), Read(DatasetRef("bronze/other"))), Nil, idOnly)
    assert(matched.violations.find(_.violationType == ViolationType.MissingInput).get.remediation.contains("derivedFrom"))
  }

  test("OUTPUT_LOCATION_MISMATCH wording: one declared output names it; several name every candidate") {
    val single = verifyOnSpark(
      singleOutputContract(),
      com.invaract.ir.Write(DatasetRef("warehouse/typo.parquet"), readOf("raw.source")),
      Nil,
      new StructType().add("id", IntegerType, nullable = false).add("total", IntegerType)
    ).violations.find(_.violationType == ViolationType.OutputLocationMismatch).get
    assert(single.message == "contract declares output location 'warehouse/only.parquet' but the plan writes to 'warehouse/typo.parquet'")
    assert(single.remediation.startsWith("Write to 'warehouse/only.parquet' instead"))
    assert(single.expected.contains("warehouse/only.parquet") && single.actual.contains("warehouse/typo.parquet"))

    val multi = verifyOnSpark(
      twoOutputContract(),
      com.invaract.ir.Write(DatasetRef("warehouse/typo.parquet"), readOf("raw.source")),
      Nil,
      new StructType().add("id", IntegerType)
    ).violations.find(_.violationType == ViolationType.OutputLocationMismatch).get
    assert(multi.message.startsWith("the plan writes to 'warehouse/typo.parquet', which does not match any of the contract's 2 declared output locations (warehouse/silver.parquet, warehouse/gold.parquet)"))
    assert(multi.remediation.startsWith("Write to one of the contract's declared output locations (warehouse/silver.parquet, warehouse/gold.parquet)"))
    assert(multi.expected.contains("warehouse/silver.parquet, warehouse/gold.parquet"))
  }

  test("matchesAny: true when any qualifier matches the declared location, false when none does or there are none") {
    assert(StructuralVerifier.matchesAny("bronze/src", Set("s3://b/other", "file:/x/bronze/src")))
    assert(!StructuralVerifier.matchesAny("bronze/src", Set("s3://b/other", "file:/x/bronze/src2")))
    assert(!StructuralVerifier.matchesAny("bronze/src", Set.empty[String]))
  }
}
