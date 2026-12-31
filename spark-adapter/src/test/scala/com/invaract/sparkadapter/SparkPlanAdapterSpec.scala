// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.ir._

import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.connector.catalog.{Table => V2Table, TableCapability}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.{Seconds, Span}

import java.nio.file.{Files, Path}

class SparkPlanAdapterSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private var inputCsv: Path = _
  private var outputDir: Path = _

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("SparkPlanAdapterSpec")
      // Delta's session extension/catalog only activate for `.format("delta")`
      // usage - confirmed harmless to every other test in this suite by the
      // full suite still passing with this enabled (see docs/SPARK_ADAPTER.md's
      // "Delta Lake support" section for how this was investigated).
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      // See ContractEnforcementRuleSpec's beforeAll for why - Spark's
      // default (200) is wasted overhead against these tiny fixtures,
      // and this suite's own join/aggregate/window translation tests
      // shuffle too.
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    outputDir = Files.createTempDirectory("invaract-spark-adapter-test")
    inputCsv = outputDir.resolve("sample.csv")
    Files.write(
      inputCsv,
      "id,value\n1,10\n2,20\n3,30\n4,40\n".getBytes("UTF-8")
    )
  }

  override def afterAll(): Unit = {
    spark.stop()
  }

  private def readSample() =
    spark.read.option("header", "true").option("inferSchema", "true").csv(inputCsv.toString)

  test("translates a bare Read from a CSV relation") {
    val df = readSample()
    val result = SparkPlanAdapter.translate(df.queryExecution.analyzed)

    result.plan match {
      case Read(DatasetRef(location), None, _) => assert(location.contains("sample.csv"))
      case other                            => fail(s"expected a bare Read, got $other")
    }
    assert(result.diagnostics.isEmpty)
  }

  test("an aggregate's name does not depend on the machine's language") {
    // Under a Turkish default locale "min".toUpperCase is "M\u0130N", a name nothing downstream recognises.
    val analyzed = readSample().groupBy("id").agg(min("value").as("smallest")).queryExecution.analyzed
    val before = java.util.Locale.getDefault
    java.util.Locale.setDefault(new java.util.Locale("tr", "TR"))
    val result =
      try {
        assert("min".toUpperCase != "MIN", "the default locale in force is not one that shows the difference")
        SparkPlanAdapter.translate(analyzed)
      } finally java.util.Locale.setDefault(before)
    result.plan match {
      case Aggregate(_, _, List(_, NamedExpr("smallest", AggregateCall(function, _, _)))) => assert(function == "MIN")
      case other                                                                          => fail(s"expected an Aggregate, got $other")
    }
  }

  test("translates the worked example: GROUP BY with a passthrough column and a SUM aggregate") {
    val df = readSample()
    val agg = df.groupBy("id").agg(sum("value").as("lifetime_value"))

    val result = SparkPlanAdapter.translateAsWrite(agg.queryExecution.analyzed, DatasetRef("gold.customer_orders"))

    val lineage = Lineage.trace(result.plan)
    val idLineage = lineage.find(_.output.name == "id").get
    assert(!idLineage.aggregated)
    assert(idLineage.sources.exists(_.name == "id"))

    val lifetimeValue = lineage.find(_.output.name == "lifetime_value").get
    assert(lifetimeValue.aggregated)
    assert(lifetimeValue.sources.exists(_.name == "value"))

    result.plan match {
      case Write(DatasetRef("gold.customer_orders"), Aggregate(Read(_, None, _), List(ColumnReference(_)), aggregates), format, saveMode, _) =>
        assert(aggregates.map(_.name) == List("id", "lifetime_value"))
        // translateAsWrite wraps a bare (never actually written) plan as a
        // Write for convenience — there's no real format or save mode to
        // report.
        assert(format.isEmpty)
        assert(saveMode.isEmpty)
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
  }

  test("translates Filter and Cast, preserving the target type as an explicit Cast node") {
    val df = readSample()
    val filtered = df.filter(col("value") > 20).withColumn("value_d", col("value").cast("double"))

    val result = SparkPlanAdapter.translate(filtered.queryExecution.analyzed)

    result.plan match {
      case Project(Filter(_, condition), columns) =>
        assert(condition.references.exists(_.name == "value"))
        condition match {
          case Comparison(">", ColumnReference(ColumnRef("value", _, _)), Literal(20, "integer")) => // expected
          case other => fail(s"unexpected filter condition translation: $other")
        }
        val castExpr = columns.find(_.name == "value_d").get.expr
        castExpr match {
          case Cast(ColumnReference(ColumnRef("value", _, _)), "double", _) => // expected
          case other => fail(s"unexpected cast translation: $other")
        }
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty)
  }

  test("translates a self-join, preserving each side's alias for lineage disambiguation") {
    val left = readSample().as("cur")
    val right = readSample().as("arch")
    val joined = left.join(right, left("id") === right("id"), "inner").select(left("value").as("cur_value"))

    val result = SparkPlanAdapter.translate(joined.queryExecution.analyzed)

    result.plan match {
      case Project(Join(Read(_, Some("cur"), _), Read(_, Some("arch"), _), JoinType.Inner, Some(_)), _) => // expected
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
  }

  test("translates Union, one branch per input DataFrame") {
    val a = readSample().select("id", "value")
    val b = readSample().select("id", "value")
    val union = a.union(b)

    val result = SparkPlanAdapter.translate(union.queryExecution.analyzed)

    result.plan match {
      case Union(children) => assert(children.size == 2)
      case other            => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
  }

  test("translates a windowed aggregate, hoisting partition/order to the plan node") {
    val df = readSample()
    val spec = Window.partitionBy("id").orderBy("value")
    val windowed = df.withColumn("running_total", sum("value").over(spec))

    val result = SparkPlanAdapter.translate(windowed.queryExecution.analyzed)

    // Spark's analyzer wraps the Window node in one or more outer Projects
    // that just reselect [id, value, running_total] — real structure, not
    // an adapter artifact, so the test searches for it rather than
    // asserting an exact nesting depth that's an analyzer implementation
    // detail.
    def findWindow(plan: Plan): Option[com.invaract.ir.Window] = plan match {
      case w: com.invaract.ir.Window => Some(w)
      case other                     => other.children.flatMap(findWindow).headOption
    }

    val window = findWindow(result.plan).getOrElse(fail(s"no Window node found in ${PlanPrinter.render(result.plan)}"))
    assert(window.partitionBy.nonEmpty)
    assert(window.orderBy.nonEmpty)
    val runningTotal = window.windowExprs.find(_.name == "running_total").get.expr
    assert(runningTotal.isInstanceOf[AggregateCall])
  }

  // Confirmed empirically, not assumed: a `ScalaUDF` registered via
  // `spark.udf.register` DOES carry its registered name (`triple`) —
  // udfNameOf's reflection finds it — but Spark's analyzer also wraps the
  // call in a null-propagation CASE WHEN (`IF(value IS NULL, NULL,
  // triple(KNOWNNOTNULL(value)))`) whenever the UDF's declared parameter
  // type is a Scala value type (`Int`, here) that can't itself represent
  // SQL NULL. This is exactly the "expression Catalyst rewrites/resolves
  // differently from its source form" case: `df.selectExpr("triple(value)
  // as tripled")` reads like a bare function call, but the analyzed plan
  // is a Conditional wrapping the UDF wrapping a KNOWNNOTNULL Function —
  // and the translator must preserve that real structure, not the
  // surface syntax.
  test("translates a registered UDF as an explicit UDF node, preserving its name, dependency, and Spark's own null-check rewrite") {
    spark.udf.register("triple", (x: Int) => x * 3)
    val df = readSample()
    val withUdf = df.selectExpr("id", "triple(value) as tripled")

    val result = SparkPlanAdapter.translate(withUdf.queryExecution.analyzed)

    assert(result.diagnostics.exists(_.nodeType.contains("UDF")))
    result.plan match {
      case Project(_, columns) =>
        columns.find(_.name == "tripled").get.expr match {
          case Conditional(
                List((Function("ISNULL", List(ColumnReference(ColumnRef("value", _, _)))), Literal(null, _))),
                Some(UDF(Some("triple"), List(Function("KNOWNNOTNULL", List(ColumnReference(ColumnRef("value", _, _))))), Some(engineType), _))
              ) =>
            assert(engineType.contains("UDF"), s"expected an engineType naming the UDF implementation, got $engineType")
          case other => fail(s"expected Spark's real null-check-wrapped UDF shape, got $other")
        }
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
  }

  // Confirmed empirically: `age` (a Long from spark.range) reaching a UDF
  // declaring an `Int` parameter is coerced by Spark's analyzer with an
  // implicit Cast BEFORE the UDF call — another real rewrite (distinct
  // from the null-check above) this IR must preserve rather than assume
  // away, per the same "Catalyst rewrites the expression" requirement.
  test("translates a DataFrame-API UDF, preserving multiple declared dependencies and an implicit argument Cast, even though its body is opaque") {
    val riskUdf = udf((age: Int, balance: Double) => if (age > 60) balance * 0.1 else balance * 0.05).withName("calculateRisk")
    val df = spark.range(1).toDF("age").withColumn("balance", lit(100.0))
    val withUdf = df.select(col("age"), col("balance"), riskUdf(col("age"), col("balance")).as("risk"))

    val result = SparkPlanAdapter.translate(withUdf.queryExecution.analyzed)

    result.plan match {
      case Project(_, columns) =>
        columns.find(_.name == "risk").get.expr match {
          // a cast carries Spark's own type name (DataType.catalogString): `int`, `decimal(18,2)`
          case UDF(Some("calculateRisk"), List(Cast(ColumnReference(ColumnRef("age", _, _)), "int", _), ColumnReference(ColumnRef("balance", _, _))), _, _) =>
          // expected: name and both dependencies preserved (one wrapped in
          // Spark's own real implicit Cast), even though the UDF's actual
          // risk-scoring logic is opaque to this IR
          case other => fail(s"expected a named UDF over both its declared arguments, got $other")
        }
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.exists(d => d.nodeType.contains("UDF") && d.message.contains("opaque")))
  }

  // `udfNameOf`'s filter excludes Spark's own generic non-identifiers
  // ("UDF", the ScalaUDF default when no name was ever assigned; and
  // "<lambda>") from being treated as a real name — real Spark UDF
  // registration essentially never actually surfaces the literal string
  // "UDF" via reflection (an unnamed UDF's `udfName` is `None`, not
  // `Some("UDF")`, so the exclusion is defense-in-depth against a value
  // this module has never observed in practice) — so this constructs a
  // `ScalaUDF` directly with that value forced, to prove the exclusion
  // logic itself is correct rather than merely untriggered.
  test("a UDF whose reflected name is Spark's own generic placeholder ('UDF' or '<lambda>') is treated as unnamed, not a real identifier") {
    import org.apache.spark.sql.catalyst.expressions.{Literal => CatalystLiteral, ScalaUDF}
    import org.apache.spark.sql.types.IntegerType

    val arg = CatalystLiteral(1)

    def udfNamed(name: Option[String]) =
      ScalaUDF((x: Int) => x, IntegerType, Seq(arg), Nil, None, name, nullable = true, udfDeterministic = true)

    SparkPlanAdapter.translateExprStandalone(udfNamed(Some("UDF"))) match {
      case UDF(None, _, _, _) => // expected: the generic placeholder is not a real name
      case other             => fail(s"expected 'UDF' to be treated as no real name, got $other")
    }
    SparkPlanAdapter.translateExprStandalone(udfNamed(Some("<lambda>"))) match {
      case UDF(None, _, _, _) => // expected
      case other             => fail(s"expected '<lambda>' to be treated as no real name, got $other")
    }
    SparkPlanAdapter.translateExprStandalone(udfNamed(Some("realName"))) match {
      case UDF(Some("realName"), _, _, _) => // expected: a genuine name still passes through
      case other                         => fail(s"expected a real name to pass through, got $other")
    }
  }

  test("falls back to UnknownPlan with a diagnostic for a plan node with no translation, instead of throwing") {
    val df = readSample()
    // a plan node of the conformance adapter's own, which no translation case knows
    val result = SparkPlanAdapter.translate(OpaqueStep(df.queryExecution.analyzed))

    assert(result.diagnostics.nonEmpty)
    val unknownNode = {
      def find(plan: Plan): Option[UnknownPlan] = plan match {
        case u: UnknownPlan => Some(u)
        case other           => other.children.flatMap(find).headOption
      }
      find(result.plan)
    }
    val unknown = unknownNode.getOrElse(fail(s"expected an UnknownPlan node somewhere in ${PlanPrinter.render(result.plan)}"))
    assert(unknown.sourceType.nonEmpty, "UnknownPlan should carry the Catalyst class name as sourceType")
  }

  test("translates a real .checkpoint() boundary as an UnknownPlan naming LogicalRDD, with a diagnostic explaining why") {
    val checkpointDir = Files.createTempDirectory("invaract-spark-adapter-checkpoint")
    spark.sparkContext.setCheckpointDir(checkpointDir.toString)
    // .checkpoint() eagerly rebuilds the returned Dataset's own analyzed
    // plan as a LogicalRDD immediately - unlike .cache() below, this
    // reaches .queryExecution.analyzed directly, with no separate
    // substitution step needed (see SparkPlanAdapter's own
    // InMemoryRelation/LogicalRDD doc, confirmed against a real captured
    // ContractEnforcementRule-checked plan in ContractEnforcementRuleSpec).
    val checkpointed = readSample().checkpoint()

    val result = SparkPlanAdapter.translate(checkpointed.queryExecution.analyzed)

    result.plan match {
      case UnknownPlan(_, "LogicalRDD", _) => succeed
      case other                           => fail(s"expected a LogicalRDD-sourced UnknownPlan, got ${PlanPrinter.render(result.plan)}")
    }
    assert(result.diagnostics.exists(_.message.toLowerCase.contains("checkpoint")), s"expected a checkpoint-mentioning diagnostic, got ${result.diagnostics}")
  }

  test("a plan node with no translation is described by its kind and column count, never by Spark's rendering of it") {
    // Spark renders a Range as "Range (0, 987654, step=1, splits=...)": the values a job works with
    def opaqueIn(p: com.invaract.ir.Plan): List[UnknownPlan] =
      (p match { case u: UnknownPlan => List(u); case _ => Nil }) ++ p.children.flatMap(opaqueIn)
    val opaque = opaqueIn(SparkPlanAdapter.translate(spark.range(0, 987654).toDF("n").queryExecution.analyzed).plan)
    assert(opaque.map(u => u.sourceType -> u.description) == List("Range" -> "Range (1 column(s))"), opaque)
  }

  test("only a genuinely checkpointed LogicalRDD is a lineage boundary: local checkpoints are, RDD-backed and lazy-unmaterialized ones are not") {
    spark.sparkContext.setCheckpointDir(Files.createTempDirectory("invaract-spark-adapter-checkpoint-kinds").toString)
    def sourceTypeOf(df: org.apache.spark.sql.DataFrame): String = SparkPlanAdapter.translate(df.queryExecution.analyzed).plan match {
      case UnknownPlan(_, sourceType, _) => sourceType
      case other                          => fail(s"expected an UnknownPlan, got ${PlanPrinter.render(other)}")
    }
    val rdd = spark.sparkContext.parallelize(Seq(org.apache.spark.sql.Row(1L)))
    val schema = org.apache.spark.sql.types.StructType(Seq(org.apache.spark.sql.types.StructField("id", org.apache.spark.sql.types.LongType)))

    assert(sourceTypeOf(spark.range(3).checkpoint(true).toDF()) == "LogicalRDD")
    assert(sourceTypeOf(spark.range(3).localCheckpoint(true).toDF()) == "LogicalRDD")
    // no lineage to hide: the RDD IS the source
    assert(sourceTypeOf(spark.createDataFrame(rdd, schema)) == "RDDRelation")
    // not yet materialized -> not yet checkpointed: the conservative (blocking) reading
    assert(sourceTypeOf(spark.range(3).checkpoint(false).toDF()) == "RDDRelation")
  }

  test("translates a real, cache-substituted relation as an UnknownPlan naming InMemoryRelation, with a diagnostic explaining why") {
    // Unlike .checkpoint() above, a bare .cache() does NOT change what
    // .queryExecution.analyzed reports for a later query - Spark only
    // substitutes InMemoryRelation in via QueryExecution.withCachedData,
    // confirmed to run strictly after checkAnalysis (where
    // ContractEnforcementRule's own check rule fires - see
    // ContractEnforcementRuleSpec's real .cache() case, which shows the
    // checked plan still contains the *original* relation, not
    // InMemoryRelation). This test exercises SparkPlanAdapter.translate
    // directly against a real, genuinely-substituted plan the way another
    // caller (or a future one) could still hand it one - not via
    // ContractEnforcementRule, which never does for a bare .cache().
    val cached = readSample().cache()
    cached.count() // force real materialization, not just plan-level registration
    val downstream = cached.select(col("id"))
    val substituted = downstream.queryExecution.withCachedData

    val result = SparkPlanAdapter.translate(substituted)

    def findUnknown(plan: Plan): Option[UnknownPlan] = plan match {
      case u: UnknownPlan => Some(u)
      case other          => other.children.flatMap(findUnknown).headOption
    }
    val unknown = findUnknown(result.plan).getOrElse(fail(s"expected an InMemoryRelation-sourced UnknownPlan, got ${PlanPrinter.render(result.plan)}"))
    assert(unknown.sourceType == "InMemoryRelation")
    assert(result.diagnostics.exists(_.message.toLowerCase.contains("cache")), s"expected a cache-mentioning diagnostic, got ${result.diagnostics}")
  }

  test("translates Sort, capturing direction and null ordering") {
    val df = readSample()
    val sorted = df.orderBy(col("value").desc_nulls_last)

    val result = SparkPlanAdapter.translate(sorted.queryExecution.analyzed)

    // As with the windowed-aggregate test above, the analyzer may wrap the
    // Sort in an outer Project — search for it rather than assuming exact
    // nesting depth.
    def findSort(plan: Plan): Option[Sort] = plan match {
      case s: Sort => Some(s)
      case other    => other.children.flatMap(findSort).headOption
    }

    val sort = findSort(result.plan).getOrElse(fail(s"no Sort node found in ${PlanPrinter.render(result.plan)}"))
    sort.order match {
      case List(SortOrder(ColumnReference(ColumnRef("value", _, _)), ascending, nullsFirst)) =>
        assert(!ascending, "desc_nulls_last should translate to ascending = false")
        assert(!nullsFirst, "desc_nulls_last should translate to nullsFirst = false")
      case other => fail(s"unexpected sort order: $other")
    }
  }

  test("translates every join type Spark supports") {
    val left = readSample().as("l")
    val right = readSample().as("r")

    def findJoin(plan: Plan): Option[Join] = plan match {
      case j: Join => Some(j)
      case other    => other.children.flatMap(findJoin).headOption
    }

    val namedJoins = Seq(
      "left_outer"  -> JoinType.LeftOuter,
      "right_outer" -> JoinType.RightOuter,
      "full_outer"  -> JoinType.FullOuter,
      "leftsemi"    -> JoinType.LeftSemi,
      "leftanti"    -> JoinType.LeftAnti
    )
    namedJoins.foreach { case (sparkName, expected) =>
      val joined = left.join(right, left("id") === right("id"), sparkName)
      val result = SparkPlanAdapter.translate(joined.queryExecution.analyzed)
      val join = findJoin(result.plan).getOrElse(fail(s"no Join node found for '$sparkName' in ${PlanPrinter.render(result.plan)}"))
      assert(join.joinType == expected, s"expected $expected for '$sparkName', got ${join.joinType}")
    }

    // Cross join has its own DataFrame method (no join condition).
    val crossed = left.crossJoin(right)
    val crossResult = SparkPlanAdapter.translate(crossed.queryExecution.analyzed)
    val crossJoin = findJoin(crossResult.plan).getOrElse(fail(s"no Join node found for cross join in ${PlanPrinter.render(crossResult.plan)}"))
    assert(crossJoin.joinType == JoinType.Cross)
  }

  test("translates a multi-way join chain, recursing through nested Join nodes") {
    val a = readSample().as("a")
    val b = readSample().as("b")
    val c = readSample().as("c")
    val chained = a.join(b, a("id") === b("id")).join(c, a("id") === c("id"))

    val result = SparkPlanAdapter.translate(chained.queryExecution.analyzed)

    def countJoins(plan: Plan): Int = plan match {
      case j: Join => 1 + countJoins(j.left) + countJoins(j.right)
      case other     => other.children.map(countJoins).sum
    }
    assert(countJoins(result.plan) == 2, s"expected 2 Join nodes in ${PlanPrinter.render(result.plan)}")
  }

  test("translates COUNT, AVG, MIN, MAX, and COUNT(DISTINCT ...) aggregates") {
    val df = readSample()
    val agg = df.groupBy("id").agg(
      count("value").as("cnt"),
      countDistinct("value").as("cnt_distinct"),
      avg("value").as("avg_value"),
      min("value").as("min_value"),
      max("value").as("max_value")
    )

    val result = SparkPlanAdapter.translate(agg.queryExecution.analyzed)

    result.plan match {
      case Aggregate(_, _, aggregates) =>
        val byName = aggregates.map(a => a.name -> a.expr).toMap
        assert(byName("cnt").isInstanceOf[AggregateCall])
        assert(byName("cnt").asInstanceOf[AggregateCall].function == "COUNT")
        assert(!byName("cnt").asInstanceOf[AggregateCall].distinct)
        assert(byName("cnt_distinct").asInstanceOf[AggregateCall].function == "COUNT")
        assert(byName("cnt_distinct").asInstanceOf[AggregateCall].distinct)
        assert(byName("avg_value").asInstanceOf[AggregateCall].function == "AVG")
        assert(byName("min_value").asInstanceOf[AggregateCall].function == "MIN")
        assert(byName("max_value").asInstanceOf[AggregateCall].function == "MAX")
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
  }

  test("wraps a multi-argument aggregate (corr) in an ARGS(...) function call with a diagnostic") {
    val df = readSample()
    val agg = df.groupBy("id").agg(corr(col("value"), col("value")).as("correlation"))

    val result = SparkPlanAdapter.translate(agg.queryExecution.analyzed)

    result.plan match {
      case Aggregate(_, _, aggregates) =>
        aggregates.find(_.name == "correlation").get.expr match {
          case AggregateCall(_, Function("ARGS", args), _) => assert(args.size == 2)
          case other                                        => fail(s"unexpected multi-arg aggregate translation: $other")
        }
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.nonEmpty, "a multi-argument aggregate should be flagged, not silently narrowed")
  }

  test("translates CASE WHEN as an explicit Conditional, and IS NULL via the generic expression fallback, with no diagnostic needed") {
    val df = readSample()
    // A single select(), not chained withColumn() calls: chaining nests a
    // second Project atop the first, and the outer one just re-references
    // "bucket" as a plain column — the computation itself lives one level
    // down, which the test isn't asserting about here.
    val withCase = df.select(
      col("id"),
      col("value"),
      when(col("value") > 20, lit("high")).otherwise(lit("low")).as("bucket"),
      col("value").isNull.as("value_is_null")
    )

    val result = SparkPlanAdapter.translate(withCase.queryExecution.analyzed)

    result.plan match {
      case Project(_, columns) =>
        val bucket = columns.find(_.name == "bucket").get.expr
        bucket match {
          case Conditional(List((Comparison(">", ColumnReference(ColumnRef("value", _, _)), Literal(20, "integer")), Literal("high", "string"))), Some(Literal("low", "string"))) =>
          // expected
          case other => fail(s"unexpected CASE WHEN translation: $other")
        }

        columns.find(_.name == "value_is_null").get.expr match {
          case Function("ISNULL", List(ColumnReference(ColumnRef("value", _, _)))) => // expected
          case other                                                                 => fail(s"unexpected IS NULL translation: $other")
        }
      case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty, "CASE WHEN and IS NULL are both fully understood — neither should need a diagnostic")
  }

  // Confirmed empirically: `.limit(n)` analyzes to a GlobalLimit wrapping a
  // LocalLimit sharing the same literal (per-partition cap, then a global
  // re-cap on the merged result) — translated as a single ir.Limit, not
  // two, and not transparently dropped: a row cap is part of a
  // transformation's observable semantics, so this IR represents it
  // explicitly rather than silently discarding it the way an earlier
  // version of this translator did.
  test("translates .limit(n) as an explicit Limit node wrapping the underlying plan") {
    val df = readSample()
    val limited = df.limit(2)

    val result = SparkPlanAdapter.translate(limited.queryExecution.analyzed)

    result.plan match {
      case Limit(Read(DatasetRef(location), None, _), 2, 0) => assert(location.contains("sample.csv"))
      case other => fail(s"expected an explicit Limit(2) node, got ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty)
  }

  test("translates .distinct() as what Spark's optimizer makes of it: a grouping by every column, each passed through") {
    val deduped = readSample().select("id", "value").distinct()
    val result = SparkPlanAdapter.translate(deduped.queryExecution.analyzed)
    result.plan match {
      case Aggregate(Project(Read(DatasetRef(location), None, _), _), groupBy, aggregates) =>
        assert(location.contains("sample.csv"))
        assert(groupBy.map { case ColumnReference(r) => r.name; case other => other.toString } == List("id", "value"))
        assert(aggregates.map(_.name) == List("id", "value"))
        assert(aggregates.forall(_.expr.isInstanceOf[ColumnReference]), "every column is a key: none is aggregated")
      case other => fail(s"expected an Aggregate, got ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty)
  }

  test("translates .dropDuplicates(keys): grouped by the keys, every other column its group's FIRST value") {
    val result = SparkPlanAdapter.translate(readSample().select("id", "value").dropDuplicates("id").queryExecution.analyzed)
    result.plan match {
      case Aggregate(_, List(ColumnReference(key)), List(NamedExpr("id", ColumnReference(_)), NamedExpr("value", AggregateCall("FIRST", ColumnReference(v), false)))) =>
        assert(key.name == "id" && v.name == "value")
      case other => fail(s"expected a grouping by id, got ${PlanPrinter.render(other)}")
    }
    val lineage = Lineage.trace(result.plan)
    assert(lineage.find(_.output.name == "value").exists(_.aggregations.map(_.function) == Set("FIRST")))
    assert(lineage.find(_.output.name == "id").exists(!_.aggregated))
  }

  test("translates SQL SELECT DISTINCT (Distinct) as the same grouping, where it had no translation before") {
    readSample().createOrReplaceTempView("plan_adapter_distinct")
    val result = SparkPlanAdapter.translate(spark.sql("SELECT DISTINCT value FROM plan_adapter_distinct").queryExecution.analyzed)
    result.plan match {
      case Aggregate(_, List(ColumnReference(key)), List(NamedExpr("value", ColumnReference(_)))) => assert(key.name == "value")
      case other => fail(s"expected an Aggregate, got ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty, "no UnknownPlan for Distinct any more")
  }

  test("translates explode as a Generate: the generator, its output's name, outer or not; the input's columns pass through") {
    val df = readSample()
    val result = SparkPlanAdapter.translate(df.select(col("id"), explode(array(col("value"), col("value"))).as("v")).queryExecution.analyzed)
    result.plan match {
      case Project(Generate(_, Function(name, List(_)), List("v"), false), columns) =>
        assert(name.equalsIgnoreCase("explode") && columns.map(_.name) == List("id", "v"))
      case other => fail(s"expected a Project over a Generate, got ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty)
    val outer = SparkPlanAdapter.translate(df.select(col("id"), explode_outer(array(col("value"))).as("v")).queryExecution.analyzed)
    assert(outer.plan match { case Project(g: Generate, _) => g.outer; case _ => false })
    val v = Lineage.trace(result.plan).find(_.output.name == "v").get
    assert(v.sources.map(_.name) == Set("value") && v.derivation == DerivationKind.Computed)
  }

  test("translates a rollup's Expand: one projection per grouping set, its output names; the aggregate above traces through") {
    val result = SparkPlanAdapter.translate(readSample().rollup("id").agg(sum("value").as("total")).queryExecution.analyzed)
    def expandOf(p: Plan): Option[Expand] = p match { case e: Expand => Some(e); case other => other.children.flatMap(expandOf).headOption }
    val expand = expandOf(result.plan).getOrElse(fail(s"expected an Expand in ${PlanPrinter.render(result.plan)}"))
    assert(expand.projections.size == 2, "rollup(id): (id) and ()")
    assert(expand.projections.forall(_.size == expand.outputs.size))
    assert(expand.outputs.contains("id") && expand.outputs.contains("spark_grouping_id"))
    val total = Lineage.trace(result.plan).find(_.output.name == "total").get
    assert(total.sources.map(_.name) == Set("value") && total.aggregated)
    assert(result.diagnostics.isEmpty)
  }

  test("an RDD-backed relation keeps its opaque node, with a read of each directory its files came from; a parallelized one none") {
    val fromFiles = readSample()
    val rddBacked = spark.createDataFrame(fromFiles.rdd, fromFiles.schema)
    val result = SparkPlanAdapter.translate(rddBacked.queryExecution.analyzed)
    result.plan match {
      case UnknownPlan(_, SparkPlanAdapter.RddRelationSourceType, List(Read(DatasetRef(location), None, None))) =>
        assert(location.stripSuffix("/").endsWith(inputCsv.getParent.getFileName.toString), location)
      case other => fail(s"expected an RDD relation over one read, got ${PlanPrinter.render(other)}")
    }
    assert(Lineage.trace(Write(DatasetRef("out"), result.plan)).isEmpty, "no column traced through the RDD")
    val parallelized = spark.createDataFrame(spark.sparkContext.parallelize(Seq(org.apache.spark.sql.Row(1L))), StructType(Seq(StructField("id", LongType))))
    assert(SparkPlanAdapter.translate(parallelized.queryExecution.analyzed).plan.children.isEmpty)
    assert(SparkPlanAdapter.scannedDirectories(fromFiles.rdd, maxRdds = 0).isEmpty, "the walk stops at its bound")
    assert(SparkPlanAdapter.scannedDirectories(fromFiles.union(fromFiles).rdd).size == 1, "a directory scanned twice is one input")
  }

  test("an RDD's file scans are found within exactly as many RDDs as the walk is allowed, columns and directories alike") {
    val rdd = readSample().rdd
    // the fewest RDDs the walk must visit to reach the file scan: one fewer finds nothing
    val needed = (1 to 50).find(n => SparkPlanAdapter.scannedDirectories(rdd, maxRdds = n).nonEmpty).getOrElse(fail("no file scan within 50 RDDs"))
    assert(SparkPlanAdapter.scannedDirectories(rdd, maxRdds = needed - 1).isEmpty)
    assert(SparkPlanAdapter.scannedColumns(rdd, maxRdds = needed).map(_._1) == SparkPlanAdapter.scannedDirectories(rdd, maxRdds = needed))
    assert(SparkPlanAdapter.scannedColumns(rdd, maxRdds = needed - 1).isEmpty)
    assert(SparkPlanAdapter.scannedColumns(rdd).flatMap(_._2).toSet == Set("id", "value"))
  }

  test("a JDBC query's tables: each table it names, once, in order, a WITH clause's own names and unparseable SQL aside") {
    import SparkPlanAdapter.jdbcQueryTables
    assert(jdbcQueryTables("select o.id from public.orders o") == Some(List("public.orders")))
    assert(jdbcQueryTables("select * from a join b on a.id = b.id join a x on x.id = b.id") == Some(List("a", "b")), "each once")
    assert(jdbcQueryTables("select id from a where id in (select id from b)") == Some(List("a", "b")), "a subquery's table")
    assert(jdbcQueryTables("with Big as (select * from orders) select * from big join customers c on big.id = c.id") ==
      Some(List("customers", "orders")), "a WITH clause's name, in any case, is no table; the tables inside it are")
    assert(jdbcQueryTables("with orders as (select * from raw) select * from sales.orders") == Some(List("sales.orders", "raw")),
      "a qualified name is a table, even where a WITH clause has its last part")
    assert(jdbcQueryTables("""select b."id" from "public"."orders" b where b."id" > 1""") == Some(List("public.orders")),
      "identifiers in double quotes, as PostgreSQL and Oracle write them")
    assert(jdbcQueryTables("select `id` from sales.orders where status = \"paid\"") == Some(List("sales.orders")),
      "a string in double quotes, where only Spark's default dialect reads it")
    assert(jdbcQueryTables("select * from events where day > current_date - interval \"1\" day") == Some(List("events")),
      "SQL only Spark's default dialect reads: with double-quoted identifiers, an interval's string is not one")
    assert(jdbcQueryTables("select 1").isEmpty, "no table")
    assert(jdbcQueryTables("selec nonsense from").isEmpty, "not SQL Spark's parser reads")
  }

  test("an IN (subquery) condition refers to the subquery's column, so the filter depends on it") {
    readSample().createOrReplaceTempView("plan_adapter_in_outer")
    readSample().createOrReplaceTempView("plan_adapter_in_inner")
    val q = spark.sql("SELECT id FROM plan_adapter_in_outer WHERE id IN (SELECT value FROM plan_adapter_in_inner)")
    val result = SparkPlanAdapter.translate(q.queryExecution.analyzed)
    def filterOf(p: Plan): Option[Filter] = p match { case f: Filter => Some(f); case other => other.children.flatMap(filterOf).headOption }
    val condition = filterOf(result.plan).getOrElse(fail(s"no Filter in ${PlanPrinter.render(result.plan)}")).condition
    val refs = condition.references.map(r => (r.name, r.qualifier))
    assert(refs.exists { case (n, q) => n.endsWith(".value") && q.exists(_.startsWith("subquery#")) }, s"$refs")
    assert(refs.exists(_._1 == "id"))
    val indirect = Lineage.traceDetailed(result.plan).indirect.filter(_.kind == IndirectKind.Filter).map(_.source.name).toSet
    assert(indirect == Set("id", "value"), "the outer id and the subquery's value")
  }

  test("translates .repartition(n), .coalesce(n), and .repartition(col) as transparent pass-throughs") {
    val df = readSample()

    def assertTransparent(transformed: org.apache.spark.sql.DataFrame, label: String): Unit = {
      val result = SparkPlanAdapter.translate(transformed.queryExecution.analyzed)
      result.plan match {
        case Read(DatasetRef(location), None, _) => assert(location.contains("sample.csv"), s"$label: unexpected location")
        case other                            => fail(s"$label: expected a transparent pass-through, got ${PlanPrinter.render(other)}")
      }
      assert(result.diagnostics.isEmpty, s"$label: should not need a diagnostic")
    }

    assertTransparent(df.repartition(4), "repartition(n)")
    assertTransparent(df.coalesce(1), "coalesce(n)")
    assertTransparent(df.repartition(col("id")), "repartition(col)")
  }

  test("reads translate the same way regardless of source file format: CSV, JSON, and Parquet") {
    val jsonPath = outputDir.resolve("sample.json")
    Files.write(
      jsonPath,
      "{\"id\":1,\"value\":10}\n{\"id\":2,\"value\":20}\n".getBytes("UTF-8")
    )
    val parquetPath = outputDir.resolve("sample_read_format_test.parquet").toString
    readSample().write.mode(SaveMode.Overwrite).parquet(parquetPath)

    val results = Seq(
      "csv"     -> SparkPlanAdapter.translate(readSample().queryExecution.analyzed),
      "json"    -> SparkPlanAdapter.translate(spark.read.json(jsonPath.toString).queryExecution.analyzed),
      "parquet" -> SparkPlanAdapter.translate(spark.read.parquet(parquetPath).queryExecution.analyzed)
    )

    results.foreach { case (format, result) =>
      result.plan match {
        case Read(DatasetRef(location), None, _) => assert(location.nonEmpty, s"$format: expected a non-empty location")
        case other                            => fail(s"$format: expected a bare Read regardless of source format, got ${PlanPrinter.render(other)}")
      }
      assert(result.diagnostics.isEmpty, s"$format: a plain relation read should not need a diagnostic")
    }

    val jsonLocation = results.find(_._1 == "json").get._2.plan.asInstanceOf[Read].dataset.location
    val parquetLocation = results.find(_._1 == "parquet").get._2.plan.asInstanceOf[Read].dataset.location
    assert(jsonLocation.contains("sample.json"))
    assert(parquetLocation.contains("sample_read_format_test.parquet"))
  }

  // Previously a KNOWN GAP (see ROADMAP.md Phase 1c): a JDBCRelation fell
  // through to locationOf's generic catalogTable/.toString fallback (the
  // same lower-fidelity path a HadoopFsRelation only takes when it can't
  // determine a root path), and translatePlan's LogicalRelation case
  // treated that fallback as diagnostic-worthy for every JDBC read, even
  // though JDBCRelation always carries a precise url/table identity of its
  // own. locationOf now special-cases JDBCRelation directly.
  test("translates a JDBC read with a precise location, not the generic relation fallback") {
    val jdbcUrl = s"jdbc:h2:mem:invaract_test_${System.nanoTime()};DB_CLOSE_DELAY=-1"
    val conn = java.sql.DriverManager.getConnection(jdbcUrl)
    try {
      val stmt = conn.createStatement()
      stmt.execute("CREATE TABLE orders(id INT, amount INT)")
      stmt.execute("INSERT INTO orders VALUES (1, 10), (2, 20)")
      stmt.close()

      val df = spark.read
        .format("jdbc")
        .option("url", jdbcUrl)
        .option("dbtable", "orders")
        .option("driver", "org.h2.Driver")
        .load()

      val result = SparkPlanAdapter.translate(df.queryExecution.analyzed)

      result.plan match {
        case Read(DatasetRef(location), None, _) =>
          assert(location.contains(jdbcUrl), s"expected the JDBC url in the location, got '$location'")
          assert(location.contains("ORDERS") || location.contains("orders"), s"expected the table name in the location, got '$location'")
        case other => fail(s"expected a bare Read, got ${PlanPrinter.render(other)}")
      }
      // The whole point of the fix: a JDBC read is precise enough that it
      // shouldn't be flagged as having used the generic fallback.
      assert(result.diagnostics.isEmpty, s"a JDBC read should not need a fallback diagnostic: ${result.diagnostics}")
    } finally {
      conn.close()
    }
  }

  // A minimal, directly-constructed `Table` (no real catalog/session
  // needed - `Table.properties()` has an empty-map default, so this
  // implements only the interface's other two abstract methods) with no
  // `"location"` property - the batch DataSourceV2Relation counterpart to
  // StreamingRelationV2's own no-location fallback path. Confirmed via a
  // real Iceberg-enabled session elsewhere (IcebergConnectorSpec) that a
  // resolved catalog table's read finds a real location; this is the
  // other half - proving the fallback diagnostic actually fires when one
  // isn't found, not just that the happy path works.
  test("falls back to a DataSourceV2Relation's name() with a diagnostic when its Table reports no location") {
    val fakeTable = new V2Table {
      override def name(): String = "fake_v2_table"
      override def schema(): StructType = StructType(Seq(StructField("id", LongType)))
      override def capabilities(): java.util.Set[TableCapability] = java.util.Collections.emptySet()
    }
    val relation = DataSourceV2Relation.create(fakeTable, None, None)

    val result = SparkPlanAdapter.translate(relation)

    result.plan match {
      case Read(DatasetRef(location), None, _) => assert(location == "fake_v2_table")
      case other => fail(s"expected a bare Read, got ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.nonEmpty, "a Table with no location property should report a fallback diagnostic")
  }

  // Investigated empirically against a real Delta-enabled session before
  // writing this (see docs/SPARK_ADAPTER.md's "Delta Lake support"
  // section): a `.format("delta").save(path)` write does NOT go through
  // InsertIntoHadoopFsRelationCommand like Parquet/CSV/JSON above - it
  // analyzes to SaveIntoDataSourceCommand instead, the same generic
  // command any CreatableRelationProvider-based `.save(...)` write uses.
  // Before the SaveIntoDataSourceCommand case was added, this fell
  // through to Unsupported - which, per ContractEnforcementRule's "only
  // ir.Write is checked" design, meant a Delta write passed through
  // completely unverified. This test is the translation half of closing
  // that gap; ContractEnforcementRuleSpec's Delta tests are the
  // enforcement half.
  test("translates a Delta write via SaveIntoDataSourceCommand, not falling through to Unsupported") {
    val outputPath = outputDir.resolve("delta_write_test").toString
    val df = readSample()

    val listener = new SparkAdapterListener
    spark.listenerManager.register(listener)
    df.write.format("delta").mode(SaveMode.Overwrite).save(outputPath)

    val result = eventually(timeout(Span(5, Seconds))) {
      listener.lastWrite.getOrElse(fail("listener has not captured the Delta write yet"))
    }

    result.plan match {
      // The write's own columns are listed on top of the read (`withOutputProjection`), so lineage can trace them.
      case Write(DatasetRef(location), Project(Read(_, None, _), columns), format, saveMode, _) =>
        assert(columns.map(_.name) == List("id", "value"))
        assert(location.contains(outputPath), s"expected the Delta table path in the location, got '$location'")
        assert(format.contains("delta"), s"expected format 'delta' via DataSourceRegister.shortName(), got $format")
        assert(saveMode.contains("overwrite"))
      case other => fail(s"expected a Write over a projection of a Read, got ${PlanPrinter.render(other)}")
    }
    // Confirms this is a real, precise translation, not a best-effort
    // fallback that merely happens to produce a Write node.
    assert(result.diagnostics.isEmpty, s"a Delta write with a 'path' option should not need a fallback diagnostic: ${result.diagnostics}")
  }

  // Investigated empirically (see docs/SPARK_ADAPTER.md's "Fail-closed on
  // unverifiable writes" section): `.saveAsTable(...)` against a *new*
  // table analyzes to CreateDataSourceTableAsSelectCommand, a third write
  // shape distinct from both InsertIntoHadoopFsRelationCommand (existing
  // table) and SaveIntoDataSourceCommand (Delta/JDBC/... `.save()`).
  // `table.provider` gives the format directly - no DataSourceRegister
  // lookup needed here, unlike the other two cases.
  test("translates a .saveAsTable() write via CreateDataSourceTableAsSelectCommand, not falling through to Unsupported") {
    val outputPath = outputDir.resolve("save_as_table_test").toString
    val df = readSample()

    val listener = new SparkAdapterListener
    spark.listenerManager.register(listener)
    df.write.option("path", outputPath).mode(SaveMode.Overwrite).saveAsTable("spark_plan_adapter_save_as_table_test")

    val result = eventually(timeout(Span(5, Seconds))) {
      listener.lastWrite.getOrElse(fail("listener has not captured the .saveAsTable() write yet"))
    }

    result.plan match {
      case Write(DatasetRef(location), Project(Read(_, None, _), columns), format, saveMode, _) =>
        assert(columns.map(_.name) == List("id", "value"))
        // The filename only, not the full native outputPath: Spark
        // normalizes a catalog table's storage location into a
        // forward-slash file: URI regardless of platform, so on Windows
        // outputPath's backslashes would never appear in it verbatim
        // (same convention every other location assertion in this file
        // uses, e.g. `location.contains("sample.csv")`).
        assert(location.contains("save_as_table_test"), s"expected the table's path in the location, got '$location'")
        assert(format.contains("parquet"), s"expected the default 'parquet' format via table.provider, got $format")
        assert(saveMode.contains("overwrite"))
      case other => fail(s"expected a Write over a projection of a Read, got ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty, s"a .saveAsTable() write with an explicit path should not need a fallback diagnostic: ${result.diagnostics}")
  }

  // Investigated empirically before writing this (see docs/SPARK_ADAPTER.md's
  // "Delta Lake reads" section): unlike the three write shapes above, Delta
  // reads needed no new translatePlan case and no location-precision fix.
  // The relation Delta hands back for both `.load(path)` and a catalog table
  // reference is `org.apache.spark.sql.delta.DeltaLog$$anon$2` - an
  // anonymous subclass of Spark's own `HadoopFsRelation`, not a distinct
  // relation type - so the existing `case h: HadoopFsRelation =>` branches
  // in `locationOf`/`translatePlan` already match it via ordinary subtyping
  // and already extract the precise physical path. This test proves that
  // through the real translation path, not just by inspecting the relation
  // class - a precise `ir.Read` with no fallback diagnostic either way.
  test("translates a Delta read (.load(path) and a catalog table reference) with a precise location, no new case needed") {
    val df = readSample()
    val path = outputDir.resolve("delta_read_test").toString
    df.write.format("delta").mode(SaveMode.Overwrite).save(path)

    val loadResult = SparkPlanAdapter.translate(spark.read.format("delta").load(path).queryExecution.analyzed)
    loadResult.plan match {
      case Read(DatasetRef(location), None, _) =>
        // Filename only, not the full native path - see the .saveAsTable()
        // test above for why (Windows path-separator mismatch against
        // Spark's normalized file: URIs).
        assert(location.contains("delta_read_test"), s"expected the Delta table's physical path in the location, got '$location'")
      case other => fail(s"expected a bare Read, got ${PlanPrinter.render(other)}")
    }
    assert(loadResult.diagnostics.isEmpty, s".load(path) should resolve via the HadoopFsRelation branch, no fallback: ${loadResult.diagnostics}")

    // Forward slashes only when building a LOCATION clause: on Windows,
    // path's native backslashes collide with SQL string-literal escaping
    // when interpolated directly (confirmed by a real CI failure - see
    // ContractEnforcementRuleSpec's MERGE INTO fail-closed test for the
    // same fix). Spark/Hadoop accept forward-slash paths on Windows too.
    spark.sql(s"CREATE TABLE IF NOT EXISTS spark_plan_adapter_delta_read_tbl USING delta LOCATION '${path.replace('\\', '/')}'")
    val catalogResult = SparkPlanAdapter.translate(spark.table("spark_plan_adapter_delta_read_tbl").queryExecution.analyzed)
    catalogResult.plan match {
      case Read(DatasetRef(location), Some("spark_plan_adapter_delta_read_tbl"), _) =>
        assert(location.contains("delta_read_test"), s"expected the same physical path via catalogTable.storage, got '$location'")
      case other => fail(s"expected an aliased Read, got ${PlanPrinter.render(other)}")
    }
    assert(catalogResult.diagnostics.isEmpty, s"a catalog table reference should resolve via the same HadoopFsRelation branch, no fallback: ${catalogResult.diagnostics}")
  }

  // Closes the streaming-read-as-input coverage-ledger gap: neither
  // StreamingRelation (the legacy V1 path Delta itself uses) nor
  // StreamingRelationV2 (the modern DataSourceV2 path - rate, Kafka, ...)
  // was previously a recognized read shape, so a contract declaring a
  // streaming source as a required input always reported MISSING_INPUT.
  // A path-based Delta streaming source and a path-less rate one exercise
  // both branches of each case's fallback-diagnostic condition - neither
  // was reachable through this suite's other Delta streaming tests
  // (which chain a `rate` source into a Delta *sink*, wrapped in typed
  // encoding nodes this translator doesn't descend through), confirmed
  // by a real mutation-testing run finding both conditions uncovered.
  test("translates a streaming Delta read (.readStream.format(\"delta\").load(path)) with a precise location, no fallback needed") {
    val path = outputDir.resolve("streaming_read_translation_test").toString
    readSample().write.format("delta").mode(SaveMode.Overwrite).save(path)

    val result = SparkPlanAdapter.translate(spark.readStream.format("delta").load(path).queryExecution.analyzed)
    result.plan match {
      case Read(DatasetRef(location), None, _) =>
        assert(location.contains("streaming_read_translation_test"), s"expected the Delta source's physical path in the location, got '$location'")
      case other => fail(s"expected a bare Read, got ${PlanPrinter.render(other)}")
    }
    assert(result.diagnostics.isEmpty, s"a path-based streaming Delta read shouldn't need a fallback diagnostic: ${result.diagnostics}")
  }

  test("translates a streaming rate read (no path option) via the fallback branch, with a diagnostic naming the source") {
    val result = SparkPlanAdapter.translate(spark.readStream.format("rate").load().queryExecution.analyzed)
    result.plan match {
      case Read(DatasetRef(location), None, _) =>
        assert(location == "rate", s"expected the source name as a best-effort location for a source with no physical location, got '$location'")
      case other => fail(s"expected a bare Read, got ${PlanPrinter.render(other)}")
    }
    assert(
      result.diagnostics.exists(_.nodeType == "StreamingRelationV2"),
      s"a source with no resolvable location should report a fallback diagnostic: ${result.diagnostics}"
    )
  }

  test("end to end: a real write via spark-submit-style DataFrame.write is captured through SparkAdapterListener") {
    val listener = new SparkAdapterListener
    spark.listenerManager.register(listener)
    try {
      val df = readSample()
      val agg = df.groupBy("id").agg(sum("value").as("lifetime_value"))
      val outputPath = outputDir.resolve("customer_orders.parquet").toString
      agg.write.mode(SaveMode.Overwrite).parquet(outputPath)

      // QueryExecutionListener callbacks run on Spark's own dedicated
      // listener thread, asynchronously with respect to the action that
      // triggered them, so the result may not be visible immediately.
      val result = eventually(timeout(Span(5, Seconds))) {
        listener.lastWrite.getOrElse(fail("listener has not captured a write yet"))
      }
      result.plan match {
        case Write(DatasetRef(location), Aggregate(Read(_, None, _), _, aggregates), format, saveMode, _) =>
          assert(location.contains("customer_orders.parquet"))
          assert(aggregates.map(_.name) == List("id", "lifetime_value"))
          // A real write via spark-submit-style DataFrame.write.parquet(...)
          // — proves format and save mode capture both work on the actual
          // end-to-end path, not just a hand-built
          // InsertIntoHadoopFsRelationCommand.
          assert(format.contains("parquet"))
          assert(saveMode.contains("overwrite"))
        case other => fail(s"unexpected shape: ${PlanPrinter.render(other)}")
      }

      val lineage = Lineage.trace(result.plan)
      assert(lineage.find(_.output.name == "lifetime_value").get.aggregated)
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  // SparkAdapterListener.onSuccess gates on WriteCommandSupport.combined
  // (see that object's class doc) rather than capturing every analyzed
  // plan unconditionally - this is the other half of that guarantee: not
  // just "a write is captured" (the test above) but "a non-write action
  // is NOT captured", proving the gate actually discriminates rather than
  // always firing.
  test("SparkAdapterListener does not capture a non-write action (.count())") {
    val listener = new SparkAdapterListener
    spark.listenerManager.register(listener)
    try {
      readSample().count()
      // No write ever ran on this session/listener pairing, so lastWrite
      // must still be empty - give the async listener thread the same
      // grace period the positive test does before asserting.
      Thread.sleep(500)
      assert(listener.lastWrite.isEmpty, s"listener captured a non-write plan: ${listener.lastWrite}")
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }
}
