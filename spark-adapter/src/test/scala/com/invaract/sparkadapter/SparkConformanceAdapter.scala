// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.{Contract, LogicalSchema, LogicalType}
import com.invaract.ir
import com.invaract.testkit.{AttachedRun, ColumnSource, ConformanceAdapter, RecordingSink, RowChange, ScenarioJob, ScenarioOutcome}
import com.invaract.verification.{AdapterCapabilities, ConfigSource, ContractViolationException, VerificationOptions}

import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.functions.{count, expr, lit}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types.{DataType, StructField, StructType}

import java.nio.file.{Files, Path}
import scala.util.control.NonFatal

/** Spark as an adapter for the conformance kit: each neutral `ScenarioJob` becomes a real Spark job
  * on a local session, run through `ContractEnforcementRule.forContract` - the same builder
  * `InvaractSparkSessionExtension` registers - so what is judged is what a real job gets.
  *
  * The session is shared across scenarios (building one per scenario would dominate the suite's
  * time); which contract it enforces is held in a cell the injected check rule reads per plan, the
  * same arrangement `ContractEnforcementRuleSpec` uses. A scenario's inputs are materialized as empty
  * parquet datasets with the scenario's schema (every check is about shape, not values) while no
  * contract is active, so only the scenario's own write is checked.
  */
class SparkConformanceAdapter extends ConformanceAdapter with AutoCloseable {

  private val scratch: Path = Files.createTempDirectory("invaract-conformance")

  @volatile private var active: Option[LogicalPlan => Unit] = None

  private lazy val spark: SparkSession = {
    val session = SparkSession
      .builder()
      .master("local[*]")
      .appName("SparkConformanceAdapter")
      .config("spark.sql.warehouse.dir", scratch.resolve("warehouse").toString)
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      // Delta, for the row-level DML scenarios (Spark has no row-level DELETE on a plain parquet table). It
      // changes nothing for the scenarios that write parquet/csv/json by path.
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .withExtensions { e =>
        e.injectCheckRule(_ => (plan: LogicalPlan) => active.foreach(_(plan)))
        e.injectPlannerStrategy(_ => OpaqueStepStrategy)
      }
      .getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    // For the scenarios that run a job through a checkpoint (Spark's lineage-erasing point).
    session.sparkContext.setCheckpointDir(scratch.resolve("checkpoints").toString)
    session
  }

  override def capabilities: AdapterCapabilities =
    SparkCapabilities.declared.getOrElse(throw new IllegalStateException("Spark's capability declaration did not load"))

  /** The kit may run a scenario on a thread of its own (it bounds each one in time), and a Spark session is bound to
    * a thread: `getOrCreate` binds it only to the thread that built it, and a thread with no active session reads the
    * default configuration instead of this session's (a catalog scenario failed for exactly that). So the session is
    * bound to whichever thread runs the scenario, and released after.
    */
  override def run(scenarioId: String, contract: Contract, job: ScenarioJob, options: VerificationOptions): ScenarioOutcome = {
    SparkSession.setActiveSession(spark)
    try
      if (job.untranslatableWrite) runUntranslatable(scenarioId, contract, options)
      else if (job.streaming) runStreaming(scenarioId, contract, job, options)
      else
        job.rowChange match {
          case Some(change) => runRowChange(scenarioId, contract, job, change, options)
          case None         => runTransform(scenarioId, job)(enforced(contract, options))
        }
    finally SparkSession.clearActiveSession()
  }

  /** The ordinary job: read the inputs, filter, join, project, write. The reads and the transformation are built
    * inside the enforced block: a job that goes through a checkpoint is only seen through if the check rule saw the
    * plan the checkpoint was made from, which happens when that plan is analyzed.
    */
  private def runTransform[T](scenarioId: String, job: ScenarioJob)(enforce: (=> Unit) => T): T = {
    materializeInputs(scenarioId, job)
    val target = path(scenarioId, job.output.location)
    // A write that registers a catalog table is an append onto a table that already exists: Spark plans a
    // `.saveAsTable()` that creates a new table as an outer command plus a nested insert that carries no
    // catalog identity, which a `catalog.required` contract then rejects (docs/SPARK_ADAPTER.md, "Known limitations").
    // So the table is created first, with no contract active, and only the registered write is checked.
    job.output.registeredAs.foreach { table =>
      resultFrame(job, readInputs(scenarioId, job)).limit(0).write.format(job.output.format).mode("overwrite").option("path", target).saveAsTable(table)
    }
    enforce {
      val result = resultFrame(job, readInputs(scenarioId, job), materialize = job.boundary)
      val written = result.write.format(job.output.format).mode(job.output.saveMode).options(job.output.csvOptions)
        .option(PartitioningSupport.OverwriteModeOption, job.output.partitionOverwriteMode)
      // `insertInto` refuses any `partitionBy` call, even one with no columns: the table's own partitioning applies there
      val writer = if (job.output.partitionBy.isEmpty) written else written.partitionBy(job.output.partitionBy: _*)
      job.output.registeredAs match {
        case Some(table) => writer.insertInto(table)
        case None        => writer.save(target)
      }
      // the job's further writes, in order: each a copy of an input, checked as a write of its own
      job.extraWrites.foreach { w =>
        spark.read.parquet(path(scenarioId, w.input.location)).write.format(w.output.format).mode(w.output.saveMode).save(path(scenarioId, w.output.location))
      }
    }
  }

  /** The same job as a stream: the input is read with `readStream`, and the output is a stream sink, run to completion
    * (`availableNow`) over what exists. The check rule sees the streaming write when the query is started, so a
    * violation is thrown from `start()`, before any data moves.
    */
  private def runStreaming(scenarioId: String, contract: Contract, job: ScenarioJob, options: VerificationOptions): ScenarioOutcome = {
    materializeInputs(scenarioId, job)
    val target = path(scenarioId, job.output.location)
    val checkpoint = scratch.resolve(scenarioId).resolve("_checkpoint").toString
    enforced(contract, options) {
      val frames = job.inputs.map(i => spark.readStream.schema(structType(i.schema)).parquet(path(scenarioId, i.location)))
      val query = resultFrame(job, frames).writeStream
        .format(job.output.format)
        .option("checkpointLocation", checkpoint)
        .trigger(Trigger.AvailableNow())
        .start(target)
      query.awaitTermination()
    }
  }

  /** What the enforcement rule would be handed for `job`: the job's plan, translated, as a write to its output. */
  override def translation(scenarioId: String, job: ScenarioJob): Option[ir.Plan] =
    if (job.untranslatableWrite || job.rowChange.isDefined || job.streaming) None
    else {
      SparkSession.setActiveSession(spark) // see `run`: the kit may call this on a thread of its own
      try {
        materializeInputs(scenarioId, job)
        val result = resultFrame(job, readInputs(scenarioId, job))
        Some(SparkPlanAdapter.translateAsWrite(result.queryExecution.analyzed, ir.DatasetRef(path(scenarioId, job.output.location))).plan)
      } finally SparkSession.clearActiveSession()
    }

  /** The frame a transform job writes: join, filter, then (when asked) the checkpoint every later step reads
    * through, then the projection. After a checkpoint the columns are those of the checkpointed frame, so a job
    * with a boundary reads one input (the projection refers to it by name).
    */
  private def resultFrame(job: ScenarioJob, frames: List[DataFrame], materialize: Boolean = false): DataFrame = {
    val joined =
      if (job.crossJoin) frames(0).crossJoin(frames(1))
      else job.join.fold(frames.head)(j => frames(0).join(frames(1), frames(0)(j.leftColumn) === frames(1)(j.rightColumn)))
    val filtered = job.filterColumn.fold(joined)(c => joined.filter(frames(0)(c) > 0))
    if (materialize) {
      require(job.inputs.size == 1, "a conformance job with a boundary reads one input")
      val checkpointed = filtered.checkpoint()
      checkpointed.select(selectColumns(job, List(checkpointed)): _*)
    } else {
      // A step the adapter has no translation for (it becomes an `ir.UnknownPlan` over the translated plan beneath it):
      // `OpaqueStep`, which keeps every column, so the projection still refers to the inputs' own attributes.
      val opaque =
        if (job.opaqueStep) new org.apache.spark.sql.Dataset[Row](spark, OpaqueStep(filtered.queryExecution.logical), filtered.encoder)
        else filtered
      // branches that rejoin: the same data down both sides of a union, merged again each time
      val stepped = (1 to job.rejoins).foldLeft(opaque)((below, _) => below.union(below))
      job.groupBy.fold(stepped.select(selectColumns(job, frames): _*)) { keys =>
        // the aggregate's own output: the group columns (kept under the output's names) and the rows per group
        val grouped = stepped.groupBy(keys.map(frames(0)(_)): _*).agg(count(lit(1)).as(RowCountColumn))
        grouped.select(job.columns.map { c =>
          (c.source match {
            case ColumnSource.FromInput(_, col) => grouped(col)
            case ColumnSource.RowCount          => grouped(RowCountColumn)
            case other                          => throw new IllegalArgumentException(s"a grouping job's columns are group columns and row counts, not $other")
          }).as(c.name)
        }: _*)
      }
    }
  }

  /** Spark's representative of "a data-changing operation the adapter has no translation for": `LOAD DATA` into a
    * managed table, which Catalyst plans as a command `SparkPlanAdapter` does not turn into a write and that is not
    * on the known-safe list. (`TRUNCATE TABLE`, which this used to be, is now judged against the contract's outputs.)
    * The table and the files it loads are made while no contract is active, so only the load is checked.
    */
  private def runUntranslatable(scenarioId: String, contract: Contract, options: VerificationOptions): ScenarioOutcome = {
    val table = tableName(scenarioId)
    val source = path(scenarioId, "load_source")
    spark.sql(s"CREATE TABLE IF NOT EXISTS $table (id BIGINT) USING parquet")
    spark.range(1).write.mode("overwrite").parquet(source)
    enforced(contract, options)(spark.sql(s"LOAD DATA LOCAL INPATH '$source' INTO TABLE $table"))
  }

  /** Spark's representative of a row-level change: a Delta `DELETE FROM` on a catalog table over a Delta path.
    * The table is created first with the job's own columns while no contract is active (the neutral job's
    * inputs are materialized for that, as for any job), so only the DELETE itself is checked. A catalog
    * table, not `delta.`path``: a path-based DELETE has no catalog storage location to report, so it is the
    * best-effort case (docs/SPARK_ADAPTER.md), not the one this scenario is about.
    */
  private def runRowChange(scenarioId: String, contract: Contract, job: ScenarioJob, change: RowChange, options: VerificationOptions): ScenarioOutcome = {
    val target = path(scenarioId, job.output.location)
    materializeInputs(scenarioId, job)
    val frames = readInputs(scenarioId, job)
    frames.head.select(selectColumns(job, frames): _*).write.format("delta").mode("overwrite").save(target)
    val table = tableName(scenarioId)
    spark.sql(s"CREATE TABLE IF NOT EXISTS $table USING delta LOCATION '${target.replace('\\', '/')}'")
    val where = change match {
      case RowChange.UnconditionalDelete => ""
      case RowChange.AlwaysTrueDelete    => " WHERE 1 = 1"
      case RowChange.FilteredDelete      => " WHERE id > 0"
    }
    enforced(contract, options)(spark.sql(s"DELETE FROM $table$where").collect())
  }

  /** Runs `body` with the contract enforced - the same rule `InvaractSparkSessionExtension` installs - and reports
    * what happened: a clean run is `Passed`, a `ContractViolationException` is `Rejected` with its violation types.
    * Everything the scenario needs to exist is created before this, while no contract is active.
    */
  private def enforced(contract: Contract, options: VerificationOptions)(body: => Unit): ScenarioOutcome = {
    val sink = new RecordingSink
    active = Some(ContractEnforcementRule.forContract(contract, options, sink)(spark))
    try {
      body
      // the job has ended: a declared output it never wrote is reported now, as it is when a real application ends
      DeclaredOutputs.finishAll(spark.sparkContext) match {
        case Nil     => sink.passed
        case missing => sink.rejected(missing.flatMap(_.result.violations).map(_.violationType).toSet)
      }
    } catch {
      case e: ContractViolationException =>
        DeclaredOutputs.discardAll(spark.sparkContext)
        sink.rejected(e.result.violations.map(_.violationType).toSet)
    } finally active = None
  }

  /** The job attached the way a platform attaches it: the settings set on the session's configuration as
    * `spark.invaract.<name>` (what `spark-submit --conf` sets), and the check rule built by `InvaractSparkSessionExtension`'s
    * own builder (what `spark.sql.extensions` installs) from that configuration alone. The events go to the sink the
    * settings configure; a contract or location the builder cannot resolve stops the job before it runs. The settings are
    * removed again afterwards, so no other scenario sees them. */
  override def attached(scenarioId: String, contract: Contract, job: ScenarioJob, settings: Map[String, String]): Option[AttachedRun] = {
    SparkSession.setActiveSession(spark)
    settings.foreach { case (name, value) => spark.conf.set(SparkConfigSource.Prefix + name, value) }
    try {
      val rule =
        try Right(InvaractSparkSessionExtension.checkRuleFor(spark))
        catch { case NonFatal(e) => Left(Option(e.getMessage).getOrElse(e.getClass.getName)) }
      Some(rule match {
        case Left(message) => AttachedRun.Stopped(message)
        case Right(check) =>
          runTransform(scenarioId, job) { body =>
            active = Some(check)
            try {
              body
              DeclaredOutputs.finishAll(spark.sparkContext)
            } catch {
              // blocked: the verdict is in the events the configured sink wrote
              case _: ContractViolationException => DeclaredOutputs.discardAll(spark.sparkContext)
            } finally active = None
            AttachedRun.Ran
          }
      })
    } finally {
      settings.keys.foreach(name => spark.conf.unset(SparkConfigSource.Prefix + name))
      SparkSession.clearActiveSession()
    }
  }

  /** Spark's users add the registry client to the job themselves (`--jars invaract-registry-client-*.jar`, the user guide's
    * "Use a Contract Registry"), so the kit names its own, as they name theirs. */
  override def bundlesRegistryClient: Boolean = false

  /** The settings set on a session's configuration (`spark.invaract.<name>`), read as the extension reads them. A session of
    * its own, so nothing is left on the one the scenarios share. */
  override def configSource(settings: Map[String, String]): Option[ConfigSource] = {
    val session = spark.newSession()
    settings.foreach { case (name, value) => session.conf.set(SparkConfigSource.Prefix + name, value) }
    Some(SparkConfigSource(session))
  }

  /** Writes the scenario's inputs as empty parquet datasets of their schema (every check is about shape, not
    * values). Done while no contract is active.
    */
  private def materializeInputs(scenarioId: String, job: ScenarioJob): Unit =
    (job.inputs ++ job.extraWrites.map(_.input)).distinct.foreach { input =>
      val empty = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], structType(input.schema)).write.mode("overwrite")
      // a CSV input is the file an earlier job wrote with the options this job reads it with
      if (input.csvOptions.nonEmpty) empty.options(input.csvOptions).csv(path(scenarioId, input.location))
      else empty.parquet(path(scenarioId, input.location))
    }

  /** The materialized inputs, read back as the frames the job works on (a CSV input with its options and schema). */
  private def readInputs(scenarioId: String, job: ScenarioJob): List[DataFrame] =
    job.inputs.map { i =>
      if (i.csvOptions.nonEmpty) spark.read.options(i.csvOptions).schema(structType(i.schema)).csv(path(scenarioId, i.location))
      else spark.read.parquet(path(scenarioId, i.location))
    }

  private def selectColumns(job: ScenarioJob, frames: List[DataFrame]): List[Column] =
    job.columns.map { c =>
      (c.source match {
        case ColumnSource.FromInput(i, col)    => frames(i)(col)
        case ColumnSource.CastInput(i, col, t) => frames(i)(col).cast(DataType.fromDDL(t.catalogString))
        case ColumnSource.NonNullLong(v)       => lit(v)
        case ColumnSource.UniqueId             => expr("uuid()")
        case ColumnSource.RowCount             => throw new IllegalArgumentException("a row count only exists in a grouping job")
      }).as(c.name)
    }

  private val RowCountColumn = "__rows_in_group"

  private def tableName(scenarioId: String): String = "conformance_" + scenarioId.replace('-', '_')

  private def path(scenarioId: String, location: String): String = scratch.resolve(scenarioId).resolve(location).toString

  private def structType(schema: LogicalSchema): StructType =
    StructType(schema.fields.map(f => StructField(f.name, DataType.fromDDL(f.dataType.catalogString), f.nullable)))

  override def close(): Unit = {
    if (spark != null) spark.stop()
  }
}

/** A step `SparkPlanAdapter` has no translation for, by construction: a plan node of this test's own, passing its
  * input's rows and columns through. Spark's own operators keep gaining translations (a row sample was this step
  * until it got one); this one never will. `OpaqueStepStrategy` runs it as its input. */
private[sparkadapter] final case class OpaqueStep(child: LogicalPlan) extends org.apache.spark.sql.catalyst.plans.logical.UnaryNode {
  override def output: Seq[org.apache.spark.sql.catalyst.expressions.Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): OpaqueStep = copy(child = newChild)
}

private[sparkadapter] object OpaqueStepStrategy extends org.apache.spark.sql.execution.SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[org.apache.spark.sql.execution.SparkPlan] = plan match {
    case OpaqueStep(child) => planLater(child) :: Nil
    case _                 => Nil
  }
}
