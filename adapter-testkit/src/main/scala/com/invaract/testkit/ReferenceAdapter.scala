// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import com.invaract.contract.{Contract, LogicalField, LogicalSchema, LogicalType}
import com.invaract.ir.{Aggregate, AggregateCall, CatalogIdentity, DeleteScope, RowMutation, FunctionCatalog, Cast, ColumnRef, ColumnReference, Comparison, DatasetRef, Expr, Filter, Join, JoinType, Literal, NamedExpr, Plan, Project, Read, Union, UnknownPlan, Write}
import com.invaract.verification.{
  AdapterCapabilities, AttachPlan, AttachSetup, CheckedWrite, ConfigSource, ContractViolationException, InvaractConf, MutationClassification, MutationKind, RuntimeDataQuality,
  UnverifiableOperation, VerificationOptions, VerificationPipeline, VerificationSetup
}
import com.invaract.verification.notification.{JobInfo, NotificationSink}

import scala.util.control.NonFatal

/** The smallest possible adapter: it "runs" a `ScenarioJob` by translating it straight into the
  * engine-neutral plan and handing it to `VerificationPipeline`, with no engine at all.
  *
  * It is here for two reasons. It proves the scenarios are consistent with the SPI before any real
  * engine is involved (if the reference adapter disagrees with a scenario, the scenario is wrong,
  * not an engine). And it is a worked example of the whole adapter surface in about forty lines:
  * schemas in, plan in, `CheckedWrite` handed over, the rejection read back out.
  *
  * @param capabilities the declaration to enforce - defaults to the reference adapter's own; a test
  *   can pass another to show how the kit judges an adapter that claims less (or more) than it does.
  */
class ReferenceAdapter(override val capabilities: AdapterCapabilities = ReferenceAdapter.declared) extends ConformanceAdapter {

  override def run(scenarioId: String, contract: Contract, job: ScenarioJob, options: VerificationOptions): ScenarioOutcome = {
    val sink = new RecordingSink
    try {
      check(contract, job, options, sink)
      sink.passed
    } catch {
      case e: ContractViolationException => sink.rejected(e.result.violations.map(_.violationType).toSet)
    }
  }

  /** The job attached through configuration alone: the settings read through the shared attach path every adapter uses
    * (`AttachSetup`, then `VerificationSetup` for locations and options), and the job checked as `run` checks it, its events
    * going to the sink the settings configure. The reference engine has no configuration of its own, so the settings are its
    * configuration as they are (`ConfigSource.fromMap`). */
  override def attached(scenarioId: String, contract: Contract, job: ScenarioJob, settings: Map[String, String]): Option[AttachedRun] = {
    val config = configured(settings)
    val setUp =
      try
        AttachSetup.select(config) match {
          case AttachPlan.Enforce(declared, sink) =>
            Right(Some((VerificationSetup.resolveContractLocations(declared, config), VerificationSetup.resolveVerificationOptions(VerificationOptions(), config), sink)))
          case AttachPlan.DryRun(_) => Right(None) // dry run: nothing is enforced, and nothing is validated
        }
      catch { case NonFatal(e) => Left(Option(e.getMessage).getOrElse(e.getClass.getName)) }
    Some(setUp match {
      case Left(message) => AttachedRun.Stopped(message)
      case Right(enforced) =>
        enforced.foreach { case (resolved, options, sink) =>
          val publishing = sink.getOrElse(new RecordingSink)
          try check(resolved, job, options, publishing)
          catch { case _: ContractViolationException => () } // blocked: the verdict is in the events
          finally {
            if (endsRuns) publishing.endRun(Some(jobInfo)) // the job is done: a sink keeping state per run closes it
            publishing.flush(10000L)
          }
        }
        AttachedRun.Ran
    })
  }

  /** The settings as this adapter reads them: the kit's own tests override it to lose one. */
  protected def configured(settings: Map[String, String]): ConfigSource = {
    // named alone, the file would turn OpenLineage on
    val quick = ReferenceAdapter.lineageConfig.filter(_ => settings.contains(InvaractConf.OpenLineageUrl))
    ConfigSource.fromMap(quick.map(InvaractConf.OpenLineageConfig -> _).toMap ++ settings)
  }

  override def configSource(settings: Map[String, String]): Option[ConfigSource] = Some(configured(settings))

  /** The kit carries no registry client (`registry-client` is not its dependency): a `registry://` contract is fetched with
    * the kit's own, as the user of an engine that adds the client to the job's classpath fetches it with theirs. */
  override def bundlesRegistryClient: Boolean = false

  /** Checks `job` against `contract`, publishing to `sink`; a blocked write throws `ContractViolationException`. */
  private def check(contract: Contract, job: ScenarioJob, options: VerificationOptions, sink: NotificationSink): Unit = {
    if (job.untranslatableWrite)
      VerificationPipeline.rejectUnverifiableWrite(
        contract,
        UnverifiableOperation(
          "ReferenceTruncate",
          "'ReferenceTruncate' changes data, but the reference adapter has no translation for it",
          "The reference adapter translates only the kit's scenario jobs; a scenario that expects this refusal is meant to get it."
        ),
        com.invaract.ir.UnknownPlan(s"an operation on ${job.output.location} the reference adapter has no translation for"),
        Some(sink),
        None,
        Some(jobInfo)
      )
    // the whole job is known, as on Beam: a declared output it never writes refuses it before its write is checked
    if (checksOutputsWritten)
      VerificationPipeline.requireOutputsWritten(contract, job.writtenLocations, ReferenceAdapter.translate(job), Some(sink), None, Some(jobInfo))
    val checked = checkedWrite(job)
    VerificationPipeline.verifyWrite(
      contract, checked.copy(dataChecks = dataChecks(contract, job, options)), options, Some(sink), None, Some(capabilities), Some(jobInfo)
    )
    // the job's further writes, in order, each checked as a write of its own
    if (checksExtraWrites)
      job.extraWrites.foreach(w => VerificationPipeline.verifyWrite(contract, ReferenceAdapter.copyWrite(w), options, Some(sink), None, Some(capabilities), Some(jobInfo)))
  }

  /** Whether the adapter refuses a job that never writes a declared output (`check.outputsWritten`); the kit's own tests
    * turn it off to show the scenario for it catches the omission. */
  protected def checksOutputsWritten: Boolean = true

  /** Whether the adapter tells its sink when the job is done (`NotificationSink.endRun`); the kit's own tests turn it off to
    * show the OpenLineage scenarios catch a run never ended. */
  protected def endsRuns: Boolean = true

  /** Whether the adapter checks a job's further writes (`ScenarioJob.extraWrites`), not only its main one; the kit's own
    * tests turn it off to show the scenarios for it catch the omission. */
  protected def checksExtraWrites: Boolean = true

  /** What the job's rows hold against its output's declared constraints (`check.runtimeDataQuality`), evaluated in memory on the
    * rows the job writes (the pipeline judges them only with `runtimeDataQuality` on). The kit's own tests override it to show
    * the scenarios for the check catch an adapter that skips it. */
  protected def dataChecks(contract: Contract, job: ScenarioJob, options: VerificationOptions): List[com.invaract.verification.DataCheckResult] =
    contract.outputs.find(o => com.invaract.verification.LocationMatching.matches(o.location, job.output.location)).toList.flatMap { output =>
      RuntimeDataQuality.evaluate(RuntimeDataQuality.checks(output), ScenarioRows.of(job))
    }

  /** Which engine and job the adapter's events name - an adapter that publishes events always says which engine it is. */
  protected def jobInfo: JobInfo = JobInfo(engine = Some(capabilities.adapter))

  /** What the reference adapter hands the pipeline for `job` - the whole of an adapter's engine-specific work:
    * the translated plan, the schemas mapped to `LogicalSchema`, and the row-level classification. The conformance
    * kit's own tests override this to break one thing at a time. */
  protected def checkedWrite(job: ScenarioJob): CheckedWrite =
    CheckedWrite(
      plan = ReferenceAdapter.translate(job),
      inputSchemas = if (job.rowChange.isDefined) Nil else job.inputs.map(i => i.location -> i.schema),
      outputSchema = ReferenceAdapter.outputSchema(job),
      caseSensitive = false,
      rowMutation = job.rowChange.map(ReferenceAdapter.mutationOf),
      lineageBoundaryTypes = Set.empty,
      partitioning = Some(ReferenceAdapter.partitioningOf(job.output)),
      formatOptions = ReferenceAdapter.formatOptionsOf(job.inputs, job.output),
      inputFormats = ReferenceAdapter.inputFormatsOf(job.inputs)
    )

  /** The reference engine has no checkpoint or cache, so a job run through a boundary translates to the same
    * plan as one without: there is nothing behind it to lose. */
  override def translation(scenarioId: String, job: ScenarioJob): Option[Plan] = Some(checkedWrite(job).plan)
}

object ReferenceAdapter {

  /** An OpenLineage settings file (`openLineageConfig`) for a job that is given an endpoint. The kit's own tests shorten the
    * pauses between retries with it: they run every scenario for dozens of broken adapters. */
  @volatile private[testkit] var lineageConfig: Option[String] = None

  /** The reference adapter's own declaration (`reference/invaract-capabilities-reference.yaml`). */
  lazy val declared: AdapterCapabilities =
    AdapterCapabilities
      .fromResource("reference/invaract-capabilities-reference.yaml", getClass.getClassLoader)
      .getOrElse(throw new IllegalStateException("reference/invaract-capabilities-reference.yaml is missing from the testkit jar"))
      .fold(errors => throw new IllegalStateException(errors.mkString("; ")), identity)

  private def ref(job: ScenarioJob, input: Int, column: String): Expr =
    ColumnReference(ColumnRef(column, Some(job.inputs(input).location)))

  /** What a row-level change looks like to the rule verifiers: the engine-neutral extraction every adapter makes. */
  def mutationOf(change: RowChange): MutationClassification = {
    val scope: DeleteScope = change match {
      case RowChange.UnconditionalDelete => DeleteScope.Unconditional
      case RowChange.AlwaysTrueDelete    => DeleteScope.Conditional(Comparison("=", Literal(1L, "long"), Literal(1L, "long")))
      case RowChange.FilteredDelete      => DeleteScope.Conditional(Comparison(">", ColumnReference(ColumnRef("id", None)), Literal(0L, "long")))
    }
    MutationClassification.Extracted(MutationKind.Delete, RowMutation(delete = scope))
  }

  /** How the reference engine lays out an output: as the scenario says. */
  def partitioningOf(output: ScenarioOutput): com.invaract.verification.WritePartitioning =
    com.invaract.verification.WritePartitioning(output.partitionBy, output.partitionOverwriteMode)

  /** The CSV options each read and the write use, by location: as the scenario says. */
  def formatOptionsOf(inputs: List[ScenarioInput], output: ScenarioOutput): Map[String, Map[String, String]] =
    ((output.location -> output.csvOptions) :: inputs.map(i => i.location -> i.csvOptions)).filter(_._2.nonEmpty).toMap

  /** The format each read uses, by location: as the scenario says (`ScenarioInput.format`). */
  def inputFormatsOf(inputs: List[ScenarioInput]): Map[String, String] = inputs.map(i => i.location -> i.format).toMap

  private def catalogOf(output: ScenarioOutput): Option[CatalogIdentity] =
    output.registeredAs.map(table => CatalogIdentity(table = Some(table)))

  def translate(job: ScenarioJob): Plan = job.rowChange match {
    // A row-level change in place is a write whose input is the table it changes - the shape Spark's
    // translation of a Delta DELETE has too.
    case Some(_) =>
      Write(DatasetRef(job.output.location), Read(DatasetRef(job.output.location)), Some(job.output.format), None, catalogOf(job.output))
    case None => translateTransform(job)
  }

  private def translateTransform(job: ScenarioJob): Plan = {
    val reads = job.inputs.map(i => Read(DatasetRef(i.location)))
    val joined: Plan =
      if (job.crossJoin) Join(reads(0), reads(1), JoinType.Cross, None)
      else
        job.join.fold[Plan](reads.head)(j =>
          Join(reads(0), reads(1), JoinType.Inner, Some(Comparison("=", ref(job, 0, j.leftColumn), ref(job, 1, j.rightColumn))))
        )
    val filtered: Plan = job.filterColumn.fold(joined)(c => Filter(joined, Comparison(">", ref(job, 0, c), Literal(0L, "long"))))
    // an opaque step is a node this adapter has no representation for: the translation keeps it as an UnknownPlan that
    // still carries the plan beneath it, which is what `ir.UnknownPlan` is for ("the rest of the tree stays inspectable")
    val opaque: Plan = if (job.opaqueStep) UnknownPlan("a step the reference adapter has no representation for", "OpaqueStep", List(filtered)) else filtered
    // branches that rejoin: the step beneath is one node under both sides of the merge, as a graph-shaped engine hands it over
    val stepped: Plan = (1 to job.rejoins).foldLeft(opaque)((below, _) => Union(List(below, below)))
    val columns = job.columns.map { c =>
      NamedExpr(
        c.name,
        c.source match {
          case ColumnSource.FromInput(i, col)    => ref(job, i, col)
          case ColumnSource.CastInput(i, col, t) => Cast(ref(job, i, col), t.typeName)
          case ColumnSource.NonNullLong(v)       => Literal(v, "long")
          case ColumnSource.UniqueId             => com.invaract.ir.Function(FunctionCatalog.Uuid.name, Nil)
          case ColumnSource.RowCount             => AggregateCall("COUNT", Literal(1L, "long"))
        }
      )
    }
    // a grouping job's columns are the aggregation's own outputs; otherwise a projection of what was read
    val shaped: Plan = job.groupBy.fold[Plan](Project(stepped, columns))(keys => Aggregate(stepped, keys.map(ref(job, 0, _)), columns))
    Write(DatasetRef(job.output.location), shaped, Some(job.output.format), Some(job.output.saveMode), catalogOf(job.output))
  }

  /** A further write: its input read and written unchanged, every column as the input has it. */
  def copyWrite(write: ExtraWrite): CheckedWrite =
    CheckedWrite(
      plan = Write(DatasetRef(write.output.location), Read(DatasetRef(write.input.location)), Some(write.output.format), Some(write.output.saveMode), catalogOf(write.output)),
      inputSchemas = List(write.input.location -> write.input.schema),
      outputSchema = write.input.schema,
      caseSensitive = false,
      rowMutation = None,
      lineageBoundaryTypes = Set.empty,
      partitioning = Some(partitioningOf(write.output)),
      formatOptions = formatOptionsOf(List(write.input), write.output),
      inputFormats = inputFormatsOf(List(write.input))
    )

  def outputSchema(job: ScenarioJob): LogicalSchema = {
    def source(i: Int, column: String): LogicalField =
      job.inputs(i).schema.fields.find(_.name == column).getOrElse(throw new IllegalArgumentException(s"input $i has no column '$column'"))
    LogicalSchema(job.columns.map { c =>
      c.source match {
        case ColumnSource.FromInput(i, col)    => source(i, col).copy(name = c.name)
        case ColumnSource.CastInput(i, col, t) => LogicalField(c.name, t, source(i, col).nullable)
        case ColumnSource.NonNullLong(_)       => LogicalField(c.name, LogicalType.LongType, nullable = false)
        case ColumnSource.UniqueId             => LogicalField(c.name, LogicalType.StringType, nullable = false)
        case ColumnSource.RowCount             => LogicalField(c.name, LogicalType.LongType, nullable = false)
      }
    })
  }
}
