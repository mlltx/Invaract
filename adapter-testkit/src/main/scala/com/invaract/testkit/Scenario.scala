// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import com.invaract.contract.{Contract, LogicalSchema, LogicalType}
import com.invaract.verification.{Capability, VerificationOptions}

/** A dataset a scenario's job reads. Almost always only its location and schema matter - an adapter
  * materializes it as an empty dataset of that schema, because almost every check the engine makes is
  * about shapes (locations, columns, types, which plan nodes exist), never about values.
  *
  * The exception is a check of the values a job writes (`check.runtimeDataQuality`): its scenarios give
  * the input `rows` (column name to value - a `Long`, a `String`, or null), which an adapter that
  * supports the check materializes as the input's data. `ScenarioRows` gives the rows the job then writes.
  *
  * With `csvOptions` set the input is a CSV file the job reads with those options (Spark's CSV option names: `delimiter`,
  * `header`, ...), which is what a contract's `csv:` options ask about; an adapter materializes it written the same way.
  */
final case class ScenarioInput(location: String, schema: LogicalSchema, rows: List[Map[String, Any]] = Nil, csvOptions: Map[String, String] = Map.empty) {

  /** The format the job reads the input in, under the contract format's spelling: `csv` for an input with `csvOptions`,
    * otherwise `parquet`, which is how every adapter materializes an input. What a contract's input `format` asks about. */
  def format: String = if (csvOptions.nonEmpty) "csv" else "parquet"
}

/** Where a scenario's job writes. `format` and `saveMode` use the engine-neutral spellings the
  * contract format uses (`parquet`, `csv`, `json`; `append`, `overwrite`, `ignore`, `error`).
  * With `registeredAs` set the data is also registered in the engine's catalog under that table
  * name (still stored at `location`), which is what a contract's `catalog:` requirement asks about.
  * With `partitionBy` set the data is written partitioned by those output columns, in that order (Hive-style folders,
  * or the table's own partitioning), and an overwrite replaces partitions as `partitionOverwriteMode` says (`static`:
  * every partition; `dynamic`: only those written), which is what a contract's partition keys ask about.
  * With `csvOptions` set (a `csv` output) the file is written with those CSV options, which is what a contract's `csv:`
  * options ask about.
  */
final case class ScenarioOutput(
    location: String,
    format: String = "parquet",
    saveMode: String = "overwrite",
    registeredAs: Option[String] = None,
    partitionBy: List[String] = Nil,
    partitionOverwriteMode: String = "static",
    csvOptions: Map[String, String] = Map.empty
)

/** What one output column is made of. Deliberately tiny: just enough to build every shape the
  * scenarios need on any engine - a pass-through, a cast, and a value that can never be null.
  */
sealed trait ColumnSource

object ColumnSource {

  /** Column `column` of input number `input` (0-based), unchanged - nullable if the input's is. */
  final case class FromInput(input: Int, column: String) extends ColumnSource

  /** The same column cast to `to`. */
  final case class CastInput(input: Int, column: String, to: LogicalType) extends ColumnSource

  /** A value the engine generates afresh for every row (a random unique id) - typed `string`, never null. A
    * conforming adapter writes it with its own engine's function (`uuid()`, `GENERATE_UUID()`); what the
    * scenarios check is that the engine's name for it is recognized as non-deterministic.
    */
  case object UniqueId extends ColumnSource

  /** A constant integer, typed `long` and never null (the way to get a guaranteed non-null column). */
  final case class NonNullLong(value: Long) extends ColumnSource

  /** The number of rows in each group of a job that groups (`ScenarioJob.groupBy`): typed `long`, never null. Only
    * meaningful in such a job. */
  case object RowCount extends ColumnSource
}

final case class OutColumn(name: String, source: ColumnSource)

/** Join the two inputs on equality of one column from each. */
final case class JoinOn(leftColumn: String, rightColumn: String)

/** A row-level operation on the output dataset in place - not a read-transform-write. Only the
  * shapes the scenarios need: a delete that touches every row, one whose
  * predicate is true of every row, and one that touches the rows matching a predicate (`id > 0`).
  */
sealed trait RowChange

object RowChange {

  /** `DELETE FROM output` with no `WHERE`. */
  case object UnconditionalDelete extends RowChange

  /** `DELETE FROM output WHERE 1 = 1`: a predicate that filters nothing. */
  case object AlwaysTrueDelete extends RowChange

  /** `DELETE FROM output WHERE id > 0`. */
  case object FilteredDelete extends RowChange
}

/** A further write the same job makes, after its main one: `input` copied unchanged (every column) to `output`. It reads
  * nothing the main write reads unless it is the same input, and is checked against the contract like any write - so a
  * job can write every output its contract declares, or write somewhere the contract does not mention.
  */
final case class ExtraWrite(input: ScenarioInput, output: ScenarioOutput)

/** A job described in no engine's terms: read one or two inputs (two are inner-joined), optionally
  * keep the rows where a column of the first input is greater than zero, project `columns`, write
  * `output`. Each adapter turns this into its own engine's real job and runs it under enforcement.
  *
  * With `untranslatableWrite` set the job is not that read-transform-write at all: it is a
  * data-changing operation on `output` that looks like a write but that the adapter has no
  * translation for, and an adapter must refuse it (`UNVERIFIABLE_WRITE`) rather than let it through
  * unchecked. The adapter picks its own engine's representative (Spark: `LOAD DATA`); the
  * inputs and columns are not used.
  *
  * With `rowChange` set the job changes the rows of `output` in place instead, and `columns` describe
  * that dataset's own columns: the adapter first creates it (in `output.format`, with no contract
  * active), then runs the change under enforcement. The change reads no declared input, so a
  * scenario using it declares none.
  *
  * With `boundary` set the work so far (the read, the join, the filter) is materialized through the
  * engine's own lineage-erasing point - a checkpoint or a cache - before the projection and the write.
  * What the contract and its rules say about the job must come out the same as without it: an adapter
  * that cannot see through the boundary has lost the reads and the filter that sit behind it.
  *
  * With `crossJoin` set the two inputs are joined with no condition at all - a cartesian product, which engines
  * report either as a cross join or as a join with no condition (a rule that forbids cross joins must catch both).
  *
  * With `groupBy` set the work so far (the read, the join, the filter) is aggregated by those columns of the first
  * input before the write, and `columns` are then the group columns (`FromInput`, which may rename one) and
  * `RowCount`.
  *
  * With `opaqueStep` set the work so far (the read, the join, the filter) passes through one step the adapter's
  * translation has no representation for, before the projection and the write: an engine operation that keeps
  * the columns as they are (Spark: a plan node of its conformance adapter's own, `OpaqueStep`). What the contract says about the job must come out the same as
  * without it, because the reads beneath such a step are still reads - an adapter that drops what it could not
  * interpret has lost them, and reports a genuinely read input missing or an undeclared read unseen.
  *
  * With `rejoins` set the work so far (the read, the join, the filter, any opaque step) is split into two branches
  * that are merged again (a union of the two), that many times in a row, before the projection and the write; each
  * branch keeps the rows and columns as they are. An engine that describes a job as a graph (Beam) hands the adapter
  * one step consumed by both branches, which its plan must keep as one node under both (see `ir.Plan`); what the
  * contract says about the job must come out the same as without the merges, so an adapter that loses what is beneath
  * a merge reports a genuinely read input missing or an undeclared read unseen. The scenarios keep it small (6, 64
  * paths through the plan): Spark's own analysis of a self-union is exponential in it (12 takes seconds). That
  * Invaract's own checks cost the plan's distinct nodes, not its paths, is held at 40 by verification-core's and
  * ir's tests, which no engine has to run.
  *
  * With `extraWrites` the job makes further writes after its main one (`ExtraWrite`), each checked as a write of its own,
  * in order.
  *
  * With `streaming` set the inputs are read as streams and the output is written as a stream (run to
  * completion over the inputs that exist, then stopped), one input only. What the contract says about the job
  * must come out the same as for the batch job: the stream is the declared input, the stream's sink the output.
  */
final case class ScenarioJob(
    inputs: List[ScenarioInput],
    columns: List[OutColumn],
    output: ScenarioOutput,
    join: Option[JoinOn] = None,
    filterColumn: Option[String] = None,
    untranslatableWrite: Boolean = false,
    rowChange: Option[RowChange] = None,
    boundary: Boolean = false,
    streaming: Boolean = false,
    opaqueStep: Boolean = false,
    crossJoin: Boolean = false,
    groupBy: Option[List[String]] = None,
    extraWrites: List[ExtraWrite] = Nil,
    rejoins: Int = 0
) {
  require(inputs.nonEmpty && inputs.size <= 2, "a scenario job reads one or two inputs")
  require(inputs.size == 1 || join.isDefined || crossJoin, "a two-input job must say how its inputs are joined")
  require(inputs.size == 2 || (join.isEmpty && !crossJoin), "a join needs two inputs")
  require(!(join.isDefined && crossJoin), "inputs are joined on a column or not at all, not both")
  require(
    groupBy.isEmpty || (rowChange.isEmpty && !untranslatableWrite && !boundary && !streaming),
    "a grouping job is a plain read-transform-write"
  )
  require(
    groupBy.isDefined || !columns.exists(_.source == ColumnSource.RowCount),
    "a row count is the count of a group, so only a grouping job can have one"
  )
  require(!opaqueStep || (rowChange.isEmpty && !untranslatableWrite && !boundary && !streaming), "an opaque step is part of a plain read-transform-write")
  require(!streaming || (inputs.size == 1 && rowChange.isEmpty && !untranslatableWrite && !boundary), "a streaming job is a plain read-transform-write of one input")
  require(extraWrites.isEmpty || (rowChange.isEmpty && !untranslatableWrite && !streaming), "only a plain batch job makes further writes")
  require(rejoins >= 0, "a job merges its branches again a number of times, or not at all")
  require(rejoins == 0 || (rowChange.isEmpty && !untranslatableWrite && !boundary && !streaming), "branches that rejoin are part of a plain read-transform-write")
  require(
    inputs.forall(_.rows.isEmpty) || (inputs.size == 1 && groupBy.isEmpty && rowChange.isEmpty && !untranslatableWrite && !streaming),
    "only a plain read-transform-write of one input reads rows (ScenarioRows)"
  )

  /** Where the job's writes land, the main one first: every write it makes. */
  def writtenLocations: List[String] = output.location :: extraWrites.map(_.output.location)

  /** How many writes the job makes. */
  def writes: Int = 1 + extraWrites.size
}

/** The rows a scenario's job writes to its main output, for the scenarios whose check is about values (`ScenarioInput.rows`):
  * the input's rows the job's filter keeps (`filterColumn > 0`), each projected through the job's columns, in order. A job whose
  * input has no rows writes none; only a plain job of one input has rows (`ScenarioJob` requires it). What an adapter that runs
  * the job on a real engine writes is the same, so an adapter with no engine of its own (the reference adapter, a protocol test)
  * can evaluate the checks on these.
  */
object ScenarioRows {

  def of(job: ScenarioJob): List[Map[String, Any]] =
    job.inputs.head.rows
      .filter(row => job.filterColumn.forall(c => positive(row.getOrElse(c, null))))
      .map(row => job.columns.map(c => c.name -> value(c.source, row)).toMap)

  private def positive(value: Any): Boolean = value match {
    case n: java.lang.Number => n.longValue > 0
    case _                   => false
  }

  private def value(source: ColumnSource, row: Map[String, Any]): Any = source match {
    case ColumnSource.FromInput(_, column)    => row.getOrElse(column, null)
    case ColumnSource.CastInput(_, column, _) => row.getOrElse(column, null)
    case ColumnSource.NonNullLong(v)          => v
    case ColumnSource.UniqueId                => java.util.UUID.randomUUID.toString
    // a row count is the count of a group, and a grouping job reads no rows (ScenarioJob)
    case ColumnSource.RowCount => throw new IllegalArgumentException("a job that reads rows does not group them")
  }
}

/** What running a scenario through an adapter produced. `statuses` are the `ContractValidationEvent`
  * statuses the adapter published to the sink it was given, in order; the rest is read from the last of
  * those events, so an adapter fills it in by handing `RecordingSink` to its enforcement and asking the
  * sink (`RecordingSink.passed` / `rejected`).
  */
sealed trait ScenarioOutcome {
  def statuses: List[String]

  /** The output columns the adapter's fingerprint reported non-deterministic (empty when it computed none). */
  def nonDeterministicColumns: Set[String]

  /** `(output field, verdict)` for every static data-quality check reported (`DataQualityVerdict` names). */
  def dataQuality: Set[(String, String)]

  /** Input name -> role-consistency verdict (`RoleConformanceVerdict` names) for every input checked. */
  def roles: Map[String, String]

  /** The declared inputs the adapter could not confirm were read, because a lineage boundary hid them. */
  def unverifiableInputs: Set[String]

  /** For each validation event the adapter published, the engine it named in `job.engine` (`None` when it named none). */
  def eventEngines: List[Option[String]]
}

object ScenarioOutcome {

  /** The write was allowed to proceed. */
  final case class Passed(
      statuses: List[String],
      nonDeterministicColumns: Set[String] = Set.empty,
      dataQuality: Set[(String, String)] = Set.empty,
      roles: Map[String, String] = Map.empty,
      unverifiableInputs: Set[String] = Set.empty,
      eventEngines: List[Option[String]] = Nil
  ) extends ScenarioOutcome

  /** The write was blocked; `violationTypes` are the distinct `ViolationType`s reported. */
  final case class Rejected(
      violationTypes: Set[String],
      statuses: List[String],
      nonDeterministicColumns: Set[String] = Set.empty,
      dataQuality: Set[(String, String)] = Set.empty,
      roles: Map[String, String] = Map.empty,
      unverifiableInputs: Set[String] = Set.empty,
      eventEngines: List[Option[String]] = Nil
  ) extends ScenarioOutcome
}

/** How a scenario's job is attached to Invaract when it is not handed its contract in code: through the engine's own
  * configuration alone, as a platform attaches a job whose source it does not own (`ConformanceAdapter.attached`). The kit
  * runs what the attachment needs (a contract registry, a location service, the files a setting names) and gives the adapter
  * the settings, by their neutral names, that point at them.
  */
sealed trait Attachment

object Attachment {

  /** The contract is fetched from a contract registry the kit runs, named `registry://<id>@<version>` with `registryUrl`;
    * `held = false`: the registry does not hold it. */
  final case class Registry(held: Boolean = true) extends Attachment

  /** The contract is a file, and its `ref://<id>` locations resolve through a location map (`locationMap`), a `.properties`
    * file holding `locations` (id to location). */
  final case class LocationMap(locations: Map[String, String]) extends Attachment

  /** The contract is a file, and its `ref://<id>` locations resolve through a location service the kit runs (`locationUrl`),
    * which answers for the ids in `locations` and holds no other. */
  final case class LocationService(locations: Map[String, String]) extends Attachment

  /** The contract is a file, and OpenLineage is on: `openLineageUrl` names an endpoint the kit runs (`reachable = false`: a
    * URL nothing answers at, which must cost the job nothing) and `openLineageNamespace` the namespace the events must carry
    * (`OpenLineageConformance`). */
  final case class OpenLineage(reachable: Boolean = true) extends Attachment
}

/** What an adapter reports of a job it ran attached through configuration (`ConformanceAdapter.attached`). Whether its write
  * was allowed or blocked is not part of it: the kit reads that from the validation events the run published. */
sealed trait AttachedRun

object AttachedRun {

  /** The job ran: its writes were checked, and allowed or blocked by the engine's own rejection. */
  case object Ran extends AttachedRun

  /** Invaract stopped the job before it ran (a contract it could not fetch, a location it could not resolve), and
    * `message` is what the job was told. */
  final case class Stopped(message: String) extends AttachedRun
}

/** What a conforming adapter must do with a scenario. */
sealed trait Expectation

/** The violations of a scenario's expectation an adapter that declares `capability` `partial` is not held to, and `why` a
  * partial adapter cannot report them (`Scenarios.partialExcuses`). */
final case class PartialExcuse(capability: Capability, violationTypes: Set[String], why: String)

/** A scenario an adapter that declares `capability` `partial` may refuse as unverifiable (`UNVERIFIABLE_WRITE`) instead of with
  * the violations it expects, and `why` (`Scenarios.partialRefusals`): what the scenario's job does is something the adapter's
  * engine does not state, and refusing is the fail-closed answer. An adapter that can tell is still held to the expected ones. */
final case class PartialRefusal(capability: Capability, why: String)

object Expectation {
  case object Pass extends Expectation

  /** Rejected, with exactly this set of violation types. */
  final case class Reject(violationTypes: Set[String]) extends Expectation

  /** Invaract stops the job before it runs, telling it why in a message that names each of `mentioning` (only a scenario
    * with an `Attachment`: what stops it is something its configuration points at). */
  final case class Stopped(mentioning: Set[String]) extends Expectation
}

/** What a scenario expects an adapter to report beyond allow or block. Each part is checked only when set;
  * `None` means the scenario says nothing about it.
  *
  * @param dataQuality exactly these `(field, verdict)` static data-quality results (the scenario turns
  *   `staticDataQuality` on).
  * @param roles exactly these input -> role-consistency verdicts (the scenario turns `roleConsistency` on).
  * @param unverifiableInputs exactly these declared inputs reported as hidden behind a boundary.
  * @param lineage for each output column, the `(input number, column)` pairs it derives from, read from
  *   the adapter's own translation of the job (`ConformanceAdapter.translation`).
  * @param sensitivity for each output column, the sensitivity tags that reach it from the contract's tagged
  *   input fields, propagated over the adapter's own translation.
  */
final case class Analysis(
    dataQuality: Option[Set[(String, String)]] = None,
    roles: Option[Map[String, String]] = None,
    unverifiableInputs: Option[Set[String]] = None,
    lineage: Option[Map[String, Set[(Int, String)]]] = None,
    sensitivity: Option[Map[String, Set[String]]] = None
) {

  /** True when checking this needs the adapter's translated plan, not just what a run reported. */
  def needsTranslation: Boolean = lineage.isDefined || sensitivity.isDefined
}

/** One engine-neutral behaviour every adapter must show.
  *
  * @param description what the scenario checks, in the kit's terms (it names the test).
  * @param userStory the same scenario from the point of view of the team whose job it is: what their job does and what
  *   Invaract does about it, in plain words with no engine or Invaract jargon. A survey of a new engine, the capability
  *   page and `ScenarioCatalogue` show it beside the technical description, so a person who has never read the kit can
  *   tell what each scenario is protecting them from. Required, so a new scenario cannot be added without one.
  * @param focus the capabilities this scenario is the evidence for: an adapter that declares one of
  *   these `supported` or `partial` is claiming this scenario passes on it.
  * @param expectNonDeterministic when set, exactly these output columns must be reported non-deterministic by the
  *   adapter's fingerprint (the scenario turns `computeFingerprint` on) - the check that an engine's own
  *   function names reach the shared catalog.
  * @param analysis what the scenario expects the adapter to report beyond allow or block (see `Analysis`).
  * @param operations what the job itself needs the engine to do (read, write) - an adapter that
  *   cannot do those cannot run the scenario at all.
  * @param attach how the job is attached to Invaract through the engine's configuration alone (`Attachment`); `None`, the
  *   adapter is handed the contract and options in code (`ConformanceAdapter.run`).
  */
final case class Scenario(
    id: String,
    description: String,
    userStory: String,
    focus: Set[Capability],
    contract: Contract,
    job: ScenarioJob,
    options: VerificationOptions,
    expect: Expectation,
    expectNonDeterministic: Option[Set[String]] = None,
    analysis: Analysis = Analysis(),
    operations: Set[Capability] = Set(Capability.ReadBatch, Capability.WriteBatch),
    attach: Option[Attachment] = None
) {
  require(userStory.trim.nonEmpty, s"scenario '$id' needs a userStory: what it means for the team whose job it is")
  require(
    attach.isEmpty || (options == VerificationOptions() && expectNonDeterministic.isEmpty && analysis == Analysis()),
    s"scenario '$id' is attached through configuration, which gives the adapter no options in code and reports only a verdict"
  )
  require(
    attach.isDefined || !expect.isInstanceOf[Expectation.Stopped],
    s"scenario '$id': only a job attached through configuration can be stopped by what its configuration points at"
  )
}
