// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import java.util.Locale
import com.invaract.contract.PartitionOverwriteModes
import com.invaract.ir.CatalogIdentity
import com.invaract.verification.WritePartitioning

import org.apache.spark.sql.catalyst.analysis.{NamedRelation, ResolvedIdentifier}
import org.apache.spark.sql.catalyst.catalog.{CatalogTable => SparkCatalogTable}
import org.apache.spark.sql.catalyst.plans.logical.{
  AppendData,
  CreateTableAsSelect,
  DeleteFromTable,
  LogicalPlan,
  OverwriteByExpression,
  OverwritePartitionsDynamic,
  ReplaceTableAsSelect,
  RowLevelWrite
}
import org.apache.spark.sql.catalyst.streaming.WriteToStream
import org.apache.spark.sql.connector.catalog.StagedTable
import org.apache.spark.sql.execution.command.{CreateDataSourceTableAsSelectCommand, InsertIntoDataSourceDirCommand}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.execution.datasources.{DataSourceUtils, InsertIntoHadoopFsRelationCommand, SaveIntoDataSourceCommand}
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.types.{StructField, StructType}

/** Everything needed to represent one Spark write command as `ir.Write`:
  * where it writes, the (untranslated) plan being written, its format and
  * save mode, the schema to verify a contract's output against, and an
  * optional diagnostic if something had to be guessed. `query` is left
  * untranslated — the actual recursive translation (and diagnostic
  * accumulation for the *rest* of the plan tree) stays with
  * `SparkPlanAdapter.Translator`; this is pure, stateless extraction from
  * one command node, reusable by callers that don't want a full
  * translation (see `ContractEnforcementRule`/`SparkAdapterListener`
  * below).
  */
private[sparkadapter] case class WriteCommandInfo(
  location: String,
  query: LogicalPlan,
  format: Option[String],
  saveMode: Option[String],
  outputSchema: StructType,
  diagnostic: Option[Diagnostic] = None,
  // The catalog+identifier a V2 write's target resolved to, when the write
  // shape has one (AppendData/OverwriteByExpression/
  // OverwritePartitionsDynamic/RowLevelWrite - the same four cases
  // namedRelationLocationAndFormat already resolves a DataSourceV2Relation
  // for). `None` for every V1/Hive/streaming shape, and for a V2 write
  // that couldn't resolve both a catalog and an identifier.
  //
  // Deliberately NOT the resolved `Table` handle itself (an earlier version
  // of this field carried that instead) - confirmed empirically (a real
  // suite-ordering failure, not assumed) that the `Table` object captured
  // from the *analyzed* plan can fail to see a just-committed Iceberg
  // snapshot even after an explicit `.refresh()`, specifically when a prior
  // suite in the same JVM has already exercised Iceberg's own catalog/table
  // caching - while a plain SQL query against the same table, and a fresh
  // `TableCatalog.loadTable(identifier)` call, both see it correctly. This
  // mirrors why `SparkAdapterListener.deltaVersionOf`'s `DeltaLog.forTable`
  // call (a fresh lookup by path, never a captured object) was never
  // affected by the same class of problem. `CatalogPlugin`/`Identifier` are
  // Spark's own stable, compile-time-available connector.catalog types -
  // not Iceberg- or Delta-specific - so this file stays free of a
  // compile-time dependency on either; a consumer (`SparkAdapterListener`,
  // for `icebergSnapshotId`) does its own fresh `loadTable` call plus
  // reflective, class-name-based dispatch on the concrete runtime type
  // `loadTable` returns, the same convention `streamSinkFormatOf`/
  // `reflectiveSinkPath` already use below.
  catalogTableRef: Option[
    (org.apache.spark.sql.connector.catalog.CatalogPlugin, org.apache.spark.sql.connector.catalog.Identifier)
  ] = None,
  // Which row-level DML this write actually was - "merge"/"update"/
  // "delete" - populated only by the three write shapes where `saveMode`
  // is `None` (in-place mutation isn't append/overwrite/ignore/error, so
  // saveMode can't carry this) and set by `deltaRowLevelDml`/
  // `dsv2RowLevelWrite`/`deleteFromTable` below. `None` everywhere else,
  // deliberately not duplicating what `saveMode` already conveys for a
  // plain append/overwrite/create.
  operation: Option[String] = None,
  // The data-catalog identity this write actually resolved to - see
  // CatalogIdentitySupport's own doc for how each case below derives it
  // (never guessed: only from a CatalogTable/Identifier+CatalogPlugin
  // already reachable at that case's own call site). `None` for a write
  // genuinely not catalog-registered (a bare path write/directory export),
  // not "not yet computed."
  catalogIdentity: Option[CatalogIdentity] = None,
  // Which columns the write's target is partitioned by, when that's a
  // knowable, static property of the target itself - a V1 FileFormat
  // write's own `partitionColumns`/`.partitionBy()` request (confirmed
  // empirically, a real throwaway probe against a live session, not
  // assumed - see this field's callers below for the per-shape source),
  // a catalog table's `CatalogTable.partitionColumnNames`, or a DSv2
  // table's `Table.partitioning()` transforms rendered via `.describe()`
  // (`"part"` for a plain identity partition column, `"bucket(4, id)"`/
  // `"days(ts)"` for a derived one - the same strings `SHOW CREATE TABLE`
  // itself would render). This is the write's target's partitioning
  // *schema* - which column(s)/transform(s) it's partitioned by - not
  // which specific partition *values* this particular write's rows
  // happened to touch (Spark exposes no such per-write metric the way it
  // does `numOutputRows`/`numOutputBytes`/`numFiles` - see `WriteEvent`'s
  // own doc). `Nil` for a write with no knowable partitioning through the
  // mechanism used at that case's call site - a genuinely unpartitioned
  // target and "not attempted for this shape" both collapse to `Nil`,
  // the same convention `schema: List[WriteFieldInfo]` (not
  // `Option[List[...]]`) already uses elsewhere on this same
  // `WriteEvent`.
  partitionColumns: List[String] = Nil,
  // How the write lays out its data as `check.partitioning` judges it: the
  // columns it partitions by and what an overwrite replaces. Unlike
  // `partitionColumns` above, `None` means "Spark does not say" - set only
  // for the shapes `PartitioningSupport`'s doc lists, where both are
  // stated; `Some(WritePartitioning(Nil, _))` is a write known to be
  // unpartitioned.
  partitioning: Option[WritePartitioning] = None,
  // What the write computes, when `query` is not it: a Delta MERGE's `query` is its source (what the contract's inputs
  // are checked against), this its clauses over the target joined to the source (`mergeClauses`). Column lineage is
  // traced through it; it is never verified.
  lineageQuery: Option[LogicalPlan] = None,
  // Where the table is stored when the write's location is its catalog name: a table this write creates, when Spark's
  // configuration says (`createdTableLocation`; it has no storage yet), or one a row-level operation rewrites
  // (`storedTableLocation`) - the location openlineage-spark names it by. Lineage and notifications only - never
  // checked, never the catalog identity a contract's `catalog` is held to.
  createdAt: Option[String] = None,
  // Whether everything the job wrote in the statement is in `query`, subqueries included. False for a command that holds some of it
  // beside its query: the value an UPDATE sets, the condition of a DELETE. True for one Spark has rewritten for a V2 table, whose
  // command holds a condition of Spark's own instead: which files to read.
  queryIsWhole: Boolean = false
)

/** One entry per Spark write-command *shape* this module recognizes — see
  * docs/SPARK_ADAPTER.md's "Translation coverage" for what each of the
  * three shapes below actually is, and docs/ADDING_A_SPARK_CONNECTOR.md
  * for the process a new connector follows to potentially add a fourth.
  *
  * ## Why this exists
  *
  * Before this, "is this plan a write, and what does it mean" was
  * implemented three separate times: once in
  * `SparkPlanAdapter.Translator.translatePlan` (to actually translate
  * it), once in `ContractEnforcementRule.verifyOrThrow` (just to pull the
  * right output schema — a `Command` node's own `.schema` is empty, so
  * this needs the underlying query's), and once in
  * `SparkAdapterListener.onSuccess` (just to decide whether to capture a
  * write for `demo/output/report.json`). Three independent
  * `case cmd: X =>` matches, hand-kept in lockstep. Both of this module's
  * real Delta-support bugs were exactly a write shape added to
  * `translatePlan` and missed in one of the other two matches — not a
  * one-off mistake, a structural hazard built into having the same fact
  * ("is this a write, and what schema does it write") encoded three
  * times.
  *
  * `combined` is now the single source of truth all three sites consult.
  * Adding a write shape here reaches every site that needs it
  * automatically — there is no second match to remember, and the
  * `WriteCommandInfo` shape makes it structurally impossible to translate
  * a write without also supplying the schema `ContractEnforcementRule`
  * needs, the way the original Delta bug did.
  */
private[sparkadapter] object WriteCommandSupport {

  private val insertIntoHadoopFsRelation: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: InsertIntoHadoopFsRelationCommand =>
      WriteCommandInfo(
        location = cmd.outputPath.toString,
        query = cmd.catalogTable.fold(unwrapWriteWrapper(cmd.query))(_ => AddedProjections.removedFromInsert(unwrapWriteWrapper(cmd.query))),
        format = SparkPlanAdapter.formatOf(cmd.fileFormat),
        saveMode = SparkPlanAdapter.saveModeOf(cmd.mode),
        outputSchema = cmd.query.schema,
        // `catalogTable` is `None` for a bare `.parquet(path)`/`.save(path)`
        // write - genuinely not catalog-registered, confirmed empirically
        // (docs/connectors/hive.md's "External tables" write-then-register
        // comparison) - and `Some` for a `.saveAsTable()` append onto an
        // existing V1 table, which this same command also handles.
        catalogIdentity = cmd.catalogTable.map(CatalogIdentitySupport.fromCatalogTable),
        // `partitionColumns: Seq[Attribute]` - confirmed empirically (a
        // real throwaway probe, since deleted) that a
        // `.partitionBy("part").parquet(dir)` write's analyzed
        // InsertIntoHadoopFsRelationCommand carries exactly `Seq(part)`
        // here, `Seq.empty` for an unpartitioned write - the same field
        // ParquetConnectorSpec's own "partitionBy columns are present"
        // feature-surface test already relies on being part of
        // `query.output` without extracting it separately until now.
        partitionColumns = cmd.partitionColumns.map(_.name).toList,
        partitioning = Some(PartitioningSupport.fileWrite(cmd.partitionColumns.map(_.name).toList, cmd.options, cmd.staticPartitions.size))
      )
  }

  // Delta Lake (and any other CreatableRelationProvider-based source
  // written via `.save(...)` rather than Spark's FileFormat-based write
  // path above) goes through this command instead of
  // InsertIntoHadoopFsRelationCommand - confirmed empirically against a
  // real Delta-enabled session, not assumed (see docs/SPARK_ADAPTER.md's
  // "Delta Lake support" section): `df.write.format("delta").save(path)`
  // analyzes to exactly this node, with Delta's own DeltaDataSource as
  // `dataSource`. No connector-specific code or dependency is needed to
  // translate it: SaveIntoDataSourceCommand and DataSourceRegister are
  // both plain, public spark-sql classes already on this module's
  // existing Spark dependency, and any CreatableRelationProvider that
  // also mixes in DataSourceRegister (as Delta's does, and as JDBC's
  // does) gets a precise format for free via `formatOf`.
  private val saveIntoDataSource: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: SaveIntoDataSourceCommand =>
      // The options can hold a password (a JDBC write's), so neither the location nor a message ever shows the map.
      def option(name: String): Option[String] = cmd.options.collectFirst { case (k, v) if k.equalsIgnoreCase(name) => v }
      val kafka = SparkPlanAdapter.formatOf(cmd.dataSource).contains(KafkaSupport.Format)
      val (location, diagnostic) = (option("path"), option("url"), option("dbtable")) match {
        case _ if kafka =>
          val (topic, problem) = KafkaSupport.writeLocation(option)
          (topic, problem.map(Diagnostic("SaveIntoDataSourceCommand", _)))
        case (Some(path), _, _)          => (path, None)
        case (None, Some(url), Some(tbl)) => (SparkPlanAdapter.jdbcLocation(url, tbl), None)
        case _ =>
          val source = cmd.dataSource.getClass.getSimpleName
          val msg = s"No 'path' option on a $source write, and no JDBC url and table; it has no location Invaract can name"
          (s"$source(no path)", Some(Diagnostic("SaveIntoDataSourceCommand", msg)))
      }
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = SparkPlanAdapter.formatOf(cmd.dataSource),
        saveMode = SparkPlanAdapter.saveModeOf(cmd.mode),
        outputSchema = cmd.query.schema,
        diagnostic = diagnostic,
        // `.partitionBy(...)` on a CreatableRelationProvider write (Delta's
        // `.save(path)` included) doesn't reach this command as a typed
        // field the way InsertIntoHadoopFsRelationCommand's own
        // `partitionColumns` does - DataFrameWriter.saveToV1Source encodes
        // it into `options` instead, under
        // `DataSourceUtils.PARTITIONING_COLUMNS_KEY` ("__partition_columns"),
        // JSON-array-encoded. Confirmed empirically (a real throwaway
        // probe, since deleted, against a live Delta session): a
        // `.partitionBy("part").format("delta").save(path)` write's
        // analyzed SaveIntoDataSourceCommand.options contains exactly
        // `"__partition_columns" -> "[\"part\"]"`; the key is absent
        // entirely for an unpartitioned write - decoded via Spark's own
        // public `DataSourceUtils.decodePartitioningColumns`, the same
        // mechanism that encoded it, rather than hand-parsing the JSON.
        partitionColumns = cmd.options.get(DataSourceUtils.PARTITIONING_COLUMNS_KEY)
          .map(DataSourceUtils.decodePartitioningColumns(_).toList)
          .getOrElse(Nil),
        // A write given `.partitionBy(...)` says how it is partitioned; a Delta
        // write given none is partitioned as Delta decides from the table's own
        // log (PartitioningSupport.deltaSave). Any other source given none: unknown.
        partitioning = cmd.options.get(DataSourceUtils.PARTITIONING_COLUMNS_KEY) match {
          case Some(encoded) =>
            Some(WritePartitioning(DataSourceUtils.decodePartitioningColumns(encoded).toList, PartitioningSupport.configuredMode(cmd.options)))
          case None if SparkPlanAdapter.formatOf(cmd.dataSource).contains("delta") =>
            PartitioningSupport.deltaSave(location, SparkPlanAdapter.saveModeOf(cmd.mode), cmd.options)
          case None => None
        }
      )
  }

  // `.saveAsTable(...)`/`CREATE TABLE ... USING <format> AS SELECT ...`
  // against a *new* V1 data source table - confirmed empirically (see
  // docs/SPARK_ADAPTER.md's "Fail-closed on unverifiable writes" section):
  // analyzes to this command wrapping the actual data write, distinct
  // from both shapes above. `table.provider` is already the clean format
  // string `formatOf` derives from `DataSourceRegister` elsewhere - no
  // lookup needed here.
  //
  // A path-less new-table create (no explicit `.option("path", ...)`) is a
  // real, previously-documented-but-unfixed gap (see Parquet's own "shared
  // pitfall" write-up in docs/SPARK_ADAPTER.md): `cmd.table.storage.locationUri`
  // is unset at analysis time for a MANAGED table - Spark only populates it
  // when `CreateDataSourceTableAsSelectCommand.run()` actually executes,
  // via `SessionCatalog.defaultTablePath`. Falling back to the bare
  // qualified identifier (as this used to) produces a location that can
  // never agree with the nested `InsertIntoHadoopFsRelationCommand`'s real
  // physical path - confirmed empirically (not assumed) via the Avro
  // connector pass: `spark_catalog.default.t` vs.
  // `file:/warehouse/t`, unconditionally unequal, so no single contract
  // `location` value could ever satisfy both checks for the exact same
  // logical write. Fixed by computing the identical
  // `SessionCatalog.defaultTablePath` Spark itself will use - the same
  // "ask the active session's own resolution logic" technique
  // `StateChangingCallSupport.resolveIdentifier` already uses for Iceberg's
  // `CALL` procedures - so the two now agree by construction, the same
  // guarantee the DSv2 `StagedTable` fix below already gives the V2 side.
  private val createDataSourceTableAsSelect: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: CreateDataSourceTableAsSelectCommand =>
      val (location, diagnostic) = cmd.table.storage.locationUri match {
        case Some(uri) => (uri.toString, None)
        case None =>
          scala.util.Try(
            SparkAdapterListener.activeSession.sessionState.catalog.defaultTablePath(cmd.table.identifier)
          ) match {
            case scala.util.Success(uri) => (uri.toString, None)
            case scala.util.Failure(_) =>
              val msg = s"No storage location on new table '${cmd.table.identifier}', and its default " +
                "warehouse path could not be resolved; using its table identifier as a best-effort location"
              (cmd.table.identifier.unquotedString, Some(Diagnostic("CreateDataSourceTableAsSelectCommand", msg)))
          }
      }
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = cmd.table.provider,
        saveMode = SparkPlanAdapter.saveModeOf(cmd.mode),
        outputSchema = cmd.query.schema,
        diagnostic = diagnostic,
        catalogIdentity = Some(CatalogIdentitySupport.fromCatalogTable(cmd.table)),
        // `CatalogTable.partitionColumnNames` - confirmed empirically (a
        // real throwaway probe, since deleted) that a
        // `.partitionBy("part").saveAsTable(...)` new V1 table's resolved
        // `cmd.table` already carries exactly `Seq(part)` here.
        partitionColumns = cmd.table.partitionColumnNames.toList,
        // a new table is written whole: nothing of it exists for an overwrite to keep
        partitioning = Some(WritePartitioning(cmd.table.partitionColumnNames.toList, PartitionOverwriteModes.Static))
      )
  }

  // Streaming writes (`.writeStream.start(...)`/`.toTable(...)`) analyze to
  // a single WriteToStream node, emitted once per query - not once per
  // micro-batch (confirmed empirically: a real streaming Delta write under
  // Trigger.AvailableNow() produced exactly one WriteToStream instance
  // through injectCheckRule, alongside several per-micro-batch plans) -
  // carrying the query being written (`inputQuery`) and the resolved
  // sink/table. Before this case existed, WriteToStream wasn't
  // Command-shaped, so ContractEnforcementRule's fail-closed policy (which
  // only gates Command-shaped plans) never even saw it: not "fails closed,
  // unverified" like every other gap this module tracks, but genuinely
  // unenforced - a streaming write committed with no contract check at
  // all, confirmed by a probe showing zero of the plans injectCheckRule
  // saw during a real streaming Delta write were Command-shaped, and by
  // `javap` confirming WriteToStream doesn't implement Command. Adding it
  // to this registry - the same one every other write shape goes through -
  // means ContractEnforcementRule.verifyOrThrow verifies it the normal
  // way, no special-casing needed there: see docs/SPARK_ADAPTER.md's
  // "Streaming writes" section.
  //
  // Not a stream into `foreachBatch`: its sink is the job's own function, which hands each micro-batch to code that
  // writes it with ordinary batch writes - and each of those is checked as the write it is (`isForeachBatch`). Judging
  // the stream itself as a write to a place named "ForeachBatchSink" refused every such stream, under any contract.
  private val writeToStream: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case ws: WriteToStream if !isForeachBatchSink(ws.sink) && !KafkaSupport.isSinkTable(ws.sink) =>
      val (location, format, diagnostic) = streamSinkLocationAndFormat(ws)
      WriteCommandInfo(
        location = location,
        query = ws.inputQuery,
        format = format,
        // Streaming's OutputMode (Append/Update/Complete) is a different
        // concept from batch SaveMode (append/overwrite/ignore/error) - not
        // modeled here. StructuralVerifier already skips the save-mode
        // check when the actual side is unknown (None), same as every
        // other format-detection miss elsewhere in this module.
        saveMode = None,
        outputSchema = ws.inputQuery.schema,
        diagnostic = diagnostic,
        // ws.catalogTable is None for a bare `.start(path)`/path-based sink
        // - genuinely not catalog-registered, the same as every other
        // bare-path write shape in this file.
        catalogIdentity = ws.catalogTable.map(CatalogIdentitySupport.fromCatalogTable),
        // Only knowable via the same `catalogTable` this case already
        // reads for `catalogIdentity` above - `Nil` for a path-based sink,
        // the same "not catalog-registered, nothing further to read"
        // reasoning as that field. A KNOWN, narrower gap for a partitioned
        // Delta `.writeStream...toTable(...)` sink specifically, not yet
        // separately confirmed or fixed: `CatalogTable.partitionColumnNames`
        // is confirmed empirically (see `deltaMetadataPartitionColumnsOf`'s
        // own doc) to read `Nil` for a Delta table regardless of whether
        // it's genuinely partitioned - Delta manages partitioning through
        // its own commit log, not `SessionCatalog`. `deltaRowLevelDml`
        // works around this via the DML command's own `TahoeFileIndex`/
        // `DeltaLog` handle; no equivalent handle is available here to
        // reach the same metadata without a live `SparkSession` this
        // case doesn't have (unlike `SparkAdapterListener.deltaVersionOf`,
        // which does).
        partitionColumns = ws.catalogTable.map(_.partitionColumnNames.toList).getOrElse(Nil),
        // what the sink itself says (PartitioningSupport.streamSink): a Delta or
        // file sink's partition columns, or a V2 table's
        partitioning = PartitioningSupport.streamSink(ws.sink, location)
      )
  }

  /** Whether `plan` is a stream into `foreachBatch`, whose writes are checked one micro-batch at a time, as batch writes. */
  def isForeachBatch(plan: LogicalPlan): Boolean = plan match {
    case ws: WriteToStream => isForeachBatchSink(ws.sink)
    case _                 => false
  }

  /** Whether `plan` is a stream checked one micro-batch at a time, not when it starts: a stream into `foreachBatch`
    * (each write its function makes), or into Kafka (`kafkaMicroBatch`: the topic it writes to is in the stream's options,
    * which reach each micro-batch's plan but not the stream's). */
  def isCheckedPerBatch(plan: LogicalPlan): Boolean = plan match {
    case ws: WriteToStream => isForeachBatchSink(ws.sink) || KafkaSupport.isSinkTable(ws.sink)
    case _                 => false
  }

  /** A micro-batch of a stream into Kafka (`WriteToMicroBatchDataSource` over the connector's `KafkaTable`): a write to
    * the topic its options name (`KafkaSupport.writeLocation`), as a batch write to Kafka is. The stream itself is not
    * judged when it starts (`isCheckedPerBatch`): its plan does not say which topic it writes to. */
  private val kafkaMicroBatch: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case w: org.apache.spark.sql.execution.streaming.sources.WriteToMicroBatchDataSource if KafkaSupport.isSinkTable(w.table) =>
      def option(name: String): Option[String] = w.writeOptions.collectFirst { case (k, v) if k.equalsIgnoreCase(name) => v }
      val (location, problem) = KafkaSupport.writeLocation(option)
      WriteCommandInfo(
        location = location,
        query = w.query,
        format = Some(KafkaSupport.Format),
        saveMode = Some("append"),
        outputSchema = w.query.schema,
        diagnostic = problem.map(Diagnostic("WriteToMicroBatchDataSource", _))
      )
  }

  private def isForeachBatchSink(sink: AnyRef): Boolean = sink.getClass.getSimpleName == "ForeachBatchSink"

  /** `WriteToStream.sink` is typed as a generic V2 `Table`, but Delta's
    * `DeltaSink` (and several of Spark's own built-in streaming sinks) is
    * actually a *legacy* V1 `execution.streaming.Sink` wrapped to look like
    * one - and that wrapper's `name()`/`schema()` unconditionally throw
    * `IllegalStateException("should not be called")` (confirmed
    * empirically - `Sink`'s own default implementation). So this can't just
    * call `sink.name()` the way a real V2 `Table` would allow.
    *
    * Tries, in order, each confirmed empirically against a real
    * Delta-enabled session: (1) a populated `catalogTable` - `.toTable(...)`
    * resolves one with `storage.locationUri` and `provider` already filled
    * in, the same fields `createDataSourceTableAsSelect` above uses; (2)
    * `sink.name()`, guarded, for a genuine V2 sink where it doesn't throw;
    * (3) a reflective call to a public `path()` accessor - confirmed
    * present on `DeltaSink` via `javap` and returning the exact physical
    * sink path for a path-based `.start(path)` write - the same
    * reflection-over-a-class-this-module-has-no-compile-time-dependency-on
    * technique `jdbcLocationOf` uses for `JDBCRelation`. If none of those
    * resolve, falls back to the sink's own `toString`, exactly like every
    * other unresolvable-location case elsewhere in this module, with a
    * diagnostic explaining why.
    *
    * Found while adding Parquet connector support
    * (docs/ADDING_A_SPARK_CONNECTOR.md): tier 3 (the reflective `path()`
    * lookup) previously only tried a *public method* named `path` -
    * exactly what `DeltaSink` exposes, but not what Spark's own built-in
    * `org.apache.spark.sql.execution.streaming.FileStreamSink` does (the
    * sink for every plain `FileFormat`-based streaming write -
    * `.writeStream.format("parquet"/"csv"/"json"/"orc"/"text")...`, not
    * just Parquet). `FileStreamSink.name()` throws the same `Sink`-default
    * `IllegalStateException` `DeltaSink.name()` does (confirmed via
    * `javap` and a direct-construction probe - it does *not* override
    * `name()` with a non-throwing implementation, despite first appearing
    * to when only its `toString()` had been observed), so tier 2 already
    * correctly falls through for it. But `FileStreamSink.path` (confirmed
    * via `javap`) is a `private final` field with no public accessor at
    * all - unlike `DeltaSink.path()` - so the old method-only
    * `reflectiveSinkPath` found nothing there either, and every plain
    * `FileFormat`-based streaming write fell all the way to the last-resort
    * `ws.sink.toString` (`"FileSink[<path>]"`, not a bare path) -
    * `OUTPUT_LOCATION_MISMATCH` against any contract's real declared
    * physical location, unconditionally. Real bug, confirmed via
    * `ParquetConnectorSpec` PASS tests that previously failed this way.
    * Fixed by extending `reflectiveSinkPath` to also try the *declared
    * field* directly (`reflectivePrivateField` below) when the public-method
    * lookup finds nothing - the same no-compile-time-dependency-tolerant
    * convention as everywhere else in this file, just extended from
    * "public method" to "declared field" since `FileStreamSink`, while a
    * plain public class already on this module's `provided` Spark
    * dependency, exposes neither `path` nor `fileFormat` as a public
    * method.
    */
  private def streamSinkLocationAndFormat(ws: WriteToStream): (String, Option[String], Option[Diagnostic]) =
    ws.catalogTable match {
      case Some(table) =>
        val location = table.storage.locationUri.map(_.toString).getOrElse(table.identifier.unquotedString)
        (location, table.provider, None)
      case None =>
        scala.util.Try(Option(ws.sink.name())).toOption.flatten match {
          case Some(name) => (name, streamSinkFormatOf(ws.sink), None)
          case _ =>
            reflectiveSinkPath(ws.sink) match {
              case Some(path) => (path, streamSinkFormatOf(ws.sink), None)
              case None =>
                val msg = s"Could not determine a precise location for streaming sink " +
                  s"${ws.sink.getClass.getSimpleName}; using its toString as a best-effort location"
                (ws.sink.toString, streamSinkFormatOf(ws.sink), Some(Diagnostic("WriteToStream", msg)))
            }
        }
    }

  /** `sink` is a `Table` instance, not a `TableProvider`/`RelationProvider`
    * - it doesn't implement `DataSourceRegister` the way the format-source
    * objects `formatOf` matches on do (confirmed for Delta's `DeltaSink` via
    * `javap`), so that mechanism doesn't apply here. Matched by simple class
    * name instead, the same reflection-friendly convention as
    * `jdbcLocationOf`/`unwrapWriteWrapper`.
    *
    * `FileStreamSink` (Spark's own built-in sink for any `FileFormat`-based
    * streaming write, not Parquet-specific) holds its `FileFormat` in a
    * private `fileFormat` field, confirmed via `javap` to have no public
    * accessor - reflected into directly (`reflectiveFileSinkFormat`) and
    * passed through the same `formatOf` every other write shape in this
    * file already uses, since `FileFormat`'s `DataSourceRegister.shortName()`
    * mechanism doesn't care how the instance was obtained.
    */
  private def streamSinkFormatOf(sink: AnyRef): Option[String] =
    if (sink.getClass.getSimpleName == "DeltaSink") Some("delta")
    else if (sink.getClass.getSimpleName == "FileStreamSink") reflectiveFileSinkFormat(sink)
    else None

  private def reflectiveFileSinkFormat(sink: AnyRef): Option[String] =
    reflectivePrivateField(sink, "fileFormat").flatMap(SparkPlanAdapter.formatOf)

  private def reflectiveSinkPath(sink: AnyRef): Option[String] =
    scala.util.Try(sink.getClass.getMethod("path").invoke(sink).toString).toOption
      .orElse(reflectivePrivateField(sink, "path").map(_.toString))

  /** `FileStreamSink`'s `path`/`fileFormat` fields are `private final`, with
    * no public accessor (confirmed via `javap` - unlike `DeltaSink`, which
    * exposes a public `path()` method `reflectiveSinkPath`'s method-based
    * lookup already covers). `setAccessible` is safe here: reading a value
    * already fully constructed on Spark's own public, `provided`-dependency
    * class, not modifying anything.
    */
  private[sparkadapter] def reflectivePrivateField(obj: AnyRef, fieldName: String): Option[AnyRef] =
    scala.util.Try {
      val f = obj.getClass.getDeclaredField(fieldName)
      f.setAccessible(true)
      f.get(obj)
    }.toOption

  // DataSourceV2 catalog writes against an *existing* table -
  // `.saveAsTable(...)` append, `.insertInto(...)`, and
  // `.writeTo(...).append()` all confirmed empirically (via injectCheckRule
  // against a real Delta-enabled session, not assumed) to analyze to this
  // single command, none of them InsertIntoHadoopFsRelationCommand/
  // SaveIntoDataSourceCommand - those are V1 shapes; a DSv2 catalog
  // (Delta's included) always resolves an existing-table write through
  // this V2 command instead. Confirmed previously (see the "Delta Lake
  // operation-surface coverage ledger" in docs/SPARK_ADAPTER.md) to
  // correctly fail closed; this closes it for real.
  private val appendData: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: AppendData =>
      val (location, format, diagnostic) = namedRelationLocationAndFormat(cmd.table)
      val (outputSchema, generatedColumnsDiagnostic) =
        outputSchemaWithTargetOnlyFields(cmd.table, cmd.query, "AppendData")
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = format,
        saveMode = Some("append"),
        outputSchema = outputSchema,
        diagnostic = diagnostic.orElse(generatedColumnsDiagnostic),
        catalogTableRef = catalogTableRefOf(cmd.table),
        catalogIdentity = catalogIdentityOf(cmd.table),
        createdAt = stagedTableLocation(cmd.table),
        partitionColumns = partitionColumnsOf(cmd.table),
        partitioning = partitioningOf(cmd.table, PartitionOverwriteModes.Static)
      )
  }

  // `.writeTo(...).overwrite(condition)` - confirmed empirically to
  // analyze to this command, carrying the same NamedRelation target shape
  // as AppendData above plus a `deleteExpr` (the overwrite predicate -
  // `true` for a full overwrite, an arbitrary expression for a
  // conditional/dynamic-partition one). `ir.Write` has no field for that
  // predicate - not needed for what StructuralVerifier actually checks
  // (schema/format/location/save mode), so this maps to the contract's
  // coarse-grained "overwrite" saveMode uniformly rather than needing an
  // IR extension, unlike what was first assumed (see ROADMAP.md).
  private val overwriteByExpression: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: OverwriteByExpression =>
      val (location, format, diagnostic) = namedRelationLocationAndFormat(cmd.table)
      val (outputSchema, generatedColumnsDiagnostic) =
        outputSchemaWithTargetOnlyFields(cmd.table, cmd.query, "OverwriteByExpression")
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = format,
        saveMode = Some("overwrite"),
        outputSchema = outputSchema,
        diagnostic = diagnostic.orElse(generatedColumnsDiagnostic),
        catalogTableRef = catalogTableRefOf(cmd.table),
        catalogIdentity = catalogIdentityOf(cmd.table),
        createdAt = stagedTableLocation(cmd.table),
        partitionColumns = partitionColumnsOf(cmd.table),
        // replaces what its condition matches (the whole table for a plain overwrite), whichever partitions the rows land in
        partitioning = partitioningOf(cmd.table, PartitionOverwriteModes.Static)
      )
  }

  // `.writeTo(...).overwritePartitions()` - Spark's "dynamic partition
  // overwrite" (replace only the partitions the query's rows actually
  // touch, leaving the rest untouched). Confirmed empirically (a real
  // Iceberg-enabled session, not assumed - see docs/SPARK_ADAPTER.md's
  // Iceberg section) to be a real, previously-unrecognized write shape:
  // Command-shaped, not on FailClosedCommands' safe list, so it was
  // already failing closed rather than silently passing - this closes it
  // for real instead. Exact same NamedRelation-`table`-plus-`query` shape
  // as AppendData/OverwriteByExpression above (confirmed via `V2WriteCommand`,
  // the shared supertype all three implement), so it reuses the same two
  // helpers rather than re-deriving anything connector- or shape-specific.
  // Maps to the contract's coarse-grained "overwrite" saveMode, the same
  // approximation OverwriteByExpression's own conditional/dynamic case
  // already makes - StructuralVerifier's save-mode check doesn't
  // distinguish "overwrite everything" from "overwrite only the touched
  // partitions" any more than it does "overwrite matching a predicate".
  private val overwritePartitionsDynamic: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: OverwritePartitionsDynamic =>
      val (location, format, diagnostic) = namedRelationLocationAndFormat(cmd.table)
      val (outputSchema, generatedColumnsDiagnostic) =
        outputSchemaWithTargetOnlyFields(cmd.table, cmd.query, "OverwritePartitionsDynamic")
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = format,
        saveMode = Some("overwrite"),
        outputSchema = outputSchema,
        diagnostic = diagnostic.orElse(generatedColumnsDiagnostic),
        catalogTableRef = catalogTableRefOf(cmd.table),
        catalogIdentity = catalogIdentityOf(cmd.table),
        createdAt = stagedTableLocation(cmd.table),
        partitionColumns = partitionColumnsOf(cmd.table),
        // replaces only the partitions the query's rows land in: Spark's dynamic overwrite, also what an
        // `INSERT OVERWRITE` into a V2 table plans when spark.sql.sources.partitionOverwriteMode is dynamic
        partitioning = partitioningOf(cmd.table, PartitionOverwriteModes.Dynamic)
      )
  }

  // `.format("delta").saveAsTable(...)` on a *new* table, and
  // `.writeTo(...).createOrReplace()` - confirmed empirically to both
  // analyze to this V2 command (not CreateDataSourceTableAsSelectCommand,
  // which only V1 sources use for a new-table saveAsTable). `name`
  // resolves to a ResolvedIdentifier, not yet a full CatalogTable with a
  // storage location, since the table doesn't exist yet at analysis time
  // - so unlike createDataSourceTableAsSelect above, there is no physical
  // path to prefer; the qualified catalog identifier is the best
  // available location. `tableSpec.provider` gives format directly, the
  // V2 counterpart of `cmd.table.provider` above.
  private val replaceTableAsSelect: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: ReplaceTableAsSelect =>
      val (location, diagnostic) = v2CreateOrReplaceLocation(cmd.name, "ReplaceTableAsSelect")
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = cmd.tableSpec.provider,
        // A REPLACE (with or without OR CREATE) always replaces the
        // table's entire prior content wholesale - unlike
        // OverwriteByExpression above, there's no partial/conditional
        // case to blur, so "overwrite" is exact here, not an
        // approximation.
        saveMode = Some("overwrite"),
        outputSchema = cmd.query.schema,
        diagnostic = diagnostic,
        catalogIdentity = v2CreateOrReplaceCatalogIdentity(cmd.name),
        createdAt = createdTableLocation(cmd.name, cmd.tableSpec.location, cmd.writeOptions),
        // `partitioning: Seq[Transform]` is a direct field on this case
        // class (confirmed empirically, a real throwaway probe since
        // deleted, against a live Delta-catalog session: a
        // `.partitionBy("part").format("delta").saveAsTable(...)` new
        // table's analyzed ReplaceTableAsSelect carries exactly
        // `Seq(identity(part))` here) - the table's own declared
        // partitioning, available even pre-commit since it's part of the
        // CREATE/REPLACE request itself, not something that only exists
        // once the table's data actually commits (unlike the location
        // `v2CreateOrReplaceLocation` above can't yet trust for a staged
        // table). See `partitionColumnsOf`'s own doc for the `.describe()`
        // rendering.
        partitionColumns = cmd.partitioning.toList.map(_.describe()),
        // the table is replaced whole
        partitioning = PartitioningSupport.identityColumns(cmd.partitioning).map(WritePartitioning(_, PartitionOverwriteModes.Static))
      )
  }

  // `.writeTo(...).create()` - explicit-create V2 CTAS (fails if the
  // table already exists, unless `ignoreIfExists` - `CREATE TABLE IF NOT
  // EXISTS ... AS SELECT`). Confirmed empirically (a real Iceberg-enabled
  // session, not assumed) to be a real, previously-unrecognized write
  // shape distinct from `ReplaceTableAsSelect` above - `.saveAsTable()`
  // and `.writeTo(...).createOrReplace()` both map to REPLACE semantics
  // under a V2 catalog (confirmed via the same probe), but a bare,
  // explicit `.writeTo(...).create()` produces this separate command -
  // was Command-shaped, not on FailClosedCommands' safe list, so it was
  // already failing closed rather than silently passing; not
  // Iceberg-specific - any DSv2-catalog connector's explicit-create CTAS
  // hits the identical gap, closed here once for all of them. Same
  // `name`/`tableSpec`/`query` shape as ReplaceTableAsSelect, so it
  // reuses the same location-resolution helper.
  private val createTableAsSelect: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: CreateTableAsSelect =>
      val (location, diagnostic) = v2CreateOrReplaceLocation(cmd.name, "CreateTableAsSelect")
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = cmd.tableSpec.provider,
        // ignoreIfExists distinguishes CREATE TABLE IF NOT EXISTS (silently
        // skip if the table's already there) from a bare CREATE TABLE
        // (error if it is) - the same distinction SaveMode.Ignore/
        // SaveMode.ErrorIfExists make on the V1 side.
        saveMode = Some(if (cmd.ignoreIfExists) "ignore" else "error"),
        outputSchema = cmd.query.schema,
        diagnostic = diagnostic,
        catalogIdentity = v2CreateOrReplaceCatalogIdentity(cmd.name),
        createdAt = createdTableLocation(cmd.name, cmd.tableSpec.location, cmd.writeOptions),
        // Same direct `partitioning: Seq[Transform]` field as
        // ReplaceTableAsSelect above - see that case's own comment.
        partitionColumns = cmd.partitioning.toList.map(_.describe()),
        partitioning = PartitioningSupport.identityColumns(cmd.partitioning).map(WritePartitioning(_, PartitionOverwriteModes.Static))
      )
  }

  /** Shared by `replaceTableAsSelect`/`createTableAsSelect` above: both
    * commands name their (not-yet-existing, or about-to-be-replaced)
    * target the same way - a `LogicalPlan` that's a `ResolvedIdentifier`
    * once analyzed, with no physical storage location yet since the table
    * doesn't exist until this write actually runs. Kept in one place so
    * the two can't drift into two subtly different fallback messages for
    * what's really the same situation.
    */
  /** Where a table `name` creates is stored: the location the statement gives it (`LOCATION`, a `path` option), else
    * the one its catalog gives a new table - the session catalog's default table path, or an Iceberg Hadoop or JDBC
    * catalog's `<warehouse>/<namespace>/<table>`. `None` for any other catalog (a Hive, REST or Glue Iceberg catalog
    * decides at creation), or a name not yet resolved. */
  private[sparkadapter] def createdTableLocation(name: LogicalPlan, location: Option[String], options: Map[String, String]): Option[String] =
    location.orElse(options.get("path")).orElse(name match {
      case ri: ResolvedIdentifier => defaultTableLocation(ri.catalog, ri.identifier)
      case _                      => None
    })

  /** The same, for the table a CREATE/REPLACE stages before it commits: the location it was staged with, else its
    * catalog's default. `None` for a table not being created. */
  /** A DataSourceV2 CREATE or REPLACE TABLE AS SELECT whose new table's location its catalog decides (no `createdAt`:
    * an Iceberg REST, Hive or Glue catalog, any catalog Invaract cannot compute a layout for). Spark fills the new table
    * with an append (`AppendData`, which Invaract checks too) that knows where the catalog put it (`stagedTableLocation`,
    * or the created table's own properties): that write names the output in lineage, not this one, so one table is one
    * dataset, named where it is stored, as openlineage-spark names it. */
  private[sparkadapter] def namedByInnerWrite(plan: LogicalPlan): Boolean = plan match {
    case _: CreateTableAsSelect | _: ReplaceTableAsSelect => combined.lift(plan).exists(_.createdAt.isEmpty)
    case _                                                 => false
  }

  /** Where the table a CREATE or REPLACE TABLE AS SELECT made is stored, once it exists: a fresh look-up in its catalog.
    * `None` for any other plan, or a table that reports no location. */
  private[sparkadapter] def createdTableLocationAfterCommit(plan: LogicalPlan): Option[String] = {
    val name = plan match {
      case c: CreateTableAsSelect  => Some(c.name)
      case r: ReplaceTableAsSelect => Some(r.name)
      case _                       => None
    }
    name.collect { case ri: ResolvedIdentifier => ri }.flatMap(ri => scala.util.Try(Option(
      ri.catalog.asInstanceOf[org.apache.spark.sql.connector.catalog.TableCatalog].loadTable(ri.identifier).properties.get("location"))).toOption.flatten)
  }

  private[sparkadapter] def stagedTableLocation(table: NamedRelation): Option[String] = table match {
    case v2: DataSourceV2Relation if v2.table.isInstanceOf[StagedTable] =>
      Option(v2.table.properties.get("location")).orElse(
        for { catalog <- v2.catalog; identifier <- v2.identifier; at <- defaultTableLocation(catalog, identifier) } yield at)
    case _ => None
  }

  /** Where a table a row-level operation (MERGE, UPDATE, DELETE) rewrites is stored. The write's location is the table's
    * catalog name; Spark hands the operation a wrapper of the table (`RowLevelOperationTable`) that reports none of its
    * properties, but the table it wraps (`table`) does. Lineage and notifications only, as `createdAt` always is. */
  private[sparkadapter] def storedTableLocation(table: NamedRelation): Option[String] = table match {
    case v2: DataSourceV2Relation =>
      val wrapped = scala.util.Try(v2.table.getClass.getMethod("table").invoke(v2.table)).toOption.collect {
        case t: org.apache.spark.sql.connector.catalog.Table => t
      }
      Option(wrapped.getOrElse(v2.table).properties.get("location"))
    case _ => None
  }

  private def defaultTableLocation(catalog: org.apache.spark.sql.connector.catalog.CatalogPlugin, identifier: org.apache.spark.sql.connector.catalog.Identifier): Option[String] =
    scala.util.Try {
      val session = SparkAdapterListener.activeSession
      val prefix = s"spark.sql.catalog.${catalog.name}"
      if (CatalogIdentitySupport.technologyOfCatalogPlugin(catalog) == "iceberg") {
        // Iceberg's Hadoop and JDBC catalogs store a new table at <warehouse>/<namespace levels>/<table>; any other
        // (Hive, REST, Glue, a custom one) decides for itself
        val conf = (key: String) => session.conf.getOption(s"$prefix.$key")
        val layout = conf("type").exists(t => t.equalsIgnoreCase("hadoop") || t.equalsIgnoreCase("jdbc")) ||
          conf("catalog-impl").exists(i => i.endsWith(".HadoopCatalog") || i.endsWith(".JdbcCatalog"))
        if (layout) conf("warehouse").map(w => (w.stripSuffix("/") +: identifier.namespace :+ identifier.name).mkString("/"))
        else None
      } else if (catalog.name == "spark_catalog")
        Some(session.sessionState.catalog.defaultTablePath(
          org.apache.spark.sql.catalyst.TableIdentifier(identifier.name, identifier.namespace.lastOption)).toString)
      else None
    }.toOption.flatten

  private def v2CreateOrReplaceLocation(name: LogicalPlan, tag: String): (String, Option[Diagnostic]) =
    name match {
      case ri: ResolvedIdentifier =>
        val qualified = qualifiedIdentifier(ri.catalog, ri.identifier)
        val msg = s"No physical location resolved yet for new/replaced table '$qualified' " +
          s"($tag names a table that doesn't exist until this write runs); " +
          "using its qualified catalog identifier as the location"
        (qualified, Some(Diagnostic(tag, msg)))
      case other =>
        val msg = s"Could not resolve a table identifier from $tag's unresolved " +
          s"name (${other.getClass.getSimpleName}); using its toString as a best-effort location"
        (other.toString, Some(Diagnostic(tag, msg)))
    }

  /** The `(CatalogPlugin, Identifier)` pair behind `replaceTableAsSelect`/
    * `createTableAsSelect`'s own target name - real, confirmed gap fixed
    * here: both cases already had `ri.catalog`/`ri.identifier` available
    * via `v2CreateOrReplaceLocation` above, but neither ever threaded a
    * `CatalogIdentity` into their `WriteCommandInfo` before this. Unlike
    * `v2CreateOrReplaceLocation`'s own *location* handling, there is no
    * "unresolved name" fallback needed here: an unresolved `name` simply
    * yields no catalog identity, the same as any other write shape that
    * can't determine one.
    */
  private def v2CreateOrReplaceCatalogIdentity(name: LogicalPlan): Option[CatalogIdentity] =
    name match {
      case ri: ResolvedIdentifier => Some(CatalogIdentitySupport.fromV2(ri.catalog, ri.identifier))
      case _                      => None
    }

  /** Shared by `appendData`/`overwriteByExpression` above and
    * `replaceTableAsSelect`'s `ResolvedIdentifier` case: the exact same
    * `catalogName.namespace.tableName` format both need, kept in one
    * place so the two can never drift into two subtly different qualified
    * forms for what's actually the same underlying table (see this
    * method's use in `namedRelationLocationAndFormat` below for why that
    * matters here specifically, not just as a style preference).
    */
  private def qualifiedIdentifier(catalog: org.apache.spark.sql.connector.catalog.CatalogPlugin, identifier: org.apache.spark.sql.connector.catalog.Identifier): String =
    s"${catalog.name}.${identifier.namespace.mkString(".")}.${identifier.name}"

  /** Shared by `appendData`/`overwriteByExpression` above: both commands'
    * `table: NamedRelation` resolves, for any DataSourceV2 catalog
    * (Delta's included), to a `DataSourceV2Relation` wrapping a `Table`
    * handle — the same handle `SparkPlanAdapter.tableLocationAndFormat`
    * already reads `properties()` from for the analogous
    * `StreamingRelationV2` read case.
    *
    * Three tiers, not two — confirmed necessary empirically, not assumed:
    * `.saveAsTable(...)`/`.writeTo(...).createOrReplace()`/`.create()` on
    * a *new* table produces both a top-level `ReplaceTableAsSelect`/
    * `CreateTableAsSelect` (handled by `replaceTableAsSelect`/
    * `createTableAsSelect` above) *and* an internal, nested `AppendData`
    * against a `StagedTable` (Spark's own public 2-phase-commit protocol
    * for atomic CTAS/RTAS — Delta's `StagedDeltaTableV2` implements it) —
    * both visible to `injectCheckRule` for the same one call. Without this
    * middle tier the two writes would resolve to two different, mismatched
    * locations for what's really one destination, and whichever one a
    * contract's declared location matched, the other would fail with
    * `OUTPUT_LOCATION_MISMATCH`, aborting a genuinely contract-satisfying
    * write.
    *
    * The tier is keyed on `StagedTable` itself (Spark's own public marker
    * for "not committed yet"), not on whether `properties()` happens to
    * omit `"location"` — confirmed empirically, the hard way, that the
    * latter doesn't generalize: Delta's `StagedDeltaTableV2` reports no
    * `"location"` pre-commit, but Iceberg's staged table *does* report one
    * (a real path that turned out not to match `CreateTableAsSelect`'s own
    * qualified-identifier resolution — caught by a real
    * `OUTPUT_LOCATION_MISMATCH` test failure, not assumed to generalize
    * from the Delta case). A staged table's reported location, even when
    * present, isn't trustworthy for this purpose - the table isn't
    * committed yet - so `StagedTable` forces the qualified-identifier tier
    * unconditionally, before `tableLocationAndFormat` is even consulted.
    * `DataSourceV2Relation`'s own `catalog`/`identifier` fields (confirmed
    * populated even for a staged table) give the same qualified form
    * `qualifiedIdentifier` above computes from `ReplaceTableAsSelect`'s/
    * `CreateTableAsSelect`'s own `ResolvedIdentifier` — the two now always
    * agree for the same table by construction, not by coincidence.
    *
    * Falls back to the relation's own `name()` only when neither a
    * physical location nor `catalog`+`identifier` are available.
    */
  private def namedRelationLocationAndFormat(table: NamedRelation): (String, Option[String], Option[Diagnostic]) =
    table match {
      case v2: DataSourceV2Relation =>
        val (rawLocation, format) = SparkPlanAdapter.tableLocationAndFormat(v2.table)
        val location =
          if (v2.table.isInstanceOf[org.apache.spark.sql.connector.catalog.StagedTable]) None else rawLocation
        location match {
          case Some(loc) => (loc, format, None)
          case None =>
            (v2.catalog, v2.identifier) match {
              case (Some(catalog), Some(identifier)) =>
                val qualified = qualifiedIdentifier(catalog, identifier)
                val msg = s"No physical location trusted for write target '$qualified' (a StagedTable pending " +
                  "an atomic CREATE/REPLACE commit isn't committed yet, so any location it reports isn't " +
                  "trustworthy - confirmed empirically that this varies by connector); using its qualified " +
                  "catalog identifier as the location"
                (qualified, format, Some(Diagnostic("V2Write", msg)))
              case _ =>
                val msg = s"No 'location' property and no catalog/identifier on write target '${table.name}'; " +
                  "using its name() as a best-effort location"
                (table.name, format, Some(Diagnostic("V2Write", msg)))
            }
        }
      case _ =>
        val msg = s"Write target ${table.getClass.getSimpleName} is not a DataSourceV2Relation; " +
          "using its name() as a best-effort location"
        (table.name, None, Some(Diagnostic("V2Write", msg)))
    }

  /** The catalog+identifier behind a write's target, when there is one -
    * `None` for anything that isn't a `DataSourceV2Relation` (a V1 write),
    * or a resolved `DataSourceV2Relation` missing either half (a
    * `StagedTable` pending an atomic CREATE/REPLACE commit, same as
    * `namedRelationLocationAndFormat`'s own location fallback - a target
    * that doesn't exist as a real catalog entry yet has nothing this can
    * usefully re-load later).
    *
    * Returns the identifier pair, not the `DataSourceV2Relation`'s own
    * `.table` handle - confirmed empirically (a real suite-ordering
    * failure, not assumed; see `WriteCommandInfo.catalogTableRef`'s own
    * doc) that the resolved `Table` object itself can be stale by the time
    * a post-commit reader inspects it, while a fresh `loadTable` call
    * through the catalog is not.
    */
  private[sparkadapter] def catalogTableRefOf(
    table: NamedRelation
  ): Option[(org.apache.spark.sql.connector.catalog.CatalogPlugin, org.apache.spark.sql.connector.catalog.Identifier)] =
    table match {
      case v2: DataSourceV2Relation =>
        (v2.catalog, v2.identifier) match {
          case (Some(catalog), Some(identifier)) => Some((catalog, identifier))
          case _                                 => None
        }
      case _ => None
    }

  /** `ir.CatalogIdentity` for the same `NamedRelation` target
    * `catalogTableRefOf` above already resolves a `(CatalogPlugin,
    * Identifier)` pair for - deliberately reuses that exact pair (not a
    * second, independent resolution) so the two can never disagree about
    * which write targets are catalog-registered. See this class's own doc
    * for why a `StagedTable`'s catalog/identifier (unlike its physical
    * location) is still trustworthy pre-commit.
    */
  private[sparkadapter] def catalogIdentityOf(table: NamedRelation): Option[CatalogIdentity] =
    catalogTableRefOf(table).map { case (catalog, identifier) => CatalogIdentitySupport.fromV2(catalog, identifier) }

  /** Shared by `appendData`/`overwriteByExpression`/`overwritePartitionsDynamic`/
    * `dsv2RowLevelWrite`/`deleteFromTable` below: a DSv2 `Table`'s own
    * `partitioning(): Array[Transform]`, rendered via each transform's
    * `.describe()` - confirmed empirically (a real throwaway probe, since
    * deleted, against a live Delta-catalog session) that this renders a
    * plain identity partition column as its bare name (`"part"`, not
    * `"identity(part)"` - `Transform.toString` gives the latter, but
    * `.describe()` specifically gives the former, matching how
    * `SHOW CREATE TABLE`/a connector's own `PARTITIONED BY (...)` clause
    * would render it) - and confirmed empirically for a derived transform
    * too (a second real throwaway probe, since deleted, against a live
    * Iceberg table `PARTITIONED BY (bucket(4, id), days(ts), truncate(3,
    * name))`): renders as exactly `"bucket(4, id)"`/`"days(ts)"`/
    * `"truncate(3, name)"`, matching Iceberg's own SQL syntax for
    * declaring them - not a guess from `describe()` being "a stable,
    * public API" alone.
    *
    * `None` for a `StagedTable` (an atomic CREATE/REPLACE pending commit),
    * the same distrust `namedRelationLocationAndFormat`'s own `StagedTable`
    * tier already applies to that table's reported *location* - not
    * separately confirmed one way or the other for `partitioning()`
    * specifically, so treated with the same caution rather than assumed
    * safe. `None` for anything that isn't a resolved `DataSourceV2Relation`
    * at all (a V1 write reaching this by mistake, or an unresolved name).
    */
  private[sparkadapter] def partitionColumnsOf(table: NamedRelation): List[String] =
    table match {
      case v2: DataSourceV2Relation if !v2.table.isInstanceOf[StagedTable] =>
        v2.table.partitioning().toList.map(_.describe())
      case _ => Nil
    }

  /** `WriteCommandInfo.partitioning` for a V2 write into `table` that replaces as `overwriteMode` says: the table's
    * partition columns when it is partitioned by plain columns only (`PartitioningSupport.identityColumns`), and `None`
    * for a derived transform, a `StagedTable` or anything not a resolved `DataSourceV2Relation`, as `partitionColumnsOf`. */
  private def partitioningOf(table: NamedRelation, overwriteMode: String): Option[WritePartitioning] =
    table match {
      case v2: DataSourceV2Relation if !v2.table.isInstanceOf[StagedTable] =>
        PartitioningSupport.identityColumns(v2.table.partitioning().toSeq).map(WritePartitioning(_, overwriteMode))
      case _ => None
    }

  /** A resolved write target can legitimately have fields the write's own
    * `query` doesn't supply, that will still exist in the committed row -
    * Delta's generated columns (`GENERATED ALWAYS AS (...)`, computed by
    * Delta at commit time) and Iceberg's `write.spark.accept-any-schema`
    * partial/narrower writes (the omitted, already-existing column is
    * NULL-filled) are two real, connector-specific *mechanisms* for the
    * same underlying situation. Both were originally two separate special
    * cases here (a Delta-specific reflective metadata lookup for
    * generated columns) until a real Iceberg investigation found the
    * second mechanism and, in confirming it, found this simpler,
    * connector-agnostic fix subsumes the first one too: `cmd.table.schema()`
    * (the resolved `NamedRelation`'s current, already-committed schema -
    * a plain, public API, no reflection) already carries a generated
    * column's *name*, confirmed empirically even though its `.metadata`
    * (the part that would have identified it as specifically "generated")
    * is stripped - so detecting *which* target-only fields are generated
    * was never actually necessary; only whether the target has fields the
    * query doesn't.
    *
    * Why this is safe, not just convenient: by the time a `DataSourceV2Relation`-based
    * write reaches this check rule at all, Spark's own analyzer has
    * *already* validated the write's schema is acceptable against the
    * target - confirmed empirically (a real probe, since deleted) that an
    * Iceberg table *without* `accept-any-schema` rejects a narrower write
    * with `AnalysisException` before it ever produces an `AppendData`
    * node for this rule to see at all. So a genuinely-missing required
    * field (the case `MISSING_OUTPUT_FIELD` exists to catch) is never
    * silenced by this: either Spark's analyzer already rejected the write
    * for real (this code never runs), or the target's own connector has
    * already endorsed the field being absent from `query` as valid,
    * meaning unioning it into `outputSchema` reports what will actually
    * be committed, not what the writer merely provided.
    */
  private def outputSchemaWithTargetOnlyFields(
    table: NamedRelation,
    query: LogicalPlan,
    tag: String
  ): (StructType, Option[Diagnostic]) = {
    val targetFields = table match {
      // Table.columns() (not the deprecated Table.schema()) - a Column
      // only guarantees name/dataType/nullable, exactly what's needed
      // here; no other Column field (default value, generation
      // expression, comment) is used.
      case v2: DataSourceV2Relation =>
        v2.table.columns().toSeq.map(c => StructField(c.name(), c.dataType(), c.nullable()))
      case _ => Seq.empty[StructField]
    }
    val (unioned, targetOnlyFields) = unionNewFields(query.schema, targetFields)
    if (targetOnlyFields.isEmpty) (query.schema, None)
    else {
      val msg = "Target has field(s) not present in the write's own schema " +
        s"(${targetOnlyFields.map(_.name).mkString(", ")}) - a resolved write reaching this point " +
        "means the target's own connector has already endorsed their absence as valid (e.g. a " +
        "Delta generated column, or an Iceberg accept-any-schema partial write), so they're unioned " +
        "into outputSchema as a best-effort approximation of the committed schema."
      (unioned, Some(Diagnostic(tag, msg)))
    }
  }

  /** Shared by `outputSchemaWithTargetOnlyFields` above and
    * `deltaRowLevelDml`'s MERGE schema-evolution branch below: both need
    * "which fields does `candidateFields` have that `base` doesn't (by
    * name), and what does `base` look like with those unioned in" - the
    * exact same computation over two different schema pairs (a target
    * schema vs. the resolved target's own current schema; a target
    * schema vs. an evolving MERGE's source). Returns the *new* fields
    * alongside the unioned `StructType` so each call site can still
    * decide independently whether "no new fields" is worth a diagnostic -
    * they currently differ on that, deliberately (see each caller).
    */
  private def unionNewFields(base: StructType, candidateFields: Seq[StructField]): (StructType, Seq[StructField]) = {
    val baseFieldNames = base.fieldNames.toSet
    val newFields = candidateFields.filterNot(f => baseFieldNames.contains(f.name))
    (StructType(base.fields ++ newFields), newFields)
  }

  // Delta's row-level DML - MERGE INTO / UPDATE / DELETE - all analyze to
  // Delta-internal command classes (org.apache.spark.sql.delta.commands.*),
  // confirmed empirically via injectCheckRule, not assumed. Matched by
  // fully-qualified class name (a Set[String], not `case cmd: X`) and
  // read via plain public-method reflection (`target()`/`catalogTable()`/
  // `source()` are all public, confirmed via javap - no `setAccessible`
  // needed) - the same convention `jdbcLocationOf`/`unwrapWriteWrapper`
  // use, for the same reason: this module has no compile-time dependency
  // on Delta, and these three classes are Delta-internal (undocumented,
  // no cross-version API guarantee), unlike AppendData/
  // OverwriteByExpression/ReplaceTableAsSelect above, which are stable
  // public Spark classes. Wrapped in Try, unlike those: if a future Delta
  // version renames one of these methods, this must degrade to the
  // existing fail-closed default (safe, if unverified) rather than let a
  // raw ReflectiveOperationException escape into a real Spark job -
  // `Function.unlift` turns "guard matched but extraction failed" into
  // "this case isn't defined after all," not a thrown exception.
  //
  // What this verifies, and - just as importantly - what it deliberately
  // doesn't: row-level DML has no "new output" the way every other write
  // shape does (a MERGE/UPDATE/DELETE's own `output` is a row-count
  // summary, not data - confirmed empirically), so there's no committed
  // schema to check a contract's declared fields against the usual way.
  // What's genuinely checkable, and what this checks: that the operation
  // actually targets the contract's declared output location (catching a
  // real mistake - operating on the wrong table) and that the target's
  // *current* schema still satisfies the contract (catching schema
  // drift). The operation's actual row-level logic - the merge condition,
  // which columns an UPDATE touches, whether a DELETE is unconditional -
  // is NOT verified: there is no contract vocabulary for that yet (see
  // docs/CONTRACT_MODEL.md's `rules` field - recorded, not interpreted -
  // and ROADMAP.md's "Full semantic DML verification" item, which this
  // deliberately does not attempt). MERGE's `source` (this case's `query`
  // for MergeIntoCommand) is recognized as a contract input -
  // `ContractEnforcementRule.verifyOrThrow`'s input-schema collection
  // explicitly walks this case's `query` in addition to the raw analyzed
  // plan, specifically *because* Delta's DML commands are leaf nodes in
  // the tree-traversal sense (`source`/`target` are ordinary case-class
  // fields, not exposed as `children`), so a plain `plan.collect` never
  // reaches them on its own the way it does for every other write shape
  // here - confirmed the hard way by a real FAIL test never throwing
  // before that collection was fixed, not assumed to "just work."
  private val deltaRowLevelDml: PartialFunction[LogicalPlan, WriteCommandInfo] =
    Function.unlift { (plan: LogicalPlan) =>
      if (!deltaDmlClassNames.contains(plan.getClass.getName)) None
      else
        scala.util.Try {
          val target = plan.getClass.getMethod("target").invoke(plan).asInstanceOf[LogicalPlan]
          val catalogTable =
            plan.getClass.getMethod("catalogTable").invoke(plan).asInstanceOf[Option[SparkCatalogTable]]
          // A path-based table (`MERGE INTO delta.`path``, `DeltaTable.forPath`) has no catalog entry; its target is
          // still a relation over the table's own directory, which Delta's file index reports as its root path - the
          // same location a read of the table is given.
          val targetPath = target.collectFirst {
            case FilesOf(h) if h.location.rootPaths.size == 1 => h.location.rootPaths.head.toString
          }
          val (location, diagnostic) = catalogTable.flatMap(_.storage.locationUri).map(_.toString).orElse(targetPath) match {
            case Some(loc) => (loc, None)
            case None =>
              // .canonicalized, not target's plain LogicalPlan.toString this
              // used to call directly - the same fix, for the same reason,
              // as WriteCommandSupport.deleteFromTable's own "no
              // NamedRelation found" fallback below. Unlike that fallback,
              // this one is confirmed reachable for real, not just
              // plausible: a path-based (not catalog-registered) Delta
              // table's MERGE/UPDATE/DELETE - `MERGE INTO delta.`path`` -
              // has no `catalogTable` at all, confirmed directly against a
              // real Delta session. Two separate SparkSessions running the
              // identical unchanged MERGE against equivalently-shaped
              // path tables produced two different raw `target.toString`
              // values purely from exprId allocation order (`SubqueryAlias
              // t` recursing into `Relation [id#348L,v#349L] parquet` in one
              // run vs. `Relation [id#1762L,v#1763L] parquet` in the other),
              // while `.canonicalized` (which runs `EliminateSubqueryAliases`
              // among its normalization rules, also stripping the
              // `SubqueryAlias` wrapper) rendered both identically as
              // `Relation [none#0L,none#1L] parquet`.
              val fallback = catalogTable.map(_.identifier.unquotedString).getOrElse(target.canonicalized.toString)
              // catalogTable.isDefined here only picks the diagnostic
              // message's own wording (which tier of fallback fired), not
              // `fallback`'s actual value - that's already fully determined
              // above by the equivalent `catalogTable.map(...).getOrElse(...)`.
              // A scoped Stryker run reports this condition as a survivor
              // (forced to both `true` and `false`); confirmed by hand that
              // forcing it doesn't fail any test, since none asserts the
              // literal message text - the same "message-text mutant, not
              // worth chasing" category CLAUDE.md's own Mutation Testing
              // Requirement names, not a real behavioral gap.
              val msg = s"No catalog storage location for ${plan.getClass.getSimpleName}'s target; " +
                s"using ${if (catalogTable.isDefined) "its table identifier" else "the target plan's canonicalized toString"} as a best-effort location"
              (fallback, Some(Diagnostic(plan.getClass.getSimpleName, msg)))
          }
          // Only MergeIntoCommand has a separate `source` - UPDATE/DELETE
          // mutate `target` in place based on `condition` alone, so
          // `target` doubles as the only sensible "query" to render, and
          // (since UPDATE/DELETE can never introduce a column that didn't
          // already exist - there's no SQL syntax for it) target.schema is
          // always the right outputSchema for them, no evolution handling
          // needed.
          val isMerge = plan.getClass.getSimpleName == "MergeIntoCommand"
          val query =
            if (isMerge) plan.getClass.getMethod("source").invoke(plan).asInstanceOf[LogicalPlan]
            else target

          // A MERGE with schema evolution active is a real, common Delta
          // pattern - confirmed empirically (not assumed) that target.schema
          // at analysis time is the *pre-merge* schema, not the schema the
          // commit is about to produce: a contract requiring a field the
          // merge is legitimately about to add would otherwise be
          // MISSING_OUTPUT_FIELD-rejected for a write that would have
          // satisfied it. `schemaEvolutionEnabled()` (public, confirmed via
          // javap) makes this detectable. Fix is deliberately a best-effort
          // approximation, not a full simulation of Delta's evolution rules
          // (type widening, nested-struct merging, column reordering are
          // all real Delta behaviors this doesn't attempt) - consistent
          // with this whole case's structural-only scope: the source's
          // *new* fields (ones target doesn't already have) are unioned in,
          // covering the specific false-rejection this was found through,
          // with a diagnostic making the approximation visible rather than
          // silently precise-looking.
          val (outputSchema, evolutionDiagnostic) =
            if (isMerge && plan.getClass.getMethod("schemaEvolutionEnabled").invoke(plan).asInstanceOf[Boolean]) {
              val (evolved, _) = unionNewFields(target.schema, query.schema.fields.toSeq)
              val msg = "MERGE has schema evolution enabled (schemaEvolutionEnabled=true); outputSchema is target.schema " +
                "plus the source's new fields, a best-effort approximation of the post-commit schema - not a full " +
                "simulation of Delta's evolution rules (type widening, nested-struct merging are not modeled)"
              (evolved, Some(Diagnostic("MergeIntoCommand", msg)))
            } else (target.schema, None)

          WriteCommandInfo(
            location = location,
            query = query,
            format = Some("delta"),
            saveMode = None, // in-place mutation isn't append/overwrite/ignore/error
            outputSchema = outputSchema,
            diagnostic = diagnostic.orElse(evolutionDiagnostic),
            operation = deltaDmlOperationNames.get(plan.getClass.getName),
            // None for a path-based (not catalog-registered) Delta table's
            // MERGE/UPDATE/DELETE, confirmed empirically above - the exact
            // same catalogTable this case already extracted for location.
            catalogIdentity = catalogTable.map(CatalogIdentitySupport.fromCatalogTable),
            partitionColumns = deltaMetadataPartitionColumnsOf(plan),
            lineageQuery = if (isMerge) mergeClauses(plan, target, query) else updatedOrKept(plan, target)
          )
        }.toOption
    }

  /** A Delta UPDATE or DELETE as what it writes: the table's rows. An UPDATE gives each column it assigns its new value
    * where its condition holds and the row's own elsewhere (`IF(cond, value, column)`; a column it leaves is the row's
    * own, copied); a DELETE keeps the rows its condition does not remove (an unconditional one, none). Read through
    * Delta's `updateExpressions` (one per target column, in order) and `condition`; `None` when they are not there. */
  private[sparkadapter] def updatedOrKept(dml: LogicalPlan, target: LogicalPlan): Option[LogicalPlan] =
    scala.util.Try {
      import org.apache.spark.sql.catalyst.expressions.{Alias, EqualNullSafe, Expression, If, Literal, Not}
      import org.apache.spark.sql.catalyst.plans.logical.{Filter, Project}
      def call[A](method: String): A = dml.getClass.getMethod(method).invoke(dml).asInstanceOf[A]
      val condition = call[Option[Expression]]("condition")
      if (dml.getClass.getSimpleName == "UpdateCommand") {
        val assigned = call[Seq[Expression]]("updateExpressions")
        Project(target.output.zip(assigned).map { case (column, value) =>
          Alias(condition.fold(value)(c => If(c, value, column)), column.name)()
        }, target)
      } else
        Project(target.output, Filter(condition.fold[Expression](Literal.FalseLiteral)(c => Not(EqualNullSafe(c, Literal.TrueLiteral))), target))
    }.toOption

  /** A Delta MERGE as what it writes: the rows of each of its clauses, and the table's other rows, together. Each
    * clause's rows are the target joined to the source on the MERGE's condition, kept by the clause's own condition,
    * each target column the value the clause gives it - in a matched or not-matched-by-source UPDATE, its assignment, or
    * the row's own value when the clause leaves it; in an INSERT, its assignment (none: null). A DELETE writes no row,
    * and its condition decides which of the table's rows are removed; the rest, no clause touches, stay as they are -
    * the table's own values, as an Iceberg MERGE (and Spline) counts them. A value a clause copies stays a copy, not a
    * computation. Read through Delta's public clause API (`condition`, `resolvedActions`, each action's
    * `targetColNameParts` and `expr`); `None` when it is not there. An action on a nested field is its top-level
    * column's: the column keeps its other fields, so the row's own value is one of its sources too. A column a
    * schema-evolving MERGE adds is traced the same way, from each clause that assigns it.
    */
  /** The generated columns of the Delta table at `location` (`GENERATED ALWAYS AS (expression)`), each name with its
    * expression's SQL, as the table's schema records them (`delta.generationExpression` in a field's metadata). Read by
    * reflection, as `PartitioningSupport.deltaTablePartitionColumns` reads the log, but from the log's cached snapshot
    * (`snapshot`), never brought up to date: a generation expression changes only with the table's definition, and this
    * runs for every Delta write, on the job's thread. `Nil` when there are none, or the log cannot be read. */
  private[sparkadapter] def deltaGeneratedColumns(location: String): List[(String, String)] =
    scala.util.Try {
      val log = Class.forName("org.apache.spark.sql.delta.DeltaLog")
        .getMethod("forTable", classOf[org.apache.spark.sql.SparkSession], classOf[org.apache.hadoop.fs.Path])
        .invoke(null, SparkAdapterListener.activeSession, new org.apache.hadoop.fs.Path(location))
      val snapshot = log.getClass.getMethod("snapshot").invoke(log)
      val schema = snapshot.getClass.getMethod("schema").invoke(snapshot).asInstanceOf[org.apache.spark.sql.types.StructType]
      schema.fields.toList.collect {
        case f if f.metadata.contains(DeltaGenerationExpression) => f.name -> f.metadata.getString(DeltaGenerationExpression)
      }
    }.getOrElse(Nil)

  private val DeltaGenerationExpression = "delta.generationExpression"

  private[sparkadapter] def mergeClauses(merge: LogicalPlan, target: LogicalPlan, source: LogicalPlan): Option[LogicalPlan] =
    scala.util.Try {
      import org.apache.spark.sql.catalyst.expressions.{Alias, Coalesce, Expression, Literal, Not, Or}
      import org.apache.spark.sql.catalyst.plans.FullOuter
      import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, JoinHint, Project, Union}
      def call[A](o: Any, method: String): A = o.getClass.getMethod(method).invoke(o).asInstanceOf[A]
      case class Clause(condition: Option[Expression], actions: Seq[(Seq[String], Expression)], inserts: Boolean)
      def isDelete(c: AnyRef) = call[String](c, "clauseType").toLowerCase(java.util.Locale.ROOT).contains("delete")
      def clauses(method: String, inserts: Boolean): Seq[Clause] = call[Seq[AnyRef]](merge, method).collect {
        case c if !isDelete(c) =>
          Clause(
            call[Option[Expression]](c, "condition"),
            call[Seq[AnyRef]](c, "resolvedActions").map(a => (call[Seq[String]](a, "targetColNameParts"), call[Expression](a, "expr"))),
            inserts
          )
      }
      val joined = Join(target, source, FullOuter, Some(call[Expression](merge, "condition")), JoinHint.NONE)
      // The table's columns after the MERGE: its own, then any a schema-evolving MERGE adds (Delta's `migratedSchema`,
      // under `schema.autoMerge.enabled` or `WITH SCHEMA EVOLUTION`). A row's own value of an added column is null: the
      // table had none.
      val added = scala.util.Try(call[Option[org.apache.spark.sql.types.StructType]](merge, "migratedSchema")).toOption.flatten.toList
        .flatMap(_.fields).filterNot(f => target.output.exists(_.name.equalsIgnoreCase(f.name)))
      val columns: Seq[(String, Expression)] =
        target.output.map(c => c.name -> (c: Expression)) ++ added.map(f => f.name -> (Literal(null, f.dataType): Expression))
      def rowsOf(clause: Clause): LogicalPlan = {
        val values = columns.map { case (name, own) =>
          val assigned = clause.actions.filter(_._1.headOption.exists(_.equalsIgnoreCase(name)))
          val value = assigned.find(_._1.size == 1).map(_._2).getOrElse(
            if (assigned.nonEmpty) Coalesce(own +: assigned.map(_._2))
            else if (clause.inserts) Literal(null, own.dataType)
            else own)
          // Delta 4 writes a null of no type for an added column a clause leaves: a union's branches have to agree on it
          Alias(if (value.dataType == org.apache.spark.sql.types.NullType) Literal(null, own.dataType) else value, name)()
        }
        Project(values, clause.condition.fold(joined: LogicalPlan)(Filter(_, joined)))
      }
      // The rows no clause writes stay as they are, the table's own (an Iceberg MERGE, through Spark's rewrite, writes
      // them back too), but for those a DELETE removes: its condition decides which.
      val deletes = (call[Seq[AnyRef]](merge, "matchedClauses") ++ call[Seq[AnyRef]](merge, "notMatchedBySourceClauses"))
        .filter(isDelete).map(c => call[Option[Expression]](c, "condition").getOrElse(Literal.TrueLiteral))
      val kept = Project(columns.map { case (name, own) => Alias(own, name)() }, if (deletes.isEmpty) joined else Filter(Not(deletes.reduce(Or)), joined))
      val written = clauses("matchedClauses", inserts = false) ++ clauses("notMatchedBySourceClauses", inserts = false) ++
        clauses("notMatchedClauses", inserts = true)
      // projected by name, as Spark projects a union it writes: each column is then every branch's, not the first's
      val all = Union(written.map(rowsOf) :+ kept)
      Project(all.output, all)
    }.toOption

  /** A real, found-and-fixed bug in this feature's first pass: `catalogTable
    * .partitionColumnNames` (the field every other case in this file uses
    * for a Hive-style `CatalogTable`) is confirmed empirically to be
    * `Nil` for a Delta table registered via `.saveAsTable(...)`/`CREATE
    * TABLE ... USING delta`, *even when the table genuinely is partitioned*
    * - a real throwaway probe (since deleted) against a live
    * `.partitionBy("region").saveAsTable(...)` table showed both
    * `SessionCatalog.getTableMetadata(...).partitionColumnNames` and this
    * exact MERGE's own `catalogTable.partitionColumnNames` as `List()`.
    * Root cause: Delta manages its own partitioning independently of
    * Hive-style catalog partition registration/discovery (its own commit
    * log, not `SessionCatalog`, is the source of truth) - a caught mistake
    * from generalizing Hive's own `CatalogTable.partitionColumnNames`
    * convention to Delta without confirming it, exactly the "confirmed
    * empirically, not assumed" discipline this module's own comments
    * elsewhere insist on.
    *
    * The reliable source is Delta's own transaction-log `Metadata
    * .partitionColumns`, reached via whichever handle each DML command
    * class already carries onto it (found via `javap` against the real
    * `delta-spark` jar, not guessed): `MergeIntoCommand.targetFileIndex()`/
    * `UpdateCommand.tahoeFileIndex()` are both a `TahoeFileIndex`, which
    * (via the shared `SnapshotDescriptor` trait) already exposes
    * `.metadata()` directly - no separate `DeltaLog` lookup needed at all;
    * `DeleteCommand` carries no file index, only `.deltaLog()`, so its own
    * path goes through `.snapshot().metadata()` instead. All resolved via
    * reflection (this module has no compile-time Delta dependency, the
    * same convention every other case in this file already follows) and
    * wrapped in `Try` - if a future Delta version renames one of these
    * methods, this degrades to `Nil` (a safe understatement) rather than
    * throwing. Unlike `SparkAdapterListener.deltaVersionOf`'s deliberately
    * *fresh* per-path `DeltaLog` lookup (needed there because a commit
    * version changes the instant this write executes), this reads the
    * table's already-resolved, pre-commit metadata - a table's partition
    * *columns* don't change between analysis and execution of the DML
    * that's about to run against them, so the handle this command already
    * carries is exactly as current as a fresh lookup would be.
    */
  private def deltaMetadataPartitionColumnsOf(plan: LogicalPlan): List[String] =
    scala.util.Try {
      val metadata: AnyRef = plan.getClass.getSimpleName match {
        case "DeleteCommand" =>
          val deltaLog = plan.getClass.getMethod("deltaLog").invoke(plan)
          val snapshot = deltaLog.getClass.getMethod("snapshot").invoke(deltaLog)
          snapshot.getClass.getMethod("metadata").invoke(snapshot)
        case "MergeIntoCommand" =>
          val fileIndex = plan.getClass.getMethod("targetFileIndex").invoke(plan)
          fileIndex.getClass.getMethod("metadata").invoke(fileIndex)
        case _ => // UpdateCommand
          val fileIndex = plan.getClass.getMethod("tahoeFileIndex").invoke(plan)
          fileIndex.getClass.getMethod("metadata").invoke(fileIndex)
      }
      metadata.getClass.getMethod("partitionColumns").invoke(metadata).asInstanceOf[scala.collection.Seq[String]].toList
    }.toOption.getOrElse(Nil)

  private val deltaDmlClassNames: Set[String] = Set(
    "org.apache.spark.sql.delta.commands.MergeIntoCommand",
    "org.apache.spark.sql.delta.commands.UpdateCommand",
    "org.apache.spark.sql.delta.commands.DeleteCommand"
  )

  // The class that matched IS the operation - MergeIntoCommand/
  // UpdateCommand/DeleteCommand only ever appear for the DML their name
  // says, so no further inspection (reflective or otherwise) is needed to
  // tell them apart, unlike everything else deltaRowLevelDml reads off the
  // instance.
  private val deltaDmlOperationNames: Map[String, String] = Map(
    "org.apache.spark.sql.delta.commands.MergeIntoCommand" -> "merge",
    "org.apache.spark.sql.delta.commands.UpdateCommand" -> "update",
    "org.apache.spark.sql.delta.commands.DeleteCommand" -> "delete"
  )

  // Row-level DML (MERGE/UPDATE/DELETE) for connectors implementing
  // Spark's standard DSv2 `SupportsRowLevelOperations` - Iceberg's
  // mechanism, confirmed empirically (a real Iceberg-enabled session, not
  // assumed) to be genuinely different from Delta's: Spark's own
  // `RewriteRowLevelOperation` optimizer-rule family rewrites MERGE/
  // UPDATE/DELETE into one of two *stable, public* Spark classes -
  // `ReplaceData` (copy-on-write) or `WriteDelta` (merge-on-read) - both
  // implementing the shared `RowLevelWrite` trait (which extends
  // `V2WriteCommand`, the same `table`/`query` shape `AppendData`/
  // `OverwriteByExpression`/`OverwritePartitionsDynamic` already share).
  // Unlike `deltaRowLevelDml` above, this needs no reflection at all -
  // `RowLevelWrite` is a real, importable Spark type, not a
  // connector-internal one - so this is a genuinely connector-agnostic
  // case: any future DSv2 connector using Spark's standard row-level-
  // operation API is covered by this same case, not a per-connector copy.
  //
  // Scope mirrors `deltaRowLevelDml` deliberately, for the same reason:
  // structural verification only. `cmd.table`'s *current* schema is what's
  // checked against the contract (not `cmd.query`, which is the rewritten
  // rows to write for the matched/unmatched branches, not the whole
  // committed table) - the actual row-level logic (the merge condition,
  // which columns an UPDATE touches, whether a DELETE is unconditional)
  // has no IR representation and isn't checked; see ROADMAP.md's "Full
  // semantic DML verification" item and docs/ADDING_A_SPARK_CONNECTOR.md's
  // "Known limitations" for why that's deliberately out of scope here,
  // not an oversight. `saveMode = None`, same reasoning as
  // `deltaRowLevelDml`: in-place mutation isn't append/overwrite/ignore/
  // error.
  private val dsv2RowLevelWrite: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: RowLevelWrite =>
      val (location, format, diagnostic) = namedRelationLocationAndFormat(cmd.table)
      WriteCommandInfo(
        location = location,
        query = AddedProjections.removedFromRowLevelWrite(cmd.query),
        queryIsWhole = true,
        format = format,
        saveMode = None,
        outputSchema = cmd.table.schema,
        diagnostic = diagnostic,
        catalogTableRef = catalogTableRefOf(cmd.table),
        catalogIdentity = catalogIdentityOf(cmd.table),
        createdAt = stagedTableLocation(cmd.table).orElse(storedTableLocation(cmd.table)),
        // Unlike Delta above, this needs no class-name/reflection lookup
        // at all: RowLevelOperation.Command (DELETE/UPDATE/MERGE) is a
        // real, public, stable enum on Spark's own connector.write API -
        // cmd.operation is populated by the DSv2 planner before this node
        // is ever produced, for any connector using Spark's standard
        // row-level-operation mechanism, not just Iceberg.
        operation = Some(cmd.operation.command().toString.toLowerCase(Locale.ROOT)),
        partitionColumns = partitionColumnsOf(cmd.table)
      )
  }

  /** `DELETE FROM <v2-table> WHERE <predicate>` against a connector that
    * implements plain `SupportsDelete` (predicate pushdown truncate/delete)
    * rather than `SupportsRowLevelOperations` - confirmed empirically for
    * ClickHouse (`add-spark-connector`'s onboarding pass): a real
    * `DELETE FROM ch.db.tbl WHERE id = 1` against a live ClickHouse-backed
    * catalog table executes successfully, staying as a plain
    * `DeleteFromTable` node - Spark's `RewriteRowLevelOperation` optimizer
    * rule never touches it, since that rewrite only fires for connectors
    * implementing `SupportsRowLevelOperations` (`RowLevelWrite`'s own
    * case above). A genuinely different, simpler write shape from
    * `RowLevelWrite`, not a special case of it - `DeleteFromTable.table`
    * is a plain `LogicalPlan` (possibly `SubqueryAlias`-wrapped), not a
    * `NamedRelation` directly, so the underlying relation is located by
    * `collectFirst` rather than passed straight to
    * `namedRelationLocationAndFormat`.
    *
    * Same scope as `deltaRowLevelDml`/`dsv2RowLevelWrite`: structural only
    * - the delete predicate itself has no IR representation and isn't
    * checked, only the target's location/schema (catching the
    * wrong-table mistake). `query`/`outputSchema` both use the target's
    * own schema since a DELETE has no separate "query being written" the
    * way INSERT/MERGE do; `saveMode = None` for the same reason
    * `dsv2RowLevelWrite` uses it - in-place mutation isn't append/
    * overwrite/ignore/error.
    */
  private val deleteFromTable: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: DeleteFromTable =>
      cmd.table.collectFirst { case r: NamedRelation => r } match {
        case Some(relation) =>
          val (location, format, diagnostic) = namedRelationLocationAndFormat(relation)
          WriteCommandInfo(
            location = location,
            query = relation,
            format = format,
            saveMode = None,
            outputSchema = relation.schema,
            diagnostic = diagnostic,
            operation = Some("delete"),
            catalogIdentity = catalogIdentityOf(relation),
            partitionColumns = partitionColumnsOf(relation)
          )
        case None =>
          val msg = s"No NamedRelation found under DeleteFromTable's target; " +
            "using its own canonicalized toString as a best-effort location"
          WriteCommandInfo(
            // .canonicalized, not the plain LogicalPlan.toString this used
            // to call directly: TreeNode.toString renders attribute
            // references as "name#<exprId>", and exprId is a per-session
            // counter, not a property of the query itself - confirmed
            // directly (not assumed) that analyzing the identical query in
            // two separate SparkSessions produces two different raw
            // strings (e.g. "id#4L" vs "id#13L") purely from exprId
            // allocation order, while .canonicalized (Spark's own
            // built-in normalization for structural/semantic plan
            // comparison, exactly designed to ignore exprId) renders both
            // as the identical "id#0L" in that same probe. Since this
            // fallback's whole purpose is a *stable* best-effort location
            // string (the location is later compared for contract-input
            // matching, exactly the correctness property the rest of this
            // module's location-construction cases already default to
            // stable identifiers for), the un-canonicalized form was a
            // real, if rare, instability - this branch is already the
            // "no NamedRelation found" fallback (undocumented how, if
            // ever, real Spark reaches it), so no test exercises it via a
            // real analyzed plan; fixed on the same principle as every
            // other location in this module regardless.
            location = cmd.table.canonicalized.toString,
            query = cmd.table,
            format = None,
            saveMode = None,
            outputSchema = cmd.table.schema,
            diagnostic = Some(Diagnostic("DeleteFromTable", msg)),
            operation = Some("delete")
          )
      }
  }

  // Hive support (org.apache.spark.sql.hive.execution package, part of the
  // separate `spark-hive` artifact - see build.sbt's comment for why this
  // module has no compile-time dependency on it, unlike HiveTableRelation
  // on the read side, which SparkPlanAdapter imports directly since it
  // turned out to live in plain, already-`provided` spark-catalyst). All
  // three classes below were found by the same reflective jar-scan
  // technique used for Delta/Iceberg (see docs/ADDING_A_SPARK_CONNECTOR.md)
  // - a real Hive-enabled session (embedded Derby metastore, no external
  // Hive install needed) confirmed spark-hive's own Command hierarchy has
  // exactly these three concrete classes, nothing more. Matched by fully-
  // qualified class name and read via public-method reflection, the same
  // convention deltaRowLevelDml uses - the difference here is these ARE
  // stable, documented Spark classes (not undocumented internals), it's
  // just that spark-hive is a separate, optional, and much heavier
  // artifact this module deliberately keeps off its provided/compile
  // classpath.
  private val createHiveTableAsSelectClassName = "org.apache.spark.sql.hive.execution.CreateHiveTableAsSelectCommand"
  private val insertIntoHiveTableClassName = "org.apache.spark.sql.hive.execution.InsertIntoHiveTable"
  private val insertIntoHiveDirClassName = "org.apache.spark.sql.hive.execution.InsertIntoHiveDirCommand"

  // `.format("hive").saveAsTable(...)` on a NEW table, and
  // `CREATE TABLE ... STORED AS ... AS SELECT ...` - confirmed empirically
  // (a real embedded-Derby Hive session, not assumed) to always analyze to
  // this command, for both a genuinely new table AND an append onto an
  // EXISTING one (`.mode("append").format("hive").saveAsTable(existing)`
  // produces the identical top-level CreateHiveTableAsSelectCommand,
  // confirmed via injectCheckRule) - unlike the V1 CreateDataSourceTableAsSelectCommand
  // case above, Hive's own command doesn't distinguish new-vs-existing at
  // the plan-shape level at all. Its own run() method internally creates
  // the table (or verifies compatibility with the existing one) and then
  // issues a SECOND, nested InsertIntoHiveTable to perform the actual
  // write - both visible to injectCheckRule for one logical call, the same
  // "shared pitfall" class already documented for Delta/Iceberg/Parquet's
  // atomic CTAS (see docs/SPARK_ADAPTER.md) - confirmed via a real PASS/
  // FAIL pair that the two agree on location (both resolve the same
  // catalog table's storage.locationUri once it exists), so no fix was
  // needed here the way the DSv2 StagedTable case needed one.
  private val createHiveTableAsSelect: PartialFunction[LogicalPlan, WriteCommandInfo] =
    Function.unlift { (plan: LogicalPlan) =>
      if (plan.getClass.getName != createHiveTableAsSelectClassName) None
      else
        scala.util.Try {
          val tableDesc = plan.getClass.getMethod("tableDesc").invoke(plan).asInstanceOf[SparkCatalogTable]
          val query = plan.getClass.getMethod("query").invoke(plan).asInstanceOf[LogicalPlan]
          val mode = plan.getClass.getMethod("mode").invoke(plan).asInstanceOf[SaveMode]
          // No location on the plan for a managed table: a new one, or an overwrite onto an existing one (the
          // writer drops the old table before this plan is built, so it is created afresh). Spark puts it where it
          // puts every managed table, `defaultTablePath` - the same lookup `createDataSourceTableAsSelect` makes -
          // which is where the nested `InsertIntoHiveTable` then writes, so the two report one location.
          val (location, diagnostic) = tableDesc.storage.locationUri match {
            case Some(uri) => (uri.toString, None)
            case None =>
              scala.util.Try(SparkAdapterListener.activeSession.sessionState.catalog.defaultTablePath(tableDesc.identifier)) match {
                case scala.util.Success(uri) => (uri.toString, None)
                case scala.util.Failure(_) =>
                  val msg = s"No storage location on new Hive table '${tableDesc.identifier}', and its default " +
                    "warehouse path could not be resolved; using its table identifier as a best-effort location"
                  (tableDesc.identifier.unquotedString, Some(Diagnostic("CreateHiveTableAsSelectCommand", msg)))
              }
          }
          WriteCommandInfo(
            location = location,
            query = query,
            format = Some(tableDesc.provider.getOrElse("hive")),
            saveMode = SparkPlanAdapter.saveModeOf(mode),
            outputSchema = query.schema,
            diagnostic = diagnostic,
            catalogIdentity = Some(CatalogIdentitySupport.fromCatalogTable(tableDesc)),
            partitionColumns = tableDesc.partitionColumnNames.toList
          )
        }.toOption
    }

  // `.insertInto(...)`, `INSERT [OVERWRITE] [INTO] TABLE ...` against an
  // EXISTING Hive-format table, and the nested write CreateHiveTableAsSelectCommand
  // above issues internally - all confirmed empirically to be this single
  // command, carrying its own `overwrite: Boolean` (append vs. overwrite,
  // read directly rather than inferred).
  private val insertIntoHiveTable: PartialFunction[LogicalPlan, WriteCommandInfo] =
    Function.unlift { (plan: LogicalPlan) =>
      if (plan.getClass.getName != insertIntoHiveTableClassName) None
      else
        scala.util.Try {
          val table = plan.getClass.getMethod("table").invoke(plan).asInstanceOf[SparkCatalogTable]
          val query = plan.getClass.getMethod("query").invoke(plan).asInstanceOf[LogicalPlan]
          val overwrite = plan.getClass.getMethod("overwrite").invoke(plan).asInstanceOf[Boolean]
          val (location, locationDiagnostic) = table.storage.locationUri match {
            case Some(uri) => (uri.toString, None)
            case None =>
              val msg = s"No storage location for Hive table '${table.identifier}'; " +
                "using its table identifier as a best-effort location"
              (table.identifier.unquotedString, Some(Diagnostic("InsertIntoHiveTable", msg)))
          }
          // A real, found-and-fixed false-rejection bug (the same class as
          // Delta's generated columns/DSv2's target-only fields, see
          // outputSchemaWithTargetOnlyFields above): confirmed empirically
          // that a STATIC-partition insert (`INSERT INTO t PARTITION(dt=
          // '2024-01-01') SELECT ...`) supplies the partition value as a
          // literal in the PARTITION clause, so it never appears in
          // query.schema at all - a contract requiring that column would
          // otherwise be falsely rejected with MISSING_OUTPUT_FIELD for a
          // write that genuinely produces it. A DYNAMIC-partition insert
          // (`INSERT INTO t SELECT ..., dt`) does NOT have this problem -
          // confirmed the value comes from the SELECT itself, already part
          // of query.schema - so this union is a no-op there (unionNewFields
          // finds nothing new to add). table.schema (CatalogTable's data +
          // partition columns) is the field of fields the query might be
          // missing; safe for the same reason outputSchemaWithTargetOnlyFields
          // is safe - by the time this command reaches the check rule at
          // all, Spark's own analyzer has already validated the write's
          // column count/types against the target (a genuinely missing
          // DATA column fails analysis before any plan is produced here).
          val (outputSchema, evolutionDiagnostic) = unionNewFields(query.schema, table.schema.fields.toSeq) match {
            case (_, Nil) => (query.schema, None)
            case (unioned, newFields) =>
              val msg = s"Hive table has field(s) not present in the write's own query " +
                s"(${newFields.map(_.name).mkString(", ")}) - most likely static partition value(s) supplied via " +
                "the PARTITION clause rather than selected by the query; unioned into outputSchema as a " +
                "best-effort approximation of the committed schema"
              (unioned, Some(Diagnostic("InsertIntoHiveTable", msg)))
          }
          WriteCommandInfo(
            location = location,
            query = AddedProjections.removedFromInsert(query),
            format = Some(table.provider.getOrElse("hive")),
            saveMode = Some(if (overwrite) "overwrite" else "append"),
            outputSchema = outputSchema,
            diagnostic = locationDiagnostic.orElse(evolutionDiagnostic),
            catalogIdentity = Some(CatalogIdentitySupport.fromCatalogTable(table)),
            partitionColumns = table.partitionColumnNames.toList
          )
        }.toOption
    }

  // `INSERT [OVERWRITE] [LOCAL] DIRECTORY '<path>' [ROW FORMAT ...] SELECT
  // ...` - Hive's directory-export write, confirmed via the same
  // reflective jar-scan to be a real, previously-unknown Command class
  // (not found by Phase 2's operation-surface probing alone - it isn't a
  // catalog-table write at all, so none of the standard .save/.saveAsTable/
  // .insertInto probes would ever trigger it). Fits ir.Write's "write a
  // dataset to a location" shape directly: writes to an arbitrary
  // filesystem path, not a registered table, so there's no CatalogTable to
  // read a provider string from - format is reported as "hive" uniformly,
  // consistent with every other Hive-routed write in this file.
  private val insertIntoHiveDir: PartialFunction[LogicalPlan, WriteCommandInfo] =
    Function.unlift { (plan: LogicalPlan) =>
      if (plan.getClass.getName != insertIntoHiveDirClassName) None
      else
        scala.util.Try {
          val storage = plan.getClass.getMethod("storage").invoke(plan)
            .asInstanceOf[org.apache.spark.sql.catalyst.catalog.CatalogStorageFormat]
          val query = plan.getClass.getMethod("query").invoke(plan).asInstanceOf[LogicalPlan]
          val overwrite = plan.getClass.getMethod("overwrite").invoke(plan).asInstanceOf[Boolean]
          val (location, diagnostic) = storage.locationUri match {
            case Some(uri) => (uri.toString, None)
            case None =>
              // .canonicalized, not plan's plain LogicalPlan.toString this
              // used to call directly - the same instability class as
              // deleteFromTable's/deltaRowLevelDml's own fallbacks above
              // (TreeNode.toString embeds per-session exprIds). The SQL
              // syntax for INSERT ... DIRECTORY always supplies a literal
              // path, so storage.locationUri missing entirely wasn't
              // reproduced against a real analyzed plan (the same
              // "undocumented how, if ever, real Spark reaches it" position
              // deleteFromTable's own fallback was in) - fixed on the same
              // principle regardless, per that case's own precedent.
              val msg = "INSERT ... DIRECTORY has no resolved storage location; using its canonicalized toString as a best-effort location"
              (plan.canonicalized.toString, Some(Diagnostic("InsertIntoHiveDirCommand", msg)))
          }
          WriteCommandInfo(
            location = location,
            query = query,
            format = Some("hive"),
            saveMode = Some(if (overwrite) "overwrite" else "append"),
            outputSchema = query.schema,
            diagnostic = diagnostic
          )
        }.toOption
    }

  /** `INSERT [OVERWRITE] DIRECTORY '<path>' USING <format> SELECT ...` - the data-source form of the statement
    * `insertIntoHiveDir` covers for Hive's `STORED AS`. A plain `spark-sql` class (no reflection needed). Spark runs it by
    * planning a nested `InsertIntoHadoopFsRelationCommand` for the same directory, which is checked too, as the insert
    * inside a `.saveAsTable()` is.
    */
  private val insertIntoDataSourceDir: PartialFunction[LogicalPlan, WriteCommandInfo] = {
    case cmd: InsertIntoDataSourceDirCommand =>
      val (location, diagnostic) = cmd.storage.locationUri match {
        case Some(uri) => (uri.toString, None)
        case None =>
          val msg = "INSERT ... DIRECTORY has no resolved storage location; using its canonicalized toString as a best-effort location"
          (cmd.canonicalized.toString, Some(Diagnostic("InsertIntoDataSourceDirCommand", msg)))
      }
      WriteCommandInfo(
        location = location,
        query = cmd.query,
        format = Some(cmd.provider),
        saveMode = Some(if (cmd.overwrite) "overwrite" else "append"),
        outputSchema = cmd.query.schema,
        diagnostic = diagnostic
      )
  }

  /** Every recognized write shape, combined into one lookup —
    * `SparkPlanAdapter.Translator.translatePlan`,
    * `ContractEnforcementRule.verifyOrThrow`, and
    * `SparkAdapterListener.onSuccess` all consult exactly this, never a
    * match of their own. Add a new connector's write shape (when it
    * actually needs one — most don't; see docs/ADDING_A_SPARK_CONNECTOR.md)
    * by adding one more `PartialFunction` above, following the three as
    * templates, and chaining it in here. Nothing else in this module
    * needs to change.
    */
  val combined: PartialFunction[LogicalPlan, WriteCommandInfo] =
    insertIntoHadoopFsRelation orElse saveIntoDataSource orElse createDataSourceTableAsSelect orElse writeToStream orElse kafkaMicroBatch orElse
      appendData orElse overwriteByExpression orElse overwritePartitionsDynamic orElse replaceTableAsSelect orElse
      createTableAsSelect orElse deltaRowLevelDml orElse dsv2RowLevelWrite orElse deleteFromTable orElse
      createHiveTableAsSelect orElse insertIntoHiveTable orElse insertIntoHiveDir orElse insertIntoDataSourceDir

  /** Spark 3.4+ inserts an internal `WriteFiles` wrapper between a write
    * command and its query in the optimized/analyzed plan (confirmed
    * empirically for 3.5.1 — see docs/SPARK_ADAPTER.md). It carries no
    * information relevant to this IR, so it's unwrapped by class name
    * rather than importing it directly: an internal class an adapter
    * targeting a different Spark version might not have. Only
    * `InsertIntoHadoopFsRelationCommand`'s query needs this — confirmed
    * empirically that the other two shapes' queries don't get this
    * wrapper inserted.
    */
  private def unwrapWriteWrapper(plan: LogicalPlan): LogicalPlan =
    if (plan.getClass.getSimpleName == "WriteFiles" && plan.children.size == 1) plan.children.head
    else plan
}
