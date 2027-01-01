// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import java.util.Locale
import com.invaract.ir

import com.invaract.sparkadapter.SparkClasses.{MicroBatchRelation, StreamingRelation}
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.catalyst.expressions.{
  And,
  Alias,
  Ascending,
  AttributeReference,
  BinaryArithmetic,
  BinaryComparison,
  CaseWhen,
  Cast,
  CreateNamedStruct,
  EqualNullSafe,
  Expression,
  GetStructField,
  If,
  ListQuery,
  NamedExpression,
  Not,
  NullsFirst,
  Or,
  ScalarSubquery,
  SubqueryExpression,
  UnaryMinus,
  WindowExpression,
  Literal => CatalystLiteral,
  SortOrder => CatalystSortOrder
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.plans.{
  Cross,
  FullOuter,
  Inner,
  LeftAnti,
  LeftOuter,
  LeftSemi,
  RightOuter,
  JoinType => CatalystJoinType
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  AppendColumns,
  AttachDistributedSequence,
  CollectMetrics,
  Deduplicate,
  DeduplicateWithinWatermark,
  DeserializeToObject,
  Distinct,
  EventTimeWatermark,
  Except,
  Expand,
  Filter,
  FlatMapCoGroupsInPandas,
  FlatMapGroupsInPandas,
  FlatMapGroupsInPandasWithState,
  FlatMapGroupsWithState,
  Generate,
  GlobalLimit,
  Intersect,
  Join,
  JoinHint,
  LateralJoin,
  LocalLimit,
  LogicalPlan,
  MapElements,
  MapGroups,
  MapInPandas,
  MapPartitions,
  MergeRows,
  Offset,
  Project,
  RebalancePartitions,
  Repartition,
  RepartitionByExpression,
  ResolvedHint,
  Sample,
  SerializeFromObject,
  Sort,
  SubqueryAlias,
  TypedFilter,
  Union,
  View,
  Window,
  WithCTE
}
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.connector.catalog.{Table => V2Table}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.{FileFormat, HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.sources.{BaseRelation, DataSourceRegister}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Where a relation Spark reads or writes is, and in what format: a file read's paths, a table's location, a JDBC
  * table, a Kafka topic, a streaming source, the directories an RDD's file scans read. `SparkPlanAdapter` mixes this in,
  * so every caller names these as `SparkPlanAdapter.locationsOf` and the like, as it always has.
  *
  * Kept in a file of its own so mutation testing can test it on a runner of its own: `SparkPlanAdapter.scala` held more
  * mutants than one CI runner can test within GitHub's six-hour limit (.github/workflows/test.yml, the shards of
  * `mutation-testing-spark-adapter`).
  */
private[sparkadapter] trait RelationLocations {

  /** The physical location a resolved relation should be identified by —
    * the same logic `translate` uses internally for `ir.Read`/`ir.Write`
    * locations, factored out separately since `ContractEnforcementRule`
    * needs this to collect input schemas before deciding whether
    * verification even applies to a given analyzed plan.
    */
  /** Every location `lr` reads, as `ReadLocations` attributes them: one per root path of a file relation (a read of
    * several paths, or a glob Spark expanded into several), each reported at the declared input it lies inside, if
    * any; `locationOf` for any other relation. Never empty.
    */
  def locationsOf(lr: LogicalRelation, declaredInputs: Seq[String]): List[String] = lr.relation match {
    case h: HadoopFsRelation if rootsOf(lr, h).nonEmpty => ReadLocations.of(rootsOf(lr, h), declaredInputs)
    case other                                          =>
      jdbcQueryLocationsOf(other).orElse(KafkaSupport.relationLocations(other)).getOrElse(List(locationOf(lr)))
  }

  def locationOf(lr: LogicalRelation): String = lr.relation match {
    case h: HadoopFsRelation => rootsOf(lr, h).headOption.getOrElse(lr.relation.toString)
    case other                =>
      jdbcLocationOf(other).orElse(KafkaSupport.relationLocations(other).map(_.head))
        .getOrElse(lr.catalogTable.map(_.identifier.toString).getOrElse(lr.relation.toString))
  }

  /** The paths a file read reads. A micro-batch of a file stream (`foreachBatch`'s DataFrame, or the batch a sink
    * writes) reads the files that arrived since the last one, which Spark gives as the read's paths; the stream itself
    * reads its directory, which Spark keeps as the read's `basePath`. That directory is the dataset: naming each batch
    * by its files would make every batch read new datasets. */
  private[sparkadapter] def rootsOf(lr: LogicalRelation, h: HadoopFsRelation): Seq[String] =
    h.options.get("basePath").filter(_ => lr.isStreaming).map(Seq(_)).getOrElse(h.location.rootPaths.map(_.toString))

  /** The physical location a `HiveTableRelation` (a real Hive-format
    * catalog table read - a text/sequence-file/custom-SerDe table, or any
    * Hive table with `spark.sql.hive.convertMetastore{Parquet,Orc}` turned
    * off; a Parquet/ORC Hive table with conversion on, the default,
    * resolves to `LogicalRelation`/`HadoopFsRelation` instead, already
    * covered by `locationOf` above) should be identified by.
    *
    * Unlike every other Hive-specific case in this module
    * (`WriteCommandSupport`'s `createHiveTableAsSelect`/`insertIntoHiveTable`/
    * `insertIntoHiveDir`), this needs no reflection and no `spark-hive`
    * dependency at all: confirmed empirically (not assumed from the class
    * name alone) that `HiveTableRelation` itself lives in
    * `org.apache.spark.sql.catalyst.catalog`, part of plain `spark-catalyst`
    * - already on this module's `provided` Spark dependency, not the
    * separate `spark-hive` artifact `WriteCommandSupport`'s write-side
    * cases need reflection to avoid depending on.
    */
  private[sparkadapter] def hiveTableRelationLocationOf(htr: HiveTableRelation): String =
    htr.tableMeta.storage.locationUri.map(_.toString).getOrElse(htr.tableMeta.identifier.unquotedString)

  /** `JDBCRelation` is `private[sql]` in Spark, so it can't be named as a
    * pattern-match type outside `org.apache.spark.sql` — but the
    * `JDBCOptions` it carries (and returns from its public `jdbcOptions()`
    * accessor) is a fully public class. Identifying the relation by its
    * simple class name and fetching that accessor reflectively sidesteps
    * the visibility restriction without needing Spark's own package, and
    * gives a precise `url`/`table` location instead of the generic
    * `catalogTable`/`toString` fallback every other non-file relation gets.
    */
  /** The physical location and format a resolved DataSourceV2 `Table`
    * reports about itself, if any — shared by `WriteCommandSupport`'s
    * `AppendData`/`OverwriteByExpression` cases (whose `NamedRelation`
    * target resolves to a `DataSourceV2Relation` wrapping one of these)
    * and this class's own `StreamingRelationV2` read case, since both are
    * "a `Table` handle for an already-registered catalog table" — the
    * exact same fact, needed on both the read and write side. Confirmed
    * empirically (not assumed) that Delta's `DataSourceV2Relation.table`
    * (a `DeltaTableV2`) reports `properties()` including both
    * `"location"` (the physical warehouse path) and `"provider"`
    * (`"delta"`) — a plain, public `java.util.Map<String, String>` on the
    * public `connector.catalog.Table` interface, needing no reflection or
    * connector-specific dependency, unlike `WriteToStream`'s legacy V1
    * `Sink` wrapper (see that case's own doc for why that one *does* need
    * reflection).
    */
  private[sparkadapter] def tableLocationAndFormat(table: V2Table): (Option[String], Option[String]) = table match {
    // A table of a JDBC catalog (`JDBCTableCatalog`): located as the same table read or written by `dbtable` is, from
    // the catalog's connection URL and the table's name in the database (`public.orders`), so the two are one dataset.
    case jdbc: org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTable =>
      (Some(jdbcLocation(jdbc.jdbcOptions.url, (jdbc.ident.namespace :+ jdbc.ident.name).mkString("."))), Some("jdbc"))
    case _ =>
      val props = table.properties()
      (Option(props.get("location")), Option(props.get("provider")))
  }

  /** The physical location a legacy V1 `StreamingRelation` (Delta's
    * streaming read included — confirmed empirically the same way its
    * legacy V1 `DeltaSink` was on the write side, see `WriteCommandSupport`)
    * should be identified by. `dataSource.options` is Spark's own
    * normalized options map for the source, carrying the same `"path"`
    * key `SaveIntoDataSourceCommand`'s options map does on the write
    * side; `StreamingRelation`/`DataSource` are both plain public
    * spark-sql classes, no reflection needed here (unlike
    * `WriteToStream`'s sink). Falls back to the source's own name (e.g.
    * `"kafka"`) for a non-path-based source.
    */
  private[sparkadapter] def streamingRelationLocationOf(sr: StreamingRelation): String =
    sr.dataSource.options.getOrElse("path", sr.sourceName)

  /** The physical location and format a `StreamingRelationV2` node
    * reports, reusing `tableLocationAndFormat` on its resolved `table` —
    * the modern DataSourceV2 counterpart to `streamingRelationLocationOf`
    * above, for a source whose provider implements `TableProvider`
    * directly (Kafka, the built-in `rate`/`socket` sources, ...) rather
    * than the legacy V1 `Source` trait. Falls back to `sourceName` when
    * the table reports no `"location"` property (e.g. `rate`, which has
    * no physical location at all).
    */
  private[sparkadapter] def streamingRelationV2LocationOf(sr: StreamingRelationV2): String = streamingRelationV2LocationsOf(sr).head

  /** Every location a `StreamingRelationV2` reads: each topic of a Kafka source (`KafkaSupport`), else its one location
    * (`streamingRelationV2LocationOf`'s). Never empty. */
  private[sparkadapter] def streamingRelationV2LocationsOf(sr: StreamingRelationV2): List[String] =
    KafkaSupport.streamSourceLocations(sr.sourceName, key => Option(sr.extraOptions.get(key)))
      .getOrElse(List(tableLocationAndFormat(sr.table)._1.getOrElse(sr.sourceName)))

  /** Every location a micro-batch's DataSourceV2 source reads, when Invaract can name it: each topic of a Kafka source
    * (`KafkaSupport.microBatchLocations`). `None` for any other source, which stays opaque. */
  private[sparkadapter] def microBatchLocationsOf(s: MicroBatchRelation): Option[List[String]] =
    KafkaSupport.microBatchLocations(s.stream)

  private[sparkadapter] def jdbcLocationOf(relation: BaseRelation): Option[String] =
    jdbcQueryLocationsOf(relation).map(_.head).orElse(jdbcOptionsOf(relation).map(opts => jdbcLocation(opts.url, opts.tableOrQuery)))

  private[sparkadapter] def jdbcOptionsOf(relation: BaseRelation): Option[JDBCOptions] =
    if (relation.getClass.getSimpleName != "JDBCRelation") None
    else scala.util.Try(relation.getClass.getMethod("jdbcOptions").invoke(relation).asInstanceOf[JDBCOptions]).toOption

  /** The tables a JDBC read by `query` (`format("jdbc").option("query", ...)`) reads, each located as a table read by
    * `dbtable` is, in the order the query names them: read from the query with Spark's own SQL parser. The database runs
    * the query, so these are the datasets it reads; a contract declares the tables, not the query. `None` for a read by
    * `dbtable`, and for a query Spark's parser cannot read (another dialect's SQL), which stays located by its text: no
    * contract declares that, so under a contract that names its inputs it is reported as an undeclared input.
    */
  private[sparkadapter] def jdbcQueryLocationsOf(relation: BaseRelation): Option[List[String]] =
    jdbcOptionsOf(relation).flatMap { opts =>
      // Spark sends `prepareQuery` (a WITH clause SQL Server cannot take inside the subquery Spark wraps a query in)
      // ahead of the query: the two are one statement, and a table either names is read
      val prepare = opts.parameters.get("prepareQuery").fold("")(_ + " ")
      opts.parameters.get(JDBCOptions.JDBC_QUERY_STRING).flatMap(query => jdbcQueryTables(prepare + query).map(_.map(jdbcLocation(opts.url, _))))
    }

  /** The tables `query` reads, as it names them (`public.orders`, `"public"."orders"` alike), each once, in order;
    * `None` when Spark's SQL parser cannot read it or it reads no table. A name a `WITH` clause defines is the query's
    * own, not a table. A database's SQL quotes identifiers in double quotes (PostgreSQL, Oracle, SQL Server's ANSI mode)
    * where Spark's default SQL reads a string, so the query is read with double-quoted identifiers first, Spark's ANSI
    * dialect (`spark.sql.ansi.doubleQuotedIdentifiers`), and with Spark's default dialect when that cannot read it. */
  private[sparkadapter] def jdbcQueryTables(query: String): Option[List[String]] =
    parseDatabaseSql(query).flatMap { parsed =>
      // every node: children, a WITH clause's queries (inner children) and subqueries in expressions
      def nodes(p: LogicalPlan): Seq[LogicalPlan] =
        p +: (p.children ++ p.innerChildren.collect { case c: LogicalPlan => c } ++ p.subqueries).flatMap(nodes)
      val all = nodes(parsed)
      val ctes = all.collect { case w: org.apache.spark.sql.catalyst.plans.logical.UnresolvedWith => w.cteRelations.map(_._1.toLowerCase(Locale.ROOT)) }.flatten.toSet
      val tables = all.collect { case r: org.apache.spark.sql.catalyst.analysis.UnresolvedRelation => r.multipartIdentifier }
        .filterNot(parts => parts.size == 1 && ctes.contains(parts.head.toLowerCase(Locale.ROOT))).map(_.mkString(".")).distinct.toList
      if (tables.isEmpty) None else Some(tables)
    }

  /** `sql` parsed with double-quoted identifiers (Spark's ANSI dialect), else with Spark's default dialect. */
  private def parseDatabaseSql(sql: String): Option[LogicalPlan] = {
    import org.apache.spark.sql.internal.SQLConf
    def parse = scala.util.Try(org.apache.spark.sql.catalyst.parser.CatalystSqlParser.parsePlan(sql)).toOption
    val doubleQuotedIdentifiers = new SQLConf
    doubleQuotedIdentifiers.setConfString(SQLConf.ANSI_ENABLED.key, "true")
    doubleQuotedIdentifiers.setConfString(SQLConf.DOUBLE_QUOTED_IDENTIFIERS.key, "true")
    SQLConf.withExistingConf(doubleQuotedIdentifiers)(parse).orElse(parse)
  }

  /** How a JDBC table is located: `jdbc:` + the connection URL + `/` + the table, for a read and a write alike, so a
    * contract names a table the same way whichever the job does to it. The URL's credentials are left out
    * (`Locations.withoutJdbcCredentials`): a violation shows the location, and a contract names the table without them.
    */
  private[sparkadapter] def jdbcLocation(url: String, table: String): String =
    com.invaract.contract.Locations.withoutJdbcCredentials(s"jdbc:$url/$table")

  /** The directories of the files `rdd` reads, in the order its lineage reaches them: the parents of the files every
    * file scan (`FileScanRDD`) in its dependencies scans. The walk only follows dependencies (nothing is computed), and
    * stops after `maxRdds` RDDs - a lineage longer than that is reported as far as it was walked.
    */
  private[sparkadapter] def scannedDirectories(rdd: org.apache.spark.rdd.RDD[_], maxRdds: Int = 10000): List[String] = {
    val seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[org.apache.spark.rdd.RDD[_], java.lang.Boolean]())
    val found = scala.collection.mutable.LinkedHashSet.empty[String]
    var pending = List[org.apache.spark.rdd.RDD[_]](rdd)
    while (pending.nonEmpty && seen.size < maxRdds) {
      val next = pending.head
      pending = pending.tail
      if (seen.add(next)) {
        next match {
          case scan: org.apache.spark.sql.execution.datasources.FileScanRDD =>
            scan.filePartitions.flatMap(_.files).foreach(f => Option(f.toPath.getParent).foreach(p => found += p.toString))
          case _ => ()
        }
        pending = scala.util.Try(next.dependencies.map(_.rdd).toList).getOrElse(Nil) ++ pending
      }
    }
    found.toList
  }

  /** The columns each directory `scannedDirectories` finds is read for: every file scan's read schema (the columns it
    * reads, after Spark has pruned the rest), in the order the scans are reached. */
  private[sparkadapter] def scannedColumns(rdd: org.apache.spark.rdd.RDD[_], maxRdds: Int = 10000): List[(String, List[String])] = {
    val seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[org.apache.spark.rdd.RDD[_], java.lang.Boolean]())
    val found = scala.collection.mutable.LinkedHashMap.empty[String, List[String]]
    var pending = List[org.apache.spark.rdd.RDD[_]](rdd)
    while (pending.nonEmpty && seen.size < maxRdds) {
      val next = pending.head
      pending = pending.tail
      if (seen.add(next)) {
        next match {
          case scan: org.apache.spark.sql.execution.datasources.FileScanRDD =>
            val columns = scan.readSchema.fieldNames.toList
            scan.filePartitions.flatMap(_.files).flatMap(f => Option(f.toPath.getParent)).map(_.toString).distinct.foreach { dir =>
              found(dir) = (found.getOrElse(dir, Nil) ++ columns).distinct
            }
          case _ => ()
        }
        pending = scala.util.Try(next.dependencies.map(_.rdd).toList).getOrElse(Nil) ++ pending
      }
    }
    found.toList
  }

  /** Both Spark's built-in file formats (Parquet/CSV/JSON/ORC/text/...,
    * `FileFormat`) and non-file data sources written via `.save(...)`
    * (Delta, JDBC, ..., `CreatableRelationProvider`) mix in
    * `DataSourceRegister`, whose `shortName()` is the same clean,
    * stable identifier ("parquet", "delta", ...) used everywhere else in
    * Spark (e.g. `df.write.format("delta")`) — including, notably, in a
    * contract's own declared `format` string, which is exactly what this
    * needs to line up with for `StructuralVerifier`'s format check. Takes
    * `AnyRef` rather than either specific provider trait since the check
    * is purely on the runtime type either way; a provider that doesn't
    * implement it has no comparably reliable name to fall back to, so
    * it's left as `None` rather than guessing from `getClass.getSimpleName`.
    * Shared with `WriteCommandSupport`, not private to the translator —
    * both need the same "what format did this actually write" logic.
    */
  private[sparkadapter] def formatOf(provider: AnyRef): Option[String] = provider match {
    case registered: DataSourceRegister => Some(registered.shortName())
    case _                                => None
  }

  /** The format a recognized read is made in (`check.inputFormat`), named as a write to the same dataset is named
    * (`WriteCommandSupport`), so one contract means the same thing on both sides: a catalog table by its provider (`hive`,
    * `delta`, `parquet`, ...), whatever reader Spark plans for it (a Parquet or ORC Hive table is read as files, but is still
    * `hive`); a Delta table read by its path `delta`, though Spark reads its files as Parquet; any other file relation by its
    * file format (`formatOf`); a JDBC relation `jdbc`; a DataSourceV2 table by its `provider` property; a streaming source
    * by its data source. `None` for a read Spark says nothing reliable about, which is then not checked. Keyed, by
    * `ContractEnforcementRule`, by the same location the read translates to. */
  private[sparkadapter] def readFormatOf(plan: LogicalPlan): Option[String] = plan match {
    case lr: LogicalRelation =>
      lr.catalogTable.flatMap(_.provider).orElse(lr.relation match {
        case h: HadoopFsRelation if isDeltaIndex(h)                   => Some("delta")
        case h: HadoopFsRelation                                       => formatOf(h.fileFormat)
        case other if other.getClass.getSimpleName == "JDBCRelation" => Some("jdbc")
        case other if KafkaSupport.relationLocations(other).isDefined => Some(KafkaSupport.Format)
        case _                                                         => None
      })
    case htr: HiveTableRelation       => Some(htr.tableMeta.provider.getOrElse("hive"))
    case dsv2: DataSourceV2Relation   => tableLocationAndFormat(dsv2.table)._2
    case sr: StreamingRelation        => streamingSourceFormatOf(sr)
    case sr2: StreamingRelationV2     => tableLocationAndFormat(sr2.table)._2.orElse(Option(sr2.sourceName))
    case s: MicroBatchRelation if microBatchLocationsOf(s).isDefined => Some(KafkaSupport.Format)
    case _                            => None
  }

  /** A Delta table's files, as Spark reads them: a `HadoopFsRelation` over Delta's own file index (`TahoeLogFileIndex`,
    * `TahoeBatchFileIndex`, ...), named by class, as this module names every Delta-internal class it needs no API of. */
  private[sparkadapter] def isDeltaIndex(h: HadoopFsRelation): Boolean = h.location.getClass.getName.startsWith("org.apache.spark.sql.delta.")

  /** A legacy streaming source's format: its data source's registered name, which is what the job named
    * (`readStream.format("csv")`); its class name when the job named it by class, as the data source then reports itself. */
  private[sparkadapter] def streamingSourceFormatOf(sr: StreamingRelation): Option[String] =
    scala.util.Try(sr.dataSource.providingClass.getConstructor().newInstance().asInstanceOf[AnyRef]).toOption.flatMap(formatOf)
      .orElse(Some(sr.dataSource.className).filterNot(_.contains(".")))

  /** Normalizes Spark's `SaveMode` enum to the same lowercase string
    * vocabulary a contract's `saveMode` field uses ("append", "overwrite",
    * "ignore", "error") — mirroring `formatOf`'s convention of matching
    * whatever a contract author would naturally write. Shared with
    * `WriteCommandSupport` for the same reason as `formatOf` above.
    */
  private[sparkadapter] def saveModeOf(mode: SaveMode): Option[String] = mode match {
    case SaveMode.Append        => Some("append")
    case SaveMode.Overwrite     => Some("overwrite")
    case SaveMode.ErrorIfExists => Some("error")
    case SaveMode.Ignore        => Some("ignore")
  }
}

/** The files a `LogicalRelation` reads. Not Spark's own extractor: how many fields it has depends on the Spark version. */
private[sparkadapter] object FilesOf {
  def unapply(relation: LogicalRelation): Option[HadoopFsRelation] = relation.relation match {
    case files: HadoopFsRelation => Some(files)
    case _                       => None
  }
}
