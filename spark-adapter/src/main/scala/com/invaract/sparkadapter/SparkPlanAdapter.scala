// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.ir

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
  PythonMapInArrow,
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
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2Relation
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.execution.streaming.StreamingRelation
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.sources.{BaseRelation, DataSourceRegister}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** A single point where the adapter could not translate a Spark construct
  * precisely and fell back to a best-effort or opaque representation.
  * Never blocks translation — see `TranslationResult`.
  */
case class Diagnostic(nodeType: String, message: String)

/** The result of translating a Spark logical plan: a best-effort IR plan,
  * always produced (translation never throws on an unrecognized
  * construct — see `SparkPlanAdapter`'s class doc), plus every point where
  * that translation had to guess, degrade, or give up.
  */
case class TranslationResult(plan: ir.Plan, diagnostics: List[Diagnostic])

/** Translates a Spark Catalyst logical plan into the Invaract
  * transformation IR (`com.invaract.ir`).
  *
  * ## Integration point
  *
  * Spark exposes a query's logical plan through several extension
  * mechanisms; this adapter's core function (`translate`) is agnostic to
  * which one supplied the `LogicalPlan` it's given. In order of increasing
  * weight:
  *
  *  - `Dataset.queryExecution.analyzed` — simplest option, for a caller
  *    that already holds a `DataFrame`. No session configuration needed.
  *    Used directly by this module's tests.
  *  - `org.apache.spark.sql.util.QueryExecutionListener` — a supported,
  *    documented extension point that observes every query a
  *    `SparkSession` executes, without requiring any change to how a
  *    query is written. `SparkAdapterListener` in this module wraps this
  *    for the `runner` integration (see docs/SPARK_ADAPTER.md).
  *  - `SparkSessionExtensions` (injecting a custom analyzer/optimizer
  *    rule) is Spark's heavier, session-construction-time mechanism,
  *    intended for *rewriting* plans. Not needed here since this adapter
  *    only needs to *observe* a plan, never modify it — the least
  *    invasive option that satisfies the actual requirement was chosen.
  *
  * `analyzed` is the plan stage used, not `optimizedPlan`: the optimizer's
  * `EliminateSubqueryAliases` rule strips relation aliases entirely, and
  * this IR needs them to disambiguate self-joins (see `ColumnRef.qualifier`
  * in `com.invaract.ir`). Confirmed empirically — see docs/SPARK_ADAPTER.md.
  *
  * ## Never throws
  *
  * `translate` always returns an `ir.Plan`. An unrecognized plan node
  * becomes `ir.UnknownPlan`; an unrecognized expression falls through to a
  * generic `ir.Function` built from Catalyst's own `prettyName`/`children`
  * (see below) rather than needing to be enumerated. Both paths are
  * recorded as `Diagnostic`s. A partially understood pipeline is more
  * useful to a verification engine than an exception that discards
  * everything the adapter *did* understand.
  *
  * ## Visibility
  *
  * `private[sparkadapter]`: nothing outside this module calls `translate`/
  * `translateAsWrite`/`locationOf` directly (confirmed by grep before
  * narrowing it — `ContractEnforcementRule` and `SparkAdapterListener` are
  * the only real callers, both in this same package). A real Invaract
  * user gets translation and verification automatically via the installed
  * extension (`ContractEnforcementRule.forContract`) and never needs the
  * raw Catalyst-to-IR translator directly. Note this is a Scala-compiler-
  * enforced restriction, not a JVM one: the compiled class stays `public`
  * in raw bytecode (`javap` confirms it), so MiMa — which compares
  * bytecode, not Scala visibility qualifiers — doesn't and can't protect
  * this boundary the way it protects genuinely public members. The value
  * here is purely in stopping real Scala code from depending on this by
  * accident, not in getting a MiMa-enforced guarantee.
  */
private[sparkadapter] object SparkPlanAdapter {

  /** `ir.UnknownPlan.sourceType` of a Dataset backed directly by an RDD (`createDataFrame(rdd)`, `rdd.toDF`): a source
    * whose origin Invaract cannot see, which `ContractEnforcementRule` refuses under `rejectUndeclaredInputs`.
    */
  val RddRelationSourceType = "RDDRelation"

  def translate(plan: LogicalPlan): TranslationResult = translate(plan, Nil)

  /** `translate`, with a read inside one of `declaredInputs` (a partition folder, a file, a glob of files) reported at
    * that input's location, and every root path of a multi-path read reported (`ReadLocations`).
    */
  def translate(plan: LogicalPlan, declaredInputs: Seq[String]): TranslationResult = {
    val translator = new Translator(computeAliasDisambiguation(plan, declaredInputs), declaredInputs)
    val irPlan = translator.translatePlan(plan)
    TranslationResult(irPlan, translator.diagnostics)
  }

  /** `translate`, as column lineage is traced: a DataFrame built from an RDD is the files the RDD read, each of its
    * columns an opaque computation of every column read from them (`scannedColumns`), where enforcement keeps it the
    * opaque source of its own it is (`RddRelationSourceType`: what it computes cannot be checked). Never verified:
    * `ContractEnforcementRule.lineagePlanOf` builds a write's lineage-only plan with it. */
  private[sparkadapter] def translateForLineage(plan: LogicalPlan, declaredInputs: Seq[String]): TranslationResult = {
    val translator = new Translator(computeAliasDisambiguation(plan, declaredInputs), declaredInputs)
    translator.forLineage = true
    TranslationResult(translator.translatePlan(plan), translator.diagnostics)
  }

  /** Computes a disambiguated alias for every `SubqueryAlias` occurrence in
    * `plan`, keyed by each occurrence's own output attributes' `exprId`s.
    *
    * ## The bug this closes
    *
    * Spark's analyzer wraps *every* catalog-table reference in a
    * `SubqueryAlias` — including one with no explicit `.as(...)`, using the
    * table's own name as the default identifier. For an ordinary read this
    * is harmless (one occurrence, one name). For an unaliased DataFrame-API
    * self-join of the same catalog table (`val l = spark.table("t"); val r
    * = spark.table("t"); l.join(r, l("id") === r("id"))`, with no `.as()`
    * on either side), Spark assigns *both* physical occurrences the exact
    * same default `SubqueryAlias` name — confirmed directly by printing the
    * analyzed plan (`SubqueryAlias spark_catalog.default.t` appears twice,
    * verbatim). Before this method existed, `translateNonWritePlan`'s
    * `SubqueryAlias` case carried that identical string into both `ir.Read`
    * nodes' `alias` field, and every `AttributeReference.qualifier` in the
    * join condition or any downstream expression was *also* just that same
    * repeated string - Spark itself never needs to disambiguate the two
    * occurrences by name, since it resolves the real ambiguity internally
    * via each attribute's own per-session `exprId` (which this IR carries
    * as `ColumnRef.id` but deliberately never hashes - see that field's own
    * doc). With no distinguishing qualifier surviving translation,
    * `Canonicalizer.buildScopeInfo` (`fingerprint`'s own scope-substitution
    * table) collapsed both occurrences to the same positional id, exactly
    * as if the query had legitimately used one consistent alias for both
    * sides - silently mis-rendering a genuine cross-occurrence join
    * condition as a degenerate self-comparison, and making two genuinely
    * different queries (e.g. selecting the left vs. right side's column
    * after such a join) fingerprint identically. See
    * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §11's "Positional alias
    * substitution" bullet for the full history of this finding.
    *
    * ## The fix
    *
    * `exprId` is exactly the disambiguating signal Spark itself already
    * uses - two structurally different physical occurrences of the same
    * catalog table always produce different `exprId`s for their output
    * attributes, confirmed directly (`id#6L` vs. `id#12L` for the two sides
    * of an otherwise-identical self-join). This walks the *whole* plan once
    * (via `TreeNode.collect`, Catalyst's own built-in traversal - so this
    * reaches every `SubqueryAlias` anywhere in the tree, including inside a
    * write command's `query`, without needing `WriteCommandSupport`'s own
    * per-command unwrapping), groups every `SubqueryAlias` occurrence by
    * its default `identifier.name`, and for any name shared by more than
    * one occurrence, assigns each one a distinct, deterministic suffix
    * (`"t#0"`, `"t#1"`, ... in encounter order - the exact same
    * `"<name>#<index>"` convention `Canonicalizer.buildScopeInfo`'s own
    * `ReadOccurrence` already uses for the same "same location, different
    * physical occurrence" concept). A name with only one occurrence is left
    * completely unchanged (mapped to itself), so this is a no-op for every
    * already-correct case - an explicitly-aliased self-join (`.as("cur")`/
    * `.as("arch")`, two different names, count 1 each) or an ordinary
    * single read - byte-for-byte identical translation output to before
    * this method existed.
    *
    * The result maps each occurrence's output attributes' `exprId.id` to
    * its (possibly-suffixed) disambiguated name; both `translateNonWritePlan`'s
    * `SubqueryAlias` case (for `ir.Read.alias`) and `translateExpr`'s
    * `AttributeReference` case (for `ColumnRef.qualifier`) consult it,
    * falling back to Spark's own name/qualifier for any attribute this map
    * has no entry for (one that never passed through a `SubqueryAlias` at
    * all, and isn't a bare relation leaf either — see "Bare relation leaves"
    * below — e.g. a column computed further up the plan). Because both
    * sites resolve through the *same* map, a colliding occurrence's
    * `Read.alias` and every `ColumnRef` referencing it always agree -
    * `buildScopeInfo`'s ordinary scope-substitution machinery (built for
    * the ordinary "distinct alias strings" case) then handles the
    * now-disambiguated strings exactly as it always has, needing no change
    * of its own.
    *
    * ## Bare relation leaves (no `SubqueryAlias` at all)
    *
    * Not every relation reference is wrapped in a `SubqueryAlias`. Confirmed
    * directly (not assumed): `spark.read.format(...).load(tableIdentifier)`
    * — a real, ordinary access pattern already used elsewhere in this
    * module's own connector specs (see `ClickHouseConnectorSpec`'s own
    * comment: "a bare `.load(...)` ... analyzes directly to a
    * `DataSourceV2Relation` with no `SubqueryAlias` wrapper") — resolves
    * straight to a bare `LogicalRelation`/`HiveTableRelation`/
    * `DataSourceV2Relation`/`StreamingRelation`/`StreamingRelationV2`, and
    * Spark leaves such an attribute's own `.qualifier` field completely
    * empty (`Seq()`, confirmed directly against a real Iceberg-backed
    * multi-catalog session — not merely truncated to one segment, as an
    * earlier, unconfirmed hypothesis in
    * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §11 speculated for
    * `AttributeReference.qualifier.lastOption`; that specific truncation
    * mechanism turned out not to be reachable in practice, since every
    * attribute that *does* carry a real multi-part `.qualifier` - i.e.
    * every `spark.table(...)`/SQL `FROM`-clause reference - is already
    * wrapped in a `SubqueryAlias` and therefore already covered by the
    * pass above, which takes priority). Before this second pass existed,
    * such an attribute fell through `translateExpr`'s
    * `.orElse(a.qualifier.lastOption)` fallback to `None` — genuinely
    * unqualified, not merely truncated — and two *different* bare relation
    * leaves referenced in the same plan (a join or union of two
    * `.load()`-based reads, whether from different catalogs or the exact
    * same table read twice unaliased) produced `ColumnRef`s that were
    * indistinguishable from each other, since neither carried any
    * qualifier for `Canonicalizer.buildScopeInfo` to substitute against.
    * Confirmed directly to be a real, severe false negative (not merely a
    * theoretical risk): joining two distinctly-catalogued, same-shaped
    * tables via `.load()` and selecting one side's column versus the
    * other's produced byte-identical `overall` and per-output fingerprints
    * for two genuinely different transformations. This second pass closes
    * that gap the same way the first pass closes the `SubqueryAlias` one -
    * grouping every bare leaf *not already covered by the first pass* by
    * its own physical location (reusing `locationOf`/
    * `hiveTableRelationLocationOf`/`tableLocationAndFormat`/
    * `streamingRelationLocationOf`/`streamingRelationV2LocationOf`, the
    * exact same functions `translateNonWritePlan`'s own `ir.Read`
    * construction for each of these shapes already uses, so the map's key
    * always matches what that `Read`'s own `dataset.location` will be) and
    * suffixing only a location shared by more than one occurrence (a bare
    * self-join via `.load()`, the same underlying hazard as the
    * `SubqueryAlias` case above, reached through a different Spark API).
    * A location with only one occurrence maps to itself, unsuffixed - the
    * same value `Canonicalizer.buildScopeInfo` will independently compute
    * as that `Read`'s own scope string (`alias.getOrElse(location)`, with
    * `alias` staying `None` since no suffix was needed), so the two agree
    * and the substitution succeeds exactly as it does for a `SubqueryAlias`-
    * covered read - this is what actually fixes the false negative above,
    * not merely relabels it.
    */
  private def computeAliasDisambiguation(plan: LogicalPlan, declaredInputs: Seq[String]): Map[Long, String] = {
    def disambiguateByKey(occurrences: Seq[(String, Seq[Long])]): Map[Long, String] = {
      val countByKey: Map[String, Int] = occurrences.groupBy(_._1).map { case (key, group) => key -> group.size }
      val nextIndex = scala.collection.mutable.HashMap.empty[String, Int].withDefaultValue(0)
      occurrences.flatMap { case (key, exprIds) =>
        val disambiguated =
          if (countByKey(key) > 1) {
            val index = nextIndex(key)
            nextIndex(key) = index + 1
            s"$key#$index"
          } else key
        exprIds.map(_ -> disambiguated)
      }.toMap
    }

    val subqueryAliases: Seq[SubqueryAlias] = plan.collectWithSubqueries { case sa: SubqueryAlias => sa }
    val fromSubqueryAlias: Map[Long, String] =
      disambiguateByKey(subqueryAliases.map(sa => sa.identifier.name -> sa.output.map(_.exprId.id)))

    // Bare relation leaves - see "Bare relation leaves" above. Only a leaf
    // none of whose output attributes were already covered by a
    // SubqueryAlias is considered here (an aliased leaf's attributes are
    // already correctly disambiguated above; re-keying them by location
    // too would be redundant, not wrong, but this keeps each attribute
    // covered by exactly one of the two passes).
    val alreadyCovered: Set[Long] = fromSubqueryAlias.keySet
    // `.forall`, not `.exists` - a documented equivalent mutant (confirmed
    // by hand: manually applying `.exists` here and rerunning the full
    // spark-adapter suite, including MultiCatalogQualifierSpec, found no
    // failure), not a real gap Stryker's own scoped run reported as a
    // survivor: `exprId` is unique per attribute instance, so a single
    // relation leaf's own `.output` attributes are always either ALL
    // present in `alreadyCovered` (if this leaf is itself wrapped, even
    // transitively, by a `SubqueryAlias`) or ALL absent (if it never is) -
    // never a mix - making `forall`/`exists` behaviorally identical for
    // every attribute list this is ever called with.
    def isBare(attrs: Seq[org.apache.spark.sql.catalyst.expressions.Attribute]): Boolean =
      attrs.nonEmpty && attrs.forall(a => !alreadyCovered(a.exprId.id))
    val bareLeafOccurrences: Seq[(String, Seq[Long])] = plan.collectWithSubqueries {
      case lr: LogicalRelation if isBare(lr.output) =>
        SparkPlanAdapter.locationsOf(lr, declaredInputs).head -> lr.output.map(_.exprId.id)
      case htr: HiveTableRelation if isBare(htr.output) =>
        SparkPlanAdapter.hiveTableRelationLocationOf(htr) -> htr.output.map(_.exprId.id)
      case dsv2: DataSourceV2Relation if isBare(dsv2.output) =>
        SparkPlanAdapter.tableLocationAndFormat(dsv2.table)._1.getOrElse(dsv2.name) -> dsv2.output.map(_.exprId.id)
      case sr: StreamingRelation if isBare(sr.output) =>
        SparkPlanAdapter.streamingRelationLocationOf(sr) -> sr.output.map(_.exprId.id)
      case sr2: StreamingRelationV2 if isBare(sr2.output) =>
        SparkPlanAdapter.streamingRelationV2LocationOf(sr2) -> sr2.output.map(_.exprId.id)
      case s: StreamingDataSourceV2Relation if isBare(s.output) && SparkPlanAdapter.microBatchLocationsOf(s).isDefined =>
        SparkPlanAdapter.microBatchLocationsOf(s).get.head -> s.output.map(_.exprId.id)
    }
    val fromBareLeaves: Map[Long, String] = disambiguateByKey(bareLeafOccurrences)

    fromSubqueryAlias ++ fromBareLeaves
  }

  /** Convenience for translating a bare relational plan (one with no Spark
    * write command at its root — e.g. `df.queryExecution.analyzed` for a
    * `DataFrame` that was never written) as if it were written to
    * `dataset`. If `plan` already translates to an `ir.Write` (a real Spark
    * write command), that translation is returned unchanged and `dataset`
    * is ignored.
    */
  def translateAsWrite(plan: LogicalPlan, dataset: ir.DatasetRef): TranslationResult = {
    val translator = new Translator(computeAliasDisambiguation(plan, Nil), Nil)
    translator.translatePlan(plan) match {
      case w: ir.Write => TranslationResult(w, translator.diagnostics)
      case other        => TranslationResult(ir.Write(dataset, translator.withOutputProjection(plan, other)), translator.diagnostics)
    }
  }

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
  private def rootsOf(lr: LogicalRelation, h: HadoopFsRelation): Seq[String] =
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
  private[sparkadapter] def microBatchLocationsOf(s: StreamingDataSourceV2Relation): Option[List[String]] =
    KafkaSupport.microBatchLocations(s.stream)

  private def jdbcLocationOf(relation: BaseRelation): Option[String] =
    jdbcQueryLocationsOf(relation).map(_.head).orElse(jdbcOptionsOf(relation).map(opts => jdbcLocation(opts.url, opts.tableOrQuery)))

  private def jdbcOptionsOf(relation: BaseRelation): Option[JDBCOptions] =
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
      opts.parameters.get(JDBCOptions.JDBC_QUERY_STRING).flatMap(query => jdbcQueryTables(query).map(_.map(jdbcLocation(opts.url, _))))
    }

  /** The tables `query` reads, as it names them (`public.orders`), each once, in order; `None` when Spark's SQL parser
    * cannot read it or it reads no table. A name a `WITH` clause defines is the query's own, not a table. */
  private[sparkadapter] def jdbcQueryTables(query: String): Option[List[String]] =
    scala.util.Try(org.apache.spark.sql.catalyst.parser.CatalystSqlParser.parsePlan(query)).toOption.flatMap { parsed =>
      // every node: children, a WITH clause's queries (inner children) and subqueries in expressions
      def nodes(p: LogicalPlan): Seq[LogicalPlan] =
        p +: (p.children ++ p.innerChildren.collect { case c: LogicalPlan => c } ++ p.subqueries).flatMap(nodes)
      val all = nodes(parsed)
      val ctes = all.collect { case w: org.apache.spark.sql.catalyst.plans.logical.UnresolvedWith => w.cteRelations.map(_._1.toLowerCase) }.flatten.toSet
      val tables = all.collect { case r: org.apache.spark.sql.catalyst.analysis.UnresolvedRelation => r.multipartIdentifier }
        .filterNot(parts => parts.size == 1 && ctes.contains(parts.head.toLowerCase)).map(_.mkString(".")).distinct.toList
      if (tables.isEmpty) None else Some(tables)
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
    case s: StreamingDataSourceV2Relation if microBatchLocationsOf(s).isDefined => Some(KafkaSupport.Format)
    case _                            => None
  }

  /** A Delta table's files, as Spark reads them: a `HadoopFsRelation` over Delta's own file index (`TahoeLogFileIndex`,
    * `TahoeBatchFileIndex`, ...), named by class, as this module names every Delta-internal class it needs no API of. */
  private def isDeltaIndex(h: HadoopFsRelation): Boolean = h.location.getClass.getName.startsWith("org.apache.spark.sql.delta.")

  /** A legacy streaming source's format: its data source's registered name, which is what the job named
    * (`readStream.format("csv")`); its class name when the job named it by class, as the data source then reports itself. */
  private def streamingSourceFormatOf(sr: StreamingRelation): Option[String] =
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

  /** Translates one standalone Catalyst expression via the same
    * `Translator.translateExpr` every plan translation already uses,
    * without needing a full plan to translate around it. Used by
    * `RowMutationSupport` to translate a MERGE's `ON` condition — a bare
    * `Expression` reachable only via reflection off a Delta-internal
    * command, never part of any `LogicalPlan.children` this module's
    * ordinary `translatePlan` traversal would otherwise reach. `Translator`
    * itself is `private` to this object (not just `private[sparkadapter]`),
    * so this is the one sanctioned way another file in this package can
    * reach its expression translation; a throwaway instance is created
    * per call since `Translator`'s only per-translation state is a
    * diagnostics buffer this caller doesn't consume (see `RowMutation`'s
    * own doc for why it carries no diagnostic channel of its own).
    */
  private[sparkadapter] def translateExprStandalone(expr: Expression): ir.Expr = new Translator(Map.empty).translateExpr(expr)

  private class Translator(initialAliases: Map[Long, String], declaredInputs: Seq[String]) {
    // Replaced, for the attributes of an inlined CTE, by the map of the inlined plan (see the WithCTE case).
    private var aliasDisambiguation: Map[Long, String] = initialAliases

    // Set by `translateForLineage`: the plan is translated for column lineage, not for a check.
    var forLineage: Boolean = false

    // A secondary, no-arg constructor kept purely for binary compatibility:
    // MiMa flags the loss of the old `Translator()` constructor as a real
    // break even though this class is Scala-`private` - `SparkPlanAdapter`'s
    // own class doc already notes that `private[sparkadapter]` (and, it
    // turns out, plain `private` on a nested class too) compiles to
    // bytecode that MiMa still sees and compares. No production code calls
    // this overload (both real call sites - `translate`/
    // `translateExprStandalone` - now pass an explicit map), so it exists
    // solely to keep `com.invaract:invaract-spark-adapter`'s previously-
    // published jar binary-compatible with this one, per CLAUDE.md's API
    // Compatibility Requirement's "restore the old signature" option.
    def this() = this(Map.empty, Nil)

    // The same, for the one-map constructor this class had before it took the declared inputs (H-03).
    def this(initialAliases: Map[Long, String]) = this(initialAliases, Nil)

    private val buffer = scala.collection.mutable.ListBuffer[Diagnostic]()
    def diagnostics: List[Diagnostic] = buffer.toList

    private def report(nodeType: String, message: String): Unit =
      buffer += Diagnostic(nodeType, message)

    // ---- Plan translation ---------------------------------------------

    def translatePlan(plan: LogicalPlan): ir.Plan = WriteCommandSupport.combined.lift(plan) match {
      // Every recognized Spark write-command shape (see
      // WriteCommandSupport's class doc for why this is a single shared
      // lookup rather than a match here) becomes an ir.Write over its
      // (recursively translated) query. Adding a new write shape never
      // touches this method — it touches WriteCommandSupport instead.
      case Some(info) =>
        info.diagnostic.foreach(d => report(d.nodeType, d.message))
        ir.Write(ir.DatasetRef(info.location), withOutputProjection(info.query, translatePlan(info.query)), info.format, info.saveMode, info.catalogIdentity)

      case None => translateNonWritePlan(plan)
    }

    /** `translated` with an explicit list of `query`'s own output columns on top, unless it already ends in one.
      *
      * An `ir.Read` declares no columns (the IR carries no schema), so a write whose query has no projection of its own
      * - a plain copy, a filter, a sort, a union of reads - would have no output columns for `ir.Lineage` to trace, and
      * a sensitive input column copied straight to an output would be reported nowhere. The IR's own design leaves it
      * to a front end to make every output list explicit (docs/TRANSFORMATION_IR.md, "`SELECT *` isn't supported").
      */
    def withOutputProjection(query: LogicalPlan, translated: ir.Plan): ir.Plan = translated match {
      case _: ir.Project | _: ir.Aggregate => translated
      case other                           => ir.Project(other, query.output.map(translateNamed).toList)
    }

    // Subqueries of the node being translated, numbered in encounter order (deterministic for a given plan, so a
    // fingerprint does not depend on Spark's session-specific expression ids), by the subquery expression's own id.
    private val subqueryNumbers = scala.collection.mutable.HashMap.empty[Long, Int]
    private var nextSubquery = 0

    /** A node with its subqueries attached (`attachSubqueries`): a subquery's plan hangs off an expression - `IN`,
      * `EXISTS`, a scalar subquery - not off the plan's children, so without this its reads, joins and filters were
      * invisible to every check, and its value had no lineage.
      */
    private def translateNonWritePlan(plan: LogicalPlan): ir.Plan = {
      val subqueries = subqueryExpressionsOf(plan)
      subqueries.foreach { s =>
        if (!subqueryNumbers.contains(s.exprId.id)) {
          subqueryNumbers(s.exprId.id) = nextSubquery
          nextSubquery += 1
        }
      }
      val node = translateNode(plan)
      if (subqueries.isEmpty) node
      else attachSubqueries(node, subqueries.map(s => translateSubquery(subqueryNumbers(s.exprId.id), s.plan)))
    }

    /** The subquery expressions in `plan`'s own expressions (not in its children's), each once. */
    private def subqueryExpressionsOf(plan: LogicalPlan): List[SubqueryExpression] =
      plan.expressions.flatMap(_.collect { case s: SubqueryExpression => s }).toList.distinct

    /** A subquery's plan, its output columns renamed into a scope of its own (`subquery#<n>`). Lineage resolves a column
      * of a projection by its name, so a subquery column that kept its name (`SELECT id FROM sec`) would be taken for the
      * outer query's `id` and give it a second, wrong source.
      */
    private def translateSubquery(n: Int, subquery: LogicalPlan): ir.Plan =
      ir.Project(translatePlan(subquery), subquery.output.map(a => ir.NamedExpr(subqueryColumn(n, a.name), translateExpr(a))).toList)

    private def subqueryScope(n: Int): String = s"subquery#$n"
    private def subqueryColumn(n: Int, name: String): String = s"${subqueryScope(n)}.$name"

    /** Each subquery joins the input of the node that uses it, the way Spark's optimizer rewrites `IN`/`EXISTS` into a
      * semi join and a scalar subquery into an outer join. The condition is the literal `true`, not none: a join with no
      * condition is what `forbid_cross_join` refuses, and this is not one.
      */
    private def attachSubqueries(node: ir.Plan, subqueries: List[ir.Plan]): ir.Plan = {
      def joined(base: ir.Plan): ir.Plan =
        subqueries.foldLeft(base)((acc, s) => ir.Join(acc, s, ir.JoinType.LeftSemi, Some(ir.Literal(true, "boolean"))))
      node match {
        case p: ir.Project   => p.copy(input = joined(p.input))
        case f: ir.Filter    => f.copy(input = joined(f.input))
        case a: ir.Aggregate => a.copy(input = joined(a.input))
        case w: ir.Window    => w.copy(input = joined(w.input))
        case s: ir.Sort      => s.copy(input = joined(s.input))
        case j: ir.Join      => j.copy(left = joined(j.left))
        case other           => joined(other)
      }
    }

    private def translateNode(plan: LogicalPlan): ir.Plan = plan match {
      case sa: SubqueryAlias =>
        translatePlan(sa.child) match {
          case r: ir.Read => r.copy(alias = Some(disambiguatedAliasOf(sa)))
          // A read of several paths (see the LogicalRelation case): the alias names the read the columns come from.
          case ir.Union((primary: ir.Read) :: extras) if sa.child.isInstanceOf[LogicalRelation] =>
            ir.Union(primary.copy(alias = Some(disambiguatedAliasOf(sa))) :: extras)
          // A JDBC query's read (see the LogicalRelation case): its columns name no read, so the alias has nothing to name.
          case queried @ ir.Project(_, _) if sa.child.isInstanceOf[LogicalRelation] => queried
          case other =>
            report(
              "SubqueryAlias",
              s"Dropped alias '${sa.identifier.name}' on a non-Read subplan " +
                s"(${other.getClass.getSimpleName}); the IR has no generic aliased-subplan node"
            )
            other
        }

      case lr: LogicalRelation =>
        val usedFallback = lr.relation match {
          case h: HadoopFsRelation => h.location.rootPaths.isEmpty
          case other if other.getClass.getSimpleName == "JDBCRelation" => false
          case other if KafkaSupport.relationLocations(other).isDefined => false
          case _                    => lr.catalogTable.isEmpty
        }
        if (usedFallback)
          report(
            "LogicalRelation",
            s"Could not determine a precise location for relation ${lr.relation.getClass.getSimpleName}; using its toString as a best-effort location"
          )
        // One read per location it reads (`locationsOf`). The columns are traced to the first, as they always were;
        // the others are there so the input checks see every dataset the read touches.
        val locations = SparkPlanAdapter.locationsOf(lr, declaredInputs)
        val primary = ir.Read(
          ir.DatasetRef(locations.head),
          bareLeafAliasOf(locations.head, lr.output),
          lr.catalogTable.map(CatalogIdentitySupport.fromCatalogTable)
        )
        val reads = if (locations.size == 1) primary else ir.Union(primary :: locations.tail.map(l => ir.Read(ir.DatasetRef(l))))
        // A JDBC query's columns are what the database computes from its tables, which Invaract does not see: each is
        // opaque, with no source column. Its tables are still the read's datasets.
        if (SparkPlanAdapter.jdbcQueryLocationsOf(lr.relation).isDefined)
          ir.Project(reads, lr.output.map(a => ir.NamedExpr(a.name, ir.UDF(None, Nil, Some("a query the database runs")))).toList)
        else reads

      // A real Hive-format catalog table read - confirmed empirically (a
      // real embedded-Derby Hive session, not assumed) to be a genuine,
      // previously-unrecognized read shape, and a worse gap than it first
      // looked: HiveTableRelation is NOT a LogicalRelation-wrapped relation
      // the way Delta's read shape turned out to be (see "Delta Lake
      // reads" in docs/SPARK_ADAPTER.md) - it's its own top-level
      // LeafNode - so before this case existed it fell all the way through
      // to the generic Unsupported fallback below, meaning a Hive-native
      // table (any non-Parquet/ORC SerDe, or a Parquet/ORC table with
      // spark.sql.hive.convertMetastoreParquet/Orc explicitly disabled)
      // could never satisfy a contract's declared input at all - not
      // merely an imprecise location the way the generic LogicalRelation
      // fallback gives other unrecognized relations. A Parquet/ORC Hive
      // table with conversion ON (the default) resolves to
      // LogicalRelation/HadoopFsRelation instead, confirmed via the same
      // probe, already covered by the case above - this case is only
      // reached for the genuinely Hive-native path.
      case htr: HiveTableRelation =>
        if (htr.tableMeta.storage.locationUri.isEmpty)
          report(
            "HiveTableRelation",
            s"No storage location on Hive table '${htr.tableMeta.identifier}'; using its table identifier as a best-effort location"
          )
        val htrLocation = SparkPlanAdapter.hiveTableRelationLocationOf(htr)
        ir.Read(
          ir.DatasetRef(htrLocation),
          bareLeafAliasOf(htrLocation, htr.output),
          Some(CatalogIdentitySupport.fromCatalogTable(htr.tableMeta))
        )

      // A streaming source's top-level plan - confirmed empirically (not
      // assumed) to be one of two shapes depending on whether the
      // provider is a legacy V1 `Source` (Delta's included - `.readStream
      // .format("delta").load(path)` analyzes to this, not
      // StreamingRelationV2) or a modern DataSourceV2 `TableProvider`
      // (the built-in `rate` source used elsewhere in this module's own
      // streaming tests, Kafka, ...). Neither was previously recognized
      // here at all - not a translation gap that silently passed
      // (streaming writes cover that risk; see WriteCommandSupport's
      // WriteToStream case), but a real one all the same: a contract
      // declaring a streaming source as a required `input` would report
      // MISSING_INPUT even though data genuinely is being read, since
      // ContractEnforcementRule.verifyOrThrow's own input-schema
      // collection needs the same two cases (added there too - see
      // docs/SPARK_ADAPTER.md's "Streaming reads as a contract input").
      case sr: StreamingRelation =>
        if (!sr.dataSource.options.contains("path"))
          report(
            "StreamingRelation",
            s"No 'path' option on a '${sr.sourceName}' streaming source; using its source name as a best-effort location"
          )
        val srLocation = SparkPlanAdapter.streamingRelationLocationOf(sr)
        ir.Read(ir.DatasetRef(srLocation), bareLeafAliasOf(srLocation, sr.output))

      case sr2: StreamingRelationV2 =>
        val locations = SparkPlanAdapter.streamingRelationV2LocationsOf(sr2)
        if (SparkPlanAdapter.tableLocationAndFormat(sr2.table)._1.isEmpty && KafkaSupport.streamSourceLocations(sr2.sourceName, key => Option(sr2.extraOptions.get(key))).isEmpty)
          report(
            "StreamingRelationV2",
            s"No 'location' property on a '${sr2.sourceName}' streaming source's table; using its source name as a best-effort location"
          )
        val primary = ir.Read(
          ir.DatasetRef(locations.head),
          bareLeafAliasOf(locations.head, sr2.output),
          CatalogIdentitySupport.fromV2Option(sr2.catalog, sr2.identifier)
        )
        // a Kafka source subscribed to several topics reads each, as a read of several paths does
        if (locations.size == 1) primary else ir.Union(primary :: locations.tail.map(l => ir.Read(ir.DatasetRef(l))))

      // A micro-batch's Kafka source: the topics its stream reads (`KafkaSupport`). Any other micro-batch source stays
      // opaque, as before.
      case s: StreamingDataSourceV2Relation if SparkPlanAdapter.microBatchLocationsOf(s).isDefined =>
        val locations = SparkPlanAdapter.microBatchLocationsOf(s).get
        val primary = ir.Read(ir.DatasetRef(locations.head), bareLeafAliasOf(locations.head, s.output))
        if (locations.size == 1) primary else ir.Union(primary :: locations.tail.map(l => ir.Read(ir.DatasetRef(l))))

      // A batch DataSourceV2 catalog read - confirmed empirically (a real
      // Iceberg-enabled session, not assumed) to be the read-side shape
      // for ANY "pure" DSv2 connector (one whose reads don't, unlike
      // Delta's, happen to be a LogicalRelation-wrapped subclass of
      // Spark's own V1 HadoopFsRelation - see the LogicalRelation case
      // above). Before this case existed, every such read fell through to
      // the generic Unsupported fallback below, meaning no DSv2-catalog-
      // only connector's reads could ever satisfy a contract's declared
      // input - not "fails closed on an unrecognized write" (the
      // FailClosedCommands policy doesn't gate reads at all), but a read
      // silently never counting as a read. Reuses tableLocationAndFormat,
      // the same "Table.properties()" lookup StreamingRelationV2 and
      // WriteCommandSupport's AppendData/OverwriteByExpression cases
      // already share - this is the same fact (a Table handle for an
      // already-registered catalog table), needed on a third site now.
      case dsv2: DataSourceV2Relation =>
        if (SparkPlanAdapter.tableLocationAndFormat(dsv2.table)._1.isEmpty)
          report(
            "DataSourceV2Relation",
            s"No 'location' property on read target '${dsv2.name}'; using its name() as a best-effort location"
          )
        val dsv2Location = SparkPlanAdapter.tableLocationAndFormat(dsv2.table)._1.getOrElse(dsv2.name)
        ir.Read(
          ir.DatasetRef(dsv2Location),
          bareLeafAliasOf(dsv2Location, dsv2.output),
          CatalogIdentitySupport.fromV2Option(dsv2.catalog, dsv2.identifier)
        )

      case p: Project =>
        ir.Project(translatePlan(p.child), p.projectList.map(translateNamed).toList)

      case f: Filter =>
        ir.Filter(translatePlan(f.child), translateExpr(f.condition))

      case j: Join =>
        ir.Join(
          translatePlan(j.left),
          translatePlan(j.right),
          translateJoinType(j.joinType),
          j.condition.map(translateExpr)
        )

      case a: Aggregate =>
        ir.Aggregate(
          translatePlan(a.child),
          a.groupingExpressions.map(translateExpr).toList,
          a.aggregateExpressions.map(translateNamed).toList
        )

      // Each input with its columns made explicit: a union matches its inputs' columns by position, so lineage needs
      // every input's column list, a read's included (an `ir.Read` declares none).
      case u: Union =>
        ir.Union(u.children.map(c => withOutputProjection(c, translatePlan(c))).toList)

      case s: Sort =>
        ir.Sort(translatePlan(s.child), s.order.map(translateSortOrder).toList)

      case w: Window =>
        ir.Window(
          translatePlan(w.child),
          w.windowExpressions.map(translateNamed).toList,
          w.partitionSpec.map(translateExpr).toList,
          w.orderSpec.map(translateSortOrder).toList
        )

      // `.limit(n)` analyzes to a GlobalLimit wrapping a LocalLimit sharing
      // the same literal (LocalLimit caps each partition before the global
      // merge re-caps the combined result) — translated as one ir.Limit,
      // not two, since both nodes represent the same user-visible cap.
      // Matched before the standalone GlobalLimit/LocalLimit fallbacks
      // below, which only fire when the pair doesn't show up together (a
      // LocalLimit reached on its own, e.g. inside a subquery).
      case GlobalLimit(limitExpr, LocalLimit(_, child)) =>
        ir.Limit(translatePlan(child), limitValueOf("GlobalLimit", limitExpr))

      case g: GlobalLimit =>
        ir.Limit(translatePlan(g.child), limitValueOf("GlobalLimit", g.limitExpr))

      case l: LocalLimit =>
        ir.Limit(translatePlan(l.child), limitValueOf("LocalLimit", l.limitExpr))

      // Row-count-only operators, otherwise: they don't change which
      // columns exist or what they mean, so they're transparent for
      // lineage purposes. Deduplicate (.distinct()) removes duplicate rows
      // but touches no column's identity or type; Repartition/
      // RepartitionByExpression (.repartition()/.coalesce()) only change
      // physical partitioning. Previously these all fell through to the
      // opaque UnknownPlan placeholder — none of them actually needed one.
      // A temp or persistent view: Spark wraps the view's own analyzed query in a `View` node, which changes no column.
      // Without this case it was an opaque UnknownPlan, through which no output column could be traced - so the
      // commonest PySpark style (createOrReplaceTempView, then spark.sql) reported no lineage and no sensitivity tags.
      case v: View =>
        translatePlan(v.child)

      // A query with a WITH clause keeps its CTEs as definitions and references (`WithCTE`, `CTERelationDef`,
      // `CTERelationRef`) in a write's analyzed query. Inlining every reference by the CTE's body - what Spark's own
      // optimizer does for a CTE used once - gives the same plan the query would have without the WITH clause. A plan
      // that cannot be inlined (still a WithCTE afterwards) stays opaque rather than being followed in a loop.
      //
      // The alias map is recomputed for the inlined plan. It was computed from the plan with its CTEs still apart, where
      // a definition and the references to it are separate subtrees, so two columns of one read could be named after
      // different aliases (one the read's own, one an alias over a reference), and lineage could not follow them back.
      // In the inlined plan every alias sits above the read it names, as in a query written without WITH.
      case w: WithCTE =>
        scala.util.Try(InlineCTE(alwaysInline = true).apply(w)).toOption.filterNot(_.isInstanceOf[WithCTE]) match {
          case Some(inlined) =>
            aliasDisambiguation = aliasDisambiguation ++ computeAliasDisambiguation(inlined, declaredInputs)
            translatePlan(inlined)
          case None => opaque(w)
        }

      // A V1 streaming sink's micro-batch: the batch's query, wrapped for the sink. It is a pass-through, so that the
      // batch DataFrame a `foreachBatch` function receives - which `CheckpointRegistry` resolves to this plan - is
      // translated as the query that produced it. At the top of a plan it writes nothing Invaract checks per batch (the
      // stream itself is checked once, when it starts), as before.
      case mb if mb.getClass.getSimpleName == "WriteToMicroBatchDataSourceV1" && mb.children.size == 1 =>
        translatePlan(mb.children.head)

      // A generator (explode, posexplode, inline, ...): the child's columns and the generated ones. Before this it was
      // an opaque UnknownPlan, through which no column - not even the child's own, passed through - could be traced.
      case g: Generate =>
        ir.Generate(translatePlan(g.child), translateExpr(g.generator), g.generatorOutput.map(_.name).toList, g.outer)

      // ROLLUP, CUBE and GROUPING SETS: the child's rows, once per grouping set, with the keys not in a set nulled and a
      // grouping id. Opaque before, so the aggregate above it traced nothing (and its grouping id passed for a column).
      case e: Expand =>
        ir.Expand(translatePlan(e.child), e.projections.map(_.map(translateExpr).toList).toList, e.output.map(_.name).toList)

      // `.distinct()`, `.dropDuplicates(keys)` and `SELECT DISTINCT`: what Spark's own optimizer turns them into
      // (ReplaceDeduplicateWithAggregate, ReplaceDistinctWithAggregate) - a grouping by the keys, every other column
      // the first value of its group. Translated as passing straight through before, they had no grouping lineage, and
      // `SELECT DISTINCT` had no translation at all.
      case d: Deduplicate =>
        deduplicated(translatePlan(d.child), d.keys.map(_.exprId).toSet, d.child.output)
      case d: Distinct =>
        deduplicated(translatePlan(d.child), d.child.output.map(_.exprId).toSet, d.child.output)
      case r: Repartition =>
        translatePlan(r.child)
      case r: RepartitionByExpression =>
        translatePlan(r.child)

      // `.cache()`/`.persist()` and `.checkpoint()` both genuinely sever
      // lineage in Spark's own analyzed plan, not merely something this
      // translator hasn't special-cased yet - confirmed directly against
      // Spark 3.5.7's real class files (javap), not assumed: both
      // InMemoryRelation and LogicalRDD extend Catalyst's LeafNode (so
      // `.children` is always `Nil` - there is no original Read/Filter/...
      // chain left anywhere reachable from the analyzed LogicalPlan once
      // either happens), and neither retains a `LogicalPlan` at all -
      // InMemoryRelation.cacheBuilder.cachedPlan and LogicalRDD's own `rdd`
      // field are a *physical* SparkPlan and a raw RDD[InternalRow]
      // respectively, a structurally different representation this
      // LogicalPlan-only translator has no way to walk. Matched explicitly
      // (rather than left to the generic fallback below, which would
      // produce the identical ir.UnknownPlan shape) purely so the
      // diagnostic/description names the real cause - "a cached/persisted
      // relation" or "a checkpointed relation" - instead of a
      // bare Catalyst class name a user hitting this has no reason to
      // recognize. `ContractEnforcementRule` first replaces every
      // `LogicalRDD` it can resolve with the plan it was made from (see
      // `CheckpointRegistry`), so what reaches this case is a boundary that
      // could not be resolved (and every `InMemoryRelation`): an opaque
      // `UnknownPlan`, whose meaning for verification is governed by
      // `StructuralVerifier`'s "Inputs hidden behind a lineage boundary"
      // section - a declared input that was genuinely read before an
      // unresolved boundary must never be confidently reported as
      // MISSING_INPUT.
      //
      // Confirmed directly (not assumed) which of the two actually reaches
      // `ContractEnforcementRule` this way, since that matters for how
      // exploitable this gap really is: `injectCheckRule` fires during
      // Spark's own `checkAnalysis`, which runs strictly BEFORE
      // `QueryExecution.withCachedData` ever substitutes a cached subtree
      // with `InMemoryRelation` - a real captured checked plan, built from
      // `.cache().count()` then a later write, still showed the *original*
      // `Relation ... csv` node, not `InMemoryRelation`. So a bare
      // `.cache()`/`.persist()` alone never actually reaches
      // `ContractEnforcementRule` with `InMemoryRelation` in the plan -
      // this case exists for translation completeness/robustness (any
      // other real or future caller of `translate` - a diagnostic tool, a
      // future refactor - could still hand it a post-cache-substitution
      // plan, e.g. one taken from `.queryExecution.optimizedPlan`), covered
      // directly in `SparkPlanAdapterSpec` rather than via
      // `ContractEnforcementRule`. `.checkpoint()` is different: it
      // eagerly rebuilds the *returned Dataset's own* analyzed plan as a
      // `LogicalRDD` immediately, before any later action's analysis even
      // begins, so it genuinely does reach `ContractEnforcementRule` this
      // way - confirmed the same way (a real captured checked plan showed
      // `LogicalRDD [...]` directly in place of the original Read) and
      // exercised end-to-end in `ContractEnforcementRuleSpec`.
      case imr: InMemoryRelation =>
        report(
          "InMemoryRelation",
          "A .cache()/.persist() call sits upstream of this point - Spark's own analyzed plan no longer retains " +
            "the original source(s) read before caching; Invaract cannot see past this boundary"
        )
        ir.UnknownPlan(s"InMemoryRelation(cached/persisted relation, ${imr.output.size} column(s))", "InMemoryRelation")

      // Only an RDD that has actually been checkpointed hides an upstream
      // transformation. A `LogicalRDD` over a plain RDD (`createDataFrame(rdd)`,
      // `rdd.toDF`, a `foreachBatch` micro-batch) has NO lineage to hide - it
      // IS the source - so it must not be reported as a lineage boundary: a
      // declared input missing next to it is then a real MISSING_INPUT, not an
      // "unverifiable" one. (A lazy `.checkpoint(eager = false)` is not
      // `isCheckpointed` until it has been materialized, so it is treated the
      // conservative, blocking way until then.)
      case lrdd: LogicalRDD if lrdd.rdd.isCheckpointed =>
        report(
          "LogicalRDD",
          "A .checkpoint() call sits upstream of this point - Spark's own analyzed plan no longer retains the " +
            "original source(s) read before it; Invaract cannot see past this boundary"
        )
        ir.UnknownPlan(s"LogicalRDD(checkpointed relation, ${lrdd.output.size} column(s))", "LogicalRDD")

      // The RDD's own computation is opaque, but the files it read are not: an RDD made from a DataFrame's `.rdd` (or
      // any file source) still holds the scan of them, whose directories are this relation's inputs - with no column
      // traced through the RDD, which no plan describes.
      // For lineage: the files the RDD read, each column of the DataFrame an opaque computation of every column read
      // from them - the RDD's code is a function Invaract cannot see into.
      case lrdd: LogicalRDD if forLineage && SparkPlanAdapter.scannedColumns(lrdd.rdd).exists(_._2.nonEmpty) =>
        val scanned = SparkPlanAdapter.scannedColumns(lrdd.rdd)
        val reads = scanned.map { case (dir, _) => ir.Read(ir.DatasetRef(dir)) }
        val columns = scanned.flatMap { case (dir, cols) => cols.map(c => ir.ColumnReference(ir.ColumnRef(c, Some(dir)))) }
        ir.Project(
          if (reads.size == 1) reads.head else ir.Union(reads),
          lrdd.output.map(a => ir.NamedExpr(a.name, ir.UDF(None, columns, Some(SparkPlanAdapter.RddRelationSourceType)))).toList
        )

      case lrdd: LogicalRDD =>
        report(
          SparkPlanAdapter.RddRelationSourceType,
          "This Dataset is backed directly by an RDD (createDataFrame(rdd), rdd.toDF, ...); Invaract cannot see " +
            "what the RDD computes, only the files it read"
        )
        ir.UnknownPlan(s"RDDRelation(RDD-backed relation, ${lrdd.output.size} column(s))", SparkPlanAdapter.RddRelationSourceType,
          SparkPlanAdapter.scannedDirectories(lrdd.rdd).map(location => ir.Read(ir.DatasetRef(location))))

      // Operators that decide which rows there are, or how they are partitioned or reported, but change no column:
      // a join strategy hint, REBALANCE, observe(), a sample. Opaque before, so nothing was traced through them.
      case h: ResolvedHint        => translatePlan(h.child)
      case r: RebalancePartitions => translatePlan(r.child)
      case m: CollectMetrics      => translatePlan(m.child)
      case s: Sample              => translatePlan(s.child)
      case o: Offset              => ir.Limit(translatePlan(o.child), Int.MaxValue, limitValueOf("Offset", o.offsetExpr))

      // A typed filter keeps the rows a Scala function accepts, given each row as an object: an opaque function of every
      // column it deserializes.
      case t: TypedFilter =>
        val columns = t.deserializer.references.toSeq.sortBy(_.exprId.id).map(translateExpr).toList
        ir.Filter(translatePlan(t.child), ir.UDF(None, columns, Some("TypedFilter")))

      // INTERSECT and EXCEPT keep the rows of the left input that the right does (or does not) have: a semi (anti) join
      // on every column, null equal to null - what Spark's optimizer rewrites them to. Without ALL, each row once: the
      // join's rows deduplicated.
      case i: Intersect => translatePlan(once(Join(i.left, i.right, LeftSemi, Some(sameRows(i.left, i.right)), JoinHint.NONE), i.isAll))
      case e: Except    => translatePlan(once(Join(e.left, e.right, LeftAnti, Some(sameRows(e.left, e.right)), JoinHint.NONE), e.isAll))

      // A LATERAL subquery, joined with each row of its left input: a join of the two, on the join's condition and the
      // columns of the left input the subquery correlates on.
      case l: LateralJoin =>
        val correlated = l.right.outerAttrs.map(translateExpr).toList
        val conditions = l.condition.map(translateExpr).toList ++ (if (correlated.isEmpty) Nil else List(ir.Function("outer", correlated)))
        val condition = conditions match {
          case Nil         => None
          case one :: Nil  => Some(one)
          case many        => Some(ir.BooleanExpr("AND", many))
        }
        ir.Join(translatePlan(l.left), translatePlan(l.right.plan), translateJoinType(l.joinType), condition)

      // The rows a MERGE into a table with row-level operations (Iceberg's, Spark's own rewrite) writes: each kept row
      // takes its columns from one instruction's output - an UPDATE's assignments, an INSERT's values, a row kept as it
      // is - the candidates for a column being every instruction's, as an expansion's are. The instructions' conditions
      // decide which rows are written, a DISCARD's (a DELETE's) which are removed; a DISCARD writes none.
      case m: MergeRows =>
        val instructions = m.matchedInstructions ++ m.notMatchedInstructions ++ m.notMatchedBySourceInstructions
        val written = instructions.collect { case k: MergeRows.Keep => (k.condition, Seq(k.output)); case s: MergeRows.Split => (s.condition, Seq(s.output, s.otherOutput)) }
        val discarded = instructions.collect { case d: MergeRows.Discard => d.condition }
        val kept = (written.map(_._1) ++ discarded).filterNot(_ == CatalystLiteral.TrueLiteral).map(translateExpr).toList
        val input = translatePlan(m.child)
        ir.Expand(
          if (kept.isEmpty) input else ir.Filter(input, kept.reduce((a, b) => ir.BooleanExpr("OR", List(a, b)))),
          written.flatMap(_._2).map(_.map(translateExpr).toList).toList,
          m.output.map(_.name).toList
        )

      // A typed Dataset operation (`map`, `flatMap`, `mapPartitions`, `groupByKey`'s `mapGroups`): a Scala function over
      // each row, partition or group as an object. What the function computes is opaque; which columns it is given is
      // not. Each column it produces is an opaque computation of every column deserialized for it, and a grouping's key
      // groups the rows. Opaque placeholders before, through which no column was traced.
      case d: DeserializeToObject =>
        ir.Project(translatePlan(d.child), List(ir.NamedExpr(d.outputObjAttr.name, opaqueOf("DeserializeToObject", d.deserializer.references.toSeq))))
      case m: MapElements =>
        ir.Project(translatePlan(m.child), List(ir.NamedExpr(m.outputObjAttr.name, opaqueOf("MapElements", m.child.output))))
      case m: MapPartitions =>
        ir.Project(translatePlan(m.child), List(ir.NamedExpr(m.outputObjAttr.name, opaqueOf("MapPartitions", m.child.output))))
      case s: SerializeFromObject =>
        ir.Project(translatePlan(s.child), s.serializer.map(n => ir.NamedExpr(n.name, opaqueOf("SerializeFromObject", s.child.output))).toList)
      case a: AppendColumns =>
        ir.Project(translatePlan(a.child),
          (a.child.output.map(translateNamed) ++ a.serializer.map(n => ir.NamedExpr(n.name, opaqueOf("AppendColumns", a.deserializer.references.toSeq)))).toList)
      case g: MapGroups =>
        ir.Aggregate(translatePlan(g.child), g.groupingAttributes.map(translateExpr).toList,
          List(ir.NamedExpr(g.outputObjAttr.name, opaqueOf("MapGroups", (g.keyDeserializer.references ++ g.valueDeserializer.references).toSeq))))

      // Streaming operators. A watermark marks a column as the event time and changes no column; a deduplication within
      // the watermark is a deduplication; `mapGroupsWithState`/`flatMapGroupsWithState` a typed function over each
      // group, and over its initial state when it has one (cogrouped with it by key). Opaque before, so nothing above a
      // watermark (a windowed aggregation, a stream-stream join) was traced.
      case w: EventTimeWatermark => translatePlan(w.child)
      case d: DeduplicateWithinWatermark =>
        deduplicated(translatePlan(d.child), d.keys.map(_.exprId).toSet, d.child.output)
      case g: FlatMapGroupsWithState =>
        val given = (g.keyDeserializer.references ++ g.valueDeserializer.references).toSeq
        if (g.hasInitialState)
          cogrouped("FlatMapGroupsWithState", g.child, g.groupingAttributes, g.initialState, g.initialStateGroupAttrs,
            List(g.outputObjAttr), given ++ g.initialStateDeserializer.references)
        else opaqueGroups("FlatMapGroupsWithState", g.child, g.groupingAttributes, List(g.outputObjAttr), given)

      // PySpark's pandas and Arrow functions: a Python function over each partition (`mapInPandas`, `mapInArrow`) or
      // group (`applyInPandas`, `applyInPandasWithState`, a cogroup's `applyInPandas`), given it as a pandas DataFrame
      // or an Arrow batch. As for a typed Dataset operation, what it computes is opaque and which columns it is given
      // is not: each column it returns is an opaque computation of every one of them.
      case m: MapInPandas      => opaqueRows("MapInPandas", m.child, m.output)
      case m: PythonMapInArrow => opaqueRows("PythonMapInArrow", m.child, m.output)
      case g: FlatMapGroupsInPandas =>
        opaqueGroups("FlatMapGroupsInPandas", g.child, g.groupingAttributes, g.output, g.child.output)
      case g: FlatMapGroupsInPandasWithState =>
        opaqueGroups("FlatMapGroupsInPandasWithState", g.child, g.groupingAttributes, g.output, g.child.output)
      case c: FlatMapCoGroupsInPandas =>
        cogrouped("FlatMapCoGroupsInPandas", c.left, c.left.output.take(c.leftGroupingLen), c.right,
          c.right.output.take(c.rightGroupingLen), c.output, c.left.output ++ c.right.output)
      // pandas-on-Spark's default index (`compute.default_index_type` `distributed-sequence`): every column passed
      // through, and a row number that comes from no column. Opaque before, so a pandas-on-Spark job traced nothing.
      case a: AttachDistributedSequence =>
        ir.Project(translatePlan(a.child),
          ir.NamedExpr(a.sequenceAttr.name, ir.UDF(None, Nil, Some("AttachDistributedSequence"))) :: a.child.output.map(translateNamed).toList)

      case other => opaque(other)
    }

    /** An opaque function (`kind`) of `columns`, each once, in a stable order. */
    private def opaqueOf(kind: String, columns: Seq[org.apache.spark.sql.catalyst.expressions.Attribute]): ir.Expr =
      ir.UDF(None, columns.distinct.sortBy(_.exprId.id).map(translateExpr).toList, Some(kind))

    /** Each row of `child` given to an opaque function (`kind`) that returns rows of `output`. */
    private def opaqueRows(kind: String, child: LogicalPlan, output: Seq[org.apache.spark.sql.catalyst.expressions.Attribute]): ir.Plan =
      ir.Project(translatePlan(child), output.map(a => ir.NamedExpr(a.name, opaqueOf(kind, child.output))).toList)

    /** `child`'s rows grouped by `keys`, each group given to an opaque function (`kind`) of `given` returning `output`. */
    private def opaqueGroups(kind: String, child: LogicalPlan, keys: Seq[org.apache.spark.sql.catalyst.expressions.Attribute],
                             output: Seq[org.apache.spark.sql.catalyst.expressions.Attribute],
                             given: Seq[org.apache.spark.sql.catalyst.expressions.Attribute]): ir.Plan =
      ir.Aggregate(translatePlan(child), keys.map(translateExpr).toList, output.map(a => ir.NamedExpr(a.name, opaqueOf(kind, given))).toList)

    /** `left`'s and `right`'s rows grouped together by their keys (a cogroup: every key of either side, a null key equal to
      * a null one), each pair of groups given to an opaque function (`kind`) of `given` returning `output`. */
    private def cogrouped(kind: String, left: LogicalPlan, leftKeys: Seq[org.apache.spark.sql.catalyst.expressions.Attribute],
                          right: LogicalPlan, rightKeys: Seq[org.apache.spark.sql.catalyst.expressions.Attribute],
                          output: Seq[org.apache.spark.sql.catalyst.expressions.Attribute],
                          given: Seq[org.apache.spark.sql.catalyst.expressions.Attribute]): ir.Plan = {
      val on = leftKeys.zip(rightKeys).map { case (l, r) => EqualNullSafe(l, r): Expression }.reduceOption(And).map(translateExpr)
      ir.Aggregate(ir.Join(translatePlan(left), translatePlan(right), ir.JoinType.FullOuter, on),
        (leftKeys ++ rightKeys).map(translateExpr).toList, output.map(a => ir.NamedExpr(a.name, opaqueOf(kind, given))).toList)
    }

    /** `plan`'s rows, each once unless `all`. */
    private def once(plan: LogicalPlan, all: Boolean): LogicalPlan = if (all) plan else Distinct(plan)

    /** `left`'s and `right`'s rows are the same: each column of one equal to the other's at its position, null equal to
      * null. */
    private def sameRows(left: LogicalPlan, right: LogicalPlan): Expression =
      left.output.zip(right.output).map { case (l, r) => EqualNullSafe(l, r): Expression }.reduceOption(And).getOrElse(CatalystLiteral.TrueLiteral)

    /** The rows of `child` with duplicates of `keys` dropped: grouped by the keys, each other column its group's first
      * value. */
    private def deduplicated(child: ir.Plan, keys: Set[org.apache.spark.sql.catalyst.expressions.ExprId],
                             output: Seq[org.apache.spark.sql.catalyst.expressions.Attribute]): ir.Plan = {
      val columns = output.map(a => a -> translateExpr(a)).toList
      ir.Aggregate(
        child,
        columns.collect { case (a, e) if keys(a.exprId) => e },
        columns.map { case (a, e) => ir.NamedExpr(a.name, if (keys(a.exprId)) e else ir.AggregateCall("FIRST", e)) }
      )
    }

    /** A plan node with no translation: an opaque placeholder over its translated children, with a diagnostic. */
    private def opaque(other: LogicalPlan): ir.Plan = {
      val description = s"${other.getClass.getSimpleName}: ${safeSimpleString(other)}"
      report(other.getClass.getSimpleName, "No translation for this plan node; using an opaque placeholder")
      ir.UnknownPlan(description, other.getClass.getSimpleName, other.children.map(translatePlan).toList)
    }

    /** A LIMIT clause's row cap is virtually always a plain integer literal
      * (`.limit(n)`/`LIMIT n`) — Spark's own parser rejects a non-constant
      * LIMIT expression before analysis ever reaches this translator. The
      * `Option` path exists purely so a construct this translator hasn't
      * seen (a future Spark version allowing something other than a bare
      * integer literal) degrades to a diagnostic-backed best-effort value
      * instead of throwing.
      */
    private def limitValueOf(nodeType: String, expr: Expression): Int = expr match {
      case CatalystLiteral(value: Int, _) => value
      case other =>
        report(nodeType, s"LIMIT expression '$other' is not a plain integer literal; defaulting to 0")
        0
    }

    private def safeSimpleString(plan: LogicalPlan): String =
      scala.util.Try(plan.simpleString(80)).getOrElse(plan.getClass.getName)

    // ---- Expression translation ----------------------------------------

    private def translateNamed(ne: NamedExpression): ir.NamedExpr = ne match {
      case a: Alias => ir.NamedExpr(a.name, translateExpr(a.child))
      case other     => ir.NamedExpr(other.name, translateExpr(other))
    }

    /** The alias `sa`'s own `ir.Read` occurrence should carry - looked up by
      * any one of its output attributes' `exprId` (all of them map to the
      * same disambiguated name; see `computeAliasDisambiguation`'s own
      * doc), falling back to Spark's raw `identifier.name` when `sa` has no
      * output at all (never happens for a real analyzed plan - a defensive
      * fallback, not a case this module's tests can reach) or was never
      * covered by that map (e.g. `translateExprStandalone`'s throwaway
      * `Map.empty`, used for MERGE ON conditions translated without full
      * plan context).
      */
    private def disambiguatedAliasOf(sa: SubqueryAlias): String =
      sa.output.headOption.flatMap(attr => aliasDisambiguation.get(attr.exprId.id)).getOrElse(sa.identifier.name)

    /** The `alias` a bare (no-`SubqueryAlias`) relation leaf's `ir.Read`
      * should carry — `Some(...)` only when `computeAliasDisambiguation`'s
      * second pass actually suffixed this leaf's location (i.e. the same
      * physical location occurs more than once in this plan — a self-join
      * reached via `.load()` rather than `spark.table()`), `None` otherwise.
      * Leaving `alias` as `None` for the ordinary, non-colliding case is
      * deliberate, not merely the default: `Canonicalizer.buildScopeInfo`
      * already falls back to `dataset.location` as the scope string when
      * `alias` is `None`, which is exactly `rawLocation` here too — so the
      * `ColumnRef.qualifier` this same map produces for this leaf's
      * attributes (see the `AttributeReference` case below) matches without
      * needing `Read.alias` set at all, keeping translation byte-for-byte
      * unchanged for every plan with no such collision (the overwhelming
      * majority) — see `computeAliasDisambiguation`'s own "Bare relation
      * leaves" doc for the full reasoning.
      */
    private def bareLeafAliasOf(rawLocation: String, attrs: Seq[org.apache.spark.sql.catalyst.expressions.Attribute]): Option[String] =
      attrs.headOption.flatMap(attr => aliasDisambiguation.get(attr.exprId.id)).filter(_ != rawLocation)

    def translateExpr(expr: Expression): ir.Expr = expr match {
      case a: AttributeReference =>
        val qualifier = aliasDisambiguation.get(a.exprId.id).orElse(a.qualifier.lastOption)
        ir.ColumnReference(ir.ColumnRef(a.name, qualifier, Some(a.exprId.id)))

      // A nested Alias (not at the top of a Project/Aggregate/Window output
      // list, where translateNamed already unwraps it) — e.g. a struct
      // field's own name (`struct(col("a").as("x"))`). Kept as a first-class
      // `ir.Alias` node rather than discarded, so a rename occurring
      // mid-expression is never silently dropped — see Expr.scala's `Alias`
      // doc for why this differs from the plan-boundary `NamedExpr`.
      case a: Alias =>
        ir.Alias(a.name, translateExpr(a.child))

      case l: CatalystLiteral =>
        ir.Literal(convertLiteralValue(l.value), typeNameOf(l.dataType))

      // A cast to the type its value already has (Spark puts one above a view's query, and before an insert into a table
      // of that type) changes nothing: the value is the column's, copied.
      case c: Cast if c.child.resolved && c.child.dataType == c.dataType =>
        translateExpr(c.child)
      case c: Cast =>
        ir.Cast(translateExpr(c.child), typeNameOf(c.dataType))

      // Struct field access (`col("address").getField("zip")`, or plain
      // dot syntax `col("address.zip")`) - matched before the generic
      // Expression fallback since GetStructField.prettyName is the
      // unhelpful "getstructfield", which would otherwise translate to
      // ir.Function("GETSTRUCTFIELD", ...) with no trace of *which* field
      // was accessed at all. `.name` is populated whenever the struct's
      // own schema is resolvable (confirmed directly against a real
      // analyzed plan, not assumed) - the childSchema lookup is the same
      // fallback Catalyst's own `GetStructField.name` getter uses
      // internally for the rare case it isn't.
      case gsf: GetStructField =>
        val fieldName = gsf.name.getOrElse(gsf.childSchema(gsf.ordinal).name)
        ir.StructField(translateExpr(gsf.child), fieldName)

      // Struct construction (`struct(...)`/`F.struct(...)`) - matched for
      // the same reason as GetStructField above: CreateNamedStruct
      // .prettyName is "named_struct", and its `children` are a flat,
      // alternating [nameLiteral1, value1, nameLiteral2, value2, ...] list
      // only CreateNamedStruct itself knows the pairing convention for.
      // `.names`/`.valExprs` are CreateNamedStructLike's own convenience
      // accessors over that same pairing, confirmed directly against a
      // real analyzed plan rather than hand-parsing `children`.
      case cns: CreateNamedStruct =>
        ir.StructConstruct(cns.names.map(String.valueOf).zip(cns.valExprs.map(translateExpr)).toList)

      // The window spec (partition/order/frame) is captured once at the
      // plan level by ir.Window; re-representing it per expression here
      // would just duplicate that structure.
      case we: WindowExpression =>
        translateExpr(we.windowFunction)

      // An aggregate's FILTER clause decides which rows' values it aggregates, as a CASE WHEN would.
      case ae: AggregateExpression =>
        val arg = aggregateArg(ae.aggregateFunction)
        ir.AggregateCall(ae.aggregateFunction.prettyName.toUpperCase,
          ae.filter.fold(arg)(f => ir.Conditional(List((translateExpr(f), arg)), None)), ae.isDistinct)

      // Boolean combinators. Matched before BinaryComparison/BinaryArithmetic
      // below since Not/And/Or aren't either of those, but are still
      // Expression/UnaryExpression|BinaryOperator instances that would
      // otherwise reach the generic fallback.
      case And(left, right) =>
        ir.BooleanExpr("AND", List(translateExpr(left), translateExpr(right)))
      case Or(left, right) =>
        ir.BooleanExpr("OR", List(translateExpr(left), translateExpr(right)))
      case Not(child) =>
        ir.BooleanExpr("NOT", List(translateExpr(child)))

      // A binary comparison (=, <=>, <, <=, >, >=) — matched before the
      // generic Expression fallback via BinaryComparison, the real Catalyst
      // supertype every one of these shares, rather than enumerating each
      // concrete class.
      case c: BinaryComparison =>
        ir.Comparison(c.symbol, translateExpr(c.left), translateExpr(c.right))

      // A numeric operator: +, -, *, /, %, integer division (BinaryArithmetic,
      // Catalyst's real supertype for all of them) or unary negation.
      case a: BinaryArithmetic =>
        ir.Arithmetic(a.symbol, List(translateExpr(a.left), translateExpr(a.right)))
      case u: UnaryMinus =>
        ir.Arithmetic("NEGATE", List(translateExpr(u.child)))

      // CASE WHEN ... [ELSE ...] END, and the two-way IF(cond, then, else)
      // form — both represented as one Conditional node (see Expr.scala's
      // doc: If is a single-branch Conditional with an elseValue).
      case cw: CaseWhen =>
        ir.Conditional(cw.branches.map { case (c, v) => (translateExpr(c), translateExpr(v)) }.toList, cw.elseValue.map(translateExpr))
      // IF(cond, x, x) is x whatever cond is: Spark writes the columns an UPDATE leaves as such.
      case iff: If if iff.trueValue.semanticEquals(iff.falseValue) =>
        translateExpr(iff.trueValue)
      case iff: If =>
        ir.Conditional(List((translateExpr(iff.predicate), translateExpr(iff.trueValue))), Some(translateExpr(iff.falseValue)))

      // A user-defined function (Scala/Java/Python/Hive) whose body is
      // opaque to this IR — see Expr.scala's `UDF` doc for why this is
      // never collapsed into `Function`. Matched before the generic
      // Expression fallback so an opaque UDF is always visibly distinct
      // from a built-in, never merely a `Function` whose name happens to
      // look unfamiliar.
      // A scalar subquery's value is its one output column, which `translateSubquery` renamed into the subquery's scope;
      // the subquery itself is joined below the node using it, so lineage follows the value into it. Outside a plan
      // being translated (no number assigned) it stays the generic function it was.
      // A correlated subquery's value depends on the outer row's columns it correlates on: they decide which value it
      // takes, as a condition does.
      case s: ScalarSubquery if subqueryNumbers.contains(s.exprId.id) && s.plan.output.nonEmpty =>
        val n = subqueryNumbers(s.exprId.id)
        val out = s.plan.output.head
        val value = ir.ColumnReference(ir.ColumnRef(subqueryColumn(n, out.name), Some(subqueryScope(n)), Some(out.exprId.id)))
        if (s.outerAttrs.isEmpty) value
        else ir.Conditional(List((ir.Function("outer", s.outerAttrs.map(translateExpr).toList), value)), None)

      // The subquery of an `IN (subquery)`: its value is the subquery's columns (renamed into its scope, as a scalar
      // subquery's is), so the condition depends on them - which values of `customers.customer_id` an
      // `orders.customer_id IN (SELECT customer_id FROM customers)` keeps. Without them the condition named only the
      // outer column. Correlated columns, its children, stay arguments.
      case l: ListQuery if subqueryNumbers.contains(l.exprId.id) =>
        val n = subqueryNumbers(l.exprId.id)
        val columns = l.plan.output.map(a => ir.ColumnReference(ir.ColumnRef(subqueryColumn(n, a.name), Some(subqueryScope(n)), Some(a.exprId.id))))
        ir.Function(SparkFunctionAliases.canonicalName(l.prettyName), (columns ++ l.children.map(translateExpr)).toList)

      case udf: Expression if isOpaqueUdf(udf) =>
        val engineType = udf.getClass.getSimpleName
        report(
          engineType,
          "User-defined function body is opaque to lineage tracing; translated as a UDF node over its declared arguments only"
        )
        ir.UDF(udfNameOf(udf), udf.children.map(translateExpr).toList, Some(engineType))

      // Every other built-in expression (string/date/math functions, IS
      // NULL/IS NOT NULL, COALESCE, non-aggregate window functions like
      // RANK/ROW_NUMBER/LAG/LEAD, ...) exposes `.prettyName` and
      // `.children` generically on Expression — no need to hardcode
      // Spark's several dozen remaining built-in function classes.
      case e: Expression =>
        ir.Function(SparkFunctionAliases.canonicalName(e.prettyName), e.children.map(translateExpr).toList)
    }

    private def isOpaqueUdf(e: Expression): Boolean = {
      val n = e.getClass.getSimpleName
      n == "ScalaUDF" || n == "PythonUDF" || n.endsWith("HiveSimpleUDF") || n.endsWith("HiveGenericUDF")
    }

    /** A UDF's registered/declared name, when the engine exposes one
      * meaningfully. Tried reflectively (rather than importing e.g.
      * `ScalaUDF` directly) so this works uniformly across Scala, Python,
      * and Hive UDF classes without this module needing a compile-time
      * dependency on every one of their host modules (Hive UDFs in
      * particular live in `spark-hive`, not this module's `provided`
      * `spark-catalyst`/`spark-sql` dependencies — the same reflection
      * convention `WriteCommandSupport`'s Delta/Hive cases already use).
      * Spark's own generic fallback name (`"UDF"`, `ScalaUDF`'s default
      * when no name was ever assigned) is deliberately treated as "no name
      * available", not a real identifier — see `ir.UDF`'s own doc for why
      * a misleading placeholder is worse than an honest `None`.
      */
    private def udfNameOf(e: Expression): Option[String] = {
      def tryMethod(methodName: String): Option[String] =
        scala.util.Try(e.getClass.getMethod(methodName).invoke(e)).toOption.flatMap {
          case Some(s: String) => Some(s)
          case s: String        => Some(s)
          case _                => None
        }
      val name = tryMethod("udfName").orElse(tryMethod("name"))
      name.filter(n => n.nonEmpty && n != "UDF" && n != "<lambda>")
    }

    /** `AggregateCall` models exactly one argument; most aggregate
      * functions (SUM, COUNT, AVG, MIN, MAX) have exactly one, but e.g.
      * `COUNT(a, b)` does not. Multi-argument aggregates are combined into
      * a single synthetic wrapper rather than silently dropping arguments.
      */
    private def aggregateArg(fn: AggregateFunction): ir.Expr = fn.children.toList match {
      case Nil           => ir.Literal("*", "wildcard")
      case single :: Nil => translateExpr(single)
      case multiple =>
        report(
          fn.getClass.getSimpleName,
          s"Aggregate function takes ${multiple.size} arguments; combining them into a single ARGS(...) " +
            "wrapper since AggregateCall models one argument"
        )
        ir.Function("ARGS", multiple.map(translateExpr))
    }

    private def translateSortOrder(so: CatalystSortOrder): ir.SortOrder =
      ir.SortOrder(
        translateExpr(so.child),
        ascending = so.direction == Ascending,
        nullsFirst = so.nullOrdering == NullsFirst
      )

    private def translateJoinType(jt: CatalystJoinType): ir.JoinType = jt match {
      case Inner      => ir.JoinType.Inner
      case LeftOuter  => ir.JoinType.LeftOuter
      case RightOuter => ir.JoinType.RightOuter
      case FullOuter  => ir.JoinType.FullOuter
      case LeftSemi   => ir.JoinType.LeftSemi
      case LeftAnti   => ir.JoinType.LeftAnti
      case Cross      => ir.JoinType.Cross
      case other =>
        report("JoinType", s"Unrecognized join type '$other'; defaulting to Inner")
        ir.JoinType.Inner
    }

    private def convertLiteralValue(value: Any): Any = value match {
      case null          => null
      case u: UTF8String => u.toString
      case other          => other
    }

    private def typeNameOf(dt: DataType): String = dt match {
      case _: StringType    => "string"
      case _: IntegerType   => "integer"
      case _: LongType      => "long"
      case _: ShortType     => "short"
      case _: ByteType      => "byte"
      case _: DoubleType    => "double"
      case _: FloatType     => "float"
      case _: DecimalType   => "decimal"
      case _: BooleanType   => "boolean"
      case _: DateType      => "date"
      case _: TimestampType => "timestamp"
      case _: BinaryType    => "binary"
      case _: StructType    => "struct"
      case _: ArrayType     => "array"
      case _: MapType        => "map"
      case other              => other.simpleString
    }
  }
}
