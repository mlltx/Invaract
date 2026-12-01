// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

sealed trait JoinType
object JoinType {
  case object Inner extends JoinType
  case object LeftOuter extends JoinType
  case object RightOuter extends JoinType
  case object FullOuter extends JoinType
  case object LeftSemi extends JoinType
  case object LeftAnti extends JoinType
  case object Cross extends JoinType
}

/** A relational operator: something that consumes zero or more datasets and
  * produces one dataset. This is the transformation IR's spine — every node
  * here corresponds to a step in the pipeline the way a person would
  * describe it ("read", "filter", "join", "aggregate"), not to an engine's
  * internal execution or optimization representation.
  *
  * '''A plan is a graph, not necessarily a tree.''' A node may be the child of
  * more than one parent: an adapter for an engine that describes a job as a
  * graph (Beam, where one collection feeds two steps whose results are later
  * merged) gives such a step one `Plan` object under both parents. (Spark's
  * translation builds a tree: each use of a node is translated afresh.) There
  * are no cycles. Two rules follow, and every
  * walk in `ir`, `fingerprint` and `verification-core` keeps them:
  *
  *  - A walk works out each node object once (`IdentityMemo`), so its cost is
  *    in proportion to the distinct nodes, not to the paths through them: `k`
  *    branches that rejoin in a row are `2^k` paths. The same holds for a
  *    column several expressions refer to (`v = v + v`, repeated), which is
  *    the same blow-up in a tree.
  *  - Nodes are told apart by reference, never by `==` or as keys of a hash
  *    set or map: a case class's `equals` and `hashCode` themselves walk every
  *    path. Two equal nodes that are separate objects are two nodes (a table
  *    read on both sides of a self-join).
  *
  * What a walk computes does not depend on whether a node is shared: a shared
  * node gives the same answer as two equal copies of it would. (The one
  * exception is what counts as one occurrence of something: see `PlanFacts`
  * in verification-core and the fingerprint's inputs.)
  */
sealed trait Plan {
  def children: List[Plan]
}

/** The catalog identity a `Read`/`Write` was actually observed to resolve
  * to — engine-reported reality, as opposed to `contract.CatalogRequirement`
  * (a contract's *expectation*, in the separate `contract` module this one
  * has no dependency on). `None` on `Read`/`Write` means "confirmed not
  * catalog-registered" (e.g. a bare path read/write), the same "`None`
  * means unknown-or-absent, never guessed" convention `Write.format`/
  * `saveMode` already use.
  *
  * @param technology the catalog implementation, e.g. `"hive"`, `"delta"`,
  *   `"iceberg"`.
  * @param catalogName the engine-level catalog plugin/session-catalog
  *   name, e.g. `"spark_catalog"`.
  * @param location the catalog *service's* own address (e.g. a Hive
  *   metastore's `thrift://host:port` URI), when the front-end could
  *   determine one.
  * @param namespace the database/schema path within the catalog.
  * @param table the table name within `namespace`.
  * @param warehouse where the catalog keeps its tables' data unless a table says otherwise (Spark's
  *   `spark.sql.warehouse.dir`, an Iceberg catalog's `warehouse`), when the front-end could determine
  *   one. Lineage names the catalog by it; enforcement does not compare it.
  */
case class CatalogIdentity(
  technology: Option[String] = None,
  catalogName: Option[String] = None,
  location: Option[String] = None,
  namespace: List[String] = Nil,
  table: Option[String] = None,
  warehouse: Option[String] = None
)

/** The source of a transformation: a dataset read in its entirety.
  * `Read` declares no schema — the IR is not a full type system, and a
  * Read's columns come into existence the moment something downstream
  * references them (see `Lineage`). `alias` lets the same dataset be read
  * twice in one plan (a self-join) with each occurrence individually
  * addressable via `ColumnRef.qualifier`.
  *
  * @param catalog the data-catalog identity this read actually resolved
  *   to, when the front-end could determine one — see `CatalogIdentity`.
  */
case class Read(dataset: DatasetRef, alias: Option[String] = None, catalog: Option[CatalogIdentity] = None) extends Plan {
  def children: List[Plan] = Nil
}

/** The sink of a transformation: everything upstream of this node exists to
  * produce `dataset`. Always the root of a complete pipeline.
  *
  * @param format the serialization format actually used ("parquet", "csv",
  *   "json", ...), when the adapter that produced this node could
  *   determine one. `None` doesn't mean "no format" — it means the
  *   translator couldn't identify it (e.g. a write path this IR doesn't
  *   yet model precisely). A contract's declared format can only be
  *   verified against this when it's populated.
  * @param saveMode how this write behaves toward data already at `dataset`
  *   ("append", "overwrite", "ignore", "error"), normalized from the
  *   engine's own mode enum, when determinable — same "`None` means
  *   unknown, not unset" convention as `format`.
  * @param catalog the data-catalog identity this write actually resolved
  *   to, when the front-end could determine one — see `CatalogIdentity`.
  */
case class Write(
  dataset: DatasetRef,
  input: Plan,
  format: Option[String] = None,
  saveMode: Option[String] = None,
  catalog: Option[CatalogIdentity] = None
) extends Plan {
  def children: List[Plan] = List(input)
}

/** Narrows and/or computes the output column set. Unlike SQL's `SELECT *`,
  * `columns` is always the complete output schema — there is no implicit
  * passthrough of unmentioned input columns, which keeps lineage tracing
  * (and contract verification of the output schema) unambiguous. A
  * front-end translating `SELECT *` from a real engine's plan is expected
  * to expand it to explicit columns before constructing this node.
  */
case class Project(input: Plan, columns: List[NamedExpr]) extends Plan {
  def children: List[Plan] = List(input)
}

/** Restricts rows without changing the column set or their meaning. */
case class Filter(input: Plan, condition: Expr) extends Plan {
  def children: List[Plan] = List(input)
}

/** Combines two datasets row-wise. Both sides' columns appear in the
  * output; `condition` is not itself part of the output (see `Lineage`).
  */
case class Join(left: Plan, right: Plan, joinType: JoinType, condition: Option[Expr] = None) extends Plan {
  def children: List[Plan] = List(left, right)
}

/** Groups rows by `groupBy` and collapses each group to one row via
  * `aggregates`. As with `Project.columns`, `aggregates` is always the
  * complete output schema: `groupBy` only defines the partitioning keys and
  * contributes no output columns of its own, exactly as a SQL `GROUP BY`
  * clause doesn't appear in the result unless it's also named in the
  * `SELECT` list. A grouping key that should appear in the output needs its
  * own `NamedExpr` entry in `aggregates` (typically a plain
  * `ColumnReference` to the same column named in `groupBy`).
  */
case class Aggregate(input: Plan, groupBy: List[Expr], aggregates: List[NamedExpr]) extends Plan {
  def children: List[Plan] = List(input)
}

/** Concatenates rows from multiple plans with the same shape. Output column
  * names follow the first branch, matching standard SQL `UNION` semantics.
  */
case class Union(inputs: List[Plan]) extends Plan {
  def children: List[Plan] = inputs
}

/** Orders rows without changing the column set. */
case class Sort(input: Plan, order: List[SortOrder]) extends Plan {
  def children: List[Plan] = List(input)
}

/** Restricts the number of rows without changing the column set or their
  * meaning — the row-count counterpart to `Filter`. `offset` is the number
  * of leading rows skipped before `limit` is applied (`0` when the source
  * plan has no offset clause, the common case); both are captured
  * explicitly rather than the node being translated away transparently,
  * since a row cap is itself part of a transformation's observable
  * semantics (e.g. "top 10 by revenue" is a meaningfully different claim
  * than "all rows by revenue").
  */
case class Limit(input: Plan, limit: Int, offset: Int = 0) extends Plan {
  def children: List[Plan] = List(input)
}

/** Adds columns computed over a window of rows related to each row (by
  * partition and/or order) without collapsing row count the way
  * `Aggregate` does. `windowExprs` entries may wrap an `AggregateCall` (a
  * running/partitioned aggregate) or a plain `Function` (RANK,
  * ROW_NUMBER, LAG, ...) — the same expression vocabulary as everywhere
  * else in the IR; windowing is a property of this plan node, not a new
  * expression type. Existing input columns pass through unchanged
  * alongside the new windowed columns.
  */
case class Window(
  input: Plan,
  windowExprs: List[NamedExpr],
  partitionBy: List[Expr] = Nil,
  orderBy: List[SortOrder] = Nil
) extends Plan {
  def children: List[Plan] = List(input)
}

/** Turns each input row into zero or more output rows by a generator — `explode`, `posexplode`, `inline`,
  * `json_tuple`, `stack` and the like. The output is the input's columns followed by the generator's own (`outputs`,
  * all computed from `generator`'s arguments); with `outer`, an input row the generator yields nothing for is kept,
  * its generated columns null. The row count is not preserved, so nothing proven of the input's rows (uniqueness,
  * a row count) carries over.
  */
case class Generate(input: Plan, generator: Expr, outputs: List[String], outer: Boolean = false) extends Plan {
  def children: List[Plan] = List(input)
}

/** Turns each input row into one output row per projection — how an engine computes `ROLLUP`, `CUBE` and
  * `GROUPING SETS` before the aggregate over them. Output column `i` (named `outputs(i)`) is, in each output row, the
  * `i`-th expression of the projection that produced that row: a grouping key's own column in one, a null in
  * another, a grouping id literal. Every projection has `outputs.size` expressions.
  */
case class Expand(input: Plan, projections: List[List[Expr]], outputs: List[String]) extends Plan {
  def children: List[Plan] = List(input)
}

/** A plan node a front-end translator could not represent in this IR's
  * vocabulary — an opaque placeholder, not a failure. Any real-world
  * front-end (this one included: see the `spark-adapter` module) will
  * eventually meet a construct with no clean equivalent here (an exotic
  * operator, a vendor extension). Rather than every translator inventing
  * its own ad hoc "give up" representation, `UnknownPlan` is a
  * first-class, engine-agnostic IR concept: the rest of the tree stays
  * inspectable, `Lineage` degrades to "no known source" for anything that
  * would need to resolve through it, and a translator is expected to pair
  * this node with a diagnostic explaining what it couldn't represent and
  * why — an unsupported construct must always be visible in the model,
  * never silently dropped.
  *
  * @param description a human-readable summary of the unrepresented plan
  *   node.
  * @param sourceType the front-end's own class/type name for the
  *   construct (e.g. Catalyst's `getClass.getSimpleName`), kept as a
  *   plain string so this IR never depends on an engine's types even in
  *   its "I don't understand this" case.
  * @param children any sub-plans the front-end could still translate even
  *   though it couldn't interpret this node itself — so unsupported
  *   structure never hides understood structure nested beneath it.
  */
case class UnknownPlan(description: String, sourceType: String = "", children: List[Plan] = Nil) extends Plan
