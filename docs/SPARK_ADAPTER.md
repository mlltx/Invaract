# Spark Adapter

This is a design document for people changing the adapter. To install or use it, see the user guides:
[Run Invaract on Your Spark Platform](https://invaract.com/getting-started/run-on-your-platform/) for one job, or
[Roll Out Across Your Platform](https://invaract.com/getting-started/roll-out-across-your-platform/) for many.

This document describes the Spark adapter: the bridge from Spark's Catalyst
logical plan into the Invaract [transformation IR](TRANSFORMATION_IR.md).
It's the first concrete front-end for the IR, and the first piece of
ROADMAP.md Phase 1c (Verification Engine) — the IR now has one real source
of transformation plans, not just hand-constructed test fixtures.

Code lives in the `spark-adapter/` sbt module (`com.invaract.sparkadapter`
package), which depends on `ir` and on Spark (`provided`, same convention as
`plugin`/`runner`).

**Module layout.** The engine-neutral half of this package — the structural
checkers (`StructuralVerifier`, `SchemaChecker`, `InputChecker`, `OutputChecker`,
`CatalogChecker`, `LocationMatching`), the rule/data-quality/role verifiers
(`RuleVerifier`, `PlanRuleVerifier`, `StaticDataQualityVerifier`,
`RoleConsistencyVerifier`, `SensitivityLineage`, `CustomRuleVerifier`), the result
model (`VerificationModel`, `Violations`, `ContractViolationException`),
`ContractInference`, and the whole `notification/` and `location/` packages — now
lives in the sibling `verification-core/` module, which has no Spark dependency, so a
second engine's adapter can reuse it (docs/MULTI_ENGINE_ADAPTERS.md, Stage 2). The
packages are `com.invaract.verification` (`.notification`, `.location`) — a configuration
that names a sink or plug-in by fully-qualified class name uses those — and `spark-adapter`'s
assembly jar bundles the core, so how you install or configure this adapter is unchanged. Where this document
says a class "lives in `spark-adapter`" for one of those, read `verification-core`.
Function names reach the IR in the catalog's vocabulary: `SparkFunctionAliases` maps Catalyst's `prettyName`
(`random`, `now`, `monotonically_increasing_id`, ...) onto `ir.FunctionCatalog`, and a sweep of Spark's own function
registry proves no non-deterministic function it can call with no arguments escapes it (docs/MULTI_ENGINE_ADAPTERS.md, Stage 5).
The orchestration is core too: `VerificationPipeline` is what `ContractEnforcementRule.verifyOrThrow` used to do inline once a plan is translated, and `VerificationSetup` + `ConfigSource` are the session-start half (`ref://` locations, option overlay, organizational policy) — `ContractEnforcementRule` keeps same-signature methods that delegate to them with `SparkConfigSource` (`spark.invaract.<name>`, every key unchanged). See docs/MULTI_ENGINE_ADAPTERS.md, Stage 2b.
What stays here is what is genuinely Spark: Catalyst translation (`SparkPlanAdapter`,
`WriteCommandSupport`), the enforcement rule and listener, dry-run reporting,
checkpoint resolution, catalog identity, fail-closed command classification, and
`SparkSchemas`. The seams between the two: the adapter passes the lineage-boundary
node types it uses (`CheckpointRegistry.BoundarySourceTypes`) to
`StructuralVerifier.verify`, `RowMutationSupport.Kind` is an alias of the neutral
`MutationKind`, and `ContractInference.infer` takes an engine-neutral `InferredWrite`.

## Integration point

Spark exposes a query's logical plan through several extension mechanisms.
Before writing any adapter code, this was investigated directly against a
real Spark 3.5.1 session (`spark-shell`, not documentation alone — see
*Empirical findings* below for what that surfaced):

| Mechanism | What it does | Weight |
|---|---|---|
| `Dataset.queryExecution.analyzed` | Direct field access on a `DataFrame` you already hold. | None — no session configuration. |
| `org.apache.spark.sql.util.QueryExecutionListener` | A supported, documented callback invoked after every query a `SparkSession` executes, with no change to how any query is written. | Low — one `spark.listenerManager.register(...)` call. |
| `SparkSessionExtensions` | Inject a custom analyzer/optimizer rule at session-construction time. | High — session must be built with the extension; rules can *rewrite* plans, not just observe them. |

The adapter's core function, `SparkPlanAdapter.translate(plan: LogicalPlan)`,
is agnostic to which of these supplied the plan — it only needs a
`LogicalPlan` value. Two of the three are actually used in this repo:

- **Tests** (`SparkPlanAdapterSpec`) call `df.queryExecution.analyzed`
  directly — simplest option when a `DataFrame` is already in hand.
- **The `runner` integration** (`DemoJobHarness.scala`) registers
  `SparkAdapterListener`, a thin `QueryExecutionListener`, once at
  `SparkSession` construction. This was chosen over
  `SparkSessionExtensions` because the requirement is only to *observe* a
  plan, never to rewrite one — `SparkSessionExtensions` would be strictly
  more mechanism than the job needs.

## Empirical findings

Several design decisions below came directly from running real Spark code
and inspecting the actual Catalyst plan shapes, not from documentation or
memory — Catalyst's node shapes vary across Spark versions and are not
fully specified. The findings that most shaped the adapter:

**`.analyzed` is used, not `.optimizedPlan`.** Given
`spark.read.csv(...).as("o")`:

```
// .analyzed
SubqueryAlias o
+- Relation [id#17,value#18] csv

// .optimizedPlan
Relation [id#17,value#18] csv
```

The optimizer's `EliminateSubqueryAliases` rule removes `SubqueryAlias`
nodes entirely. This IR needs relation aliases to disambiguate self-joins
(`ColumnRef.qualifier` — see [TRANSFORMATION_IR.md](TRANSFORMATION_IR.md)),
so `.analyzed` — resolved, but not yet alias-stripped — is the right input,
not the more heavily rewritten `.optimizedPlan`.

**The write path wraps the query in an internal `WriteFiles` node.**
`df.write.mode("overwrite").parquet(path)` produces:

```
InsertIntoHadoopFsRelationCommand file:/tmp/out.parquet, false, Parquet, ...
+- WriteFiles
   +- Aggregate [id#17], [id#17, sum(value#18) AS lifetime_value#24L]
      +- Relation [id#17,value#18] csv
```

`WriteFiles` (Spark 3.4+) carries no information relevant to this IR, so
it's unwrapped — by checking `getClass.getSimpleName == "WriteFiles"`
rather than importing the class directly, since it's a Spark-internal type
an adapter targeting a different Spark version might not have.

**`Relation [...] csv` in a treeString is a `LogicalRelation`.** The
compact treeString rendering is cosmetic; `.collect { case lr: LogicalRelation => ... }`
confirms the underlying node, and for a CSV/Parquet source its `relation`
field is a `HadoopFsRelation` whose `.location.rootPaths` gives the real
file path used as `DatasetRef.location`.

**`Aggregate.aggregateExpressions` mixes bare and aliased entries.** For
`.groupBy("id").agg(sum("value").as("lifetime_value"))`:

```
Aggregate [id#17], [id#17, sum(value#18) AS lifetime_value#24L]
```

The grouping column comes through as a **bare** `AttributeReference`
(`id#17`), not wrapped in `Alias`, alongside an `Alias`-wrapped aggregate.
Both are `NamedExpression`s (`.name` is defined on the trait), so one
`translateNamed` helper handles both uniformly rather than needing an
`Alias`-only code path.

**`BinaryArithmetic.symbol`/`BinaryComparison.symbol` give clean, uniform
operator names** — `Add`, `Subtract`, `EqualTo`, `GreaterThan`, etc. all
expose `.symbol` (`"+"`, `"-"`, `"="`, `">"`), letting one `case a:
BinaryArithmetic` and one `case c: BinaryComparison` each cover their
whole category (translated to `ir.Arithmetic`/`ir.Comparison`
respectively) without enumerating Catalyst's dozens of `Expression`
subclasses individually. `And`/`Or`/`Not` are matched by name instead
(they don't share a `.symbol`-exposing supertype the same way), producing
`ir.BooleanExpr("AND"/"OR"/"NOT", ...)`.

**`count(*)` is `count(1)` under the hood** — its `AggregateFunction` has
exactly one child (a `Literal(1)`), same shape as `SUM`/`AVG`/`MIN`/`MAX`.
No special-casing needed for the common case; only genuinely
multi-argument aggregates (e.g. `COUNT(a, b)`) need the fallback described
below.

## Never throws

`translate` always returns an `ir.Plan`. This matters because a real
adapter will meet constructs it doesn't have a precise translation for —
the question is what happens then, and the answer here is: **degrade, never
crash.**

- An unrecognized **plan** node becomes `ir.UnknownPlan(description,
  sourceType, children)` — its own children are still translated and
  remain inspectable.
- An unrecognized **expression** falls through to `ir.Function`, a
  generic translation built from Catalyst's own `prettyName`/`children`
  (available on every `Expression`) rather than needing to be enumerated
  — this alone covers most of Spark SQL's built-in functions (string/date
  functions, `IS NULL`, `COALESCE`, non-aggregate window functions like
  `RANK`/`ROW_NUMBER`) without hardcoding them. (`ir.UnknownExpression`
  also exists, for the same "must stay visible, never silently dropped"
  reason `ir.UnknownPlan` does — but Catalyst's `Expression` trait is
  generic enough on `prettyName`/`children` that this translator has, in
  practice, never needed it: every construct it meets translates to at
  least a `Function` fallback.)
- A user-defined function (`ScalaUDF`, `PythonUDF`, Hive UDFs) is
  opaque — its *body* can't be reasoned about — so it's translated as an
  explicit `ir.UDF` node over its declared arguments (never as an
  `ir.Function`, which would falsely claim the computation is
  understood), with a `Diagnostic` flagging that lineage tracing can't
  see inside it. `ir.UDF.name` is populated only when the engine exposes
  a real, non-generic identifier (e.g. a `spark.udf.register(...)`
  name) — Spark's own generic default (`"UDF"`) is treated as "no name
  available," not a name.
- A multi-argument aggregate (anything but the single-argument common
  case) is combined into a synthetic `ARGS(...)` wrapper (an `ir.Function`)
  with a `Diagnostic`, since `AggregateCall` models exactly one argument.

**A plan too deep for the stack.** Translation recurses once per plan node, and the
enforcement rule translates every plan Spark analyzes (it must, to remember what a later
`.checkpoint()` was made from), so a plan Spark itself handles — a loop of a thousand
`withColumn` calls before a `count()` — once ran the analyzer thread out of stack inside
Invaract and failed a query that writes nothing. `ContractEnforcementRule.verifyOrThrow`
now runs the translation and the check through `DeepPlans` (`verification-core`): an overflow on the analyzer
thread is retried on a thread with a 512 MB stack (which inherits the active session), and
only a plan too deep even for that is decided without checking it — a write (or anything
that may be one) is refused as `UNVERIFIABLE_WRITE` (`DeeplyNestedPlan`), and any other plan
runs unchecked with one warning. Log-only dry-run skips such a plan with a warning.
`DeepPlansSpec` exercises the retry deterministically, on a thread with a deliberately tiny
stack.

Every degradation is paired with a `Diagnostic(nodeType, message)`, and
`TranslationResult(plan, diagnostics)` carries the complete list. A
partially understood pipeline is more useful to a verification engine than
an exception that discards everything the adapter *did* understand.

`ir.UnknownPlan`/`ir.UnknownExpression` (see
[TRANSFORMATION_IR.md](TRANSFORMATION_IR.md)) are a principled,
engine-agnostic vocabulary for "could not translate this," usable by any
future front-end, not a Spark-specific workaround bolted onto the adapter
alone — originally added (as `ir.Unsupported`/`ir.UnsupportedExpr`) as
part of this module's initial work, and renamed as part of the broader
expression-algebra rework this doc describes (see TRANSFORMATION_IR.md's
"API compatibility" section for the deliberate MiMa break that rename is
part of).

## Translation coverage

| Spark construct | IR translation |
|---|---|
| `InsertIntoHadoopFsRelationCommand` | `Write(DatasetRef(outputPath), ..., format, saveMode)` — `format` from the write's `FileFormat` via `DataSourceRegister.shortName()` (`None` if it doesn't implement that trait); `saveMode` from the command's own `SaveMode` (`append`/`overwrite`/`error`/`ignore`, normalized to lowercase) |
| `SaveIntoDataSourceCommand` (Delta and other `CreatableRelationProvider`-based `.save(...)` writes) | `Write(DatasetRef(options("path")), ..., format, saveMode)` — `format` from the write's `dataSource` via `DataSourceRegister.shortName()`, the same mechanism as above, just for the other provider trait Spark routes non-`FileFormat` writes through (see "Delta Lake support" below) |
| `SaveIntoDataSourceCommand` with no `path` but a JDBC `url` and `dbtable` (`df.write.jdbc(...)`) | `Write(DatasetRef("jdbc:<url>/<table>"), ...)` — the same location string a JDBC read gets, so one contract entry names the table whether a job reads or writes it. A save with neither is located as `<source class>(no path)` with a diagnostic; the options map itself is never used as a location or shown in a message, since it can hold a password |
| `InsertIntoDataSourceDirCommand` (`INSERT [OVERWRITE] DIRECTORY '<path>' USING <format> SELECT ...`) | `Write(DatasetRef(path), ..., format, saveMode)` — `overwrite`/`append` from the statement; the nested `InsertIntoHadoopFsRelationCommand` Spark runs for the same directory is checked too |
| `CreateDataSourceTableAsSelectCommand` (`.saveAsTable(...)`/`CREATE TABLE ... AS SELECT` against a *new* V1 data source table) | `Write(DatasetRef(storageLocation), ..., format, saveMode)` — `format` straight from `table.provider` (already the clean identifier `DataSourceRegister.shortName()` gives the other two write cases); a third, distinct write shape from both of the above (see "Fail-closed on unverifiable writes" below) |
| `LogicalRelation` (+ `HadoopFsRelation`) | `Read(DatasetRef(rootPath))` — also covers Delta reads (`.load(path)` and catalog table references alike): Delta's read relation is an anonymous subclass of `HadoopFsRelation`, matched here via ordinary subtyping, no dedicated case needed (see "Delta Lake reads" below) |
| `LogicalRelation` (+ `JDBCRelation`) | `Read(DatasetRef("jdbc:<url>/<table>"))` — `JDBCRelation` is `private[sql]` in Spark, so its `jdbcOptions()` accessor is fetched reflectively rather than pattern-matched on the type directly (see `locationOf`'s doc comment); this is a precise identity, not the generic `catalogTable`/`toString` fallback other non-file relations get |
| `SubqueryAlias` over a `Read` | `Read(..., alias = Some(name))` |
| `SubqueryAlias` over anything else | pass-through + `Diagnostic` (no generic aliased-subplan node in the IR) |
| `Project` | `Project(input, columns)` |
| `Filter` | `Filter(input, condition)` |
| `Join` | `Join(left, right, joinType, condition)` |
| `Aggregate` | `Aggregate(input, groupingExpressions, aggregateExpressions)` |
| `Union` | `Union(children)`, each child with its output columns made explicit (`withOutputProjection`): a union matches its inputs' columns by position, so lineage needs every input's column list, a read's included |
| `Sort` | `Sort(input, order)` |
| `Window` | `Window(input, windowExpressions, partitionSpec, orderSpec)` |
| `GlobalLimit` + `LocalLimit` (`.limit(n)`) | `Limit(input, limitValue, offset = 0)` — both nodes (sharing one literal) collapse to one `ir.Limit`, not two |
| `View` (a temp or persistent view, as `spark.sql` over `createOrReplaceTempView` produces) | transparent pass-through to the view's own query — it was an opaque `UnknownPlan`, so no lineage (and no sensitivity tag) could be traced through a view |
| `WithCTE` / `CTERelationDef` / `CTERelationRef` (a `WITH` clause) | every reference inlined by the CTE's body (`InlineCTE(alwaysInline = true)`, Spark's own rule), then translated, with the alias map recomputed for the inlined plan so a read and its columns are named after the same alias; a plan that cannot be inlined stays an opaque `UnknownPlan` |
| a write's query with no projection of its own (a copy, a filter, a sort, a union of reads) | `Project(<translated query>, <the query's own output columns>)` (`withOutputProjection`) — an `ir.Read` declares no columns, so without it the write had no output columns for `ir.Lineage` to trace; a query already ending in `Project`/`Aggregate` is unchanged |
| a subquery expression in a node (`IN`/`ListQuery`, `EXISTS`, a scalar subquery) | the subquery's plan, its output columns renamed into a scope of its own (`subquery#<n>`, numbered per plan so a fingerprint doesn't depend on Spark's expression ids), joined to the input of the node that uses it as a `LeftSemi` join on the literal `true` — the shape Spark's optimizer rewrites it to. A scalar subquery's value is a `ColumnReference` to that renamed column, so lineage follows it - for a correlated one, `Conditional([(outer(<the outer columns it correlates on>), value)], None)`, so those columns decide which value it takes; an `IN`'s `ListQuery` is a function of those columns, so the condition depends on them. Before, a subquery's plan (which hangs off an expression, not off the plan's children) was a no-argument function: its reads, joins and filters were invisible to every check |
| `LogicalRelation` (+ `HadoopFsRelation`) reading several root paths (`spark.read.parquet(a, b)`, a glob Spark expands) | `Union(Read(first), Read(second), ...)` — one read per distinct location (`ReadLocations.of`); each column is traced to every one of them (a union of reads alone, in `ir.Lineage`). A micro-batch of a file stream (`LogicalRelation.isStreaming`) reads its stream's directory (its `basePath`), not the files that arrived in it. Under a contract, a root path inside a declared input is reported at that input's location (`ReadLocations.attribute`), so a partition folder, a file or a glob of files inside a declared input is a read of it; outputs are unaffected. Dry-run attributes each root path to its own dataset (`ReadLocations.datasetRoot`: a file's folder, without trailing `name=value` folders) |
| `Deduplicate` (`.distinct()`, `.dropDuplicates(keys)`) / `Distinct` (`SELECT DISTINCT`) | `Aggregate(input, keys, columns)` — what Spark's own optimizer turns them into (`ReplaceDeduplicateWithAggregate`, `ReplaceDistinctWithAggregate`): grouped by the keys, every other column its group's `FIRST` value. Before, deduplication passed straight through (no grouping lineage) and `SELECT DISTINCT` had no translation |
| `Generate` (`explode`, `posexplode`, `inline`, ...) | `Generate(input, generator, generatorOutput names, outer)` — it was an opaque `UnknownPlan`, so no column, not even one the generator passes through, could be traced |
| `Expand` (beneath `ROLLUP`/`CUBE`/`GROUPING SETS`) | `Expand(input, projections, output names)` — it was opaque, so the aggregate above it traced nothing and its grouping id passed for a read column |
| `LogicalRDD` over a plain RDD (`createDataFrame(rdd)`, `rdd.toDF`) | `UnknownPlan(RDDRelation, ...)` over a `Read` of each directory the RDD's file scans (`FileScanRDD`) read (`scannedDirectories`): what the RDD computes stays opaque, the files it read are its inputs. For lineage only (`translateForLineage`, which `ContractEnforcementRule.lineagePlanOf` uses when the checked plan holds an `RDDRelation`), `Project(<those reads>, <each RDD column> = UDF(None, <every column the scans read>, Some("RDDRelation")))`: each column the RDD produces has every column it read as its sources, typed `TRANSFORMATION`. The checked plan keeps the opaque node, so enforcement is unchanged |
| A Delta write into a table with generated columns (`GENERATED ALWAYS AS`) the query does not give | for lineage only (`ContractEnforcementRule.generatedColumnsOf`), the query with each generated column appended as its generation expression (`delta.generationExpression`, from the table's cached log snapshot: `WriteCommandSupport.deltaGeneratedColumns`) over the query's columns, matched by name ignoring case: `doubled <- amount`, `TRANSFORMATION`. An expression over a column the query does not give is left out. The checked plan is the query, as before |
| A Delta MERGE that adds columns (schema evolution: `spark.databricks.delta.schema.autoMerge.enabled`, `WITH SCHEMA EVOLUTION`) | each clause's rows (`WriteCommandSupport.mergeClauses`) over the table's columns after the MERGE (`MergeIntoCommand.migratedSchema`): an added column from each clause that assigns it, null (no source) in a row a clause leaves and in the rows no clause touches |
| `DeserializeToObject` / `MapElements` / `MapPartitions` / `SerializeFromObject` (typed `map`, `flatMap`, `mapPartitions`) | `Project(input, <each column> = UDF(None, <every column the function was given>, Some(<the node>)))` — what a Scala function computes is not known, so each column it produces depends on every column it was given |
| `EventTimeWatermark` (`withWatermark`) | transparent pass-through: it marks a column as the event time and changes none (opaque before, so nothing above a watermark, a windowed aggregation or a stream-stream join, was traced) |
| `DeduplicateWithinWatermark` (`dropDuplicatesWithinWatermark`) | as `Deduplicate`: `Aggregate(input, keys, <each other column its group's first value>)` |
| `FlatMapGroupsWithState` (`mapGroupsWithState`, `flatMapGroupsWithState`) | as `MapGroups`; with an initial state, `Aggregate(Join(input, <the initial state>, FullOuter, <keys equal, null equal to null>), <both sides' keys>, <each column a UDF of every column either function is given>)` |
| `MapInPandas` / `PythonMapInArrow` (PySpark's `mapInPandas`, `mapInArrow`) | `Project(input, <each column> = UDF(None, <every input column>, Some(<the node>)))` |
| `FlatMapGroupsInPandas` / `FlatMapGroupsInPandasWithState` (`applyInPandas`, `applyInPandasWithState`) | `Aggregate(input, <the grouping columns>, <each column a UDF of every input column>)` |
| `FlatMapCoGroupsInPandas` (a cogroup's `applyInPandas`) | `Aggregate(Join(left, right, FullOuter, <keys equal, null equal to null>), <both sides' keys>, <each column a UDF of every column of both>)` |
| `AttachDistributedSequence` (pandas-on-Spark's default index) | `Project(input, <the index> = UDF(None, Nil, ...) :: <every input column>)`: every column passed through, and a row number from no column (opaque before, so a pandas-on-Spark job traced nothing) |
| `AppendColumns` (beneath `groupByKey`) / `MapGroups` (`mapGroups`, `flatMapGroups`) | `AppendColumns`: its input, plus the key columns, each a `UDF` of every input column; `MapGroups`: `Aggregate(input, <the grouping columns>, <each column> = UDF(<every data column>))`, so the key decides the groups (`GROUP_BY`) |
| `Repartition` / `RepartitionByExpression` (`.repartition()`, `.coalesce()`) | transparent pass-through (physical partitioning only) |
| `ResolvedHint` (`broadcast()`, SQL join hints) / `RebalancePartitions` (`REBALANCE`) / `CollectMetrics` (`observe()`) | transparent pass-through — each was an opaque `UnknownPlan`, so nothing was traced through it (a broadcast hint hid its whole side of the join) |
| `Sample` (`sample()`, `TABLESAMPLE`) | `Filter(input, Function("SAMPLE", [<lower bound>, <upper bound>]))`; with replacement, `Generate(input, Function("SAMPLE_WITH_REPLACEMENT", [<lower>, <upper>]), Nil)` (a row may be repeated). Every column passes through, and which rows remain is in the plan, so a sample's fraction moves the job's fingerprint. The seed is left out: an unseeded `sample()` draws one per run (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, "Hardening review") |
| `Offset` (`.offset(n)`, `OFFSET n`) | `Limit(input, Int.MaxValue, offset = n)` — every row after the first `n` |
| `TypedFilter` (`Dataset.filter(o => ...)`) | `Filter(input, UDF(None, <every column the function's deserializer reads>, Some("TypedFilter")))` — the rows a Scala function accepts, given each row as an object |
| `Intersect` / `Except` | what Spark's optimizer rewrites them to: a `LeftSemi`/`LeftAnti` join of the two inputs on every column (null equal to null), deduplicated (`Distinct`) unless `ALL` |
| `LateralJoin` (`LATERAL (subquery)`) | `Join(left, <the subquery's plan>, joinType, condition)`, the condition the join's own and the left input's columns the subquery correlates on (`outer(...)`) |
| `MergeRows` (a MERGE into a table with row-level operations: Iceberg's, through Spark's own rewrite) | `Expand(Filter(input, <the instructions' conditions>), <every kept instruction's output row>, <output names>)` — a column's candidates are every instruction's value for it (an UPDATE's assignment, an INSERT's value, a row kept as it is); a DISCARD (a DELETE) writes none, but its condition is in the `Filter`, so it decides which rows remain |
| `AttributeReference` | `ColumnReference(ColumnRef(name, qualifier, Some(exprId.id)))` — the `id` is translator-assigned identity, opaque outside this module |
| `Alias` (top-level, in an output list) | `NamedExpr(name, translated child)` |
| `Alias` (nested elsewhere, e.g. a struct field's name) | `Alias(name, translated child)` — a real `Expr` node, not discarded |
| `Literal` | `Literal(value, logicalTypeName)` |
| `Cast` | `Cast(translated child, <the target type's full SQL name>)` (`decimal(18,2)`, `array<int>`, not only `decimal`/`array`); a `TRY` cast (`try_cast`) is `Function("TRY_CAST", [Cast(...)])`, since it gives null where a cast fails; a cast to the type its value already has (above a view's query, before an insert into a table of that type) is its child: it changes nothing |
| `WindowExpression` | translated `windowFunction`; its partitioning and ordering are already captured at the `Window` plan node, and its frame (`ROWS BETWEEN 1 PRECEDING AND CURRENT ROW`) is kept as a `frame=<sql>` parameter of the function |
| any expression's parameters besides its children (`first(x, ignoreNulls)`, `from_json`'s schema and options, a `LIKE`'s escape character, ...) | `ExpressionParameters`: each one a job writes is appended to an `ir.Function`'s arguments as a `Literal("name=value", "parameter")`, or to an `ir.AggregateCall`'s name (`FIRST[ignoreNulls=true]`); session settings (time zone, ANSI mode, legacy flags), Spark's internal bookkeeping and per-run random seeds are left out on purpose, each with why; the session settings are recorded instead, as each expression carries them, by `configurationOf` for the configuration fingerprint (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 17). `ExpressionParametersSpec` sweeps every registered function and fails on a parameter in neither list |
| `AggregateExpression` | `AggregateCall(prettyName, arg, isDistinct)`; with a `FILTER (WHERE c)` clause the argument is `Conditional([(c, arg)], None)`, so the filter's columns decide its value |
| `And` / `Or` / `Not` | `BooleanExpr("AND"/"OR"/"NOT", [translated operands])` |
| `BinaryComparison` (`EqualTo`, `LessThan`, ...) | `Comparison(symbol, left, right)` |
| `BinaryArithmetic` (`Add`, `Subtract`, ...) / `UnaryMinus` | `Arithmetic(symbol, [left, right])` / `Arithmetic("NEGATE", [child])` |
| `CaseWhen` / `If` | `Conditional(branches, elseValue)`; `IF(c, x, x)` (how Spark writes a column an UPDATE leaves) is `x` |
| `ScalaUDF` / `PythonUDF` / Hive UDFs | `UDF(name, args, Some(engineType))` + `Diagnostic` — never `Function` |
| `GetStructField` (`.getField(...)`, dotted struct access) | `StructField(translated child, fieldName)` — matched before the generic fallback: `.prettyName` is the unhelpful `"getstructfield"`, which would otherwise lose the field name to `Function("GETSTRUCTFIELD", ...)` entirely; `fieldName` comes from `.name` when resolvable, else the same `childSchema(ordinal).name` fallback Catalyst's own getter uses |
| `CreateNamedStruct` (`struct(...)`/`F.struct(...)`) | `StructConstruct(fieldName -> translated value, ...)` — matched for the same reason: `.prettyName` is `"named_struct"`, and only `CreateNamedStruct`'s own `.names`/`.valExprs` accessors know the pairing convention over its flat, alternating `children` |
| everything else | `Function(prettyName, children)` (generic) |
| any other plan node | `UnknownPlan(description, sourceType, translated children)` + `Diagnostic` |

## Worked example

The example from Phase 2/3's spec (`SELECT id, SUM(value) AS lifetime_value
FROM orders GROUP BY id`, written as `gold.customer_orders`), run against
`demo/input/sample.csv` through the real adapter — actual captured output:

```scala
val agg = orders.groupBy("id").agg(sum("value").as("lifetime_value"))
val result = SparkPlanAdapter.translateAsWrite(agg.queryExecution.analyzed, DatasetRef("gold.customer_orders"))
```

`PlanPrinter.render(result.plan)`:

```
Write(gold.customer_orders)
└─ Aggregate
   ├─ Read(file:/home/user/Invaract/demo/input/sample.csv)
   ├─ GROUP BY id
   ├─ id = id
   └─ lifetime_value = SUM(value)
```

`Lineage.trace(result.plan)`:

```
ColumnLineage(id, Set(.../sample.csv.id), Direct, Set())
ColumnLineage(lifetime_value, Set(.../sample.csv.value), Computed, Set(AggregationDetail(SUM, false)))
```

Zero diagnostics — every construct in this pipeline has a precise
translation.

## Integrated with the test Spark app

`runner/src/main/scala/com/invaract/runner/DemoJobHarness.scala` registers
`SparkAdapterListener` before running `InvaractPlugin`, and after the
real `outputDf.write.mode("overwrite").parquet(outputPath)` call:

1. Waits (bounded, since `QueryExecutionListener` callbacks run
   asynchronously on Spark's own listener thread) for the listener to
   capture the write's translated IR.
2. Adds a `transformationIR` section to `demo/output/report.json`: the
   rendered plan, the traced lineage, and any diagnostics.
3. Prints the rendered plan to the console.

Actual output from `./dev/test` against the real `InvaractPlugin`
(`value_squared = value * value`, `value_tier = CASE WHEN value > 50 THEN
"high" ELSE "low" END`, per
`plugin/src/main/scala/com/invaract/plugin/InvaractPlugin.scala`):

```
Transformation IR (translated from the real Spark logical plan):
Write(file:/home/user/Invaract/demo/output/result.parquet, format=parquet, saveMode=overwrite)
└─ Project
   ├─ Project
   │  ├─ Read(file:/home/user/Invaract/demo/input/sample.csv)
   │  ├─ id = id
   │  ├─ value = value
   │  └─ value_squared = (value * value)
   ├─ id = id
   ├─ value = value
   ├─ value_squared = value_squared
   └─ value_tier = CASE WHEN value > 50 THEN high ELSE low END
```

The two nested `Project` nodes are Invaract translating Spark's
**analyzed** plan, not the optimized one (see ARCHITECTURE.md's ADR-002):
each chained `.withColumn()` call in `InvaractPlugin`
produces its own `Project` in the analyzed plan, and only the Catalyst
optimizer's `CollapseProject` rule would flatten them — a rewrite Invaract
deliberately doesn't run, so it can still see the original aliases.

`demo/output/report.json`'s `transformationIR.lineage` (`derivation`,
`aggregations`, and `sensitivityTags` are covered in their own right below,
in "Sensitivity propagation"):

```json
[
  { "output": "id", "sources": ["file:.../sample.csv.id"], "derivation": "Direct", "aggregations": [], "sensitivityTags": [] },
  { "output": "value", "sources": ["file:.../sample.csv.value"], "derivation": "Direct", "aggregations": [], "sensitivityTags": ["internal"] },
  { "output": "value_squared", "sources": ["file:.../sample.csv.value"], "derivation": "Computed", "aggregations": [], "sensitivityTags": ["internal"] },
  { "output": "value_tier", "sources": ["file:.../sample.csv.value"], "derivation": "Computed", "aggregations": [], "sensitivityTags": ["internal"] }
]
```

Note `value_squared`'s single source: `value` is referenced twice in
`value * value`, and `ColumnLineage.sources` is a `Set`, so the duplicate
collapses — correctly reporting "derives from `value`," not "derives from
`value` twice." `value_tier` traces back to the same single source column,
despite being derived through a `Comparison` feeding a `Conditional`
rather than an `Arithmetic` expression.

## Sensitivity propagation

`SensitivityLineage` (`SensitivityLineage.scala`) cross-references
`ir.Lineage`'s traced column provenance against a `Contract`'s declared
input `Field.sensitivityTags` (see docs/CONTRACT_MODEL.md), propagating
each tagged input field's labels forward to every output column whose
`sources` resolves to it — directly, or transitively through however many
`Cast`/`Arithmetic`/`Conditional`/... steps sit between them, since
`Lineage.trace` has already resolved that chain down to the real `Read`
columns before this ever runs.

```scala
case class SensitiveColumnLineage(lineage: ColumnLineage, sensitivityTags: Set[String])
case class ColumnSensitivity(output: String, tags: Set[String], unknown: List[String])

object SensitivityLineage {
  def propagate(plan: Plan, contract: Contract): List[SensitiveColumnLineage]
  def classify(plan: Plan, contract: Contract, readColumns: Read => Option[Set[String]]): List[ColumnSensitivity]
}
```

`classify` also says when the tags may not be all there are (`unknown`, a
reason each, in plain words): a source column the contract does not declare,
a dataset it does not name, or a place `ir.Lineage.traceOrigins` stopped
short. A column that comes through a step Invaract cannot see into carries
the tags of everything read beneath it. An RDD is always such a step, even
when the files it read are known: the files are what Spark can show, and
nothing says they are all the RDD used. `propagate` gives the same tags
without the reasons. Both match names ignoring case whatever
`spark.sql.caseSensitive` says, and count a tag on a field of a struct: a
tag too many is a question, one too few is a leak. `StaticDataQualityVerifier`
hides the values of every output column `classify` finds a tag for.

Matching a traced source to a contract input field is by column name *and*
by location — reusing `StructuralVerifier.locationsMatch`'s own
normalized-suffix rule (a contract's declared, portable location against
Spark's actual, often `file:`-prefixed absolute one), so a same-named field
on a *different*, untagged input dataset never gets cross-attributed a tag
that belongs to another dataset's field of the same name.

**This is reporting, not enforcement.** `StructuralVerifier` never reads
`Field.sensitivityTags` at all, and a tagged field does not by itself cause
verification to fail — `SensitivityLineage` exists to surface, for a human
or downstream tooling auditing a transformation, which output columns
carry data a contract author flagged as sensitive on the input side, even
through several transformation steps that say nothing about sensitivity
themselves. `runner/DemoJobHarness.scala` wires this into
`demo/output/report.json`'s `transformationIR.lineage`, alongside each
column's `derivation`/`aggregations` (see docs/TRANSFORMATION_IR.md's
"Lineage tracing" section) — every entry carries a `sensitivityTags`
array, empty for the common case of a column with no tagged source.

Real output from `./dev/test`, after tagging the demo contract's `value`
input field `sensitivityTags: [internal]`
(`demo/contracts/invaract_output.yaml`):

```json
[
  { "output": "id", "sources": ["file:.../sample.csv.id"], "derivation": "Direct", "aggregations": [], "sensitivityTags": [] },
  { "output": "value", "sources": ["file:.../sample.csv.value"], "derivation": "Direct", "aggregations": [], "sensitivityTags": ["internal"] },
  { "output": "value_squared", "sources": ["file:.../sample.csv.value"], "derivation": "Computed", "aggregations": [], "sensitivityTags": ["internal"] },
  { "output": "value_tier", "sources": ["file:.../sample.csv.value"], "derivation": "Computed", "aggregations": [], "sensitivityTags": ["internal"] }
]
```

`value`'s `internal` tag propagates to both `value_squared` and
`value_tier`, even though neither's own declaration mentions sensitivity
at all — the whole point: a governance label declared once, on the input,
reaches every downstream column that actually carries data derived from it,
without a contract author needing to re-declare it on each one by hand.
`id` carries no tag, since it never reads a tagged field.

## Static data-quality verification

`StaticDataQualityVerifier` (`StaticDataQualityVerifier.scala`) attempts
to *prove* — never merely predict — that a `Write` satisfies each output
field's declared static data-quality properties (`nullable: false`, and
each `Field.constraints` entry — see docs/CONTRACT_MODEL.md's "Static
data-quality constraints" section), by running `ir.PropertyAnalysis` over
the translated plan, seeded with the contract's own matched *input*
fields' declared properties as trusted axioms. The full design — the
domain model, the four-state verdict, why static analysis is deliberately
conservative, join/CASE/predicate semantics, and worked examples — is
docs/STATIC_DATA_QUALITY_VERIFICATION.md; this section covers only how it
plugs into `spark-adapter`.

```scala
def verify(contract: Contract, plan: Plan): List[DataQualityCheckResult]
def violations(results: List[DataQualityCheckResult]): List[Violation]
```

`ir.PropertyAnalysis` knows nothing about `Contract`, so what needs both lives here: matching the plan's reads to `contract.inputs`, whose
fields' declarations it trusts, and the `Write` to `contract.outputs`. Each output field with `nullable: false` or `constraints` gives one
`DataQualityCheckResult(field, constraint, verdict)` for each.

`Violated` is a `DATA_QUALITY_VIOLATION`. A value constraint that is `NotGuaranteed` or `NotStaticallyVerifiable` is a
`DATA_QUALITY_UNPROVEN` under `requireProvenConstraints`, the default, and only reported without it. `nullable: false` is not in that
list: the schema check holds every write to it. "What holds today" in docs/STATIC_DATA_QUALITY_VERIFICATION.md says what each verdict claims.

**Partitioning.** `check.partitioning` (an output's declared partition keys and
`partitionOverwriteMode`, `OUTPUT_PARTITIONING_MISMATCH`) is declared `partial`. Each
write shape in `WriteCommandSupport` sets `WriteCommandInfo.partitioning`, handed to the
pipeline as `CheckedWrite.partitioning` (and to a dry run's `InferredWrite`), only where
Spark states both the columns and what an overwrite replaces (`PartitioningSupport`):
`InsertIntoHadoopFsRelationCommand` (its `partitionColumns`, and Spark's own dynamic rule,
recomputed from public API because the command's `dynamicPartitionOverwrite` is
`private[sql]`: the `partitionOverwriteMode` option, else `SQLConf.partitionOverwriteMode`,
dynamic when some partition column is not fixed by `staticPartitions`); a converted Hive
insert takes this path, and Spark puts `partitionOverwriteMode=dynamic` on the converted
relation's options, so it reports dynamic, which `HiveConnectorSpec` confirms against the
data a real overwrite leaves; `CreateDataSourceTableAsSelectCommand` (the new table's
`partitionColumnNames`, static); `SaveIntoDataSourceCommand` when the job gave
`.partitionBy(...)` (`__partition_columns`; the overwrite mode as for a file write), or, for a
Delta `.save(path)` given none, what Delta writes with (`PartitioningSupport.deltaSave`): the table's
own partition columns read from its log (`DeltaLog.forTable(...).update()`, by reflection, the
`update$default$N` arguments whatever the release names them), none for a table not created yet,
and none for an overwrite with `overwriteSchema`, which Delta really leaves unpartitioned
(`SparkPartitioningSpec` reads the log after one); a streaming write (`PartitioningSupport.streamSink`):
a `DeltaSink`'s `partitionColumns`, else the table's as above, a `FileStreamSink`'s
`partitionColumnNames`, or a V2 sink table's identity transforms (a memory sink has none), but
never a V1 `Sink`'s empty default (Kafka), which says nothing (a console or memory stream is a V2
table with no partitioning, so it is checked as unpartitioned; a `foreachBatch` stream is not judged
as a write at all, see "`foreachBatch` streams"); and
the V2 writes, from `Table.partitioning()` (or a CTAS/RTAS's own `partitioning`) when every
transform is an identity on one column (`OverwritePartitionsDynamic` dynamic, the rest
static). Everything else (another streaming sink, an unconverted `InsertIntoHiveTable`, Hive CTAS, a
non-Delta `.save(...)` with no `.partitionBy`, a derived transform, row-level DML) leaves it `None`,
and `ContractEnforcementRule.verifyOrThrow` refuses such a write onto an output that
declares partition keys with `UNVERIFIABLE_WRITE` (`PartitioningSupport.refusal`, after
the contract is held to be valid) rather than let the core's both-sides-known rule pass it
unchecked. Tests: `SparkPartitioningSpec` (file source, V1 tables, Delta), and the
`check.partitioning` tests in `IcebergConnectorSpec` and `HiveConnectorSpec`.

**CSV options.** `check.csvOptions` (a dataset's declared `csv:` options,
`INPUT_CSV_OPTIONS_MISMATCH`/`OUTPUT_CSV_OPTIONS_MISMATCH`) is declared `partial`.
`CsvOptionsSupport` hands the pipeline, as `CheckedWrite.formatOptions` by location, the options of each
CSV read (`HadoopFsRelation.options`, by path or through a `USING csv` table, and a streaming file
source's `DataSource.options`) and of each CSV write (`InsertIntoHadoopFsRelationCommand.options`, for a
write to a path or into an existing table, and `CreateDataSourceTableAsSelectCommand`'s
`table.storage.properties`). Each is under the contract's name (`sep` is `delimiter`, `charset` is
`encoding`, the spelling Spark's own `CSVOptions` reads first winning), and every option the job left
unset is reported as Spark's default (`SparkDefaults`: comma, no header, UTF-8, `"`, `\`, an empty
string for a missing value, `yyyy-MM-dd`, Spark's default timestamp pattern). Defaults matter: a
contract declaring `header: true` against a job that never set `header` is a real mismatch, since Spark
then reads the header line as data. A dry run's draft declares the options the job set and `header`,
whose default differs between engines (pyarrow reads a header line by default; Spark does not). Not
covered: a streaming CSV sink (`FileStreamSink` keeps its options in a constructor parameter that is not
a field), whose options are therefore not compared. Tests: `SparkCsvOptionsSpec` (a real session), and
the `csv-*` conformance scenarios.

**Input formats.** `check.inputFormat` (an input's declared `format`, `INPUT_FORMAT_MISMATCH`) is declared
`supported`. `ContractEnforcementRule` hands the pipeline, as `CheckedWrite.inputFormats`, the format of
every read `collectInputSchemas` finds, by the same location, and a dry run's draft declares it.
`SparkPlanAdapter.readFormatOf` names a read the way a write to the same dataset is named, so one contract
reads the same on both sides: a catalog table by its provider (`hive`, `delta`, `parquet`, ...), whichever
reader Spark plans for it (a Parquet or ORC Hive table read through Spark's converted file reader is still
`hive`, as a write to it is); a Delta table read by its path as `delta`, though Spark plans a
`HadoopFsRelation` over Parquet files for it (recognised by Delta's file index class); any other file read
by its file format's registered short name; a JDBC relation as `jdbc`; a DataSourceV2 table (Iceberg, ...)
by its `provider` property; a streaming source by its data source, whether the job named it
(`readStream.format("csv")`) or its class. A read of a third-party `BaseRelation` that names no format, or
a DataSourceV2 table with no `provider` property, reports none and is not compared. Tests:
`SparkInputFormatSpec` (a real session with Delta), `HiveConnectorSpec`, `IcebergConnectorSpec`, and the
`input-format-*` conformance scenarios.

**Not the runtime check.** `VerificationOptions.runtimeDataQuality`
(`spark.invaract.runtimeDataQuality`, capability `check.runtimeDataQuality`)
holds the *rows* a write puts in an output to the same constraints, which
needs an adapter that sees the data before it is published. This one judges
a write's plan before any row exists, so it declares that capability
unsupported: with the flag on, a contract whose outputs declare constraints
is refused (`UNSUPPORTED_CONTRACT_FEATURE`) rather than passed unchecked.
A check inside the write itself (an assertion projected into the plan, the
way Delta's CHECK constraints are enforced) would be the route to supporting
it; it is not built.

**When it runs**: whenever the output declares `constraints` and `requireProvenConstraints` is on (the default), or with
`staticDataQuality` (`spark.invaract.staticDataQuality=true`), which reports every verdict, `nullable: false` included, and refuses a
`Violated` one even with `requireProvenConstraints` off. With neither, none of it runs.

`StructuralVerifier`'s existing `nullable`/`required` schema check is
**unchanged** and runs regardless of this flag — the two are
complementary, not alternatives: the schema check confirms the *declared*
shape (a `StructType`'s own nullability flag, as Spark reports it for the
write actually performed); `StaticDataQualityVerifier` instead asks
whether the *transformation's own logic* provably guarantees that shape
holds for every possible row, which the schema check alone cannot answer.

## Role-consistency checking

`RoleConsistencyVerifier` (`RoleConsistencyVerifier.scala`) checks a
contract's declared input `DatasetType`s (`DATA_ASSET`/`SOURCE`/`CONTROL` —
see docs/CONTRACT_MODEL.md's "Input and Output Types" section) against how
each input is actually observed being used in the translated
transformation plan. Same division of labor as `SensitivityLineage`/
`StaticDataQualityVerifier` above: this needs both a real `Contract`
(declared types) and traced lineage (observed usage) together.

```scala
def verify(contract: Contract, plan: Plan): List[RoleConformanceCheckResult]
def violations(results: List[RoleConformanceCheckResult]): List[Violation]
```

For each input with a declared `datasetType` that's observed anywhere in
`plan` (an input with no declared type, or never observed at all — already
`ViolationType.MissingInput`'s own job — contributes nothing), it computes
two structural facts via machinery this module already has for other
purposes:

- **Does the input contribute to a produced output column?** —
  `ir.Lineage.trace(plan)`'s traced `sources`, the identical resolution
  `SensitivityLineage` reuses to propagate sensitivity tags forward.
- **Is the input referenced in a `Filter`/`Join` condition anywhere in the
  plan?** — `PlanRuleVerifier.collectConditionReferences`, the same
  column-reference collection `required_filter_columns` checking already
  performs, exposed for reuse rather than reimplemented.

These two facts resolve to one of three verdicts
(`RoleConformanceVerdict.{Conforms, Contradicts, CannotDetermine}` —
docs/CONTRACT_MODEL.md's own "Role-consistency checks" section has the
full table). Only `Contradicts` becomes a real `Violation`
(`ViolationType.RoleConsistencyViolation`); `Conforms`/`CannotDetermine`
are reporting-only, exactly like `DataQualityVerdict`'s
non-`Violated` states, and never affect `VerificationResult.passed` on
their own.

**Opt-in, off by default**: `VerificationOptions.roleConsistency` (fifth
flag, alongside `staticDataQuality`), attachable purely via `spark-submit
--conf spark.invaract.roleConsistency=true` against a job whose source you
don't own — the identical `resolveVerificationOptions` `||`-overlay
mechanism every other flag uses (CLAUDE.md's "External Attachability
Requirement"). An organizational policy can also floor this on for every
governed job via `inject.minVerificationOptions.roleConsistency` (see
`KnownMinVerificationOptionKeys`/`applyMinVerificationOptions`), the same
mechanism every other `VerificationOptions` flag already gets — ties
together with `require_dataset_type` (docs/CONTRACT_MODEL.md's
"Organizational Policy" section): a policy can require both that datasets
declare a type *and* that role-consistency is actually checked. When
`false` (the default), none of this runs at all — no `roleConformance`
entries, no possibility of a `RoleConsistencyViolation`, matching every
existing caller's current behavior exactly. See `docs/CONTRACT_MODEL.md`'s
"Mandatory or optional, per organization" for why the model itself never
requires a declared type on its own.

`ContractEnforcementRule.publishValidation` carries `VerificationResult.roleConformance`
straight through to `notification.ContractValidationEvent.roleConformance`
— reaches every configured sink, PASS or FAILED alike, the same as
`dataQuality`/`fingerprints` above.

## Which inputs a write is checked against (`derivedFrom`)

Each write a contract governs is verified independently, and `StructuralVerifier.verify`
first resolves which declared output that write lands on — a single-output contract's only
output, or for a multi-output contract the one whose `location` matches (the same rule its
output checks use, so both halves always agree). It then scopes every per-input check to
`Contract.inputsFor(thatOutput)`:

| Output's `derivedFrom` | Inputs checked for a write to it |
|---|---|
| absent | every declared input (the original behavior) |
| `[a, b]` | only `a` and `b` |
| `[]` | none |

- `MISSING_INPUT`, and the `unverifiableInputs` classification below, apply only to the
  scoped inputs — so a write to `audit_log` is never required to have read an input only
  `orders_summary` is built from.
- Under `rejectUndeclaredInputs`, a read of a declared input *outside* the scoped set is an
  `UNDECLARED_INPUT` worded as "declared by this contract but not a source of output X", with a
  remediation pointing at the output's `derivedFrom`. A read of a location the contract doesn't
  declare at all keeps its original wording.
- A plan with no `Write`, and a multi-output write matching no declared output, keep every
  input in scope (the latter already reports `OUTPUT_LOCATION_MISMATCH`).
- A multi-output contract *without* `derivedFrom` still requires every input of every write;
  its `MISSING_INPUT` remediation now says so and points at `derivedFrom`.
- `ContractViolationException`'s "what the contract expects" section prints each output's
  `derivedFrom` set.

This also narrows what an unresolved checkpoint boundary (below) can excuse: only the write's own
scoped inputs are ever candidates for `UnverifiableInput`, so a boundary in one output's plan can
never mask an input only the *other* output is derived from.

`derivedFrom` is contract content, not an engine knob, so it needs no extra `--conf` to attach
— a platform team edits the contract the job is already pointed at
(`spark.invaract.contract`), and `spark.invaract.rejectUndeclaredInputs` already governs the
stricter half.

## Inputs hidden behind a lineage boundary (`unverifiableInputs`)

`StructuralVerifier.verify`'s `MISSING_INPUT` check has always assumed that
"no matching `Read` node anywhere in the translated plan" proves a declared
input was never read. A real gap in that assumption: a `.checkpoint()` call
sitting between the real read and the checked write erases Spark's own
analyzed-plan lineage back to it. `LogicalRDD` (`.checkpoint()`, or a
`Dataset` built directly from an RDD) is a Catalyst `LeafNode` — confirmed
directly against Spark 3.5.7's real class files (`javap`), not assumed —
with no retained `LogicalPlan` at all past that point (its own `rdd` field
is a raw `RDD[InternalRow]`, a structurally different representation this
`LogicalPlan`-only translator has no way to walk). Before this fix, a job
like:

```scala
val orders = spark.read.csv("demo/input/sample.csv") // the declared input
val checkpointed = orders.checkpoint()
checkpointed.withColumn(...).write.parquet(outputPath) // the checked write
```

would be rejected with a false-positive `MISSING_INPUT` for `orders`, even
though the job plainly read it — `SparkPlanAdapter.translate` sees a
`LogicalRDD` where the original `Read` used to be (`.checkpoint()` eagerly
rebuilds the returned `Dataset`'s own analyzed plan this way, before any
later action's analysis even begins — confirmed against a real checked
plan, captured via `ContractEnforcementRuleSpec`'s own test), and the old
`missingInputs` computation had no way to tell "genuinely never read" apart
from "read, but the read is no longer visible from here."

A bare `.cache()`/`.persist()` does **not** reach `ContractEnforcementRule`
this way, despite `InMemoryRelation` (the Catalyst node Spark substitutes
for a cached subtree) sharing the identical `LeafNode`/no-retained-`LogicalPlan`
shape as `LogicalRDD` — confirmed directly, not assumed: `injectCheckRule`
fires during Spark's own `checkAnalysis`, which runs strictly *before*
`QueryExecution.withCachedData` ever performs that substitution, so the
plan `ContractEnforcementRule` actually checks still shows the original
`Read` even after a real `.cache().count()`. `SparkPlanAdapter` still
translates a real `InMemoryRelation` to the same `ir.UnknownPlan` shape —
for translation completeness/robustness against any other caller that
might hand it a post-cache-substitution plan (e.g. one taken from
`.queryExecution.optimizedPlan`), covered directly in
`SparkPlanAdapterSpec` — but it is not how this false positive actually
manifests through the enforcement path.

### `CheckpointRegistry`: seeing through a checkpoint

Rather than reporting a checkpoint as unknowable and then guessing around it, `ContractEnforcementRule`
resolves it. Two facts make that possible (both confirmed against a real Spark 3.5.7 session, not
assumed):

1. `Dataset.checkpoint()`/`.localCheckpoint()` builds its result as a `LogicalRDD` whose `output` is
   the *original* Dataset's own analyzed output attributes — the same `exprId`s, unchanged, including
   through a chained second checkpoint. The same `LogicalRDD` instance then flows unchanged into every
   plan later built from that Dataset (`.filter`, `.select`, a SQL view).
2. The check rule runs on every plan Spark analyzes, **synchronously, at the moment each Dataset is
   created**. So it sees the pre-checkpoint plan — with its real `Read` nodes — before `.checkpoint()`
   is called, and sees the checkpointed Dataset (a bare `LogicalRDD`) the instant `.checkpoint()`
   returns.

`CheckpointRegistry` (one per session, created by `forContract`) uses them in three steps:
`record` remembers each analyzed plan under its output attribute ids; `bind`, on first sight of a
bare `LogicalRDD`, snapshots the plan recorded under its ids *at that moment* — the plan just
checkpointed — and ties it to that checkpoint's `rdd`, by identity (weakly: it lives exactly as long as the
checkpointed Dataset); `substitute` replaces every bound `LogicalRDD` in a plan with its snapshot,
recursively for chained checkpoints - and, for a write command that carries its query as an inner child
rather than a child (`SaveIntoDataSourceCommand`, i.e. `.format("delta").save(...)`; the outer command of a
CTAS-style `saveAsTable`/`writeTo(...).create()`/SQL `CREATE TABLE ... AS SELECT`; `ReplaceTableAsSelect`,
whose children go empty once analysed), in that query too, by rebuilding the command with the resolved
query (`makeCopy`) — only when something was actually substituted, and a command that cannot be copied
this way is left as it was, unresolved. This happens on the *Catalyst* plan, before translation, so the
result is structurally the plan the job would have had with no checkpoint at all: contract
verification sees the real `Read` nodes (a missing input is simply missing, an undeclared read is
simply undeclared, schema/catalog/lineage checks all apply), and a fingerprint computed across the
checkpoint is **identical to the un-checkpointed job's** — the fingerprint-side gap
docs/SEMANTIC_LINEAGE_FINGERPRINTING.md used to disclose is closed for every resolved checkpoint.

**Self-joins.** A second reference to the same checkpointed Dataset in one plan
(`ck.as("a").join(ck.as("b"), ...)`, a three-way self-join, a self-join of a checkpoint of a checkpoint)
is not the same leaf: Spark's analyzer gives it a `newInstance()` copy of the `LogicalRDD` with *fresh*
attribute ids but the very same `rdd`. Because snapshots are keyed by `rdd` (not by the leaf, whose
equality includes the ids), the copy finds its checkpoint's snapshot. `substitute` then splices in a
*renewed* copy of the origin — fresh ids throughout, produced by Spark's own `DeduplicateRelations`
rule (a join of the origin with itself always has conflicting ids, so its right side is the renewed
copy; nothing here re-implements which Catalyst nodes define ids) — and rewrites the copy's ids to the
renewed plan's in every ancestor (`transformUpWithNewOutput`). That is exactly what the analyzer would
have produced for the un-checkpointed self-join, so it verifies **and fingerprints** identically to it
(tested against the un-checkpointed twin for aliased, un-aliased `USING`, computed-column-under-alias,
three-way and chained-checkpoint self-joins; attribute ids are never hashed, so fresh ids per run
don't perturb the fingerprint). Two occurrences of a relation keep distinct ids, which is what
`SparkPlanAdapter`'s alias disambiguation keys on. A copy resolves exactly when its checkpoint does: an
ambiguous or never-observed checkpoint stays opaque on every side of the self-join, never guessed on
one. A leaf that shares a checkpoint's `rdd` but not its column names/types is never mapped onto the
origin.

There is no listener and nothing asynchronous, so — unlike an earlier design that captured
checkpoints from a `QueryExecutionListener`, which fires on Spark's listener-bus thread a few
milliseconds *after* `.checkpoint()` returns — there is no timing window: a write checked
immediately after `.checkpoint()` resolves the same as one checked a minute later. The evidence is
also per-checkpoint rather than session-wide: only checkpoints inside the plan being checked are
ever resolved, so one write's checkpoint can never excuse another write's missing input.

**What it cannot resolve** (each stays an opaque `ir.UnknownPlan` named `"LogicalRDD"`, with a
`Diagnostic`, exactly as before the registry existed):

- A checkpoint whose creation the rule never observed — the rule must have been installed when the
  Dataset was made. (A self-join's copy of an observed checkpoint *does* resolve — see "Self-joins"
  above — so this is the same boundary on every side of it.)
- An origin the registry evicted before the checkpoint was created (bounded LRU, 256 entries by
  default) or whose plan was reclaimed under memory pressure (plans are held by `SoftReference`,
  because a Catalyst plan keeps its relations — and a file index's listing — alive). Of each plan's
  translation an entry keeps only its reads and a hash (whether a later plan under the same ids is
  the same one): the registry records every plan Spark analyzes, and a job that builds a DataFrame
  step by step analyzes one per step, each a step larger, so keeping the translations themselves
  kept driver memory growing with the square of the steps (620 MB live after a 300-step `withColumn`
  job, against 48 MB with no lineage tool; `CheckpointRegistrySpec` holds that no translation is
  kept, and lineage-crosscheck's `DriverMemorySpec` holds the driver's live heap and the heap the
  300-step job needs to the driver's with no lineage tool).
- Plans sharing output ids while reading *different* datasets (`join` then `select` back to one
  side's columns, alongside a plain read of that side): which was checkpointed is ambiguous, so it is
  refused rather than guessed. When they read the *same* datasets (a `.filter` of a dataset), the most
  recent is used and a `CheckpointResolution` diagnostic says so — the fingerprint's WARN log
  discloses it.
- A `LogicalRDD` in a Delta row-level DML command (`MERGE`'s source, measured: a `MERGE` whose source is
  a checkpointed Dataset stays an opaque `LogicalRDD`). These commands keep their plans somewhere
  `substitute` does not look and are not rebuilt.
- Every `InMemoryRelation` (a bare `.cache()` doesn't reach the check rule anyway — see above).

**`SparkAdapterListener.lastWrite` sees through a checkpoint too.** A `WriteEvent` describes the write
itself (location, format, schema, metrics, versions) and carries no lineage, so a `.checkpoint()`
upstream never touched it; `lastWrite` (the `TranslationResult` behind `demo/output/report.json`'s IR)
is the one place the listener exposes a translated plan, and translating `qe.analyzed` alone shows a
checkpoint as an opaque `LogicalRDD` while the `ContractValidationEvent` for the same write was built
from the resolved plan. The listener runs on the async listener bus and is built with no arguments, so
it cannot call the rule's registry; instead the rule tags the analyzed root plan it just verified (or,
in dry-run, inferred from) with its translation — a Catalyst `TreeNodeTag` holding the translation *and
the plan it was made for* — and `onSuccess` reads it back off `qe.analyzed`, the same instance.
Deterministic (the rule runs synchronously during analysis, strictly before execution) and per-plan (the
tag lives and dies with the plan: no session lookup, no shared or global state, no new conf key, no
change to how the listener is constructed or registered). Confirmed empirically against real writes that
the listener receives the very instance the rule saw for every shape it treats as a write —
`.parquet`/`.csv`, `saveAsTable`, `insertInto`, SQL `INSERT`/CTAS, Delta `.save`/`saveAsTable` — and that a
CTAS reaches it as two distinct analyzed plans (outer and inner), each tagged for itself. Catalyst
copies tags onto plans derived by a transformation, so the lookup only accepts a tag whose recorded
plan is `eq` the plan asked about; anything else, and any plan the rule never saw (no rule installed,
another session), is a miss and falls back to `SparkPlanAdapter.translate(qe.analyzed)` — the previous
behavior. Whatever the rule translated is what `lastWrite` reports, so it can never disagree with the event about lineage.

**Every input-side verifier now runs through a resolved checkpoint (a behavior change).** Because
`substitute` happens on the Catalyst plan *before* translation, everything downstream of it consumes
the plan the job would have had with no checkpoint. Audited one verifier at a time
(`CheckpointVerificationAuditSpec`, real `local[*]` Spark, each job run three ways: checkpointed under
the real rule, the identical job with no checkpoint, and the checkpointed job's own write plan verified
by a rule with no registry - the pre-registry behavior):

| Consumer | Reads | Through a resolved checkpoint |
|---|---|---|
| `StructuralVerifier` inputs (`MISSING_INPUT`, `UNDECLARED_INPUT`, `derivedFrom` scoping) | `Read` locations | applies; unread-input verdict is `MISSING_INPUT`, not `UnverifiableInput` |
| `StructuralVerifier` input schema (`MISSING_INPUT_FIELD`, `UNDECLARED_INPUT_COLUMN`, `INPUT_FIELD_*`) | `collectInputSchemas` over the substituted plan | applies (used to be skipped entirely) |
| `StructuralVerifier` input catalog (`*_INPUT_CATALOG_*`) | `Read.catalog` | applies |
| `PlanRuleVerifier` (cross join, group by, join/filter columns) | any matching node in the plan | applies **in both directions**: a hidden cross join is now caught, and a rule satisfied upstream of the checkpoint is no longer falsely reported as violated |
| `RoleConsistencyVerifier` | `Lineage.trace` + condition references | applies (`Contradicts` blocks, under `roleConsistency`) |
| `StaticDataQualityVerifier` | `PropertyAnalysis` seeded from input `Read`s | applies (`Violated` blocks, under `staticDataQuality`); a proven-satisfied constraint is `Guaranteed`, it used to be `NotGuaranteed` |
| `SensitivityLineage` (report-only) | traced lineage | tags reach the output columns (through `lastWrite`) |
| `ContractInference` (dry-run) | inputs + usage | inputs read before the checkpoint are inferred, with observed usage |
| `TransformationFingerprinter` | the whole IR | identical to the un-checkpointed job's |
| `OrgPolicyEvaluator` / `TypeGuaranteeValidator` (`contract`) | the contract document only | unaffected - never read a plan; a policy-injected rule or option is checked like any other |

A job that passed only because a checkpoint hid an undeclared read, a cross join, a `CONTROL` input
flowing into an output or a wrong input schema is now rejected - correctly, and the same way the
un-checkpointed job always was. `CheckpointVerificationAuditSpec` asserts, for every row above, the
checkpointed verdict equals the twin's and pins what the legacy verdict was.

Auditing this found (and fixed) one defect that was independent of checkpoints but reached through
them: lineage qualifiers are *scopes* (an explicit alias, or `<location>#<n>` for a repeated unaliased
read), not locations, and `RoleConsistencyVerifier`, `SensitivityLineage` and `ContractInference`'s
usage observation compared them to a contract's declared location directly - so an input read under
`df.as("c")`, or self-joined without aliases, was never matched and its role verdict/sensitivity
tags/usage were silently missing. `PlanRuleVerifier.locationResolver` now maps each scope to the
location of the `Read` it stands for (an alias shared by reads of different locations stays unresolved,
never guessed); `SensitivityLineage` gained a plan-aware `propagate(plan, contract)` overload (the
lineage-only one is unchanged and cannot resolve scopes).

**Still unresolved (and so still not verified through), with why:**

- *Ambiguous origin.* Entries are keyed by output attribute ids, and an ordinary job shape reuses them:
  a join with a lookup followed by a `select` of one side's columns unchanged has the same output ids as
  the plain read of that side, while reading different sources. The registry refuses to guess, the
  checkpoint stays opaque, and the unread inputs are `UnverifiableInput`. Giving the selected columns a
  new attribute id (`.as("id")`, `withColumnRenamed`) makes them distinct and resolvable
  (`CheckpointVerificationAuditSpec`'s "KNOWN LIMIT" test pins both). A same-source reuse (`.filter`)
  resolves to the most recent plan and is disclosed by a `CheckpointResolution` diagnostic.
- *Not observed / not remembered:* created before the rule was installed, another session, evicted from
  the 256-entry LRU, or an origin over 5,000 nodes.
- *Delta `MERGE` source* (row-level DML keeps its plans where `substitute` does not look).
- *`InMemoryRelation`* (not a checkpoint; a bare `.cache()` doesn't reach the check rule).

**A pattern that is newly visible: read, checkpoint, overwrite the same path.** Spark refuses to
overwrite a path a plan reads unless the read is cut off by a checkpoint, so this is the standard
workaround. The resolved plan really does read that path, so under `rejectUndeclaredInputs` the contract
must declare it as an input (as well as the output). This is a verdict with no un-checkpointed twin,
pinned by `CheckpointVerificationAuditSpec`; it is the intended direction, flagged here as a behavior
change rather than a bug.

**What an unresolved boundary means for verification.** "No matching `Read`" is not the same claim as
"never read" when a boundary could be hiding it, so a declared input that is unread *and* has an
unresolved boundary (`LogicalRDD`/`InMemoryRelation`) somewhere in the plan is reported as an
`UnverifiableInput` (`inputName`, `inputLocation`, `unknownNodeTypes` — the distinct boundary
`sourceType`s) instead of `MISSING_INPUT` — report-only, never a `Violation`, never blocking,
collected on `VerificationResult.unverifiableInputs`. With **no** unresolved boundary, an unread input
is a blocking `MISSING_INPUT`, exactly as before — including when the job checkpoints something
unrelated (that checkpoint resolves, and its reads are visible). A node the translator merely has no
case for (`Generate`, …) is not a lineage boundary and excuses nothing. This is deliberately the
non-blocking `RoleConsistencyVerifier`-style precedent (`Conforms`/`Contradicts`/`CannotDetermine`),
not `UNVERIFIABLE_WRITE`'s fail-closed one: the uncertainty is about one input's visibility, not the
whole write's meaning, and failing closed would only turn a job that already reads its input just
fine into a newly-blocked one.

**Always on, no `VerificationOptions` flag** — this isn't new opt-in instrumentation layered on top of
an existing check; it's the honest half of `MISSING_INPUT`'s own always-on check, so gating it behind
a flag would mean the false positive it fixes still fires by default.
`ContractEnforcementRule.publishValidation` carries `VerificationResult.unverifiableInputs` straight
through to `notification.ContractValidationEvent.unverifiableInputs`, reaching every configured sink,
PASS or FAILED alike, the same as `dataQuality`/`roleConformance`/`fingerprints`.

## Diagnostics: plan extraction examples

From `SparkPlanAdapterSpec` (all run against real Spark, not mocked):

- **Filter + Cast** — `df.filter(col("value") > 20).withColumn("value_d", col("value").cast("double"))`
  translates the filter as `Comparison(">", ColumnReference(value),
  Literal(20, "integer"))` and the cast as `Cast(ColumnReference(value),
  "double")`, zero diagnostics.
- **Self-join** — `df.as("cur").join(df.as("arch"), ...)` translates to
  `Join(Read(_, Some("cur")), Read(_, Some("arch")), Inner, Some(...))` —
  both sides individually addressable via `ColumnRef.qualifier`.
- **UDF** — `spark.udf.register("triple", (x: Int) => x * 3)` used in a
  projection produces a `Diagnostic` whose `nodeType` contains `"UDF"`,
  alongside an explicit `UDF(Some("triple"), [...], Some("ScalaUDF"))`
  translation — the pipeline keeps going. Confirmed empirically that
  Spark's analyzer additionally wraps this in a null-propagation
  `Conditional` (`IF(value IS NULL, NULL, triple(KNOWNNOTNULL(value)))`)
  since the UDF's declared parameter is a non-nullable Scala `Int` — a
  real rewrite the translator preserves rather than assumes away (see
  `ExpressionTranslationSpec`/`SparkPlanAdapterSpec`'s own UDF tests for
  the exact structure).
- **Unsupported construct** — `explode(array(...))` (a `Generate` logical
  node, which has no translation case) produces an `ir.UnknownPlan` node
  nested exactly where the untranslatable construct sits in the plan, plus
  a `Diagnostic`, rather than an exception.

## Connector support

Full per-connector write-ups — including the operation-surface and
feature-surface coverage ledgers required by
`.claude/skills/add-spark-connector/SKILL.md` Phase 11 — live under
[`docs/connectors/`](connectors/), one file per connector, not inline
here. This keeps this file's cross-cutting architecture content (write
command recognition, fail-closed policy, structural verification,
testing strategy) from growing unbounded as connectors are added — see
`docs/ADDING_A_SPARK_CONNECTOR.md` for why that split happened and what
belongs on which side of it.

| Connector | Notes | Ledgers |
|---|---|---|
| [Delta Lake](connectors/delta.md) | Row-level DML (`MERGE`/`UPDATE`/`DELETE`) translated via `deltaRowLevelDml`; schema-evolution and generated-column bugs found and fixed. | [Operation](connectors/delta.md#delta-lake-operation-surface-coverage-ledger) · [Feature](connectors/delta.md#delta-feature-by-feature-confidence-pass) |
| [Iceberg](connectors/iceberg.md) | Catalog-based DSv2 connector; `CALL` procedures classified individually (safe-list vs. fails-closed). | [Operation](connectors/iceberg.md#iceberg-operation-surface-coverage-ledger) · [Feature](connectors/iceberg.md#iceberg-feature-surface-coverage-ledger) |
| [Parquet](connectors/parquet.md) | Not a separate library — Spark's own bundled `FileFormat`, already on `provided`. | [Operation](connectors/parquet.md#parquet-operation-surface-coverage-ledger) · [Feature](connectors/parquet.md#parquet-feature-surface-coverage-ledger) |
| [CSV](connectors/csv.md) | Same shape as Parquet — Spark's own bundled `FileFormat`. | [Operation](connectors/csv.md#csv-operation-surface-coverage-ledger) · [Feature](connectors/csv.md#csv-feature-surface-coverage-ledger) |
| [Hive](connectors/hive.md) | `HiveTableRelation` reads plus three newly-translated write shapes; a static-partition `INSERT` false-rejection bug found and fixed. | [Operation](connectors/hive.md#hive-operation-surface-coverage-ledger) · [Feature](connectors/hive.md#hive-feature-surface-coverage-ledger) |
| [Avro](connectors/avro.md) | Reuses existing generic write cases with zero new `WriteCommandSupport` code; one general (non-Avro-specific) location bug found and fixed. | [Operation](connectors/avro.md#avro-operation-surface-coverage-ledger) · [Feature](connectors/avro.md#avro-feature-surface-coverage-ledger) |
| [JDBC](connectors/jdbc.md) | Reads, and `df.write.jdbc(...)` writes, located as `jdbc:<url>/<table>` on both sides. Tested against embedded Derby. | [Operation](connectors/jdbc.md#jdbc-operation-surface-coverage-ledger) · [Feature](connectors/jdbc.md#jdbc-feature-surface-coverage-ledger) |
| [ClickHouse](connectors/clickhouse.md) | Redirected from an infeasible BigQuery attempt; one new `deleteFromTable` write case; tested against a real standalone-binary server (no Docker in this environment). | [Operation](connectors/clickhouse.md#clickhouse-operation-surface-coverage-ledger) · [Feature](connectors/clickhouse.md#clickhouse-feature-surface-coverage-ledger) |

## Fail-closed on unverifiable writes

Every translation gap above — `.saveAsTable()` before
`CreateDataSourceTableAsSelectCommand` was added, Delta's `MERGE INTO`
today, and any future write shape this adapter hasn't been taught yet —
shares the same failure mode: `SparkPlanAdapter` produces `ir.UnknownPlan`
instead of `ir.Write`, and `ContractEnforcementRule.verifyOrThrow`
previously treated *any* non-`ir.Write` plan as "not a write, nothing to
gate." A write Invaract simply doesn't recognize was, until this change,
indistinguishable from a `SELECT` or a `.count()` — silently let through,
contract or no contract, exactly the way the original Delta gap worked
before `SaveIntoDataSourceCommand` was recognized (see "Delta Lake
support" above).

**The fix:** a plan that's `Command`-shaped (Spark's own marker for
"produces a side effect, not rows") and doesn't translate to `ir.Write` is
now rejected outright — `ContractViolationException` with a
`ViolationType.UnverifiableWrite` violation — rather than silently passed.
Confirmed against a real case: SQL `MERGE INTO` on a Delta table analyzes
to `org.apache.spark.sql.delta.commands.MergeIntoCommand`, which is
neither a recognized write nor exempted (see below), so it's rejected
before touching the target table — verified by asserting the table's rows
are byte-identical before and after the aborted `MERGE INTO`
(`ContractEnforcementRuleSpec`).

**Why not just "any `Command` we don't recognize"?** That was the first
design considered, and it's unsafe: a real, jar-level reflective scan of
every concrete class implementing
`org.apache.spark.sql.catalyst.plans.logical.Command` in Spark 3.5.1's
`spark-sql`/`spark-catalyst` and Delta 3.2.0's `delta-spark` (164 classes
total) found that Spark's own `Command` hierarchy does **not** distinguish
"writes data" from "pure catalog/session metadata" — `SaveIntoDataSourceCommand`
(writes data) and `CreateDataSourceTableCommand` (schema-only, `CREATE
TABLE` with no data) both implement the exact same `LeafRunnableCommand`
trait, with no structural marker separating them. A blanket "reject every
unrecognized `Command`" policy would have also rejected ordinary `CREATE
TABLE`, `ANALYZE TABLE`, `CACHE TABLE`, `SHOW TABLES`, and dozens of other
legitimate DDL/administrative operations the moment a contract was active
— a severe regression, not a safety improvement.

**The actual mechanism:** `FailClosedCommands` (new file) holds an
explicit, documented allowlist of ~100 concrete classes judged — by their
documented SQL semantics, not re-verified execution by execution — to
never change a table's committed row content (schema/namespace/function
DDL, `SHOW`/`DESCRIBE`/`ANALYZE`/`CACHE`, session config, storage
maintenance like `VACUUM`/`OPTIMIZE`). `ContractEnforcementRule.verifyOrThrow`
rejects a `Command`-shaped, non-`ir.Write` plan unless its class is on
that list. Matched by fully-qualified class name (`Set[String]`), not
`classOf[...]`/`isInstanceOf`, for the same reason `SparkPlanAdapter`'s
`jdbcLocationOf`/`unwrapWriteWrapper` use string matching: roughly a sixth
of the safe list lives in `org.apache.spark.sql.delta`, and this module
has no compile-time Delta dependency (see "Delta Lake support" above) —
importing those classes directly would reintroduce exactly the dependency
this module was built to avoid.

**The list is keyed by the class of the *analyzed* plan**, which is what the check rule
sees — and for many statements that is a catalyst command, not the `execution.command`
class the statement later runs as. `DROP DATABASE` is the case that showed why this
matters: the rule sees `org.apache.spark.sql.catalyst.plans.logical.DropNamespace`, never
`DropDatabaseCommand`. `DropNamespace` used to be on the safe list, so `DROP DATABASE ...
CASCADE` — which deletes every table in the database, declared outputs included — passed.
It is now judged by its `cascade` flag in `FailClosedCommands.isKnownSafe`: without
`CASCADE` Spark itself refuses to drop a database that still holds a table, so that form is
safe; with it, the statement fails closed with its own explanation.
`FailClosedStatementsSpec` runs the statements themselves (not class names) under a
contract, so a statement whose analyzed class differs from what this list expects shows up
as a test failure.

Genuinely data-mutating commands the survey found (`DeleteFromTable(WithFilters)`,
`MergeIntoTable`/`DeltaMergeInto`, `UpdateTable`, `LoadData(Command)`,
`TruncateTable(Command/Partition)`, `DropTable(Command)`, `DropNamespace` with
`CASCADE` (can delete a managed table's/database's data),
`DropPartitions`/`AlterTableDropPartitionCommand`, `ReplaceTable`, and
Delta's `DeleteCommand`/`UpdateCommand`/`MergeIntoCommand`/`WriteIntoDelta`/
`CloneTableCommand`/`ConvertToDeltaCommand`/`CreateDeltaTableCommand`/
`DeltaReorgTable(Command)`/`DeltaGenerateCommand`/`RestoreTableCommand`)
are deliberately **not** on the safe list — they fail closed until
`SparkPlanAdapter` gains a real translation for them (most don't fit
`ir.Write`'s "write a dataset to a location" shape at all — `MERGE`/
`DELETE`/`UPDATE` are row-level operations the IR wasn't designed to
represent, a real future modeling question, not just a missing case
arm); the table-removal ones among them (`DROP TABLE`, `TRUNCATE`, `DROP PARTITION`) are
now judged against the contract's outputs before this list is consulted - see "Statements
that remove data or change a table" below. `InsertIntoDataSourceCommand` is a real write with a shape similar to
`SaveIntoDataSourceCommand` that could plausibly be added later; left off for now.
`InsertIntoDataSourceDirCommand` (`INSERT [OVERWRITE] DIRECTORY ... USING <format>`) is
now a recognized write (`WriteCommandSupport.insertIntoDataSourceDir`), the data-source
counterpart of the Hive form `insertIntoHiveDir` already covered. `FailClosedCommands`' own doc comment carries the
full list and the categorization rule ("does it change a table's
committed row content?") so it can be extended consistently.

This is intentionally asymmetric: a safe command missing from the list
costs one unnecessary rejection until someone adds it (annoying, cheap to
fix, loud); a data-mutating command wrongly added to the list would
silently defeat the entire feature (invisible, expensive, exactly the
failure mode this exists to prevent). Every uncertain case in the survey
was left off the list on that basis.

Also added in the same change: `CreateDataSourceTableAsSelectCommand`
(`.saveAsTable(...)`/`CREATE TABLE ... AS SELECT` against a *new* V1 data
source table) is now a real, recognized `ir.Write` — a third distinct
write shape, found via the same reflective survey, that previously fell
through to `UnknownPlan` exactly like the pre-fix Delta gap. Unlike the
other two write cases, its format comes straight from `table.provider`
(already the clean identifier string, no `DataSourceRegister` lookup
needed). Verified with the same PASS/FAIL enforcement pair pattern as the
Parquet and Delta cases (`ContractEnforcementRuleSpec`) plus a translation
test (`SparkPlanAdapterSpec`).

**Regression coverage:** a dedicated test
(`ContractEnforcementRuleSpec`) runs `CREATE TABLE`, `ANALYZE TABLE`, and
`SHOW TABLES` under an active contract that would reject *any* plan it
actually checked, confirming the fail-closed policy's biggest risk —
blocking legitimate DDL — doesn't happen in practice, not just that the
code compiles.

## Write command recognition: a single registry

Three separate places used to each answer "is this plan a write, and
what does it mean" independently: `SparkPlanAdapter.Translator.translatePlan`
(to translate it), `ContractEnforcementRule.verifyOrThrow` (just to pull
the right output schema), and `SparkAdapterListener.onSuccess` (just to
decide whether to capture a write for `demo/output/report.json`). Three
`case cmd: X =>` matches, hand-kept in lockstep by whoever added a write
shape. Both of this module's real Delta-support bugs (see "Delta Lake
support" above) were exactly that: a write shape added to one match and
missed in another. This wasn't a one-off mistake — it was a structural
hazard built into encoding the same fact three times.

**`WriteCommandSupport`** (new file) replaces all three with one
registry: a `PartialFunction[LogicalPlan, WriteCommandInfo]` per
recognized write shape (`InsertIntoHadoopFsRelationCommand`,
`SaveIntoDataSourceCommand`, `CreateDataSourceTableAsSelectCommand`),
combined via `orElse` into `WriteCommandSupport.combined`. `WriteCommandInfo`
bundles everything a write's translation and verification both need in
one shot — location, the (untranslated) query, format, save mode, and
the output schema `ContractEnforcementRule` checks against — so it's
structurally impossible to add a write shape that translates correctly
but is missing the schema piece the way the original Delta bug did.

All three sites now consult exactly this:

- `SparkPlanAdapter.Translator.translatePlan`: `WriteCommandSupport.combined.lift(plan)` →
  `Some(info)` becomes `ir.Write(DatasetRef(info.location), translatePlan(info.query), info.format, info.saveMode)`,
  reporting `info.diagnostic` if present; `None` falls through to the
  rest of the match (reads, `Project`, `Filter`, ..., the `UnknownPlan`
  fallback).
- `ContractEnforcementRule.verifyOrThrow`: `WriteCommandSupport.combined.lift(plan).map(_.outputSchema).getOrElse(plan.schema)` —
  one line, replacing the three-case match that used to live here.
- `SparkAdapterListener.onSuccess`: `WriteCommandSupport.combined.isDefinedAt(qe.analyzed)` —
  the entire "is this a write" check, replacing its own three-case match.

**What this means for adding a connector**: most connectors need zero new
entries here at all — the whole point of the Delta investigation was that
`SaveIntoDataSourceCommand` already covers any `CreatableRelationProvider`-based
`.save(...)`, connector-specific or not. When a connector genuinely
introduces a new write-command *shape* Spark doesn't already have a
generic node for, adding support is: implement one more
`PartialFunction[LogicalPlan, WriteCommandInfo]` in `WriteCommandSupport.scala`
following the three existing ones as templates, and chain it into
`combined`. Nothing in `SparkPlanAdapter`, `ContractEnforcementRule`, or
`SparkAdapterListener` needs to change — see
docs/ADDING_A_SPARK_CONNECTOR.md.

**Verified behavior-preserving, not just re-tested:** the full 59-test
suite passed unchanged before and after this refactor (identical
translation output for every existing case), `mimaReportBinaryIssues`
stayed clean, and `./dev/build`/`./dev/test`/`./dev/regression` all still
pass against real `spark-submit`. Mutation testing did surface one real,
new gap the refactor introduced — `SparkAdapterListener.onSuccess`'s
`isDefinedAt` check surviving an "always capture" mutant, because no
existing test asserted the *negative* case (a non-write action leaving
`lastWrite` untouched, only ever tested the positive "a write is
captured" side). Fixed by adding exactly that test rather than leaving it
undetected — see "Mutation testing" below for the resulting score.

## Trust model: class names

Three settings name a class that Invaract instantiates reflectively, and who can set each decides how much
to trust it:

| Where the name comes from | Setting | Who controls it |
|---|---|---|
| The contract | `customRuleTypes` (and an organizational policy's `customPolicyTypes`) | whoever can change the contract: a repository, or a registry's publishers |
| Platform configuration | `sink.class` / `deadLetter.class` in the notification properties, `spark.invaract.registryClientClass` | whoever sets the job's `--conf` and files |

Both kinds of lookup load the class **without initializing it**, check that it implements the expected
interface, and only then construct it (`ReflectivePluginResolver`, `NotificationSinkFactory.instantiate`), so
naming an unrelated class on the classpath runs none of its code. A class that does implement the interface is
real code running in the driver: a contract is therefore an input to trust like the job's jar, and a registry
that serves contracts must authenticate its publishers. The registry client class is instantiated without this
check because it can only come from platform configuration, never from a contract.

## Statements that remove data or change a table

Two kinds of statement change a table without a query to check. Both used to be decided by
the safe list alone: the first kind was always refused, the second always passed. Both are
now judged against what the contract says about the table they name, before the fail-closed
catch-all, in `ContractEnforcementRule`'s non-write branch. A table is named as a write to it
is: its location and its table name (`TableTargets`, shared by both).

**Removing data** (`DestructiveDdlSupport`): `DROP TABLE`, `TRUNCATE TABLE [PARTITION]`,
`ALTER TABLE ... DROP PARTITION`. The analyzed plan is catalyst `DropTable(ResolvedIdentifier)`
for any `DROP TABLE` (existing or not; `DropTableCommand` only under
`spark.sql.legacy.useV1Command`), `TruncateTableCommand`/`AlterTableDropPartitionCommand` for a
V1 table, and `TruncateTable`/`TruncatePartition`/`DropPartitions` on a `ResolvedTable` for a
V2 one. A contract lists what a job may change, so (`DestructiveDdlSupport.judge`):

| The table is | Whole table | One partition |
|---|---|---|
| a declared output, no `saveMode` or `overwrite` | allowed, `PASSED` event | allowed |
| a declared output, another `saveMode` | `OUTPUT_SAVE_MODE_MISMATCH` | same |
| a declared output, a rule about deletes applies (`RuleVerifier.anyRuleAppliesTo`) | `RULE_UNCONDITIONAL_DELETE` for `forbid_unconditional_delete`, else `RULE_UNVERIFIABLE_DML` | allowed |
| not a declared output | `UNVERIFIABLE_WRITE`, naming the table and telling the user to declare it | same |

A table that does not exist (`DROP TABLE IF EXISTS`) is located where Spark would create it
(`defaultTablePath`), so a dry run's draft, which declares a new table by that path, covers
the drop that precedes its rebuild. An allowed removal is not a write (`DeclaredOutputs` is not
told): a job that drops a declared output and never rebuilds it still ends with
`MISSING_OUTPUT`. Dry-run reports a removal `SKIPPED_UNSUPPORTED` rather than
`SKIPPED_UNRECOGNIZED`, since enforcement can allow it, and the summary's merged draft declares no
`saveMode` for an output the job removed data from (`DryRunReporter.withoutSaveModeOf`): the
commonest rebuild, `DROP TABLE IF EXISTS t` then `saveAsTable(t)`, writes with the default mode
`error`, and a draft declaring it refused its own job's drop (found running the plan's newcomer
check as a real PySpark job; `DestructiveDdlSupportSpec` now runs it). `DROP VIEW` (`DropTableCommand` with
`isView`) and `CLEAR CACHE` (`ClearCacheCommand$`) are on the safe list: they remove no data.
`DestructiveDdlSupportSpec` holds every row of the table.

**Changing a table** (`SchemaDdlSupport`): `ALTER TABLE` statements that change the columns
or the location of a table. They change no rows, which is why they were on the safe list,
but they change what the contract describes, so an output could lose a required column or be
repointed at other data with no validation at all. They are checked the way an Iceberg
procedure that changes a table's state is (`StateChangingCallSupport`):

- a column change (catalyst `AddColumns`/`RenameColumn`/`DropColumns`/`AlterColumn`/
  `ReplaceColumns` on a `ResolvedTable`, for Delta and Iceberg; `AlterTableAddColumnsCommand`
  and `AlterTableChangeColumnCommand` for a V1 table) goes through
  `VerificationPipeline.verifyStateChange` with the columns the table will have. For a V2
  table those are worked out by Spark's own `CatalogV2Util.applySchemaChanges`, called by
  reflection since it is not public API; if it cannot be called, the statement is refused on
  a declared output rather than passed. `verifyStateChange` lets a table no declared output
  names through, with a `PASSED` event.
- `SET LOCATION` (table or partition) and `ADD PARTITION ... LOCATION` on a declared output
  are refused, `UNVERIFIABLE_WRITE`: the output would serve data no checked write produced.
  On any other table they pass, with no event.
- `RENAME TO` is both: renaming a declared output away is refused, and the table is then
  checked as the one its new name is, so renaming a staging table onto a declared output's
  name has its columns checked as the output's.

A statement `SchemaDdlSupport` does not recognize (properties, constraints, a view) keeps its
place on the safe list. `SchemaDdlSupportSpec` holds these on parquet and Delta tables.

## A table replaced by `saveAsTable`

For a table that is not Delta's or Iceberg's, Spark 3.5's `DataFrameWriter.saveAsTable` with mode `overwrite` calls
`catalog.dropTable` and only then plans the write that creates the new one, the first a check rule is given of it. A refusal then
leaves no table, and a managed table's rows are gone. Spark 4.1 replaces the table within the write, and keeps it.

`TableReplacements` checks the write before the drop. Spark reads the old table first (to see that the job does not replace a table it
reads), which the check rule is given on the same thread, with the writer on the stack:

1. The plan is a table's, and the nearest `DataFrameWriter` method on the stack is `saveAsTable`. Any other read costs one stack trace.
2. The writer is taken off the stack, and its private `createTable` is called, as Spark is about to. Spark plans the write and gives it
   to the check rule, on the same thread, which knows it for a rehearsal.
3. The write is checked, telling no sink and recording no output. Whatever the verdict, an exception ends the rehearsal there: nothing
   runs. A refused write is checked again as any other is, which publishes its one `FAILED` event, and the violation is thrown out of
   `saveAsTable` before the drop. One that passes is checked, and reported, when Spark makes it.

An error of Spark's own in the rehearsal is left for Spark to raise when it makes the write.

**It rests on three things that are not public:**

- Spark reads the old table, from `saveAsTable`, before it drops it.
- `createTable(TableIdentifier)` is private to Spark.
- The writer comes from `java.lang.LiveStackFrame`, a JDK class with no public door, reached by reflection: Java 9 or later, with
  `java.base/java.lang` open, as Spark's launcher always sets. It was tried on Java 17 and 21, from PySpark, and with the writer's methods
  compiled by C2.

The version matrix runs `RefusedOverwriteSpec` on each verified 3.5 release, which fails if one of them changes. Where the writer or its
method cannot be had, the job goes on as before, and a warning names the table and the ways to write that are always checked first
(`insertInto`, `INSERT OVERWRITE`). A vendor's Spark that did not make that first read would be neither rehearsed nor warned about.

**What is left:** a write refused because its event cannot be delivered (`requireEventDelivery`) is refused after the drop. The event says
the write was let through, so it cannot be sent for a rehearsal.

## `foreachBatch` streams

`df.writeStream.foreachBatch(f).start()` analyzes to a `WriteToStream` whose sink is Spark's
`ForeachBatchSink`: the job's own function. It used to be judged as a write to a place named
`ForeachBatchSink`, so every such stream - the standard way to upsert a stream into Delta - was
refused under any contract, and no contract could let it through. Now
`WriteCommandSupport.writeToStream` does not match a `ForeachBatchSink`
(`WriteCommandSupport.isForeachBatch`); the stream is not itself a write, and each write the
function makes is checked as the batch write it is.

What such a write reads is found through the checkpoint registry. Per micro-batch the rule sees
`WriteToMicroBatchDataSourceV1` (the batch's query, wrapped for the sink), then the bare
`LogicalRDD` Spark builds the batch DataFrame from, carrying the same output attribute ids - so
`CheckpointRegistry` records the first and binds the second to it, exactly as it does for a
`.checkpoint()`, and the function's write is resolved back to the files the micro-batch read.
`SparkPlanAdapter` translates `WriteToMicroBatchDataSourceV1` as a pass-through to its query.
Those files lie inside the stream's source folder, so a contract that declares the folder as an
input is satisfied (`ReadLocations`). Each session builds its own registry, and a stream runs in
a clone of the job's session with its own rule and registry, which sees both plans.

A Kafka source's batches read its topics (`KafkaSupport`, below), which a contract declares like
any input (`KafkaConnectorSpec`). A source with no location (`rate`, `socket`) reads nothing a
contract can declare, so the function's write passes a contract that declares no input, and fails
one that declares the source (`MISSING_INPUT`). `ForeachBatchSpec` records this.

## Kafka topics (`KafkaSupport`)

Spark's Kafka connector (`spark-sql-kafka-0-10`) is located per topic, the way the Beam adapter
locates `KafkaIO`: `<kafka.bootstrap.servers>/<topic>`, format `kafka`. A contract declares a topic
alone (`orders`, any cluster) or with its servers (`broker:9092/orders`). OpenLineage names it
`kafka://<first server>`, `<topic>`, as openlineage-spark does. Before this, every Kafka read was one
dataset (its relation's text, or the stream's source name `kafka`) and every Kafka write another
(`KafkaSourceProvider(no path)`, `KafkaTable`), so a contract could not say which topic a job reads
or writes, and lineage merged every topic into one node.

| Shape | Located at | Read by |
|---|---|---|
| batch read (`KafkaRelation`) | each topic of its consumer strategy (`Subscribe`, `Assign`; a `SubscribePattern`'s pattern as it is) | reflection: `strategy`, `sourceOptions` |
| stream source (`StreamingRelationV2` named `kafka`) | each topic of `subscribe`/`assign`, or `subscribePattern` | the source's options |
| micro-batch source (`StreamingDataSourceV2Relation` over `KafkaMicroBatchStream`) | the same topics | reflection: the offset reader's `consumerStrategy`, `executorKafkaParams` |
| batch write (`SaveIntoDataSourceCommand`) | its `topic` option | the command's options |
| stream write | each micro-batch (`WriteToMicroBatchDataSource` over `KafkaTable`), at its `topic` option | the micro-batch's `writeOptions` |

A read of several topics is a `Union` of one read per topic, as a read of several paths is. The
stream itself (`WriteToStream` into `KafkaTable`) is not a write (`WriteCommandSupport.isCheckedPerBatch`):
its plan does not carry the stream's options, so it cannot say which topic it writes to; each
micro-batch's does. A write with no `topic` option, whose rows choose their topic from a `topic`
column, is located at `<servers>/<each row's topic column>` with a diagnostic, which no contract
declares: it is refused. The connector's classes are private to it, so they are matched by class
name and read by reflection; spark-adapter has no compile-time dependency on it.
`KafkaConnectorSpec` runs each shape against a real broker in the test JVM (`KafkaTestBroker`, an
embedded ZooKeeper and one Kafka 3.9.2 broker, in place of the connector's own `KafkaTestUtils`,
which cannot run on Kafka 3.9: docs/CVE_REMEDIATION.md 7ae; no Docker). Spark 3.5.9's connector is not published on Maven
Central, so the tests use 3.5.8's (`sparkKafkaVersion` in `build.sbt`). `.foreach(writer)`,
`console`, `memory` and `noop` streams are still judged as writes, to a place a contract can
name but no output usually is.

## Declared outputs never written (`DeclaredOutputs`)

A contract that declares an output promises the job writes it (`check.outputsWritten`). Spark checks each write as it
runs, from that write's own plan, and builds no plan of the whole job: when one write is checked, a later write has no
plan yet, and the driver code may never reach it (an `if`, an exception, a loop). So a declared output never written is
known only when the job ends, and Spark declares the capability `partial`.

`ContractEnforcementRule.forContract` (and so `InvaractSparkSessionExtension`) records the location of every write it
checks, in one `DeclaredOutputs` per application and contract, shared by every session that enforces the contract. A
`SparkListener` decides it at application end: `VerificationPipeline.requireOutputsWritten` with every recorded location,
which publishes a FAILED `ContractValidationEvent` with one `MISSING_OUTPUT` per declared output nothing landed on and
logs the explanation as an error. The job's other writes have happened by then; nothing is blocked.

Once an application's end is reported, its record is dropped. The table of records lives as long as the JVM, so a record
left in it kept the stopped `SparkContext` and everything that context holds: a process that starts one application after
another (a long-lived service, a test suite) filled up. A session first used after its application stopped gets a record
that is attached to nothing, for the same reason. The exit hook below holds the record itself, never the context.

With `spark.invaract.failOnMissingOutput=true` (`InvaractConf.FailOnMissingOutput`) the driver also exits with status 1
(`DeclaredOutputs.ExitStatus`), so a scheduler or CI step running the job sees it fail and stops what depends on it. The
exit is made by a Hadoop `ShutdownHookManager` hook at priority 0, after Spark's own shutdown (40) and the file systems'
close (10); it calls `Runtime.halt`, which ends any other JVM shutdown hook still running (the last log lines can be
lost). In YARN cluster mode the driver runs inside YARN's application master, and what becomes of the job is what Spark's own
shutdown tells YARN: that a `main` that returned succeeded, whatever the process exits with afterwards. There the hook runs before
Spark's shutdown (`yarnExitHook`, priority 50), stops the context itself, and has the application master tell YARN that the application
failed, and why (`YarnMaster`, by reflection). YARN shows the reason to whoever submitted the job and does not run it again, as it would
one whose driver throws or dies: this job's other writes are done. A job that is failing anyway is left to Spark, which tells YARN why.
Where the master cannot be reached the driver halts. A write Invaract cannot see (an RDD `saveAsTextFile`) is not recorded, so its output counts as never written.
`DeclaredOutputsSpec` runs a real job in a JVM of its own and reads its exit status. The conformance kit's Spark runner
ends each scenario's job with `DeclaredOutputs.finishAll`, which is how `declared-output-never-written` conforms on Spark.

## Spark Connect

A Spark Connect server is one application that runs for as long as the server does, and each client that connects is a job of its own.
Invaract is attached to the server. The checks are the same: each client's session is made from the server's, extensions included, and a
refusal reaches the client as an error with the whole message.

What differs is what "the job" and "its end" mean, which `SparkJobs` decides: the application normally, and for a Connect client that
client, over when its session closes.

| | Without Connect | A client of a server |
|---|---|---|
| Identity in events | The application's id, name and user | `<applicationId>/<session id>`, and the client's own user and application name |
| Dry-run summary, end of an OpenLineage run | When the application ends | When the client disconnects (or the server stops) |
| A declared output never written | When the application ends | When the client disconnects, if the contract is its own. When the server stops, if the server was started with it: its clients may write the outputs between them |
| `failOnMissingOutput` | Sets the exit status | Nothing: a client has no exit status here |

A server started with a contract (`LaunchSettings`) or pinned settings holds every client to it: no setting of a client's can replace or
switch off one. A server started without lets each client name its own.

`ConnectClients` finds a session's client by reflection, since a job need not have Spark Connect on its classpath; the unit tests have a
stand-in for the server's class. `.github/scripts/check_spark_connect.py` holds all of the above to two real servers with real Python
clients, in CI's `spark-4-jobs`. On Spark 3.5 Connect is not looked for: a client's events carry the server's identity there.

## Known limitations

- **A new V1 data-source table created with `.saveAsTable()` fails a `catalog.required` contract.** Spark
  plans it as an outer `CreateDataSourceTableAsSelectCommand` (which carries the table's catalog identity)
  and a nested `InsertIntoHadoopFsRelationCommand` (which does not: its `catalogTable` is `None`). Both
  reach the check rule, so a contract whose output declares `catalog: {required: true}` rejects the nested
  insert with `MISSING_OUTPUT_CATALOG_REGISTRATION` although the write is registered. An append onto a table
  that already exists is unaffected (the nested insert then carries the table), and so are Delta and
  Iceberg, whose atomic create goes through DSv2. Found by the conformance kit's
  `catalog-required-output-registered` scenario, whose Spark runner therefore creates the table first and
  checks only the append. The failure is closed (a false rejection, never a false pass).
- **Reads and writes outside a query plan are not seen**: RDD actions (`saveAsTextFile`),
  `foreachPartition`/`ForeachWriter` bodies, data collected to the driver and written there, a
  file moved with `FileSystem.rename`. Invisible by nature; the user page "What Invaract on Spark
  Cannot See" lists them and the settings (`rejectUndeclaredInputs`, `rejectUndeclaredFields`, a
  `require_absolute_location` policy) that close the gaps that can be closed.
- **A contract cannot name a view as its input.** A read through a view is reported as a read of
  the tables under it (H-14), so declaring those works. Answering to the view's name too would
  need an `ir.Read` with two identities: an IR change left for a separate design.
- **`console`, `memory`, `noop` and `.foreach(writer)` streaming sinks stay refused** under a
  contract: they have no location a contract could name. A source with no location (`rate`,
  `socket`) inside `foreachBatch` reads nothing a contract can declare (see "`foreachBatch` streams").
- **Sensitivity tags are reported, not enforced** (the contract format reference says so).
- **Not exercised for the table statements** (`DestructiveDdlSupport`, `SchemaDdlSupport`): Spark
  Connect, the Iceberg forms (covered by construction where a catalyst class such as
  `AlterTableCommand`, `DropTable` or `TruncateTable` is matched), and cluster managers other
  than `local`.
- **On Spark 3.5, a `saveAsTable` that replaces a table can still be refused after Spark dropped it**: where the write cannot be
  rehearsed, and when `requireEventDelivery` refuses it. See "A table replaced by `saveAsTable`".
- **No `SparkSessionExtensions`-based capture.** Only a `DataFrame`'s own
  `.queryExecution` or a registered `QueryExecutionListener` are used to
  obtain a plan. This is deliberate (see *Integration point* above), not
  an oversight — the adapter never needed to rewrite a plan.
- **`SubqueryAlias` over a non-`Read` subplan drops the alias** with a
  `Diagnostic`, rather than inventing a generic aliased-subplan IR node for
  a case that didn't come up in practice (see the IR's own *Known
  limitations* in TRANSFORMATION_IR.md).
- **Hive support is closed — see "Hive support" below.** This bullet
  previously said `HiveTableRelation` fell through to the generic
  `LogicalRelation` handling's `catalogTable`-based fallback; verified
  against a real embedded-Derby Hive session, that turned out to be
  imprecise about the mechanism (worse than described, in fact —
  `HiveTableRelation` is not `LogicalRelation`-wrapped at all, so it fell
  all the way through to the fully generic `UnknownPlan` translation, not
  even the `catalogTable` fallback) but correct about the conclusion (a
  real, previously-untested gap). Both the read side and two real write-
  side false-rejection bugs are now fixed, and so is the location gap
  for a managed table's CTAS (the outer command resolves
  `defaultTablePath`, as the V1 data-source CTAS does) — see
  docs/connectors/hive.md for the full writeup and both coverage ledgers.
- **DataFrameWriterV2/SQL `MERGE INTO`/`DELETE`/`UPDATE` writes are not
  recognized** — `.save(path)`-style writes (`SaveIntoDataSourceCommand`)
  and `.saveAsTable(...)` against a new V1 table
  (`CreateDataSourceTableAsSelectCommand`) are (see "Delta Lake support"
  and "Fail-closed on unverifiable writes" above); DataSourceV2 catalog
  writes and Delta's row-level `MERGE`/`DELETE`/`UPDATE` commands use
  different plan shapes with no translation yet. No longer a silent gap,
  though — an active contract now rejects these outright instead of
  passing them through unverified (see "Fail-closed on unverifiable
  writes").
- **JDK 17+ requires `--add-opens` flags for `sbt test` and for the
  non-`spark-submit` fallback in `dev/test`.** Spark reflectively accesses
  JDK-internal classes (`sun.nio.ch.DirectBuffer` via
  `org.apache.spark.storage.StorageUtils`) that JDK 17+'s module system
  closes by default. `spark-submit`'s own launch scripts inject the
  necessary flags automatically, which is why `./dev/test`'s primary path
  needs no changes; `spark-adapter/build.sbt`, `plugin/build.sbt`, and
  `dev/test`'s fallback `java -cp` invocation all now set the same flag
  set explicitly, since this class of failure blocks the "Spark
  integration tests" deliverable outright otherwise, in any environment
  without `spark-submit` on `PATH`.

## Structural verification

`StructuralVerifier.verify(contract, plan, inputSchemas, outputSchema, options): VerificationResult`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/StructuralVerifier.scala`)
is ROADMAP.md Phase 1c's structural verifier (its own spec called this
"Phase 4"): the first genuinely useful check, covering every item in
MISSION.md §8's "Structural" class — for both inputs and outputs, not just
the output slice the earlier `ContractVerifier` covered.

Two different sources feed a check:

- **Existence and location** come straight off the `Plan` — `Read`/`Write`
  nodes' `DatasetRef.location`. No Spark-specific data needed; the IR
  already carries this.
- **Schema** (field presence, type, nullability) needs a real Spark
  `StructType` per dataset, supplied by the caller, because the IR
  deliberately carries no schema of its own (`ir.Read` records only which
  columns were *referenced*, not a dataset's full column set — see
  [TRANSFORMATION_IR.md](TRANSFORMATION_IR.md)).

**Location matching** bridges a real gap: a contract declares a portable,
relative location (`"demo/input/sample.csv"`); Spark reports an absolute
`file:` URI at runtime (`"file:/home/user/.../demo/input/sample.csv"` —
confirmed empirically earlier in this doc). Comparing with `==` would fail
every real run for a reason unrelated to actual contract compliance, so
locations are matched by normalized suffix instead (both sides in
`contract.Locations`' canonical form - no `file:` scheme, no repeated or
trailing slashes, `s3a://` as `s3://` - then a declared location matches if
it equals, or is a path-boundary suffix of, the actual one). A *read* whose root path lies
inside a declared input (a partition folder, a file, a glob of files) is reported at that
input's location before matching (`ReadLocations`, applied by `SparkPlanAdapter.locationsOf`),
and every root path of a multi-path read is a read of its own; schemas, formats and CSV
options are keyed by the same attributed locations. A read or write
of a catalog table also answers to its table name, `catalog/namespace/table`
(`LocationMatching.namesOf`), so a contract can name the table; see
"`StructuralVerifier` internals" below.

**Nullability** is checked directionally, not by equality: a contract
requiring non-null (`nullable: false`) is violated by an actual column
that permits nulls; the reverse — contract allows null, actual guarantees
non-null — is a stricter-than-required guarantee, not a violation.

**Unexpected inputs/columns** are opt-in rejectable
(`VerificationOptions(rejectUndeclaredInputs, rejectUndeclaredFields)`),
both off by default — matching how most contract/schema tooling treats an
unlisted extra column: permitted unless a caller opts into strict mode.

The result matches the spec's shape, plus fields the spec's example did not have: `location`, the
dataset the finding is about (now on every field-level, rule, data-quality and unverifiable-operation
finding, which left a multi-output contract unable to say which output a finding was about), `actual`
(here the stray column's type), and `rule` on rule and org-policy findings (the rule type or policy id
that raised it). See `Violations` for the full table of what each kind carries:

```json
{
  "status": "PASSED" | "FAILED",
  "contract": "invaract_demo_output@1.0.0",
  "violations": [
    { "type": "UNDECLARED_OUTPUT_COLUMN", "message": "...", "column": "country", "location": "gold.customer_orders", "actual": "string" }
  ]
}
```

Fourteen violation types, covering inputs and outputs symmetrically:
`MISSING_INPUT`, `UNDECLARED_INPUT`, `MISSING_INPUT_FIELD`,
`UNDECLARED_INPUT_COLUMN`, `INPUT_FIELD_TYPE_MISMATCH`,
`INPUT_FIELD_NULLABILITY_MISMATCH`, and the `OUTPUT_*` equivalents
(`MISSING_OUTPUT`/`OUTPUT_LOCATION_MISMATCH` replace `MISSING_INPUT`'s role
on the output side, since there's exactly one actual `Write` to compare
against the contract's declared output, rather than a set of `Read`s to
match by location). `OUTPUT_FORMAT_MISMATCH` and `OUTPUT_SAVE_MODE_MISMATCH`
are the two asymmetric additions — checked only for outputs, and each only
when both the contract's declared value (`format`/`saveMode`) and the
corresponding actual value from `ir.Write` are known; either side being
unset skips the check.

`runner/DemoJobHarness.scala` runs this against the real demo pipeline on
every `./dev/test`, using `demo/contracts/invaract_output.yaml`. Kept in
its own `contractVerification` report section and console block, separate
from `ExecutionReport.status`: "did the Spark job execute" and "does its
output satisfy the contract" are different questions, and conflating them
would hide which one actually failed.

Actual console output from `./dev/test`:

```
Contract verification: PASSED (invaract_demo_output@1.0.0)
  (no violations)
```

`StructuralVerifierSpec` proves this isn't a rubber stamp: every violation
type fires at least once against real or realistically-constructed
schemas, both `VerificationOptions` toggles are exercised on and off, and
a golden test reproduces the Phase 4 spec's own worked example
(`UNDECLARED_OUTPUT_COLUMN`, column `"country"`) with the added `location` and `actual` (the stray column's type).

Supersedes the earlier `ContractVerifier` (output schema only, no inputs,
no nullability, no undeclared-column rejection) — removed rather than kept
alongside, to avoid two overlapping verifiers in the codebase.

## Contract-aware execution: verify before, not after

Everything above (`SparkAdapterListener`, `StructuralVerifier`) verifies
*after* a write has already executed — useful for reporting, useless for
prevention. `ContractEnforcementRule`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/ContractEnforcementRule.scala`)
moves verification *into* the execution lifecycle:

```
Spark application → Logical plan → Invaract → PASS → execute
                                             └─→ FAIL → abort
```

**Why a different Spark mechanism was needed.** `QueryExecutionListener`
(what `SparkAdapterListener` wraps) fires via `onSuccess` — by definition,
after Spark has already run the query. Preventing a write requires a hook
that runs *before* execution and can reject the query. Spark provides
exactly this: `SparkSessionExtensions.injectCheckRule`, a function invoked
on every analyzed plan whose only purpose is validation — it can throw to
reject a query outright. This was confirmed empirically before building on
it (assumptions about Catalyst internals have been wrong before in this
project): a probe registering a check rule that unconditionally threw on
a write command showed the exception propagating out of
`DataFrame.write.parquet(...)` unwrapped, and — critically — the target
file was never created. `output file exists? false`, confirmed directly,
not inferred.

**What triggers a check.** The rule fires on *every* analyzed plan a
session produces — schema-inference reads, `.count()`, intermediate
transformations — not just the final write. Only a plan that
`SparkPlanAdapter.translate`s to an `ir.Write` is verified; everything
else is a silent no-op, confirmed by a dedicated test using a contract
that would fail immediately if it were (wrongly) applied to a non-write
plan.

**Schemas without executing anything.** Every resolved Catalyst
`LogicalPlan` exposes `.schema` derived from its resolved attributes —
available at analysis time, before any physical execution. So
`ContractEnforcementRule` gets both input schemas (via
`plan.collect { case lr: LogicalRelation => ... }`) and the output schema
(`InsertIntoHadoopFsRelationCommand.query.schema`) directly from the
analyzed plan, with no need for a materialized `DataFrame` the way the
post-hoc reporting path used. (`SparkPlanAdapter.locationOf` was promoted
from a private `Translator` method to a public one so both paths share
the same location logic instead of duplicating it.)

**Deterministic, explainable failures.** The task's explicit requirement:
a developer reading the failure should understand what the contract
expected, what the plan contains, why it violates the contract, and how
to correct it. `ContractEnforcementRule.explain` builds exactly this from
one `VerificationResult` — every `Violation` now carries a `remediation`
field alongside its `message` (added in `StructuralVerifier`, populated
at each violation's construction site, since that's where the fix is
obvious). Determinism isn't just claimed: `StructuralVerifier`'s result
list is built without ever iterating a `Set`/`Map` to produce output (only
for membership tests), and a dedicated test runs the identical failing
scenario three times, asserting byte-identical explanation text.

**Live, not just unit-tested.** Beyond `ContractEnforcementRuleSpec`, the
real demo pipeline was run via `spark-submit` against
`demo/contracts/invaract_output_broken_example.yaml` — a contract
requiring a `customer_name` column the real `InvaractPlugin` never
produces:

```
Contract violation: 'invaract_demo_output@1.0.0' rejected this transformation. Write aborted.

What the contract expects:
  input  'orders' at demo/input/sample.csv: id: integer, value: integer
  output 'result' at demo/output/result_broken_example.parquet: id: integer, value: integer, value_squared: integer, value_tier: string, customer_name: string

What the plan contains:
  Write(file:/home/user/Invaract/demo/output/result_broken_example.parquet, format=parquet, saveMode=overwrite)
  └─ Project
     ├─ Project
     │  ├─ Read(file:/home/user/Invaract/demo/input/sample.csv)
     │  ├─ id = id
     │  ├─ value = value
     │  └─ value_squared = (value * value)
     ├─ id = id
     ├─ value = value
     ├─ value_squared = value_squared
     └─ value_tier = CASE WHEN value > 50 THEN high ELSE low END

Why it violates the contract (1 violation):
  1. [MISSING_OUTPUT_FIELD] required field 'customer_name' is absent from the actual OUTPUT schema

How to correct it:
  1. Add a 'customer_name' column (type 'string') to the output, or mark it optional in the contract if it isn't always produced.
```

`spark-submit` exited `1`; `demo/output/result_broken_example.parquet` was
never created. This contract is kept in the repo for reference/reproduction
but is not wired into `./dev/test` — the real demo pipeline is expected to
pass its real contract, not this deliberately-broken one.

**Two mechanisms, two moments.** `ContractEnforcementRule` doesn't replace
`SparkAdapterListener` — a check rule can only approve or reject mid-call;
it has no equivalent of "give me the finished result to report on
afterward." `runner/DemoJobHarness.scala` uses both: the check rule decides
whether a write happens at all, and the listener (still registered,
still fed from a write that only proceeded because it already passed
verification) supplies `demo/output/report.json`'s human-facing
`transformationIR` summary.

### Dry-run mode: inferring a contract instead of enforcing one

`ContractEnforcementRule.dryRun` (`ContractInference.scala`) answers a
different question from everything above: "I don't have a contract for
this job yet — what would one covering it actually look like?" Installed
via the same `injectCheckRule` mechanism as `forContract`, but with no
contract to enforce, so it only observes: never throws, never blocks a
write. On a recognized write, it builds a `Contract` from that write's
actual location/format/save-mode/schema and the schemas of every input the
write's plan reads — the same `collectInputSchemas` helper `verifyOrThrow`
itself uses, factored out specifically so the two can never disagree about
what counts as an input — and hands it to a caller-supplied callback.
`runner/DemoJobHarness` wires this up behind a `--dry-run` flag: no
contract is loaded at all, and the inferred contract is printed via
`ContractParser.write` (the new inverse of `ContractParser.parse`/
`parseFile`) instead of being enforced. See docs-site's "Dry-run mode"
guide for the user-facing walkthrough.

**Checkpoints and lineage.** `dryRun` builds its own `CheckpointRegistry`
(one per session, exactly as `forContract` does), so a write downstream of a
`.checkpoint()` infers the inputs it really read before the checkpoint rather
than an empty contract. Each inferred output also sets `derivedFrom` to the
names of exactly the inputs that write read — `Some(Nil)` for a write that
read none — so several drafts merged into one multi-output contract keep
per-output lineage instead of silently becoming "every input feeds every
output" (see "Which inputs a write is checked against" above). Inferred input
names are positional per write (`input`, `input_1`, `input_2`, ...);
`ContractDraftMerger` names them from their locations.

**Structure only, never business rules.** `rules` is always empty on an
inferred contract — there is no way to observe "this MERGE must always
match on customer_id" from watching one execution, the way `RuleType`'s
vocabulary expresses it. Every inferred field is marked `required: true`
(it genuinely was present in this run) with `nullable` taken directly from
Spark's own tracked nullability, not guessed. Row-level DML (MERGE/UPDATE/
DELETE) is inferred only weakly, for the reason `WriteCommandInfo`'s DML
cases already document: those operations have no single "new output" to
build a dataset schema from, so the draft describes the target's *current*
schema and none of the operation's own logic. (An earlier version of this
section, and of `dryRun`'s doc, said DML was excluded outright. It is not:
`WriteCommandSupport.combined` includes the DML cases, so `inferOrIgnore`
has always inferred from them - confirmed by a real Iceberg `DELETE` in
`IcebergConnectorSpec`. `DryRunReporter` below flags such a draft
`INFERRED_DEGRADED` rather than the exclusion that was documented.)

### Reporting dry-run results to a sink (`DryRunReporter`)

`dryRun(onInferred)` hands a callback each inferred contract and is silent
about everything else. That is enough to look at one job, and not enough to
migrate many: a platform team wants the successful drafts collected, and
wants to know *why* the others weren't - a job whose only write Invaract
skipped looks exactly like a job with no write at all. `DryRunReporter`
(`DryRunReporter.scala`) is the reporting counterpart. With
`spark.invaract.dryRun=true` **and** `spark.invaract.notifyConfig` set,
`InvaractSparkSessionExtension` installs it with that sink; with no `notifyConfig` it installs
it with `DryRunLog`, a sink that says the same in the driver's log at `WARN`: each draft and what enforcing it would
find, each statement there is no draft for, and the one contract for the whole job as it ends. It publishes through the
same `NotificationSink` machinery enforcement does (see "Notification sinks"),
so every built-in sink, `FanOutNotificationSink` and a custom one work
unchanged.

**Two events.**

- `ContractInferenceEvent`, one per write-shaped plan: `status`, `reason`,
  `writeLocation`, `contractYaml` (`ContractParser.write`'s rendering of the
  draft), `selfCheck`/`selfCheckViolations`, `diagnostics`, `fingerprints`,
  and `job` (`JobInfo`).
- `DryRunSummaryEvent`, once, from a `SparkListener.onApplicationEnd`: a
  count per status, and every draft merged by `ContractDraftMerger`
  (`mergeStatus` `MERGED`/`CONFLICT`/`NO_DRAFTS`), with the self-check verdicts counted and a note for
  each thing the contract leaves undeclared ("From dry run to enforcement" in docs/CONTRACT_MODEL.md).
  `SchemasFromData` adds to those notes the schemas the job has only from that day's data (`inferSchema`, JSON with no schema, a
  pivot); they start with `DryRunSummary.FromData`, which `CollectDraftsCommand` turns into `REVIEW` while there is one run. Spark
  does not keep whether JSON was given a schema, nor whether `pivot` was given its values, so for those two it is a likelihood. That listener is also where the sink
  is `flush`ed.

**Statuses** (`InferenceStatus`). The classification mirrors what
`verifyOrThrow` does with the same plan, in the same order, by reusing its
predicates (`ContractEnforcementRule.inferOutcome` is the structured form
`inferOrIgnore` flattens), so a plan enforcement would block is a plan dry-run
reports:

- `INFERRED` / `INFERRED_DEGRADED` - a recognized write. Degraded means:
  an unresolved `.checkpoint()`/cache boundary (a `CheckpointRegistry.BoundarySourceTypes`
  `UnknownPlan` left in the translation), a `CheckpointResolution` diagnostic
  (resolution picked among candidates), a `WriteCommandInfo.diagnostic`, or
  row-level DML. Deliberately **not** degraded: an IR node Invaract merely has
  no translation for (`Range`, a UDF). A draft's inputs and schemas come from
  the Catalyst plan, not the IR, so such a node does not make them less
  trustworthy - found the hard way: a first version flagged any translation
  diagnostic, which marked every `spark.range(...)` write degraded and would
  have made `INFERRED` unreachable for most real jobs.
- `SKIPPED_UNSUPPORTED` - `StateChangingCallSupport.extract` matched (a
  procedure CALL has no output schema to infer from).
- `SKIPPED_UNRECOGNIZED` - a `Command` that is neither a recognized write nor
  `FailClosedCommands.isKnownSafe`: exactly what enforcement rejects as
  `UNVERIFIABLE_WRITE`, so it is the status that blocks turning enforcement on.
- `INFERENCE_ERROR` - anything in inference, classification, self-check,
  fingerprinting or rendering threw (including a `StackOverflowError` on a
  pathologically deep plan). One failure boundary wraps all of it: dry-run
  must never fail the job's query. (The older `dryRun(onInferred)` path does
  not have this boundary; a throwing callback still propagates.)
- `NO_WRITES_OBSERVED` - summary only.

**The self-check.** Each draft is rendered to YAML, parsed again, and put through the pipeline enforcement uses
(`DryRunSelfCheck.of`), against its own plan translated as enforcement under that contract would translate it
(`ContractEnforcementRule.writeUnder`) and with the adapter's declared capabilities, under `resolveVerificationOptions(ContractEnforcementRule.DefaultOptions, session)` -
the job's own `spark.invaract.*` conf over what enforcement defaults to, so `PASSED` means "would pass as
configured". `ContractValidator` runs first (`INVALID`); an exception in the
check is `ERROR`, with the cause in `diagnostics`. A write enforcement refuses before it looks at the
contract (one that reads a DataFrame built from an RDD, under `rejectUndeclaredInputs`) is `FAILED` with that
refusal, and so is one that uses a SQL variable whose value nothing followed: `ContractEnforcementRule.refusalUnder` is the one
place that decides it, and both ask it (the self-check through
`DryRunSelfCheck.of`'s `refusal`), so a new
refusal of this kind belongs there. The organizational policy enforcement would apply is held against the draft in
the same check (`DryRunPolicy` in `verification-core`, so every adapter's dry run does it; `OrgPolicyLayers` applies the
policy for enforcement and dry run alike): what an `enforce` rule finds is
an `ORG_POLICY_VIOLATION` and `FAILED`, what a `warn` rule finds is a line in `diagnostics`, and the rules and options it
injects are checked against the write (`VerificationPipeline.ruleViolations`). A policy that cannot be read never stops a dry
run: it is logged once, and a draft that would otherwise pass is `ERROR`, since enforcement would refuse to start. The
self-check is its own field, not
folded into `status`: a draft that fails its own write is still worth
publishing, for a human to look at.

**Deduplication.** `injectCheckRule` fires per analyzed plan, so one logical
write can arrive repeatedly (see `dryRun`'s doc on atomic CTAS). A draft is
keyed by its rendered YAML, a skip by `(status, reason)`; each is published
and counted once per reporter. The key is the whole YAML rather than the
output location so two genuinely different drafts for one location both
reach the merge, which then reports the conflict instead of one silently
winning.

**Job identity.** `JobInfo` carries the application id, app name, Spark
version, master, deploy mode, user and start time, plus `jobId`
(`spark.invaract.jobId`) and `attributes` (every `key=value` pair in the engine-neutral
`spark.invaract.jobAttributes`, and every `spark.invaract.job.metadata.<key>`, prefix stripped,
which wins for a key set both ways; `VerificationSetup.identify`). `jobId` exists because
`spark.app.name` is often unique per run under a scheduler, so cannot say
"the same job as last night"; the fingerprint identifies the transformation
itself. Metadata is allowlist-by-prefix on purpose - the whole `SparkConf`
holds credentials. The merged contract's id is the job id (else the app
name), sanitized for `ContractValidator`'s id rule.

**Contract metadata versus run metadata.** Every `key=value` pair in the engine-neutral
`spark.invaract.contractMetadata` (`VerificationSetup.contractMetadata`), and every
`spark.invaract.contract.metadata.<key>` (which wins for a key set both ways), is
attached to every inferred draft's `extensions` (`DryRunReporter.reportInferred` tags the
draft before it is rendered, self-checked or merged, so all three see one contract) and
echoed as each event's `metadata`; `ContractInference.infer` itself still returns
`extensions = Map.empty`, since it has no configuration to read. `spark.invaract.job.metadata.*`
stays on `job.attributes` only. The split is deliberate: `Contract.extensions` is the bag a
hand-written contract keeps its owner/team/source system in, and enforcement already copies it
into `ContractValidationEvent.metadata`/`WriteEvent.metadata`, so tagging the draft means the
same keys reappear on the events of the real runs after promotion - one set of keys links a
dry run to what follows. A run id, by contrast, would be stale in a contract the next night.
(An earlier version of this section echoed `job.attributes` as `metadata`; that conflated the
two.)

**Delivery.** `NotificationSink.flush(timeoutMs)` (a default no-op, so
existing sinks are unaffected) exists because `HttpNotificationSink` sends
with `sendAsync`: a job ending right after its last `publish` could lose that
request. `HttpNotificationSink` tracks its in-flight requests and `flush`
waits for them, bounded (`DryRunReporter.FlushTimeoutMs`, 10s - this runs on
Spark's listener thread during shutdown and must not be able to hang it).
Every wrapper sink delegates `flush`. `HttpNotificationSink` also gained
`sink.property.header.<Name>` and `sink.property.bearerTokenEnv` (the token
is read from the environment, never from the properties file; an unset
variable or a malformed header name fails at setup rather than sending
unauthenticated requests forever). Credentials (the token, a credential-named
header) are refused at setup over plain `http://` to another machine unless
`sink.property.allowPlainHttpCredentials=true` (`PlainHttp`); event files are
created owner-only (`OwnerOnly`, and `600` from `HadoopFsNotificationSink`).

**Configuration failure never fails a dry-run job.** Enforcement mode treats a
`notifyConfig` that cannot be loaded (a missing file, a typo'd `sink.class`, a sink
rejecting its own properties) as a real misconfiguration and fails loudly at setup,
which is right when a contract is gating writes. Dry-run's promise is that it is safe
to attach to a job nobody here owns, so `InvaractSparkSessionExtension.dryRunSink`
catches the same failure, logs one WARN naming the cause, and falls back to the
log-only behavior. Found by asking "what could a first-time user's typo do to a prod
job" of the original implementation, which would have propagated the exception out of
session construction.

**The event envelope.** `NotificationJson.toJson` adds, to every event type,
`schemaVersion` (`NotificationJson.SchemaVersion`, currently 1) and `eventId`. Both are
added at the JSON layer, not as case-class fields, so the event classes - and
MiMa - are untouched. `eventId` is the SHA-256 of the event's content rendered with
every object's keys sorted (so it does not depend on `Map` iteration order, which is
insertion order for up to four entries and hash order beyond), which makes it
deterministic: a retry or a dead-letter replay of an event carries the same id, and a
receiver can deduplicate on it. `timestamp` is part of the content, so two distinct
events do not collide. `ContractInferenceEvent` additionally renders `contractDigest`
and `DryRunSummaryEvent` `mergedContractDigest` (SHA-256 of the YAML), so identical
drafts are recognizable without diffing YAML. `schemaVersion` bumps only for a change
that could break a receiver that ignores unknown fields: a removed or renamed field or
a changed type. A new field or a new `status` value does not.

**The JSON Schema.** `docs-site/public/schemas/notification/v1/event.schema.json`
(draft 2020-12, published on the docs site) describes every event; the files in
`.../v1/examples/` are real events from real runs. Unlike `demo/output/report.json`,
this one *is* something external consumers bind to, which is why it is versioned and
tested rather than documented in prose. Two checkers, deliberately different:

- **JVM** (`EventSchema.scala`, tests): a small validator over the keyword subset the
  schema uses. It throws on any validation keyword it does not implement, so the schema
  cannot gain a constraint it would silently skip. `TestNotificationSink.publish`
  validates every event it receives against the schema, so the entire existing suite -
  real writes, real checks, real dry-run runs - doubles as a test that the schema
  describes what the engine really emits. It is hand-written because this module's
  Jackson versions are pinned together with Spark's (see `build.sbt`'s
  `dependencyOverrides`), and a JSON Schema library brings Jackson modules of its own
  into that pinning.
- **Docs build** (`docs-site/scripts/check-schemas.mjs`, run as `prebuild`): Ajv, a real
  implementation of the specification, in strict mode, compiles the schema and validates
  every example as the event type it claims to be, and fails if an event type has no
  example. That is the second opinion that the schema means what the JVM checker thinks.

**Retry and dead letter in `HttpNotificationSink`.** Previously a failed request was
logged and the event was gone. Now each event is a chain of attempts: a failure that
another try could fix (a connection failure or timeout, `408`, `429`, `5xx`) is retried
after a capped exponential backoff (`retry.*`, default 3 attempts), using
`CompletableFuture.delayedExecutor` so no thread is held and the caller is never
blocked; any other non-2xx is a refusal and goes straight to the dead letter. An event
that is given up on is handed to `deadLetter.path`'s sink: `FileNotificationSink` for a
plain path, and the sink named by `deadLetter.class` (required for a `scheme://` path; this adapter's is
`com.invaract.sparkadapter.notification.HadoopFsNotificationSink`, which moved out of `verification-core` so the
core carries no Hadoop dependency) (`deadLetter.*` is passed
through with the prefix stripped, so Hadoop keys work). `flush` waits on the whole
chain, and an event still unfinished when its time runs out is handed to the dead
letter immediately and marked abandoned so its late completion neither retries nor
hands it over twice - the JVM is about to exit and would otherwise take it along. The
cost is that an event can, rarely, be both delivered and dead-lettered; delivery is
at-least-once, which `eventId` exists to absorb. `RetryingNotificationSink` remains for
code that wants to compose its own sinks; it could not be reached from a properties
file, which is the gap this closes.

**Not done, deliberately.** Redaction of locations/schemas in events (they
leave the cluster; a hashing knob is a follow-up). Retrying a failed HTTP
delivery beyond what `RetryingNotificationSink` already offers around it. A
reporter per `SparkSession`: a job that creates child sessions publishes one
summary per session.

**A real bug this caught.** The first implementation inferred a write's
raw `WriteCommandInfo.location` verbatim — for a local path, that includes
Spark's own `file:` scheme prefix (`file:/tmp/...`). `StructuralVerifier.locationsMatch`
only strips that prefix from the *actual* side of a comparison, expecting
a contract's *declared* location to already be scheme-less (the form every
hand-authored contract in `demo/contracts/` uses). An inferred contract
that skipped this normalization would therefore fail its own
`OUTPUT_LOCATION_MISMATCH` check the moment it was used with
`forContract` against the exact write it came from — confirmed by a real
round-trip test (`ContractInferenceSpec`, "an inferred contract ...
passes real enforcement of the write it came from") failing this way
before the fix. `ContractInference.normalizeLocation` strips the prefix
inferred locations the same way `locationsMatch` expects.

## Notification sinks

Everything above answers "does this write satisfy its contract" and, if
not, aborts it. `com.invaract.verification.notification`
(`spark-adapter/src/main/scala/com/invaract/verification/notification/`)
answers a different, additive question: how does an external system find
out that a check happened at all — PASS or FAIL — or that a write actually
completed? This is opt-in observability, not a new enforcement mechanism:
with no sink configured, nothing here runs, and every code path above is
unaffected.

**Two events, two moments, matching the two mechanisms already documented
above.**

- `ContractValidationEvent` — published by `ContractEnforcementRule` for
  every check it performs (the `ir.Write` branch, the state-changing-CALL
  branch, and both fail-closed branches — `UnverifiableWrite` and
  `InvalidContract`), always *before* a FAILED result's
  `ContractViolationException` is thrown. This is "the contract was
  evaluated, with this result," at analysis time — a FAILED event here
  means the write never executed.
- `WriteEvent` — published by `SparkAdapterListener`'s `onSuccess`, the
  same post-execution observation point `demo/output/report.json`'s
  `transformationIR` section already uses. It describes the write itself and
  carries no lineage; `lastWrite` is where the listener exposes a translated
  plan (see "`SparkAdapterListener.lastWrite` sees through a checkpoint too"). This is "the write actually
  completed," strictly later than (and independent of) the check above —
  a write `ContractEnforcementRule` rejects never reaches this event,
  since Spark never executes it.

Both carry `metadata: Map[String, Any]`, copied verbatim from the active
contract's own `Contract.extensions` bag (see docs/CONTRACT_MODEL.md) —
whatever a contract author already recorded there (owner, team, upstream
system, anything ODCS or this project doesn't itself interpret) rides
along on every event, without a second, parallel metadata vocabulary.

**Both events also carry `runId: Option[String]`** (named `applicationId` before the
event format went engine-neutral) — the owning `SparkSession`'s `sparkContext.applicationId`, so a consumer aggregating
events from many concurrent jobs (or many runs of the same job over time)
can group by run without inventing its own correlation ID. Both also carry
`job: Option[JobInfo]` - the engine (`"spark"`), its version, the job's stable `jobId`
(`spark.invaract.jobId`), the run and the `spark.invaract.job.metadata.*` attributes, the
same object the dry-run events carry (`DryRunReporter.jobInfoOf`). `JobSummaryEvent` carries
the job of the events it summarizes.
`ContractValidationEvent` gets it from the `SparkSession` captured by
`ContractEnforcementRule.forContract`'s closure at rule-installation time;
`WriteEvent` gets it from `qe.sparkSession` on the `QueryExecution`
`SparkAdapterListener.onSuccess` is handed. Always `Some` in practice for
both — there is no code path that constructs either event without a live
`SparkSession` — but kept `Option` rather than a bare `String` since a
`NotificationSink` implementation should not have to trust that no future
call site will ever construct one without a session in hand.

**`WriteEvent` additionally carries `durationMs: Long` and three
connector-dependent `Option[Long]` fields — `rowCount`, `bytesWritten`,
`fileCount`.** `durationMs` comes straight from the `durationNs` argument
Spark's own `QueryExecutionListener.onSuccess` callback already provides,
converted to milliseconds — always populated, no connector dependency.

The other three come from `qe.executedPlan.metrics` — Spark's own
`SQLMetric` map on the executed physical plan (the plan inside it, when
Spark plans the write adaptively, as it does when the query shuffles), read for the well-known
keys `numOutputRows`/`numOutputBytes`/`numFiles`. An execution whose plan is a
`CommandResultExec` publishes nothing: it is `spark.sql("INSERT ...").collect()` reading back
what a statement returned that ran, and was reported, when it was made. This was **confirmed
empirically, not assumed**, to behave differently across connectors:

- **Populated** for ordinary V1 writes (`InsertIntoHadoopFsRelationCommand`
  → `DataWritingCommandExec`) — plain Parquet/CSV/JSON/ORC writes via
  `DataFrameWriter.save`/`.parquet`/etc. all take this path, so
  `rowCount`/`bytesWritten`/`fileCount` are `Some` for the demo harness's
  own writes and are asserted as such in
  `SparkAdapterListenerSpec`.
- **Absent (`None`)** for Delta writes (`SaveIntoDataSourceCommand`/
  `AppendDataExecV1`) and Iceberg writes (`AppendDataExec`) — neither
  connector's write command populates these particular `SQLMetric` keys on
  the node this listener inspects, confirmed by a real local Delta write in
  `SparkAdapterListenerSpec` asserting all three are `None`. This is *not*
  a bug or an oversight to fix later by digging harder into the same
  mechanism — it is why these fields are honestly typed `Option[Long]`
  rather than `Long`, and why the docs-site guide below tells a reader not
  to expect them for Delta/Iceberg outputs. Getting equivalent numbers for
  those two connectors needs connector-specific investigation — see
  ROADMAP.md for status — not a different `SQLMetric` key.

**`WriteEvent` also carries `deltaVersion`/`icebergSnapshotId: Option[Long]`
— the connector's own identifier for the commit this write just
produced.** Unlike row/byte/file counts above, this connector-specific
investigation *was* done: `Some` for a write of that connector's format,
`None` otherwise (including for each other — a Delta write never
populates `icebergSnapshotId`, and vice versa, and a plain V1 write
populates neither). `SparkAdapterListener.onSuccess` reaches these via
reflection — this module has no compile-time dependency on Delta or
Iceberg (`delta-spark`/`iceberg-spark-runtime` are `test`-scope only in
`spark-adapter/build.sbt`) — following the exact convention
`WriteCommandSupport`'s `deltaRowLevelDml`/Hive cases already use for
connector-internal classes.

Both are deliberately **fresh lookups**, never a reflective read on some
object already resolved earlier in the write's analyzed plan:
`DeltaLog.forTable(session, path).snapshot.version` (fresh by physical
path) for Delta, and — for Iceberg — a fresh
`TableCatalog.loadTable(identifier)` call (fresh by catalog identifier)
followed by `SparkTable.table().refresh().currentSnapshot().snapshotId()`.
This mattered in practice, not just in theory: an earlier version of this
feature captured Iceberg's resolved `Table` handle once, at analysis time,
and read from that same object later — this worked in an isolated test
run, but failed intermittently once a different Iceberg-heavy test suite
ran earlier in the same JVM, apparently due to Iceberg's own catalog/table
caching. A plain SQL query against the same table always saw the
just-committed snapshot correctly; the captured object sometimes didn't,
even after an explicit `.refresh()` call on it. Re-resolving fresh through
the catalog each time — the same thing a SQL query already does under the
hood — fixed it. Delta's `.snapshot.version` read was never affected by
this class of problem for exactly the same reason: `DeltaLog.forTable` was
already a fresh-by-path lookup, never a captured object.

A second, unrelated reflection pitfall surfaced along the way: Iceberg's
concrete `Snapshot` implementation (`BaseSnapshot`) is package-private,
even though it implements the public `org.apache.iceberg.Snapshot`
interface and `snapshotId()` is a public interface method.
`java.lang.reflect.Method.invoke` enforces accessibility against a
`Method` object's own *declaring class* — if that `Method` is looked up
via `snapshot.getClass.getMethod("snapshotId")`, the declaring class is
the inaccessible `BaseSnapshot`, and `invoke` throws
`IllegalAccessException` regardless of the method itself being public.
Looking the method up via `Class.forName("org.apache.iceberg.Snapshot")`
instead — the public interface — fixes it: `invoke` still dispatches
virtually to the real `BaseSnapshot` instance, but the accessibility check
now passes against a public declaring class.

**`WriteEvent` also carries `operation: Option[String]`, distinguishing
MERGE/UPDATE/DELETE for the row-level-DML write shapes where `saveMode` is
already `None` and thus can't tell them apart.** `Some("merge")`,
`Some("update")`, or `Some("delete")` for a row-level mutation; `None` for
every append/overwrite-shaped write, the same way `saveMode` is `None` for
one and `Some(...)` for the other — the two fields are complementary, never
both populated. Two independent mechanisms populate it, matching
`WriteCommandSupport`'s existing per-connector split for row-level DML
(see "Write command recognition" above):

- **Delta**: a small `Map[String, String]` from the row-level command's
  fully-qualified class name (`MergeIntoCommand`/`UpdateCommand`/
  `DeleteCommand`) to `"merge"`/`"update"`/`"delete"` — the same
  class-name-keyed convention `deltaRowLevelDml` already uses for
  everything else about these commands, since Delta's DML classes are
  connector-internal (reflection, no compile-time dependency).
- **Iceberg / any DSv2 `SupportsRowLevelOperations` connector**: read
  directly off `cmd.operation.command()` — `RowLevelOperation.Command` is
  a real, public, stable enum on Spark's own `connector.write` API, so
  this needs no reflection at all, unlike the Delta case. Any future
  connector using Spark's standard row-level-operation mechanism gets this
  for free, not just Iceberg.

`DELETE FROM <v2-table> WHERE <predicate>` against a connector using plain
`SupportsDelete` rather than `SupportsRowLevelOperations` (a
`DeleteFromTable` node that never gets rewritten into a `RowLevelWrite`,
confirmed empirically for ClickHouse — see "Write command recognition")
still gets `operation = Some("delete")`, hard-coded at that case site,
since there is no `RowLevelOperation.Command` to read in that shape at
all.

**A real, empirically-confirmed test-isolation pitfall surfaced while
testing this against Iceberg specifically, worth documenting since it
looks exactly like a production bug at first glance and isn't one.** Each
DML test in `SparkAdapterListenerIcebergSpec` does a `writeTo(...).append()`
setup write, then registers a fresh `SparkAdapterListener`/sink, then runs
the MERGE/UPDATE/DELETE statement under test. Occasionally (roughly half
the runs, under a specific test-ordering combination) the *setup* write's
own `WriteEvent` — `operation = None`, `saveMode = Some("append")` — showed
up in the freshly-registered sink ahead of the DML's own event, making a
correct `operation = Some("merge")` assertion fail with `None`. Confirmed,
the hard way, via a debug `QueryExecutionListener` dumping every analyzed
plan's class name and `WriteCommandSupport.combined.lift` result: the
underlying translation was correct on *every single firing*, for both the
row-level command and the setup append, in every run — the race was purely
about which of the two already-correct events a freshly-registered
listener happened to observe first, not about either one being wrong.
Iceberg's own write-completion notification isn't guaranteed to have
reached every registered `QueryExecutionListener` by the time
`.append()` returns to the calling thread, so a listener registered
immediately afterward can still catch that preceding write's event. The
fix lives entirely in the test: assert on the WriteEvent matching
`operation.isDefined` rather than "the first WriteEvent in the sink" —
this sidesteps the ordering race instead of trying to eliminate it, since
there's no synchronous way to know a preceding write's listener
notifications have all been delivered. `SparkAdapterListenerSpec`'s
equivalent Delta DML tests got the same treatment defensively, since the
underlying race is about `QueryExecutionListener` delivery timing, not
anything Iceberg-specific.

**`WriteEvent` also carries `catalog: Option[notification.CatalogInfo]`,
the write's real catalog registration when it has one.** `CatalogInfo`
(technology/catalogName/location/namespace/table) is a deliberately
minimal, notification-package-local mirror of `ir.CatalogIdentity`'s
shape — the same "own case class, not a type alias" reasoning
`WriteFieldInfo` already uses for `StructField` — so a `NotificationSink`
consumer's JSON schema stays stable independent of `ir`'s own internal
representation. Populated from `WriteCommandInfo.catalogIdentity`
(`SparkAdapterListener.onSuccess`), the same value `StructuralVerifier`'s
catalog-registration checks compare against a contract's declared
`catalog:` block (see docs/CONTRACT_MODEL.md's `catalog` field and
ROADMAP.md's catalog-registration addendum). `None` — not an absent JSON
field, but a literal `"catalog": null` — is an explicit signal that this
write has no catalog entry at all, distinguishable from a field a
consumer might otherwise mistake for "not populated by this version."

**`WriteEvent` also carries `partitionColumns: List[String]`, which
column(s) (or, for a DSv2 catalog table, partition transform(s) —
`"bucket(4, id)"`/`"days(ts)"`) the write's target is partitioned by, when
that's a knowable, static property of the target.** Sourced per write
shape in `WriteCommandSupport` — `InsertIntoHadoopFsRelationCommand
.partitionColumns` for a plain file-format write (Parquet/CSV/JSON/ORC),
`CatalogTable.partitionColumnNames` for a Hive table, a DSv2 `Table
.partitioning()` (each transform rendered via its own `.describe()`) for
an `AppendData`/`OverwriteByExpression`/`OverwritePartitionsDynamic`/
row-level-DML target, and the direct `partitioning: Seq[Transform]` field
`CreateTableAsSelect`/`ReplaceTableAsSelect` already carry for a brand-new
table. `Nil` — not a distinguished `Option[List[...]]`, the same
"no further distinction needed" convention `schema` already uses — covers
both a genuinely unpartitioned target and a write shape this hasn't been
wired up for.

One real, found-and-fixed gap from this feature's own development: a
Delta table's `CatalogTable.partitionColumnNames` is confirmed empirically
to read `Nil` regardless of whether the table is actually partitioned —
Delta manages partitioning through its own transaction-log metadata, not
Hive-style catalog partition registration, so generalizing the
Hive-table convention to Delta without checking was a real mistake, not
just a hypothetical one. Delta's row-level DML (MERGE/UPDATE/DELETE, in
`WriteCommandSupport.deltaRowLevelDml`) instead reads
`Metadata.partitionColumns` off the DML command's own already-resolved
`TahoeFileIndex`/`DeltaLog` handle — see `deltaMetadataPartitionColumnsOf`'s
own doc for the full per-class reflection path. This fix does **not**
extend to a partitioned Delta `.writeStream...toTable(...)` sink
(`WriteCommandSupport.writeToStream`), which still reads the same
unreliable `CatalogTable.partitionColumnNames` — a known, narrower,
disclosed gap (see that case's own comment), not silently wrong-and-unaware.

This reports the target's partitioning *schema*, not which specific
partition *values* a given write's own rows happened to touch — Spark
exposes no such per-write metric the way `rowCount`/`bytesWritten`/
`fileCount` above have one (no `SQLMetric` for it), so a dynamically
partitioned INSERT's actual touched partition values aren't surfaced this
way. A *static*-partition insert (Hive's
`INSERT INTO t PARTITION(dt = '2024-01-01') SELECT ...`) does supply a
concrete value in the query itself, but that value isn't carried by this
field either — a real, narrower follow-up this field doesn't attempt, the
same "disclosed, not silently missing" treatment `fingerprint`'s own
Maven Central publishing gap gets in CLAUDE.md.

**`WriteEvent` also carries `datasetType: Option[contract.DatasetType]`,
the contract's own declared type for whichever output the write's
location matches.** Unlike every other `WriteEvent` field above, this one
isn't read off Spark's plan or metrics at all — `SparkAdapterListener`
matches `location` against the active contract's declared `outputs` via
the same `StructuralVerifier.locationsMatch` predicate the check rule
itself uses, and takes the *first* such output's own `datasetType` — the
identical "whichever is declared first" resolution `StructuralVerifier`'s
own output-matching already uses when two outputs share one location (see
`ContractValidator`'s own Warning for that case), not a second, different
answer invented here. `None` whenever there is no contract (dry-run mode),
the matching output declares no `type:` at all (see "Input and Output
Types" in docs/CONTRACT_MODEL.md for when declaring one is mandatory vs.
optional), or no output matches the write's location. This is a completed write's
counterpart to `ContractValidationEvent.roleConformance` (see that field's
own doc): `roleConformance` reports what `RoleConsistencyVerifier` proved
about a declared *input's* usage in the plan, opt-in via
`VerificationOptions.roleConsistency` and only at check time;
`datasetType` here is a plain, always-on lookup of what a completed
write's own *output* was declared as, needing no verification flag since
it only consults the contract's static declarations.

**Configuration is a plain `.properties` file, deliberately not YAML and
deliberately not part of the contract document.** Sink configuration (an
endpoint, a file path, possibly credentials) is a deployment-environment
concern that varies independently of the contract, and `java.util.Properties`
needs no new dependency — this module has no direct dependency on
SnakeYAML (`contract`'s own YAML parser does, but nothing here reaches it
for this). `NotificationConfig.load` recognizes `sink.enabled`,
`sink.class` (a `NotificationSink` implementation's fully-qualified class
name, needing a public no-arg constructor), and `sink.property.<name>`
(passed to that sink's `configure` with the prefix stripped). See
docs-site's "Notification sinks" guide for the full worked example and key
reference.

**Reflective sink loading fails loudly at setup, quietly at publish time —
deliberately asymmetric, the same pattern `ContractEnforcementRule`'s own
fail-closed design uses elsewhere in this module.**
`NotificationSinkFactory.create` throws immediately for a misconfigured
sink (missing/misspelled class, no no-arg constructor, `configure`
rejecting its properties) — the same "fail loudly, at setup time"
treatment `ContractParser.parseFile` gives a malformed contract, since a
typo'd sink class silently producing zero events forever is worse than a
job that won't start. Once built, though, every sink is wrapped in
`SafeNotificationSink`, which catches and logs (never rethrows) any
exception a `publish` call raises — a broken or slow sink (a network call
timing out, an implementation bug) must never turn an otherwise-successful
contract check or write into a job failure, since notification is a
best-effort side channel, not part of enforcement.

**The one exception: `requireEventDelivery`.** With that setting on (`InvaractConf.RequireEventDelivery`,
`VerificationOptions.requireEventDelivery`), a check that lets a change go on - `VerificationPipeline.verifyWrite` and
`verifyStateChange` passing, and `checkRemoval` allowing a `DROP`/`TRUNCATE` - records its PASSED validation through
`VerificationPipeline.recordValidation`, which calls `NotificationSink.deliver` rather than `publish`. `deliver` returns
only once the event is delivered and throws otherwise; `SafeNotificationSink` passes it through unswallowed, and
`recordValidation` turns a failure (or no sink at all) into an `EVENT_NOT_DELIVERED` refusal - published best-effort,
then thrown as a `ContractViolationException`, so every adapter's existing refusal path handles it. The default
`deliver` is `publish`, right for a sink that writes synchronously and throws (`FileNotificationSink`,
`HadoopFsNotificationSink`); `HttpNotificationSink` waits on the delivery's future (retries included, at most
`deliveryWaitMs`) and `KafkaNotificationSink` on the broker's acknowledgement. Every wrapping sink passes `deliver` on as
`deliver` (`TeeNotificationSink` through its first member only: `OpenLineageSink.deliver` always throws, since
OpenLineage records a check after the write). A FAILED result is published as before, and `WriteEvent`, summaries and
OpenLineage run events stay best-effort: by then the write has happened.

**Four built-in sinks ship in `spark-adapter` itself, all dependency-free:**
`LoggingNotificationSink` (one JSON line per event via SLF4J, at INFO),
`FileNotificationSink` (appends one JSON line per event to a configured
`path` — what `./dev/test`/`./dev/regression` use to prove this against a
real Spark job; see below), `HttpNotificationSink` (POSTs each
event's JSON to a configured `url`, via `java.net.http.HttpClient` — part
of the JDK since Java 11, so this needs no new dependency either), and
`HadoopFsNotificationSink` (below).

Requests from `HttpNotificationSink`
are sent with `HttpClient.sendAsync`, not blocking whatever thread
`publish` was called on; a connection failure or non-2xx response is
logged at WARN once the async response lands, since by then there's no
call stack left for `SafeNotificationSink` to catch an exception on.
Tested against a real, local `com.sun.net.httpserver.HttpServer` (also
JDK-bundled) rather than a mocked `HttpClient` — the same "real thing over
a mock" discipline this module's Spark-facing specs already use.

**`HadoopFsNotificationSink`: one sink for S3, GCS, and HDFS, not three.**
Built on `org.apache.hadoop.fs.{FileSystem, Path}` — the exact same
abstraction Spark's own `DataFrameWriter` already dispatches every write
through, where the URI scheme (`s3a://`, `gs://`, `hdfs://`, `abfs://`,
plain `file://`) picks the concrete implementation at runtime via Hadoop's
own configuration-driven lookup, never a compile-time link to a vendor
SDK. This needs no new dependency in `spark-adapter` itself:
Spark itself carries `FileSystem`/`Path` (Spark 3.5 ships Hadoop's shaded
`hadoop-client-api`/`hadoop-client-runtime`). This module's own build
compiles and tests against the unshaded `hadoop-client` instead, also
`provided`, so its libraries can be pinned to fixed versions
(docs/CVE_REMEDIATION.md, section 7ak). It costs a real user nothing extra
either, for a structural reason, not a coincidence: if a contract's own
`location:` already points at `s3a://`/`gs://`, the job's runtime
classpath already carries `hadoop-aws`/the GCS connector for that write to
succeed at all — this sink piggybacks on exactly that, the same way
`FileNotificationSink` piggybacks on `java.io.FileWriter` already being
part of the JDK.

Configuration: `sink.property.path` (required, treated as a directory
prefix, not a single file) and `sink.property.hadoop.<key>` passthrough
into the `Configuration` this sink builds — Hadoop's own configuration
keys, not a second vocabulary. **One JSON object per event, not an
appended log** — deliberately, not an oversight:
`FileSystem.append` is not reliably supported across implementations, and
S3A in particular has never supported real append (S3 objects are
immutable) — an append-based design that works for `FileNotificationSink`'s
local files would silently misbehave the moment `sink.property.path`
pointed at `s3a://`. Writing each event as its own object under the
configured prefix, named `<timestamp>-<eventType>-<uuid>.json` to avoid
collisions, needs nothing more than `create`, universally supported.

Tested against a real `file://` `LocalFileSystem` — Hadoop's own built-in
`FileSystem` implementation, exercising the identical API surface
`hdfs://`/`s3a://`/`gs://` all implement, which is precisely the point of
the abstraction (Hadoop itself tests every `FileSystem` implementation
for consistent semantics against the same contract). Deliberately
*not* tested against a real HDFS cluster in this repository: Hadoop's own
`MiniDFSCluster` would need to be added as a dependency, and it brings
HDFS's servers and the embedded Jetty this build excludes — real risk of
reopening exactly the kind of transitive classpath conflict this module's
own `build.sbt` has extensively documented fighting for
Netty/Jackson/Arrow, for a test whose real
assertions are about this sink's own logic (path resolution, one-file-
per-event, the `hadoop.*` passthrough), not about Hadoop's `FileSystem`
contract itself. Real S3/GCS backends are further out of reach for this
repository's test environment entirely (no cluster, no cloud credentials)
— confirmed structurally correct via the shared `FileSystem` contract, not
separately verified end-to-end, and documented as such rather than forced
into a false claim of full verification.

**A fourth sink, Kafka, deliberately ships as a separate module/artifact
instead — `notification-kafka/`, not part of `spark-adapter`.** Unlike an
HTTP client, there's no JDK-bundled Kafka client, and unlike Delta/
Iceberg's narrow set of internal case classes (which `WriteCommandSupport`
reaches via reflection precisely so `spark-adapter` never needs those
libraries as a real dependency), `KafkaProducer`'s API is broad enough
that reflecting the whole thing would be unidiomatic — this needed a real,
unscoped `kafka-clients` dependency somewhere. Putting that somewhere in
its own module (mirroring how Spark itself ships `spark-sql-kafka-0-10`
as a wholly separate artifact from `spark-sql`, not bundled into it) means
a user who wants Kafka builds `notification-kafka`'s own assembled jar
(`cd notification-kafka && sbt assembly`) and adds it to their classpath;
a user who doesn't never resolves `kafka-clients` at all — `spark-adapter`'s
own `build.sbt` declares no dependency on it whatsoever, a stronger
guarantee than even the `test`-scoped connector dependencies (Delta,
Iceberg, Hive, Avro, ClickHouse) get, since those are still resolved to
build/test `spark-adapter` itself.

`KafkaNotificationSink.configure` treats `sink.property.topic` specially
(the destination topic) and passes every *other* `sink.property.*` key
straight through as a Kafka producer config
(`sink.property.bootstrap.servers`, `sink.property.security.protocol`,
...) — Kafka's own producer configuration keys, not a second vocabulary
this sink would otherwise have to invent and keep in sync with Kafka's.
Tested against `MockProducer` — `kafka-clients`' own officially-supported
test double for exactly this purpose, substituted via a `private[kafka]`
constructor the reflective `NotificationSinkFactory` path never uses —
rather than a hand-rolled mock or standing up a real broker.

A real destination beyond these four (a different message queue, a metrics
system, cloud pub/sub) is ordinary user code implementing
`NotificationSink` — nothing here requires it to live in this module, this
repository, or even the JVM ecosystem's dependency-free constraints these
four happen to satisfy. `NotificationJson.toJson` is public specifically
so such a sink can reuse this module's event serialization instead of
reinventing it, whether or not it lives in the same jar.

**API shape: additive overloads, not new parameters on existing
signatures**, per CLAUDE.md's "API Compatibility Requirement" — adding a
parameter to `ContractEnforcementRule.forContract`'s existing signature
(even with a default) changes its compiled descriptor, a binary break for
any already-compiled caller. Instead: `forContract(contract, options,
sink: NotificationSink)` is a new overload; the original
`forContract(contract, options = ...)` is untouched, delegating to the new
one with no sink. `SparkAdapterListener` similarly gained two new
auxiliary constructors (`(sink, contractRef, metadata)` and the
`(sink, contract: Option[Contract])` convenience) alongside its original,
still-present zero-arg constructor — every existing `new
SparkAdapterListener()` call site in this repo (and any real user's code)
keeps compiling and keeps its exact prior behavior unchanged. Confirmed by
`sbt mimaReportBinaryIssues` staying clean.

**A third event, `JobSummaryEvent`, and two sink decorators built on top of
the two above — not published by the enforcement/listener machinery
directly, but assembled on demand from what already flows through
`ContractValidationEvent`/`WriteEvent`.** Where those two events are
per-check and per-write respectively, `JobSummaryEvent` answers a
coarser question a consumer watching many jobs actually asks first: "did
this run go fine overall, and how much happened?" — `totalWrites`,
`checksPassed`, `checksFailed`, `totalViolations` (summed across every
FAILED check's own violation count, not just a count of FAILED checks),
`durationMs` (wall-clock since construction or the last summary), and the
same `metadata`/`runId` fields the other two events carry, for the
same reason.

- **`SummarizingNotificationSink(delegate: NotificationSink)`** wraps
  another sink: every event still reaches `delegate` unchanged (this is
  additive observability, not a filter), while `SummarizingNotificationSink`
  itself tallies `ContractValidationEvent`/`WriteEvent` traffic into
  in-memory counters. Calling its `publishSummary()` builds a
  `JobSummaryEvent` from the current tallies, publishes it to `delegate`,
  and atomically resets the counters (`AtomicLong.getAndSet(0L)`) — so the
  same sink instance supports both "call `publishSummary()` once at job
  end" (this harness's own use, below) and "call it periodically for a
  rolling window" without double-counting either way. A rolling window
  simply calls it more than once; there is no separate API for that case.
- **`FailureOnlyNotificationSink(delegate: NotificationSink)`** wraps
  another sink and forwards only the events an on-call consumer actually
  wants paged for: a FAILED `ContractValidationEvent`, and every
  `JobSummaryEvent` (since a summary is itself already a rate-limited,
  aggregate signal, not raw per-check noise) — PASSED checks and every
  `WriteEvent` are dropped. Composes with `SummarizingNotificationSink`
  freely (wrap the summarizing sink in a failure-only one, or vice versa,
  depending on whether the underlying `delegate` should also see the raw
  passing traffic).

- **`RetryingNotificationSink(delegate: NotificationSink, deadLetterSink: NotificationSink, maxAttempts: Int = 3, initialBackoffMs: Long = 100L, backoffMultiplier: Double = 2.0)`**
  wraps a sink to retry a failed `publish` with capped exponential backoff
  (`initialBackoffMs`, then `× backoffMultiplier` after each further
  failure) before giving up — and, if every attempt fails, publishes the
  event to `deadLetterSink` instead of letting it vanish the way it would
  with no retry at all. This sits *underneath* `SafeNotificationSink`
  (every `NotificationSinkFactory.create` result is already wrapped in
  one), not instead of it: `SafeNotificationSink` still catches and logs
  anything that escapes even after retries and dead-lettering are done,
  so a bug in a custom `deadLetterSink` itself still can't fail the write
  or check that triggered the original event.

  Deliberately synchronous, not a background retry queue: a bounded
  number of short, capped-backoff retries keeps the added latency on
  `publish`'s caller (Spark's own analysis or listener thread) small and
  predictable, whereas a queue would need its own lifecycle tied to the
  `SparkSession` for a benefit this module doesn't need — a sink down for
  longer than a few short retries is expected to stay down for a while,
  and `deadLetterSink` already gives an operator everything needed to
  replay those events later by hand. There is no scheduled
  retry-from-dead-letter; that dead-lettered record is the whole feature,
  not a promise it will be automatically retried again.

  `deadLetterSink` is any ordinary `NotificationSink`, not a new concrete
  type of its own — pointing a plain `FileNotificationSink` (or
  `HadoopFsNotificationSink`, for S3/GCS/HDFS) at a separate path is
  enough to get a durable, replayable record, reusing this module's
  existing serialization (`NotificationJson.toJson`) rather than
  inventing a dedicated dead-letter format. `configure` forwards only to
  `delegate`, never to `deadLetterSink` — the two are independent sinks,
  each configured on its own by whatever code constructs them.

  Tested with a delegate fake that fails a configurable number of times
  before succeeding (or never succeeds at all), and a `sleep` hook
  (`protected def sleep(ms: Long): Unit`, the same override-for-testing
  convention `HadoopFsNotificationSink.newFileName` already uses)
  overridden in tests to record the requested backoff durations instead
  of actually blocking — this both keeps the suite fast and makes the
  exact backoff sequence (e.g. `10 → 30 → 90` for `initialBackoffMs = 10`,
  `backoffMultiplier = 3.0`) a directly assertable, mutation-resistant
  check, not just "eventually gives up."

Both `SummarizingNotificationSink`/`FailureOnlyNotificationSink`, and
`RetryingNotificationSink`, are plain constructors, not
`NotificationConfig`-loadable classes — `NotificationSinkFactory`'s
reflective loading only supports a public no-arg constructor (see below),
and all three require at least one `delegate` argument by design, so
they're meant to be composed directly in code around whatever sink
`NotificationSinkFactory.create` returns, the way `DemoJobHarness` does
(below) for `SummarizingNotificationSink`.

**Live-demonstrated against a real Spark job, not just unit-tested.**
`demo/notify.properties` configures a `FileNotificationSink` writing to
`demo/output/events.jsonl`; `DemoJobHarness` wraps whatever
`NotificationSinkFactory.create` returns in a `SummarizingNotificationSink`
before installing it (this harness runs exactly one job, so it's the
natural place to demonstrate the "per-job summary" use case — see its own
comments), and `./dev/test` asserts a `CONTRACT_VALIDATION`, a `WRITE`,
*and* a `JOB_SUMMARY` event all actually landed in that file from a real
`spark-submit` run. `./dev/regression` goes further, using two more
instances of the same config (`demo/regression-notify-{pass,fail}.properties`)
to prove the asymmetry that matters most: the PASS case's events file
contains a PASSED `ContractValidationEvent`, a `WriteEvent` (the write
really happened), and a `JobSummaryEvent` with `checksPassed=1`/
`checksFailed=0`, while the FAIL case's contains a FAILED
`ContractValidationEvent`, *no* `WriteEvent` at all (the write never
executed) — the same "no output file on disk" proof the FAIL case's
enforcement assertion already relies on — and *still* a `JobSummaryEvent`,
now with `checksPassed=0`/`checksFailed=1`: `DemoJobHarness` publishes the
summary once the job's outcome is known, success or failure alike, since
"this job failed" is exactly the kind of thing a per-job summary should be
able to report, not something a thrown exception should be allowed to
silently skip.

`RetryingNotificationSink` is deliberately **not** wired into
`DemoJobHarness` the way `SummarizingNotificationSink` is, and that's a
choice, not an oversight: proving retry-then-dead-letter behavior against
a *real* Spark job would need a delegate deliberately made to fail a
fixed number of times, which is a synthetic condition, not something a
real write or check ever does on its own — the exact opposite of this
module's "real thing over a mock" testing discipline elsewhere. What's
worth demonstrating here is the retry/backoff/dead-letter *logic itself*
(does it retry the right number of times, back off correctly, dead-letter
the right event) — that's a `NotificationSink` decorator with no Spark
dependency at all, so it's fully and directly testable with a real
`NotificationSink` test double (`NotificationSinkSpec`'s `FlakySink`)
without needing a Spark job to prove anything a Spark job wouldn't
actually exercise differently.

### One write, several checks: `writeKey`

Spark checks some statements more than once: a `saveAsTable` as the table's creation and again
as the insert it runs inside it, a Delta `CREATE TABLE ... AS SELECT` three times (as analyzed,
as the copy the analyzer marks analyzed, then the `AppendData` it runs). Every check still runs
(a nested write that fails is blocked), so each publishes a `ContractValidationEvent`, and a
consumer counting events over-counted writes. `WriteKeys` gives every check of one write the
same `writeKey` (`<canonical location>#<n>`), passed to `VerificationPipeline.verifyWrite`'s
overload that takes one:

- a check made while a checked write is executing is of that write, when the two answer to a
  common name (location or table name). Spark runs a command inside
  `SQLExecution.withNewExecutionId`, which records the command's `QueryExecution` against the
  execution id it puts on the thread as an inheritable local property; the key is a tree node
  tag on the plan the rule was given, found again through `SQLExecution.getQueryExecution` of
  the innermost and the outermost (`EXECUTION_ROOT_ID_KEY`) execution;
- an `AnalysisOnlyCommand` marked analyzed is the same statement as the unmarked one checked just
  before it on the same thread, when marking that one gives exactly it;
- anything else gets a new key: a second write to the same place, each batch write a
  `foreachBatch` function makes (it runs inside the micro-batch's execution, whose plan is no
  checked write).

The plan (H-16) suggested a per-thread "same location within 60 seconds" rule; it would have
merged two genuine writes of the same place and missed the marked twin, which the probe that
drove this design found. `WriteKeysSpec` holds the cases.

A write that Spark runs as a statement and an insert inside it is still one `WriteEvent`: the insert hands the rows it counted to
the statement (`WriteKeys`, `CheckedWrite.counted`), whose event has them. Without the enforcement rule there is no key to tell the two
are one, and a `SparkAdapterListener` registered alone reports both.

## Location resolution

`com.invaract.verification.location`
(`spark-adapter/src/main/scala/com/invaract/verification/location/`) answers a
different question again: where does a contract's declared `location` actually
come from? Every check above assumes `Dataset.location` is already a real,
literal path or table name — but a contract author sometimes wants to avoid
hardcoding one (a location that varies per environment, or moves over time),
without the contract itself needing to change. `ref://<id>` is that
indirection: an ordinary, valid `location` string as far as `contract`'s own
`ContractParser`/`ContractValidator`/JSON Schema are concerned (parsing and
validation see a non-empty string either way — this package adds no changes
to `contract` at all), resolved to a literal location by
`ContractLocationResolution.resolve` before anything in this module ever
inspects it.

- `LocationRef.id(location)` recognizes the `ref://<id>` shape — `None` for a
  literal, `Some(id)` for a reference. `ref://` was chosen specifically to
  avoid colliding with any real storage scheme a `location` might otherwise
  hold (`s3://`, `hdfs://`, `abfss://`, `gs://`, `dbfs://`, `jdbc:...`), so a
  resolved literal can never be mistaken for an unresolved reference.
- `LocationResolver` is the one-method extension point (`resolve(id): String`,
  throwing `LocationResolutionException` on failure) a real id-to-location
  mapping implements. `StaticMapLocationResolver` — built `fromPropertiesFile`
  (the same `.properties` convention `NotificationConfig` already uses) or
  `fromArgs` (`"id=location"` strings) — and `HttpLocationResolver`, which asks a
  location service (`GET <url>/locations/<id>` answering `{"location": ...}`, an
  optional bearer token read from the environment variable `locationTokenEnv` names)
  are the resolvers shipped. Both live in verification-core, and
  `VerificationSetup.resolveContractLocations` builds them from the neutral settings
  `locationMap`, `locationUrl` and `locationTokenEnv` for every adapter, the map
  asked first.
- `ContractLocationResolution.resolve(contract, resolver)` is a pure
  `Contract => Contract` transform — no changes to `contract`'s object model,
  since it's just `Dataset.copy(location = ...)` wherever `LocationRef.id`
  finds a reference. `NoOpLocationResolver`, the resolver used whenever no
  real one is configured, exists so calling `resolve` is always safe: a
  contract with no `ref://` locations passes through unchanged either way, and
  one that does declare a reference fails immediately with a clear message
  naming the reference — before Spark starts — rather than a confusing
  `MissingInput`/`OutputLocationMismatch` downstream against the literal
  string `"ref://..."`.

Two ways to trigger that resolution, both ending at the same
`ContractLocationResolution.resolve` call:

- **Automatic, via Spark configuration** — `ContractEnforcementRule.forContract`
  (both overloads) calls `resolveContractLocations` internally, reading a
  `spark.invaract.locationMap` key (`ContractEnforcementRule.LocationMapConfKey`)
  off the `SparkSession` its outer closure already receives, before the first
  plan is ever checked — see that method's own doc for exactly why that
  moment is available and correct (`VersionCompatibilityGuard.check(session)`
  already runs there, once, for the same reason). This is deliberate: it's
  what makes location resolution something a platform or orchestration
  framework can attach via `spark-submit --conf
  spark.invaract.locationMap=<path>` to *any* job that already installs
  `forContract` — no change to that job's own source at all. Unset, it
  behaves exactly as `NoOpLocationResolver` above describes.
- **Explicit, in code** — call `ContractLocationResolution.resolve` yourself,
  with any `LocationResolver`, before passing the contract to `forContract`.
  Needed for a resolver the conf key can't express (a mapping assembled at
  runtime, a service speaking a protocol other than `HttpLocationResolver`'s).
  The two compose freely: a location already resolved to a literal has
  nothing left for `forContract`'s own conf-driven pass to find.

See docs-site's "Resolve Dataset Locations at Runtime" guide for the
user-facing walkthrough of both, and `dev/location-provider-demo` for the
conf-driven path proven against a real Spark job
(`demo/contracts/invaract_output_location_ref.yaml` +
`demo/location-map.properties`, via `SPARK_SUBMIT_EXTRA_CONF` — see
`dev/lib.sh`'s `run_demo_job_harness`), the same way `dev/dry-run` proves
dry-run mode. `DemoJobHarness` itself does no resolution of its own — it
installs `forContract` exactly the way a real user's job would, which is the
whole point of the automatic path above.

## VerificationOptions via Spark configuration

The same mechanism above (`forContract`'s own outer closure, run once before
the first plan is checked) also covers `VerificationOptions`'s three
`Boolean` flags — `rejectUndeclaredInputs`, `rejectUndeclaredFields`,
`computeFingerprint` (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §14) — the
first capabilities added under CLAUDE.md's "External Attachability
Requirement" after location resolution itself. `resolveVerificationOptions`
overlays three conf keys (`ContractEnforcementRule.RejectUndeclaredInputsConfKey`
= `spark.invaract.rejectUndeclaredInputs`, `...FieldsConfKey`, and
`ComputeFingerprintConfKey` = `spark.invaract.computeFingerprint`) onto the
`options` a caller already passed, via `||` rather than replacement — a
flag ends up on if either side turns it on, so a platform attaching a
stricter check via `--conf` can never be silently weakened by code that left
a flag at its default, and code that deliberately opted in can never be
silently turned off by a missing conf key. See docs-site's "Fingerprint a
Transformation's Business Logic" guide's "Enable it" section for the
user-facing walkthrough of both mechanisms.

## Fully code-free installation: `InvaractSparkSessionExtension`

Everything above still assumed a job's own code calls
`ContractEnforcementRule.forContract`/`.dryRun` at least once, to install
the check rule at all. `InvaractSparkSessionExtension`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/InvaractSparkSessionExtension.scala`)
removes even that: named via `--conf spark.sql.extensions=com.invaract.sparkadapter.InvaractSparkSessionExtension`,
the same mechanism Delta Lake's own `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
uses, Spark instantiates it (via a public no-arg constructor — see
ARCHITECTURE.md's ADR-009 for why the class *cannot* take a `SparkSession`
constructor argument, confirmed against Spark's own `applyExtensions`
source) and applies it while a session is being built.

A no-arg constructor means `apply(extensions: SparkSessionExtensions)`
itself never has a `SparkSession` to read configuration from — it just
calls `extensions.injectCheckRule(InvaractSparkSessionExtension.checkRuleFor)`,
registering the exact `SparkSession => LogicalPlan => Unit` shape
`forContract` itself already returns. Spark invokes `checkRuleFor` once the
real session materializes, and that's where every `spark.invaract.*` key
is actually read:

- `spark.invaract.contract` (required, unless `spark.invaract.dryRun=true`)
  — resolved via `registry.ContractSource.resolve` (see "Contract
  resolution: `registry://`" below — an ordinary path still goes straight
  to `ContractParser.parseFile`, unchanged from before that object
  existed), then passed straight to `forContract`, which performs its own
  conf-driven resolution (`spark.invaract.locationMap`,
  `.rejectUndeclaredInputs`, etc.) exactly as it would for a caller
  invoking it directly — `checkRuleFor` adds no duplicate handling for any
  of those.
- `spark.invaract.dryRun=true` — installs `ContractEnforcementRule.dryRun`
  instead, ignoring `spark.invaract.contract` entirely (not merely leaving
  it unvalidated). With no job code to hand the inferred `Contract` to,
  the default callback logs it at `WARN` via SLF4J.
- `spark.invaract.notifyConfig=<path>` — builds a sink the same way
  `NotificationSinkFactory.create(NotificationConfig.load(path))` already
  does, uses it for `forContract`'s sink-overload (`ContractValidationEvent`s),
  **and** registers a `SparkAdapterListener` on the same session (for
  `WriteEvent`s) — the two-call wiring a job's own code would otherwise
  perform by hand (docs-site's "Configure a Notification Sink" guide),
  done here since `checkRuleFor` already has the real session in hand at
  the same moment.

See `InvaractSparkSessionExtensionSpec` for the real proof: a
`SparkSession` built with only `.config("spark.sql.extensions", ...)` +
`.config("spark.invaract.contract", ...)` — no `ContractEnforcementRule`
import anywhere in the test's own session-construction code — genuinely
enforces a PASS and a FAIL, runs dry-run mode, fails closed with a clear
message when neither conf key is set, and (with `spark.invaract.notifyConfig`
also set) publishes both `ContractValidationEvent` and `WriteEvent` to a
real `FileNotificationSink`.

### Attaching with `spark.plugins`, and pinned settings

`InvaractSparkPlugin` (a `SparkPlugin` with a driver half only) is the recommended way to
attach: `--conf spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin`, or, for a
platform attaching it to jobs it does not own, `--conf spark.plugins.defaultList=...`. A job's
own builder can replace `spark.plugins` (GPU jobs set it for RAPIDS), taking Invaract with it;
Spark 3.5 prepends the administrator's `spark.plugins.defaultList` to whatever
`spark.plugins` the application ends up with, so a plugin there survives (both shown by
`InvaractSparkPluginJobSpec`, and by a real PySpark job). Its
`DriverPlugin.init` runs before any session exists and adds this extension to the
application's `spark.sql.extensions` when it is missing (`InvaractSparkPlugin.withInvaract`),
with a `WARN`. That closes three ways the extension alone could be missing unnoticed: a
misspelt class name and a missing jar (Spark only warns for an extension it cannot load, but
fails an application whose plugin it cannot load), and a job whose own builder sets
`spark.sql.extensions`. The extension injects its check rule once per
`SparkSessionExtensions` (`InvaractSparkSessionExtension.firstTime`), so listing it twice, or
in both places, checks each write once.

With no pin file, `LaunchSettings` holds an application launched with a contract (and not in
dry-run mode) to the `spark.invaract.*` settings of its `SparkContext`'s conf. The context's
conf is fixed once the application starts, while a session's is the job's to change, so a
running job's `spark.conf.set`, `newSession()` or later `builder.config` cannot switch to dry
run, swap the contract or turn a check off (without this, a `newSession()` with `dryRun=true`
wrote to an undeclared location). An application launched without a contract is configured by
the job itself and is left alone. A `builder.config` that runs before the context exists is
part of the launch and cannot be told apart from `spark-submit --conf`.

**Defaults.** `ContractEnforcementRule.DefaultOptions`, used by the extension, by
`forContract(contract)` and by the dry run's self-check, sets `rejectUndeclaredInputs` and
`rejectUndeclaredOutputFields` (the write half of `rejectUndeclaredFields`);
`requireProvenConstraints` is on for every engine (`VerificationOptions`' own default). The
two undeclared checks are Spark's alone: Beam cannot always locate a read, and the Python
checker cannot say which reads fed which write, so strict defaults there refused correct
jobs. A configured `rejectUndeclaredFields` sets both halves (`true`) or neither (`false`).

`PinnedSettings` reads the `.properties` file the driver's environment variable
`INVARACT_PINNED_CONF` names. While one is named (`PinnedSettings.inForce`) it is the only
source `SparkConfigSource` reads: a setting it leaves out is unset, whatever the session's conf
says, so neither the job's `builder.config`, `spark.conf.set` or `--conf`, nor a setting the
platform forgot to pin (`registryUrl`, `registryClientClass`, `locationMap`, `notifyConfig`,
...), can loosen the check. Pinning only some keys and reading the rest from the session, as
this first did, left every unpinned key to the job. `SparkSettingNames.check` warns once per
session, naming the keys (never the values) of the session's own settings it ignores
(`PinnedSettings.ignored`). The plugin reads the pins when the application starts (it no
longer copies them into the `SparkConf`, which nothing reads Invaract's settings from while a
file is in force), so a file
that cannot be read, or that names a key Invaract does not read (`SparkSettingNames`), stops
the job. The two prefix families dry-run reporting reads with `session.conf.getAll`
(`spark.invaract.job.metadata.*`, `spark.invaract.contract.metadata.*`) are not pinned. This
promises that Invaract is not missing or loosened *by accident or by configuration*; a job's
code runs with the driver's permissions, so no in-process check can stop code written to
defeat it. `InvaractSparkPluginJobSpec` runs a real job in its own JVM that sets its own
extensions, `dryRun=true` and a `notifyConfig` naming no file, and is still enforced, with the
two settings ignored; attached through `spark.plugins.defaultList`, it is enforced too when its
own code empties `spark.plugins`, and attached through `spark.plugins` alone it is not.

### File settings from any Hadoop file system

The settings that name a file (`contract`, `orgPolicy`, `orgPolicyOverlays`, `locationMap`,
`notifyConfig`) used to be read as local paths only: even a `file:` URI failed, and in
cluster deploy mode every file had to be shipped with `--files`. `SparkConfigSource` now
passes their values through `RemoteFiles.localizeSetting`: a value with a URL scheme (two
letters or more, so `C:/` stays a path; not `registry://` or `ref://`) is copied to a local
temporary file with the session's `hadoopConfiguration`, once per session per value, and the
setting reads as that copy. A plain path is unchanged; a URI that cannot be read is refused
naming the setting. `ContractParser.parseFile`'s "not found" message now says to ship the file
with `--files` in cluster mode.

## Contract resolution: `registry://`

`com.invaract.sparkadapter.registry`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/registry/ContractSource.scala`)
is Spark's face of `com.invaract.verification.ContractReference`
(verification-core, which holds the engine-neutral parsing, client loading
and fetch; this object supplies Spark's spelling of `registryUrl` and
`registryClientClass` and keeps its names and signatures). It
answers the same shape of question "Location resolution" above answers
for a `Dataset.location`, but for `spark.invaract.contract`'s own value:
instead of naming a file path, it can name a contract living in a
separate contract registry (docs/CONTRACT_REGISTRY.md is the full design;
that registry server is a separate deployable service, in a separate
repo — this module never depends on it directly).

- `ContractSource.parse(raw)` recognizes `registry://<id>@<version>`
  (`@latest` sugar included) — `None` for an ordinary path, the same
  `Some`-for-a-reference/`None`-for-a-literal shape `LocationRef.id`
  already uses for `ref://`.
- `ContractSource.resolve(raw, session)` is what `InvaractSparkSessionExtension`
  and any caller of `ContractEnforcementRule.forContract` should call
  instead of `ContractParser.parseFile` directly: an ordinary path goes
  straight to `ContractParser.parseFile` (unchanged), a `registry://`
  reference is fetched from the registry named by a new
  `spark.invaract.registryUrl` conf key.
- **Deliberately no compile-time dependency on `registry-client`** — a
  contract registry is optional, opt-in infrastructure a platform team
  may never deploy, following `notification-kafka`'s precedent (opt-in,
  not part of this module's own dependency footprint) rather than
  `fingerprint`'s (bundled unconditionally, since fingerprinting is core).
  The real `HttpContractRegistryClient` implementation is resolved
  reflectively by class name (`spark.invaract.registryClientClass`,
  defaulting to `registry-client`'s own class), the same "class name in
  config, public no-arg constructor, loaded once" mechanism
  `notification.NotificationSinkFactory` already establishes for
  `NotificationSink` — the one difference is there is no shared trait to
  cast to here (that would itself be a compile-time dependency), so the
  two methods actually needed (`configure`, `get`/`getLatest`) are
  found and invoked via plain `java.lang.reflect.Method` instead of a
  virtual call. The class is loaded without being initialised and is
  constructed only after it is shown to have those methods (and a
  `Contract` return type), so naming an unrelated class on the classpath
  runs none of its code. Their return type, `com.invaract.contract.Contract`, is a
  safe direct cast either way, since `contract` is already a real
  dependency of both this module and `registry-client`.
- A job that never sets `spark.invaract.registryUrl` or uses a
  `registry://` reference never touches any of this, and
  `registry-client`'s jar doesn't even need to be on the classpath — the
  same "using it changes nothing for jobs that don't" guarantee
  `notification-kafka` already gives.

Satisfying CLAUDE.md's External Attachability Requirement the same way
`ref://`/`locationMap` already do — a platform team points *any* job that
already installs `InvaractSparkSessionExtension` at a registry-hosted
contract purely via `spark-submit --conf`, no change to that job's
source:

```
spark-submit \
  --conf spark.sql.extensions=com.invaract.sparkadapter.InvaractSparkSessionExtension \
  --conf spark.invaract.contract=registry://customer_orders@2.1.0 \
  --conf spark.invaract.registryUrl=https://registry.corp.internal \
  --jars invaract-spark-adapter-*.jar,invaract-registry-client-*.jar \
  my-job.jar
```

The explicit-code path needs no new spark-adapter API at all: a job's own
code can call `registry-client` directly
(`client.getLatest("customer_orders")`) to obtain a real `Contract`, then
hand it to the existing `ContractEnforcementRule.forContract(contract)`
overload exactly as it always could — the same way
`ContractLocationResolution.resolve(...)`'s own explicit-code path
produces a `Contract` and hands it to that same existing overload, with
no dedicated "resolver" overload needed there either.

See docs/CONTRACT_REGISTRY.md for the full design (the REST wire
protocol, the registry server's storage/concurrency contract, and why the
server lives in a separate repo) and `dev/registry-demo` for the
conf-driven path proven against a real Spark job.

## DML rule verification

Every check above (`StructuralVerifier`, and `ContractEnforcementRule`'s
row-level-DML structural checks — target location/schema, MERGE's source
as an input) verifies the *shape* of what's written. It has never checked
a contract's `rules` — recorded by `contract` since Phase 1a, never
interpreted (see docs/CONTRACT_MODEL.md's "What Phase 1 Does *Not* Do
Yet"). `RuleVerifier`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/RuleVerifier.scala`)
closes the first slice of that gap: the three DML rule types
`ContractRule.interpret` decodes (see docs/CONTRACT_MODEL.md's
"Interpreted rules") — `merge_condition`, `forbid_unconditional_delete`,
`allowed_update_columns` — checked against a real Spark MERGE/UPDATE/
DELETE.

**Extraction is a separate, parallel path from `WriteCommandSupport`, not
a change to it.** `RowMutationSupport`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/RowMutationSupport.scala`)
matches the exact same Delta `UpdateCommand`/`DeleteCommand`/
`MergeIntoCommand` classes (plus DSv2's plain `DeleteFromTable`)
`WriteCommandSupport.deltaRowLevelDml`/`deleteFromTable` already
recognize, but extracts a different fact: `ir.RowMutation`, not
`WriteCommandInfo`. This was a deliberate design choice, not an
oversight — adding a field to `WriteCommandInfo` (or to `ir.Write`
itself) to carry this would have been a binary-incompatible change to an
already-published case class constructor; a second, independent
extractor is the MiMa-safe way to add a new fact these commands carry,
mirroring `StateChangingCallSupport`'s existing relationship to
`WriteCommandSupport`.

**What's extracted, confirmed empirically, not assumed:**

- **MERGE's `ON` condition** (`MergeIntoCommand.condition()`, a plain
  `Expression`, always present) — translated via a new
  `SparkPlanAdapter.translateExprStandalone` entry point (a throwaway
  `Translator` instance; the only public/package-private way another file
  in this module can reach `Translator.translateExpr`, which is otherwise
  `private` to `SparkPlanAdapter`'s object body, not just
  `private[sparkadapter]`).
- **UPDATE's assigned columns.** `UpdateCommand.updateExpressions()` is
  always aligned 1:1 with `target.output` — confirmed by reading Delta
  3.2.0's own source
  (`PreprocessTableUpdate.toCommand`/`UpdateExpressionsSupport.generateUpdateExpressions`),
  not assumed: a column the SQL `SET` clause doesn't mention gets back
  its *original* `target.output` attribute (Delta's own `defaultExpr`
  fallback) as that column's entry. So `updatedColumns` is exactly the
  columns where `updateExpressions(i)` is not `semanticEquals` to
  `target.output(i)` — genuinely changed, not Delta's own passthrough.
- **Whether a DELETE is unconditional.** Delta's `DeleteCommand.condition()`
  is `Option[Expression]` (`None` = unconditional). DSv2's plain
  `DeleteFromTable.condition` is different — confirmed via Spark 3.5.1's
  own parser (`AstBuilder.visitDeleteFromTable`): a bare `DELETE FROM t`
  with no `WHERE` sets `condition` to `Literal.TrueLiteral`, never `None`.
  `RowMutationSupport.deleteScopeOf` normalizes both into the same
  `DeleteScope`. A predicate that is true for every row (`WHERE 1 = 1`)
  stays `DeleteScope.Conditional`: that is what the statement says, and what
  its fingerprint records. `RuleVerifier` refuses it all the same, deciding
  from the predicate's constants (`verification-core`'s `AlwaysTrue`, which
  only says so when certain).

**Iceberg (and any DSv2 `SupportsRowLevelOperations` connector) is now
covered too, for two of the three rules unconditionally and the third
for its common case.** `WriteCommandSupport.dsv2RowLevelWrite`'s
`ReplaceData`/`WriteDelta` nodes are Spark's own *rewritten* form of the
operation, not the original command — a first pass judged them not to
carry a clean fact to extract and deferred this deliberately (see
ROADMAP.md's "Full semantic DML verification" item's history). A real
investigation (a throwaway probe against a live Iceberg 1.11.0 session,
since deleted, plus reading Spark 3.5.1's
`RewriteDeleteFromTable`/`RewriteUpdateTable`/`RewriteMergeIntoTable`
source) found it was more extractable than assumed:

- **`RowLevelWrite.condition`** (present on both `ReplaceData` and
  `WriteDelta`, copy-on-write and merge-on-read alike) is, per Spark's
  own rewrite rules, exactly the original predicate — a MERGE's `ON`
  clause, or a DELETE/UPDATE's `WHERE` clause (`Literal.TrueLiteral` if
  absent). No reflection needed, unlike Delta: `RowLevelWrite`/
  `ReplaceData`/`WriteDelta`/`RowLevelOperation` are real, stable, public
  Spark connector-API types.
- **`RowLevelWrite.operation.command()`** (`org.apache.spark.sql.connector.write.RowLevelOperation.Command`)
  reliably reports which of MERGE/UPDATE/DELETE a plan represents,
  confirmed against real captured plans for all three, both write
  strategies — this is what lets `merge_condition`/
  `forbid_unconditional_delete` be checked identically to Delta's, and is
  also what makes the UPDATE gap below precise rather than a guess.
- **UPDATE's assigned columns are extractable for copy-on-write
  (`ReplaceData`) only.** Its rewritten `query` is a `Project` where
  *every* target column is wrapped `Alias(If(matchCondition, assignedExpr,
  originalAttr), name)` — confirmed empirically: an untouched column
  produces `if (cond) id else id AS id` (the identical attribute on both
  branches), a genuinely reassigned one `if (cond) (doubled + 1) else
  doubled AS doubled`. So a column changed iff its `If`'s two branches
  aren't semantically equal (`RowMutationSupport.updatedColumnsOfReplaceData`).
  Merge-on-read's `WriteDelta` rewrites UPDATE to a structurally
  different `Expand`-based plan (one row-operation-tagged output row per
  insert/delete, confirmed via the same probe) with no equivalent
  per-column pairing — deliberately not attempted, see the fail-closed
  behavior below for what happens instead of silently reporting zero
  changed columns.

**Recognized-but-unextractable is not the same as inapplicable — fail
closed, don't silently skip.** `RowMutationSupport.classify` returns one
of three things: `None` (`plan` isn't row-level DML at all — most
writes; a DML rule is simply inapplicable, same as before), `Some(Extracted(kind,
mutation))` (recognized and successfully extracted — the normal path,
above), or `Some(Unverifiable(kind))` — genuinely `kind`-shaped DML (a
real MERGE/UPDATE/DELETE) that this module could not extract facts for.
Two concrete cases reach `Unverifiable` today: a future Delta version
renaming a reflected method (this already fell through to the general
`UnverifiableWrite` fail-closed policy for the *write as a whole*; now
distinguished for rule-checking specifically), and Iceberg's
merge-on-read UPDATE, above. Before this existed, a contract's
`allowed_update_columns` rule against a merge-on-read UPDATE would
execute, report no violation, and provide no protection — the exact
silent gap this closes. `ContractEnforcementRule.verifyOrThrow` checks
`RuleVerifier.appliesTo(rule, kind)` before treating an `Unverifiable`
classification as a problem, so an operation kind the active contract
declares no rule for still passes normally — a merge-on-read UPDATE
under a contract that only declares `forbid_unconditional_delete` isn't
spuriously rejected. `RuleVerifier.anyRuleAppliesTo` generalizes this
across both built-in and custom rule types (see "Custom rule types"
below) — a single fail-closed decision point, rather than one path for
`InterpretedRule` and a second for a reflectively-resolved
`CustomRuleVerifier`. The new `RULE_UNVERIFIABLE_DML` violation type gets
the same abort-before-any-data-is-written treatment as every other
violation.

**Each rule only constrains the DML shape it names.** A `merge_condition`
rule is silently inapplicable (not violated) to a mutation with no match
condition; `forbid_unconditional_delete` to one with no delete;
`allowed_update_columns` to one that updates no columns — the same
"declared but not every check is always relevant" relationship
`StructuralVerifier`'s own `VerificationOptions` toggles have. This is
distinct from `Unverifiable` above: `Extracted(kind, mutation)` with a
kind-mismatched rule is *inapplicable* (nothing to check); `Unverifiable`
with a kind-matched rule is a real gap that fails closed.

**Wired into `ContractEnforcementRule.verifyOrThrow` alongside, not
instead of, `StructuralVerifier`.** In the `ir.Write` branch,
`RowMutationSupport.classify(plan)` is `None` for every write shape that
isn't row-level DML — a no-op for the vast majority of writes a contract
governs — `Extracted` feeds `RuleVerifier.verify`, and `Unverifiable`
feeds the `appliesTo` check above. Either way, any resulting violations
are appended to `StructuralVerifier`'s before the combined pass/fail
decision, so a rule violation (or an unverifiable one) gets the exact
same abort-before-any-data-is-written guarantee and four-part
`explain()` treatment every other violation type gets.

**Live-tested against real Delta and real Iceberg (both copy-on-write and
merge-on-read), PASS and FAIL, per rule type**
(`ContractEnforcementRuleSpec`, `IcebergConnectorSpec`): a MERGE matching
on the declared column executes normally, one missing a declared column
is aborted before touching the table; a filtered DELETE executes
normally, an unconditional one is aborted; a copy-on-write UPDATE
assigning only allowed columns executes normally, one assigning a
disallowed column is aborted; a merge-on-read UPDATE under an
`allowed_update_columns` rule is aborted with `RULE_UNVERIFIABLE_DML`
(and, distinctly, executes normally when no such rule is declared —
proving the fail-closed check doesn't over-reject). Every FAIL case
asserts the target table's rows are byte-identical before and after the
aborted attempt, the same discipline every other enforcement test in
this file uses. `RuleVerifierSpec` covers the pure-Scala logic directly
(no Spark session needed, since `RowMutation`/`ContractRule` are both
plain data) — every rule type's inapplicable case, PASS, and FAIL, an
unrecognized/malformed rule contributing no violations, and
`RuleVerifier.appliesTo`'s kind-matching truth table.

**`merge_condition` checks genuine equality pairing, not just "the column
is referenced somewhere."** The first version of this check
(`RuleVerifier.checkMergeCondition`) only confirmed each declared column
appeared *anywhere* in the MERGE's `ON` condition — a real gap, since a
range check (`t.customer_id > 0`), a literal comparison (`t.customer_id =
'ACME'`), or an `OR` branch (`t.id = s.id OR t.region = s.region`, which
only requires *one* side to hold) all reference a column without the
MERGE actually matching target against source on it. `RuleVerifier.equalityPairedColumns(expr)`
closes this: it recursively flattens top-level `&&` conjuncts (Catalyst's
own `And.symbol`, confirmed via `SparkPlanAdapter.translateExpr`'s
`BinaryOperator` case — not the SQL keyword `"AND"`) and only counts a
column as matched if it's a bare operand of a top-level `=`/`<=>`
(null-safe equality) comparison against another bare column reference —
`t.customer_id = s.customer_id`, or even `t.customer_id = s.cust_id`
(the declared name only has to appear on *one* side, since a contract
could reasonably be authored against either the target's or the source's
naming). An extra, non-equality conjunct beyond the declared columns
(an additional partition-pruning predicate, say) is still tolerated, not
flagged — checking more than required was never the failure this rule
guards against.

**`equalityPairedColumns` is De Morgan-/`NOT`-aware, not limited to a flat
`AND` of bare equalities.** The original version only descended into
top-level `AND`s — a condition written as `NOT (t.id != s.id)`, logically
identical to `t.id = s.id`, was wrongly rejected as not establishing a
pairing at all. This matters in practice, not just in theory: SQL's `!=`
itself always arrives at this layer as `Not(EqualTo(...))` — Catalyst has
no native "not equal" comparison node (confirmed via
`SparkPlanAdapter.translateExpr`'s `Not`/`BinaryComparison` cases) — so a
`NOT` wrapping one is ordinary territory, not an exotic edge case.
`RuleVerifier.requiredEqualities(expr, negated)` replaces the old flat
walk with a polarity-carrying one: `NOT(x)` flips polarity and recurses
(so a doubly-negated condition resolves back to its un-negated reading
with no separate special case needed), and `AND`/`OR` swap which one
"wins" depending on polarity, per De Morgan's laws (asserted-false `AND`
behaves like asserted-true `OR` — "one side failed, not which, so nothing
is guaranteed" — and vice versa). `CASE WHEN` still never establishes a
pairing under either polarity, since the equality it contains only holds
conditionally, on some rows — the same "not a required condition"
problem the plain-`OR` case already guarded against, not a gap this
change needed to close.

**`requiredEqualities` distinguishes target- from source-side
qualifiers.** The original version counted `t.customer_id = t.region` (a
same-side comparison — a copy-paste bug like `ON t.customer_id =
t.customer_id`, which always holds since it matches every row against
itself) as establishing a pairing, purely because it looked at column
*names*, not which side each operand came from. `RuleVerifier.
isCrossSideMatch(a, b)` closes this: a MERGE's `ON` clause only ever
involves exactly two relations — target and source — so requiring the two
operands' `ColumnRef.qualifier`s to be both known and *different* is
sufficient to prove they're genuinely on opposite sides, without needing
to separately determine which qualifier is target and which is source
(there's no third relation a third distinct qualifier could belong to).
When either qualifier is unknown — a real but rare case, since MERGE
syntax practically always requires resolved target/source columns to be
qualified (an unqualified same-named column from either side would itself
be an ambiguous reference Spark rejects at analysis time) — the check
stays permissive rather than introduce a new false negative for a
condition this module can't be sure about. Confirmed against a real Delta
session (`ContractEnforcementRuleSpec`'s "a MERGE INTO whose ON condition
compares a target column to ITSELF" test): `ON t.id = t.id` is now
correctly aborted where it previously wrongly executed.

### Custom rule types (`CustomRuleVerifier`)

The three built-in DML rule types above are deliberately closed — but an
organization's own DML governance vocabulary isn't limited to them.
`Contract` carries an eighth field, `customRuleTypes: Map[String, String]`
(`com.invaract.contract.Contract` — see docs/CONTRACT_MODEL.md's "Custom
rule types"), mapping a `ContractRule.ruleType` to the fully-qualified
class name of a `CustomRuleVerifier` implementation:

```scala
trait CustomRuleVerifier {
  def appliesTo(kind: MutationKind): Boolean
  def verify(rule: ContractRule, mutation: RowMutation): List[Violation]
}
```

`CustomRuleVerifierFactory` resolves it reflectively — `Class.forName`, a
public no-arg constructor, one instance cached and reused across every
rule/mutation that names it — the identical "class name in config, loaded
once" mechanism `NotificationSinkFactory` established for a
`NotificationSink`'s `sink.class` and `contract`'s own
`CustomPolicyEvaluatorFactory` established for organizational policy's
`CustomPolicyEvaluator` (see docs/CONTRACT_MODEL.md's "Custom policy
types"). It's reimplemented here rather than shared with
`CustomPolicyEvaluatorFactory`, deliberately: `CustomRuleVerifier` returns
this module's own `Violation` type and is checked against a real
`ir.RowMutation` extracted from a live Spark plan, both of which are
`spark-adapter`-only concerns `contract` can't depend on (the
`contract` → `ir` → `spark-adapter` dependency runs one way — see
CLAUDE.md's "Module dependency direction"). This is what turns "add a DML
rule type" from "change Invaract's own source, cut a release, wait for
it" into "write and deploy a small jar" — see CLAUDE.md's "External
Attachability Requirement": a platform team points `--jars` at their own
verifier jar alongside the engine's, with zero change to any governed
job's own source, the contract document itself (`customRuleTypes` +
`rules`) being the only thing that changes.

`MutationKind` (`Merge`/`Update`/`Delete`) is the public,
third-party-facing counterpart to `RowMutationSupport.Kind`
(`private[sparkadapter]`, paired with connector-specific extraction
machinery no plugin author needs to see) — `RuleVerifier` translates
between the two at the boundary, so a `CustomRuleVerifier`'s own
`appliesTo`/`verify` never see connector-specific types.

There is nothing special about a *built-in* type's dispatch mechanism —
`RuleVerifier.resolveVerifier` looks `ruleType` up in `builtinVerifiers`
(a `Map[String, CustomRuleVerifier]` covering `merge_condition`/
`forbid_unconditional_delete`/`allowed_update_columns`, each an ordinary
`CustomRuleVerifier` wrapping the same built-in check logic this document
already describes above) before ever consulting `customRuleTypes`. This
is why a `customRuleTypes` key that collides with a built-in type is
inert; the built-in lookup always wins, the same "still evaluates
correctly, just not the way you might expect" treatment organizational
policy's identically-shaped collision gets (`ContractValidator` warns on
this, not errors — see docs/CONTRACT_MODEL.md's "Custom rule types").
`RuleVerifier.verify`/`anyRuleAppliesTo` both dispatch through
`resolveVerifier`, so a custom rule type participates in the same
fail-closed `Unverifiable` handling a built-in one does automatically,
with no extra wiring on the plugin author's part.

Two different failure modes get two different treatments, deliberately
asymmetric — the same split organizational policy's `customPolicyTypes`
already makes:

- **A misconfigured `customRuleTypes` entry** (a typo'd class name, a
  class with no public no-arg constructor, a class that doesn't implement
  `CustomRuleVerifier`) never throws out of `RuleVerifier` —
  `resolveVerifier` stays total/safe, treating an unresolvable entry the
  same as any other malformed or unrecognized rule type: no violation
  produced, not a thrown exception. `ContractEnforcementRule.requireValidContract`
  is where this becomes a visible, loud rejection instead: it eagerly
  resolves every `customRuleTypes` entry (via `CustomRuleVerifierFactory.tryResolve`)
  at the same moment it already runs `ContractValidator.validate`, before
  any write is checked — `ContractValidator` itself can only validate the
  entry's *shape* (empty key/class name, a collision with a built-in
  `RuleType`), since it lives in `contract`, which can't depend on
  `CustomRuleVerifier` at all; actually resolving the named class can only
  happen here, in `spark-adapter`.
- **An exception from a custom verifier's own `verify()` call** (a bug in
  the implementation itself, not a configuration problem) propagates, on
  purpose — fail-closed, the same principle behind every other "reject
  rather than silently pass" decision in this codebase. A broken custom
  check must not quietly pass every mutation it was supposed to be
  checking.

**Mutation testing.** `MutationKind`/`CustomRuleVerifier` are pure
data/interface declarations with no branching logic to mutate.
`CustomRuleVerifierFactory`'s reflection/caching logic and `RuleVerifier`'s
dispatch (`resolveVerifier`, `toMutationKind`, the unified `verify`/
`anyRuleAppliesTo`) are both covered directly — `CustomRuleVerifierFactoryTest`
mirrors `CustomPolicyEvaluatorFactoryTest`'s coverage exactly (successful
resolution, caching, each of the three failure shapes, `tryResolve` never
throwing); `RuleVerifierSpec` covers custom dispatch, the built-in-always-
wins collision, an unresolvable entry's silent inertness, and a custom
verifier's exception propagating, alongside its existing built-in-rule
coverage. `ContractEnforcementRuleCustomRuleTypesSpec` is the real,
`local[*]` Delta end-to-end proof: a live UPDATE blocked by a reflectively-
resolved `CustomRuleVerifier`, and a contract naming an unresolvable class
rejected before touching the table — the same "real fixture, not a mock"
discipline every other plugin mechanism in this codebase is held to.

## Testing

**Cross-platform assertions — a real CI failure, not a hypothetical.**
CI's OS matrix includes `windows-latest`, and this module's development
environment is Linux-only, so a Windows-specific bug in a new test is
invisible locally no matter how thoroughly it's rerun — it can only be
caught by actually reading a failed Windows CI run. Two real patterns
have caused this:

- **Never assert `location.contains(nativePath)`** where `nativePath`
  came from `java.nio.file.Path.toString()`. On Windows that's
  backslash-separated (`C:\Users\...\x`), but Spark always normalizes a
  resolved storage location into a forward-slash `file:` URI regardless
  of platform — the assertion can never match. Assert on the filename
  only (`location.contains("sample.csv")`), the convention every
  location assertion in `SparkPlanAdapterSpec` follows.
- **Never interpolate a native path directly into a SQL string literal**
  (`s"...LOCATION '$path'"`). A Windows path's backslashes collide with
  SQL string-literal escaping and can silently mangle the path into
  something Hadoop then rejects. Normalize with `path.replace('\\', '/')`
  first — Spark/Hadoop accept forward-slash paths on Windows too, so
  this is always safe, not a Windows-only branch.

```bash
cd spark-adapter
sbt test
```

389+ tests against a real `local[*]` `SparkSession` (no mocked plans) as
of this writing — the grand total moves with every connector added, so
run `sbt test` for the current figure rather than trusting a number
frozen in prose:

- **`SparkPlanAdapterSpec`** (28) — a bare read, the worked example,
  filter+`Cast`, self-join alias disambiguation, union, window, a
  registered UDF (including Spark's own null-check `Conditional`
  rewrite) and a DataFrame-API UDF (including an implicit argument
  `Cast`), an unsupported construct, `Sort`, every `JoinType`, a
  multi-way join chain, `COUNT`/`AVG`/`MIN`/`MAX`/`COUNT(DISTINCT ...)`,
  a multi-argument aggregate, `CASE WHEN` as an explicit `Conditional`
  and `IS NULL` via the generic fallback, `.limit(n)` as an explicit
  `Limit` node, `.distinct()`, `.repartition()`/`.coalesce()`,
  format-agnosticism across CSV/JSON/Parquet, a real H2 JDBC read, and a
  full write (format + save mode) captured end-to-end through
  `SparkAdapterListener`.
- **`ExpressionTranslationSpec`** (17) — literal types (integer, long,
  double, float, string, boolean, decimal, date, null) with exact
  structural assertions; arithmetic operators (`+`/`-`/`*`/`/`/`%`/unary
  negation) as `Arithmetic`; `AND`/`OR`/`NOT` as `BooleanExpr`; a deeply
  nested arithmetic/comparison/boolean expression preserving every level;
  common built-in and nested functions; multiple chained filter/project
  transformations, asserted by exact plan shape; a join condition over
  multiple columns; two ambiguous same-named columns from different
  relations remaining distinguishable by qualifier post-join, including
  through `Lineage.trace`; a left outer join's condition and both
  relations; duplicate output names preserved as distinct entries; an
  alias over a derived expression vs. a pure rename; multiple references
  to the same input column resolving to structurally-equal `ColumnRef`s;
  and multiple aggregates sharing one grouping key.
- **`StructuralVerifierSpec`** (22) — the real demo pipeline passing its
  own contract; every violation type (`MISSING_INPUT`, `UNDECLARED_INPUT`,
  `MISSING_OUTPUT`, `OUTPUT_LOCATION_MISMATCH`, `MISSING_OUTPUT_FIELD`,
  `UNDECLARED_OUTPUT_COLUMN`, `OUTPUT_FIELD_TYPE_MISMATCH`,
  `OUTPUT_FIELD_NULLABILITY_MISMATCH`, `OUTPUT_FORMAT_MISMATCH`,
  `OUTPUT_SAVE_MODE_MISMATCH`, and the input-side equivalents) firing
  correctly; the golden `UNDECLARED_OUTPUT_COLUMN`/`"country"` example; the
  relative-vs-absolute location matching, checked against Spark's real
  reported paths; multi-input `MISSING_INPUT`/`UNDECLARED_INPUT` checked
  independently rather than requiring universal agreement; an absent
  optional field producing no violation; and violation
  messages/remediations naming the correct side.
- **`ContractEnforcementRuleSpec`** (this list of counts predates most of
  the connector work below and is stale on the total — see each
  connector's own doc, e.g. docs/connectors/delta.md, for what's actually
  covered today) — PASS executes and creates output; FAIL aborts before
  any data is written; the explanation contains all four required
  sections; the same violation produces byte-identical explanations
  across repeated attempts; non-write queries never trigger verification
  even under an always-failing contract; `VerificationOptions` thread
  through the enforcement path; `forContract`'s public entry point works
  directly; `explain` pluralizes the violation count and marks optional
  fields distinctly; and, per rule type (`merge_condition`/
  `forbid_unconditional_delete`/`allowed_update_columns`), a real PASS and
  a real FAIL against a live Delta session — see "DML rule verification"
  above.
- **`SparkPlanAdapterFuzzSpec`** (1 property, ~200 generated cases per run)
  — random chains of the operations `SparkPlanAdapterSpec` tests
  individually (filter, recomputed columns, sort, aggregate, self-join,
  union, distinct, limit, repartition/coalesce, CASE WHEN), composed in
  random order and depth, asserting `translate`/`render`/`trace` never
  throw and any `UnknownPlan` node carries a `Diagnostic`. See *Property-
  based fuzzing* below.

### Property-based fuzzing

`SparkPlanAdapterFuzzSpec` (`spark-adapter/src/test/scala/.../SparkPlanAdapterFuzzSpec.scala`)
exists because example-based tests only prove the adapter handles the
examples someone thought to write. The class doc's "never throws" promise
is a claim about *every* plan the adapter might ever see, not just the ~20
hand-picked ones in `SparkPlanAdapterSpec` — and those only ever exercise
one construct at a time, never combinations or nesting.

The spec defines a small `Step` ADT (`FilterStep`, `RecomputeValueStep`,
`SortStep`, `AggregateStep`, `SelfJoinStep`, `UnionSelfStep`,
`DistinctStep`, `LimitStep`, `RepartitionStep`, `CaseWhenStep`) and a
ScalaCheck generator that produces random chains of 1-6 steps. Every step
is designed to preserve a fixed canonical schema
(`id: Int, value: Int, name: String, active: Boolean`) — including
`AggregateStep` (which groups by `id` and re-selects the aggregate back
into `value`) and `SelfJoinStep` (which joins the frame against itself and
re-projects the left side back down to the four canonical columns). That
means the generator never has to track a live schema to decide what's
valid at each step — any sequence of steps composes into a real, resolvable
Spark query — so the randomness lands entirely on plan *shape and depth*,
which is exactly what the hand-written spec doesn't cover.

Each generated case builds the chain against a real `local[*]` session,
takes `.queryExecution.analyzed` (cheap — analysis only, no job ever
executes), and asserts `SparkPlanAdapter.translate`/`PlanPrinter.render`/
`Lineage.trace` all complete without throwing, and that any `UnknownPlan`
node in the result is paired with a `Diagnostic` (the pairing the class
doc promises). ~200 cases run in a few seconds inside the existing forked
test JVM.

This is validated to actually catch bugs, not just pass by construction:
during development, `translateJoinType`'s `Inner` case was temporarily
changed to throw, and the fuzz spec failed on its very first generated
case — a single-step `List(SelfJoinStep)` chain — with the full analyzed
Catalyst plan and exception in the failure message, enough to reproduce
and fix without needing ScalaCheck's shrinking (which isn't used here,
since `forAll` is called with an explicit `Gen` rather than an `Arbitrary`
instance).

### Mutation testing

Property-based fuzzing (above) answers "does the adapter ever throw?" — a
different, complementary question is "do the tests that pass actually
verify correct behavior, or just execute the code?" [Stryker4s](https://github.com/stryker-mutator/stryker4s)
answers that: it generates small deliberate bugs ("mutants") in a source
file — flip a `==` to `!=`, an `&&` to `||`, `.exists` to `.forall`, delete
a string literal — recompiles, and reruns the real test suite against each
one. A test failing means the mutant is *killed* (good — something
verifies that logic); every test still passing means it *survived*, which
100% line coverage cannot detect.

`build.sbt`'s `strykerMutate` setting scopes this to the whole module
(`src/main/scala/**/*.scala`); `strykerThresholdsBreak` gates it at 70% —
`sbt stryker` exits non-zero below that, which is what makes CI's
mutation jobs (`.github/workflows/mutation.yml`) fail. Both
settings live in `build.sbt`, not `stryker4s.conf`: that config file's
equivalent `mutate`/`thresholds` keys were observed not to take effect
with this sbt/plugin version combination. Run it locally with:

```bash
cd spark-adapter
sbt stryker
# HTML report: target/stryker4s-report/<timestamp>/index.html
```

An initial run scoped to just `StructuralVerifier.scala` scored 50.0%.
Widening to the whole module (`SparkPlanAdapter.scala` and
`ContractEnforcementRule.scala` too) dropped that to **44.79%** — more
files, more untested surface. Adding tests for the real (non-`StringLiteral`)
survivors brought it to **57.06%** (93/177 mutants killed):

- **`exists`/`forall` swaps in the input-matching predicates**
  (`StructuralVerifier.scala:143` and `:157`, the `MISSING_INPUT` and
  `UNDECLARED_INPUT` checks) — fixed with a test declaring two inputs and
  reading two locations that overlap on only one, which is the minimum
  shape where the two quantifiers actually disagree.
- **`field.required` forced to always `true`** (`StructuralVerifier.scala:296`,
  inside `checkSchema`) — fixed with a contract declaring one required and
  one optional field, both absent from the actual schema; only the
  required one may produce a violation.
- **`contextPrefix == "INPUT"` selecting the wrong violation-type/wording
  pair** (`StructuralVerifier.scala:291`) — fixed with a test asserting
  the `datasetNoun` text ("input"/"output") that only that branch controls.
- **Violation-count pluralization and the optional-field marker**
  (`ContractEnforcementRule.scala:121` and `:136`, inside `explain`) —
  `explain` is `private[sparkadapter]`, so these were killed by calling it
  directly with a synthetic one- and two-violation `VerificationResult`,
  no real Spark write needed.

At that point what remained (84/177 undetected) was 79 `StringLiteral`
mutants on message/remediation/type-name text plus the same five real,
already-investigated gaps in `SparkPlanAdapter.scala` (below). Every
`StringLiteral` survivor sits on human-readable text — a test that pins
the exact wording of an error message or the exact spelling of a type
name doesn't verify behavior, it verifies prose, and tends to be the
first assertion a future refactor breaks for no functional reason. Rather
than writing ~79 of those brittle exact-match tests (or leaving the
module's real coverage permanently capped by a mutator category nobody
intends to chase), `build.sbt` now sets
`strykerExcludedMutations := Seq("StringLiteral")`: Stryker4s never
generates that category for this module, so the score reflects only
mutants that change actual behavior — equality/conditional/boolean
logic, method calls, arithmetic, collection operations. This is the same
`StringLiteral`-on-message-text exception CLAUDE.md's "Mutation Testing
Requirement" already names as acceptable to leave undetected with a
documented reason; excluding it here just makes that call explicit and
repo-wide instead of an ad hoc per-PR judgment.

With that exclusion, the module scores **91.94%** (of total) / **93.44%**
(of covered code) — 57/61 mutants killed (numbers as of the
"Write command recognition: a single registry" refactor above; unchanged
in kind, if not exact count, since the initial 91.53%/93.1%/54-59
baseline — the `WriteCommandSupport` extraction itself was fully covered,
and the one genuinely new gap it introduced (`SparkAdapterListener`'s
`isDefinedAt` check surviving an "always capture" mutant — no existing
test asserted the *negative* case, only ever "a write is captured") was
closed with a new test rather than left, so the same five pre-existing
gaps still account for 100% of what's undetected). The five that remain
undetected are the same gaps investigated (not ignored) during the push
to 57.06%, and still hold, just relocated by the refactor — three stayed
in `SparkPlanAdapter.scala` (the code that moved to `WriteCommandSupport.scala`
was the write-shape translation, not these three), two moved into
`WriteCommandSupport.scala` along with `unwrapWriteWrapper`:

- **`JDBCRelation`-guard's near-equivalent always-true mutant**
  (`SparkPlanAdapter.scala:168`) — the `Try`/`toOption` fallback this
  guard feeds absorbs either outcome, so there's no test that could
  distinguish true divergence in behavior from equivalence here.
- **`lr.catalogTable.isEmpty`, the `LogicalRelation` fallback's final
  catch-all branch** (`SparkPlanAdapter.scala:319`) — previously
  attributed to "no Hive metastore available to exercise it"; re-checked
  against a real Hive-enabled session once "Hive support" (above) added
  one, and it's still `NoCoverage`, for a different and more precise
  reason now confirmed rather than assumed: a genuine Hive-native table
  read never reaches this branch at all — it takes the dedicated
  `HiveTableRelation` case instead (`HiveTableRelation` is its own
  top-level `LeafNode`, not `LogicalRelation`-wrapped). This branch is
  for some *other*, non-`HadoopFsRelation`/non-`JDBCRelation`/non-Hive
  `BaseRelation` wrapped in a `LogicalRelation` with no populated
  `catalogTable` — no such relation kind is exercised anywhere in this
  module's test suite, Hive included.
- **`unwrapWriteWrapper`'s no-wrapper branch**
  (`WriteCommandSupport.scala:155`, two mutants) — Spark 3.4+ always
  inserts the `WriteFiles` wrapper this adapter targets, so the "no
  wrapper present" branch has no reachable real-world trigger under the
  pinned Spark 3.5.1.

Note also that Stryker4s's per-mutant reruns use coverage-based test
selection (only tests observed to execute a mutated line are rerun for
that mutant) — occasionally this can make a mutant "Survive" that the full
suite would actually catch, purely because of how coverage was mapped.
Treat "Survived" as a strong lead to investigate, not an automatic
verdict.

This module's whole-module score (91.94%) now clears the same 70% bar
CLAUDE.md's "Mutation Testing Requirement" sets for new/changed code —
the two are no longer at different levels, though the whole-module number
is what the nightly run and a release are held to, and the per-PR
incremental check (below) is the mechanism that actually enforces the
new-code bar.

#### Mutation testing: the Parquet streaming-sink fix

`WriteCommandSupport.scala` rescoped after the Parquet connector pass's
`FileStreamSink` fix (see "Parquet support" above): **80.0%** (24/30
non-excluded mutants killed). Every survivor investigated by hand, not
just cited by percentage:

- **4 pre-existing, untouched by this pass**: `unwrapWriteWrapper`'s
  already-documented no-wrapper branch (two mutants — Spark 3.4+ always
  inserts the `WriteFiles` wrapper, so this branch has no reachable
  real-world trigger under the pinned version), and two guards inside
  `deltaRowLevelDml` (`catalogTable.isDefined`, which only changes
  diagnostic *message wording*, not the fallback value itself, and
  `!deltaDmlClassNames.contains(...)`) — neither touched by this pass's
  actual change.
- **1 killed**: the `EqualityOperator` (`==`→`!=`) mutant on
  `streamSinkFormatOf`'s new `FileStreamSink` guard, killed by
  `ParquetConnectorSpec`'s direct-construction test asserting
  `format = Some("parquet")`.
- **1 real survivor in the new code, confirmed genuinely equivalent, not
  left unexamined**: the same guard's `ConditionalExpression`-to-`true`
  mutant. Checked by hand: for a real `FileStreamSink` (the only sink
  this branch is ever reached for once `DeltaSink` is ruled out by the
  preceding `if`), forcing the guard to unconditionally `true` produces
  the *identical* result the real condition already does — the branch
  was already being taken. For any other sink that could theoretically
  reach this position, the reflective `fileFormat` field lookup
  (`reflectivePrivateField`) fails either way (no such field exists),
  producing `None` either way. No test — real or hypothetical — could
  ever distinguish the two, the same class of provable equivalence as
  the already-documented `JDBCRelation`-guard survivor above.

This pass's first fix attempt (special-casing `FileStreamSink` inside
`streamSinkLocationAndFormat`'s `sink.name()` guard, rather than
extending `reflectiveSinkPath`) would have added exactly this kind of
unkillable, equivalent-mutant code for no behavioral benefit — a manually
applied mutation of that guard produced no observable test failure,
which is what prompted re-diagnosing the bug's real location (see
"Parquet support" above) rather than writing a test to force a kill of
what turned out to be dead code. Removed outright rather than kept and
documented as equivalent: the correct fix needed no such guard at all.

#### Mutation testing: Hive connector support

Scoped to the three files this pass changed (`WriteCommandSupport.scala`,
`SparkPlanAdapter.scala`, `ContractEnforcementRule.scala`): **80.0%** (of
total) / **81.01%** (of covered code). `ContractEnforcementRule.scala`
has zero survivors — its new `HiveTableRelation` case in `recognizedRead`
is fully killed. Every survivor investigated by hand, not just cited by
percentage; ten predate this pass entirely (re-surfaced only because
scoping covers the whole file, not because this pass touched them):

- **9 pre-existing, untouched by this pass**: `deltaRowLevelDml`'s class-
  name guard and its `catalogTable.isDefined` diagnostic branch (×2),
  `unwrapWriteWrapper`'s no-wrapper branch (×2), `streamSinkFormatOf`'s
  `FileStreamSink` guard, and — in `SparkPlanAdapter.scala` —
  `StreamingRelation`'s path-option check, `StreamingRelationV2`'s no-
  location branch, and the `JDBCRelation` near-equivalent. All already
  documented above; none touched by this pass's actual changes.
- **1 pre-existing, but its own documented *reasoning* corrected**:
  `lr.catalogTable.isEmpty` (`SparkPlanAdapter.scala:319`, `NoCoverage`)
  was previously attributed to "no Hive metastore available to exercise
  it" — now that one exists (this pass's own test session), it's
  confirmed to still be `NoCoverage`, for the real reason: a genuine Hive
  table read never reaches this branch at all, since it takes the new
  dedicated `HiveTableRelation` case instead. This branch is for some
  *other* relation kind (non-`HadoopFsRelation`/`JDBCRelation`/Hive)
  wrapped in a `LogicalRelation` with no `catalogTable` — genuinely not
  exercised by anything in this suite. See the corrected bullet earlier
  in this section.
- **1 real, closed mutant, found then killed, not left**: `insertIntoHiveTable`'s
  `saveMode = Some(if (overwrite) "overwrite" else "append")` ternary —
  every test that reached this code exercised the `overwrite` branch
  (`INSERT OVERWRITE`, or a `.saveAsTable()` append that happens to
  default to it); nothing asserted the `append` case explicitly. Killed
  by adding a dedicated translation test for a plain `.insertInto()`
  asserting `saveMode.contains("append")`.
- **3 confirmed genuinely equivalent, same reasoning as the pre-existing
  `JDBCRelation`/`deltaRowLevelDml` guards above**: `createHiveTableAsSelect`'s,
  `insertIntoHiveTable`'s, and `insertIntoHiveDir`'s own
  `plan.getClass.getName != <expected>` type guards. Each feeds a
  `scala.util.Try { ... }.toOption` block reflectively calling methods
  that only exist on the expected class — mutating the guard to always
  proceed makes the reflection throw for any other plan (caught by
  `Try`, producing `None`, the same result the guard's own `if (...)
  None` branch already gives). No test could ever distinguish the two.
- **1 confirmed unreachable via any real Spark SQL, not just untested**:
  `insertIntoHiveDir`'s own `saveMode = Some(if (overwrite) "overwrite"
  else "append")` ternary. Unlike `InsertIntoHiveTable` (where plain
  `INSERT INTO` genuinely sets `overwrite = false`), Hive/Spark SQL's
  grammar has only one form of this statement — `INSERT OVERWRITE
  [LOCAL] DIRECTORY ...` — there is no `INSERT INTO ... DIRECTORY`
  syntax to parse `overwrite = false` from, so the `else` branch has no
  real caller to write a test against.
- **1 new, real, and left — a defensive guard genuinely unreachable in
  this environment**: `SparkPlanAdapter`'s new `htr.tableMeta.storage.locationUri.isEmpty`
  check (mirrors every other "no precise location" diagnostic guard in
  this file). Every real Hive table created via `CREATE TABLE` in a live
  session already has a resolved storage location by the time it's
  readable — the same practical unreachability `CreateDataSourceTableAsSelectCommand`'s
  and `SaveIntoDataSourceCommand`'s analogous "no location" diagnostics
  already have, just never previously exercised for Hive specifically.

Net: every survivor in code this pass actually added or changed is
either a confirmed equivalent mutant, a confirmed real gap that's now
closed, or a confirmed environment-unreachable defensive branch — none
left uninvestigated. `mimaReportBinaryIssues` is clean (no public
signature changed — the new write/read cases are additions inside
existing private matchers and one new `private[sparkadapter]` helper).

#### Mutation testing: Avro connector support

Scoped to the one file this pass changed:
`sbt stryker --mutate "src/main/scala/com/invaract/sparkadapter/WriteCommandSupport.scala"`
— **76.74%** (33/43 non-excluded mutants killed; 145 generated, 102
excluded as `StringLiteral`). Clears the 70% break threshold. All 10
survivors fall **outside** the code this pass added or changed
(`createDataSourceTableAsSelect`'s new `SessionCatalog.defaultTablePath`
fallback, lines 144–165) — confirmed by cross-referencing every
survivor's reported line number against the diff, not assumed from the
percentage alone:

- `WriteCommandSupport.scala:859` / `:923` / `:828` — `insertIntoHiveTable`/
  `insertIntoHiveDir`/`createHiveTableAsSelect`'s own class-name type
  guards, already documented as genuinely equivalent mutants in the Hive
  mutation-testing subsection above (a `scala.util.Try` reflection block
  that produces the identical `None` result whether the guard or the
  reflective call itself rejects a non-matching plan).
- `WriteCommandSupport.scala:691` (×2) — `deltaRowLevelDml`'s
  `catalogTable.isDefined` diagnostic branch, already documented above as
  a pre-existing survivor.
- `WriteCommandSupport.scala:293` — `streamSinkFormatOf`'s `FileStreamSink`
  guard, already documented above.
- `WriteCommandSupport.scala:974` (×2) — the `WriteFiles`-unwrapping
  guard in `unwrapWriteWrapper`, already documented above.
- `WriteCommandSupport.scala:680` — `deltaRowLevelDml`'s own class-name
  guard, already documented above.
- `WriteCommandSupport.scala:940` — `insertIntoHiveDir`'s `saveMode`
  ternary, already documented above as unreachable via any real Spark SQL
  grammar (no `INSERT INTO ... DIRECTORY` syntax exists to parse
  `overwrite = false` from).

None of these ten are new: every one was already investigated and
documented (as a confirmed-equivalent mutant, a pre-existing gap, or a
grammar-unreachable branch) during Hive's own mutation-testing pass
above — re-surfacing here only because this run's scope is the whole
file, not because this pass's actual change touched any of them.
**Zero real Survived/NoCoverage mutants exist in the code this pass
added** — the `createDataSourceTableAsSelect` location fix has no
uncovered branch of its own. `mimaReportBinaryIssues` is clean (no
public signature changed — the fix is entirely internal to an existing
`private[sparkadapter]` match case; `WriteCommandInfo`'s own shape is
unchanged).

#### Delta feature-by-feature confidence pass

Scoped `sbt stryker --mutate "src/main/scala/com/invaract/sparkadapter/WriteCommandSupport.scala"`
(this sub-phase's only changed file) scored **73.08%** (19/26 non-excluded
mutants killed) after the schema-evolution fix, generated-columns fix,
and the `/simplify` pass that followed (extracting `unionNewFields` and
replacing the `GeneratedColumn`/`Protocol` reflection chain with a direct
`StructField.metadata` check — see "Delta feature-by-feature confidence
pass" above). One of the two real survivors in the new generated-columns
code was killed by adding a direct-inspection test
(`WriteCommandSupport reports no diagnostic for AppendData into a Delta
table with no generated columns`, mirroring the existing path-based-DML
direct-inspection test) proving `outputSchemaWithGeneratedColumns`'s
"nothing found" branch stays silent, not just that the resulting schema
value happens to come out the same either way.

The other new-code survivor — `deltaGeneratedFields`'s
`table.getClass.getName != "...DeltaTableV2"` guard, forced to skip the
check — is the same class of near-equivalent mutant already documented
above for `SparkPlanAdapter`'s `JDBCRelation` guard: the surrounding
`Try`/`getOrElse(Seq.empty)` absorbs either outcome for any table type
this module could realistically encounter (a non-`DeltaTableV2` object
simply doesn't have an `initialSnapshot()` method, so skipping the guard
just trades one safe empty result for another reached via a caught
`NoSuchMethodException`), so there's no test that could distinguish true
behavioral divergence from equivalence without constructing an
artificial object purpose-built to defeat the guard. The remaining five
survivors (`catalogTable.isDefined` ×2, the `WriteFiles`-unwrap pair, and
`DeltaSink`'s format check) predate this sub-phase and are already
accounted for above/in ROADMAP.md.

#### Iceberg support

Scoped `sbt stryker --mutate "{WriteCommandSupport.scala,SparkPlanAdapter.scala,ContractEnforcementRule.scala,FailClosedCommands.scala}"`
(all four files this sub-phase touched) scored **80.65%** (of total) /
**81.97%** (of covered code) — 50/61 non-excluded mutants killed.

Two real survivors were in this pass's own new code, both killed rather
than left:

- **`CreateTableAsSelect`'s `cmd.ignoreIfExists` branch** (deciding
  between `saveMode = "error"`/`"ignore"`) survived forced to both `true`
  and `false` — no existing test distinguished a bare
  `.writeTo(...).create()` from `CREATE TABLE IF NOT EXISTS ... AS
  SELECT`. Killed with a new direct-inspection test capturing both real
  plan shapes and asserting `saveMode` for each
  (`IcebergConnectorSpec`'s "CreateTableAsSelect's saveMode reflects
  ignoreIfExists").
- **The new `DataSourceV2Relation` read case's no-location diagnostic
  branch** (`SparkPlanAdapter.scala`) survived because every real test
  exercising it happened to resolve a genuine location (a real Iceberg
  catalog table always does) — the mutant only diverges when the
  location is genuinely absent, a case no real Iceberg session in this
  test suite naturally produces. Killed with a directly-constructed
  minimal `Table` (implementing just `name()`/`schema()`/`capabilities()`
  — `properties()` has an empty-map default) wrapped in a real
  `DataSourceV2Relation` via `DataSourceV2Relation.create(...)`, no
  session needed at all (`SparkPlanAdapterSpec`'s "falls back to a
  DataSourceV2Relation's name() with a diagnostic when its Table reports
  no location") — the same technique that would be needed to kill
  `StreamingRelationV2`'s still-surviving analogous mutant (see below),
  left for a future pass since it predates this one.

The remaining 12 survivors all predate this sub-phase and are already
documented (here or in ROADMAP.md's earlier sub-phases):
`deltaDmlClassNames`'s guard, the `WriteFiles`-unwrap pair, `DeltaSink`'s
format check, `deltaRowLevelDml`'s `catalogTable.isDefined` diagnostic
branch ×2, `deltaGeneratedFields`'s `DeltaTableV2` guard, the
`JDBCRelation` near-equivalent, `StreamingRelationV2`'s own no-location
branch (the streaming counterpart to the batch case just fixed above —
not addressed this pass, since closing it isn't part of what Iceberg's
investigation required), `StreamingRelation`'s path-option check, the
Hive-metastore-unavailable `NoCoverage` gap, and `LogicalRelation`'s
`usedFallback` branch.

#### Incremental checking in CI

That 70%-on-new-code bar was originally a manual step (run a scoped
`sbt stryker` locally, read the report). `.github/workflows/mutation.yml`'s
`mutation-testing-ir`/`mutation-testing-spark-adapter` jobs (see "CI
mutation-testing wall-clock" below for why there are two, not one) now
automate it for every PR: a "Mutation test changed files" step diffs
against the PR's base commit
(`github.event.pull_request.base.sha`), filters to each module's changed
`src/main/scala/**/*.scala` files, and runs `sbt stryker` scoped to just
those — via a brace-expansion glob for multiple files
(`--mutate "{FileA.scala,FileB.scala}"`, confirmed to work with
Stryker4s's glob matcher) — with `--thresholds.high 90 --thresholds.low 80
--thresholds.break 70` passed on the CLI. These happen to match
`spark-adapter`'s own whole-module thresholds now (`ir`'s are higher, at
80/60/50, reflecting its higher whole-module score) — the CLI override
still exists to pin every module's incremental, changed-files-only run to
the same 70% new-code bar regardless of what each module's own
whole-module thresholds happen to be set to, without touching either
module's `build.sbt`. (`spark-adapter` is the exception: its changed files
are mutated inside the whole-module shards, under build.sbt's own 90/80/70,
the same bar — see "Sharding `spark-adapter`'s whole-module run" below.)
A module with no changed files under `src/main/scala` is skipped entirely
rather than run with an empty `--mutate` (which Stryker4s tolerates —
exits 0 reporting "0 mutant(s)" — but still pays the full test-runner
startup cost for nothing).

This is real incrementality, not Stryker4s's own feature: Stryker4s itself
has no diff/since mode (unlike StrykerJS), so this is a small CI-level
wrapper around the same `--mutate` scoping mechanism used throughout this
section, not a built-in capability. It only runs on `pull_request` events
— a bare `push` has no unambiguous "changed relative to what" to diff
against.

#### CI mutation-testing wall-clock

Two real, previously-untried levers found while investigating why CI's
mutation-testing job was taking 35-40+ minutes (an earlier session
investigated *local* `sbt test` speed — session reuse, shuffle
partitions, codegen — and found no real lever there; this is a
different, CI-specific question).

**`--concurrency` works as an explicit CLI flag** (`sbt "stryker
--concurrency 4"`), even though the equivalent `stryker4s.conf`/
`build.sbt` settings don't take effect with this plugin version (see
`spark-adapter/stryker4s.conf`'s own comment) — confirmed via the log
line changing from "Creating 2 test-runners" to "Creating 4
test-runners". Same category of quirk this repo already documented for
`--mutate`/`--thresholds`: config-file settings silently no-op, CLI
flags work. Added to every `sbt stryker` invocation in both mutation-
testing CI jobs below.

**The single `mutation-testing` job was split into two parallel jobs**
(`mutation-testing-ir`, `mutation-testing-spark-adapter`). `ir` and
`spark-adapter` are independent modules with independent test suites —
nothing about mutating one depends on the other finishing — so running
them sequentially on one runner was pure wasted wall-clock. Splitting
lets GitHub schedule them concurrently, cutting wall-clock from
`ir_time + spark_adapter_time` to roughly `max(ir_time, spark_adapter_time)`.
Since `spark-adapter` is far larger and slower (Delta + Iceberg +
everything else) and `ir` has zero Spark dependency at all (confirmed by
grepping `ir/build.sbt`), this also lets `ir`'s job skip the entire Spark
cache/download/configure sequence `spark-adapter`'s job still needs —
`ir`'s own run is now ~1-2 minutes, mostly hidden under `spark-adapter`'s
much larger cost rather than adding to it serially. `summary`'s `needs:`
list and result-check condition were updated to the two new job names.

**What this didn't change, at the time**: `spark-adapter`'s own
whole-module run was still the real bottleneck (~30-40 min) — it runs the
full test suite once per generated mutant against real Delta- and
Iceberg-backed Spark sessions, which is genuine, unavoidable work, not
overhead. The two levers above reduced wasted time around that core cost
(serialization, under-utilized cores), not the cost itself.

#### Sharding `spark-adapter`'s whole-module run

> **When the shards run.** On `mutation.yml`'s nightly run on `main` each
> shard mutates every file in its list: the whole-module run. On a pull
> request each shard mutates only the files in its list that the PR changed
> (diffed against the PR's base commit) and skips its remaining steps when
> there are none, so a PR is held to the 70% bar on exactly the files it
> changed, and the next nightly run re-checks the whole module against its
> `break` threshold. (Every other mutation-tested module follows the same
> rule with a single job.)
>
> The nightly run takes only the modules whose code, tests or build changed,
> or those of a module they are built from, since the last nightly run that
> *passed* (`.github/scripts/ci_scope.py`), so a failure is run again until
> it is fixed. Whole modules ran on every push to `main` until December 2026:
> over two weeks that was 1,033 machine-hours, 681 of them on pushes that
> changed no engine source, and the published jars waited five hours or more
> for it. A release still needs it: `release.yml` and the versioned
> `spark-v` release refuse code no nightly run has passed on.

The bottleneck named above was addressed directly by splitting
`mutation-testing-spark-adapter` itself into a matrix job (5 legs when this was first written, 10 until the engine-neutral code moved to `verification-core`, 8 now — see "Runner memory and runner loss" below)
(`.github/workflows/mutation.yml`), each leg running `sbt stryker --mutate`
scoped to a fixed subset of the module's source files (30 as of
`RoleConsistencyVerifier`, added to shard-4 — the shard smallest by line
count at the time, per this section's own "pick whichever shard is
currently smallest" convention; `PlanRuleVerifier`/`EqualityConditions`
were added to shard-3/shard-2 respectively before it)
(`strategy.matrix.include`, one entry per shard). This doesn't reduce the
underlying work — Stryker4s still reruns the full real-Spark test suite
once per mutant, exactly as before — it parallelizes it across several
runners instead of one. The shards were first hand-balanced by source line
count (not file count, since the module's files range from 50 to over
1100 lines).

**Line count turned out not to predict wall-clock.** Measured on the main
run for the PR #81 merge (Oct 2026): shard-1 66 min, shard-2 68 min,
shard-4 72 min, and the then-shard-3 **152 min** (171 mutants) — about
twice the others despite holding a similar number of lines (2800 vs
2000-2661). A mutant's cost is the number and weight of the tests that
cover it, and the verifier/checkpoint code in that shard sits on nearly
every write path in the suite. shard-3 was therefore split in two
(`StructuralVerifier` plus two small files stay in shard-3; the other five
files became shard-5). That split is itself only a line-count-balanced
first guess — no per-file timing existed when it was made — so if one
shard is still clearly the longest, re-tune it from the per-file section
of that shard's Stryker HTML report (the
`mutation-report-spark-adapter-<shard>` artifact), not from line counts.

Splitting by file, rather than by mutator category or some other axis,
composes with the existing gating story for free: build.sbt's
`strykerThresholdsBreak` (70%) still applies unmodified to each shard's
`--mutate`-scoped run (no `--thresholds` CLI override needed, unlike the
incremental check below), and because Stryker4s's mutation score is a
mutant-count-weighted average, every shard independently clearing 70% is
a *sufficient* condition for the whole module clearing 70% overall — the
module-level guarantee CLAUDE.md's "Mutation Testing Requirement"
describes still holds, just enforced per-shard instead of via one
aggregate number. It's actually a little stricter: a shard that dips
locally below 70% now fails CI even in a hypothetical case where other
shards' higher scores would have pulled a single whole-module average
back above the bar.

The changed-files incremental check (above) first moved out into its own
standalone job (`mutation-testing-spark-adapter-incremental`), on the
reasoning that it only mutates what a PR touched and so could never be the
bottleneck. That held for small PRs and failed for large ones: it diffs
against the PR's base, so it mutates every file the whole PR changed, on one
runner at `--concurrency 2`, rerunning the real-Spark suite per mutant (~9
minutes for Stryker's initial run; a mutant that hangs costs its full
~13-minute timeout, and 9 of the first 77 mutants on the three largest files
did). PR #92 (13 files) and PR #237 (18 files, 312 mutants, ~1.3 mutants a
minute) were both cancelled at GitHub's 360-minute maximum with no score at
all. It was therefore folded into the shards: on a pull request each shard
mutates only its changed files (see "When the shards run" above), so the
PR's files spread over the same 8 runners and the slowest shard, not the
sum of all of them, sets the wall clock — the largest single file. That is
longer than the whole-module estimates suggested: on PR #237 most shards
took 40-60 minutes, but `SparkPlanAdapter.scala` alone (shard-4) was
cancelled at the 180-minute limit the shards then had, with 59 of its 61
mutants tested (a 17-minute initial test run; 10 mutants hung until their
~13-minute timeout), so the shard limit became 300 minutes. On PR #240 it was
cancelled again at 300: 126 mutants, at the ~2.85 minutes a mutant shards 2
and 3 measured, after a 27-minute initial test run, need ~386 minutes, past
GitHub's 360-minute maximum. So the file was split, as `StructuralVerifier`
was: its relation-location and format helpers (where a read or write is,
`locationsOf`, `tableLocationAndFormat`, the JDBC and Kafka locations, an
RDD's scanned directories) moved to a trait, `RelationLocations`, which
`SparkPlanAdapter` extends, so every caller still names them through
`SparkPlanAdapter`. That trait is shard-11 (29 mutants), `SparkPlanAdapter`
stays shard-4 (97 mutants), shard-4 runs three test runners, and the limit
is 345 minutes. `CodeIdentity.scala` followed the same way: added to shard-8,
a pull request changing it reached 145 of its 152 mutants at 345 minutes
(about 2.4 minutes a mutant at two runners: its tests read real classes and
run Spark jobs), so it is shard-12 on its own, with three runners. On that
same run shard-4 finished in 342 of its 345 minutes, so it is the next to
watch. The bar is unchanged: each shard's run is held to build.sbt's
70% break threshold, as the separate job was by its CLI override.
`--concurrency` is 2 elsewhere: 4 test runners lost runners to memory
exhaustion (see the memory note on the job); three use about 9 GB of 16.

**Re-balanced from measurements (December 2026).** The last 15 pushes to `main` showed two shards at the limit: shard-9
(seven files, 145 mutants, a 25-minute initial test run and about 2.4 minutes a mutant: roughly 375 minutes) was cancelled
at 345 minutes on 14 of 15 pushes, and shard-2 (`WriteCommandSupport.scala` alone) took 246 to 345 minutes at two runners
and was cancelled twice. Either one fails the whole run's summary gate, which also keeps the jar-publishing job from
running. shard-9 is now two shards, split by the mutant counts Stryker prints before it starts (`CheckpointRegistry` 36,
`PartitioningSupport` 32, `ReadLocations` 32, `DeclaredOutputs` 17, `DestructiveDdlSupport` 15, `PinnedSettings` 8,
`TableCreations` 5; the two heaviest files in different halves): shard-9 66 mutants, shard-13 79, each about 3.5 hours.
shard-2 runs three test runners, as shard-4 and shard-12. A single file cannot be split further, so shard-4 (196 to 287
minutes) and shard-12 (217 to 299) stay the shards to watch.

**First main run after the re-balance.** shard-2 (three runners) took 285 minutes and passed; shard-13 took 228 (79 mutants, 2.6
minutes a mutant); shard-9's remaining half (66 mutants) took 279, about 3.9 minutes a mutant, so the equal-cost-per-mutant
estimate was wrong for it: the checkpoint and streaming tests behind `CheckpointRegistry` are slow. It is now shard-14 on its
own with three runners (36 mutants), and shard-9 keeps `DeclaredOutputs`, `TableCreations` and `PinnedSettings` (30 mutants),
each expected near 2.5 hours. A file's cost per mutant is only known from a run, so re-tune from the shard durations, not from
mutant counts alone.

A new `mutation-shard-drift-check` job guards the one real risk a
hand-written per-shard file list introduces: a new file added to
`spark-adapter/src/main/scala` that nobody assigns to a shard would
otherwise silently never get mutated — no error, just permanently
untested by Stryker. It parses the workflow file's own
`mutation-testing-spark-adapter` matrix (the same regex-isolate-the-job-
block approach `version-matrix-drift-check` already uses lower in this
file, so there's exactly one source of truth for the shard assignment,
not two lists that could drift from each other) and fails if any real
`.scala` file under `spark-adapter/src/main/scala` is claimed by zero
shards (silently unmutated) or more than one (wasted, duplicated work on
whichever shard runs longest).

**What this changes for recovery, specifically**: previously, a
transient failure anywhere in the ~30-40 minute whole-module run (a flaky
Spark-session startup, a runner resource hiccup) meant re-running the
entire job from scratch. Now each shard is an independent job with
`fail-fast: false` (roughly 50-90 minutes each, not the "~8-10 minutes"
this section used to claim — see the measurements above), so a transient
failure in one shard doesn't cancel the others, and GitHub's "re-run
failed jobs" only has to redo the one shard that actually failed.

#### `StructuralVerifier` internals: schema checking, location matching, plan facts

`StructuralVerifier.verify` is the entry point; three helpers carry the logic that used to
be inline, each with its own spec:

- **`SchemaChecker`** compares a declared schema with the actual `LogicalSchema` — the
  engine-neutral `com.invaract.contract` model (see docs/CONTRACT_MODEL.md's "Logical
  types"), not Spark's `StructType`. `ContractEnforcementRule` (and `DryRunReporter`) map
  Spark's schema into it at the boundary with `SparkSchemas`, the one place a Spark
  `DataType` becomes a `LogicalType`; the checkers, `StructuralVerifier` and
  `ContractInference` import nothing from Spark. Names are
  matched by the session's `spark.sql.caseSensitive` (`ContractEnforcementRule` reads
  `SQLConf.get.caseSensitiveAnalysis` per check and passes it down; `verify`'s own default is
  Spark's, `false`). Types are compared structurally where the contract says more than a
  keyword: a field's `properties` recurse into the actual struct (findings carry the dotted
  path), and a type written with nesting (`array<int>`, `map<string,long>`,
  `struct<a:int>`) is parsed with `LogicalType.parse` (the contract's own parser for the
  grammar Spark's DDL uses; it replaced `DataType.fromDDL`) and compared ignoring inner
  nullability. A bare `array`/`map`/`struct` keeps its shallow meaning. Before this, only
  the type keyword was compared — `array` for every array — so a changed element type
  passed. `SparkSchemasSpec` pins both the mapping and the parser against Spark itself (the
  logical `typeName`/`catalogString` equal Spark's; 33 declared nested types parse to what
  `DataType.fromDDL` produces), which is what makes the move verdict- and message-neutral.
  See docs-site's contract-format reference for the user-facing rules.
- **`LocationMatching` / `LocationIndex`** hold the one definition of "declared location
  matches actual location" (normalize both sides, then equal or `/`-boundary suffix) and an
  index that buckets declared locations by their last path segment, so each question is a
  lookup instead of a scan. `verify` used to normalize and test every declared input against
  every read in four separate loops (missing, undeclared, schema, catalog) — quadratic in
  contract size × plan size. Measured on one machine with a replica of the old loops: 3,000
  declared inputs and 3,000 reads, ~1.1 s of matching per checked write before, ~24 ms for the
  whole of `verify` after (200 inputs: 13 ms vs 6 ms). `LocationMatchingSpec` checks the index
  against the rule written out directly on thousands of generated paths.

  **The canonical form** both sides are put in is `contract.Locations.canonical`, shared with
  `CrossContractValidator`, `ContractDraftMerger` and the organizational policy so two
  comparisons of locations can never disagree: `\` to `/`, `file:` dropped (either side),
  URL scheme lower-cased with one store's spellings folded (`s3a`/`s3n` to `s3`, `abfss` to
  `abfs`, `wasbs` to `wasb`), empty and `.` segments dropped. Case and `..` stay.

  **A dataset answers to more than its location.** `LocationMatching.namesOf(location,
  catalog)` is the reported location plus, for a read or write that resolved to a catalog
  table (`ir.CatalogIdentity` with a `table`), its table name in `fromParts` form
  (`spark_catalog/gold/orders`). Every place a declared location is paired with a dataset uses
  it: `InputChecker` (missing, undeclared, schema and catalog, through `PlanFacts.namesOf`),
  `OutputChecker` (location, the output a write is checked against, missing outputs), the
  state-change check for Iceberg `CALL`s (`StateChangeInfo.tableName`), static data quality,
  role consistency, sensitivity propagation and the listener's `datasetType`. The reason is
  Spark itself: it reports a table that exists by its files and a table a DSv2 write is
  creating (Delta, Iceberg) by its qualified identifier - its create and the write inside it
  both do, so they agree, but a contract declaring the path matches neither (docs/connectors/delta.md)
  - and the table name is the same in both. (Hive's managed CTAS used to be the same; it now
  resolves `defaultTablePath`, docs/connectors/hive.md.) The insert
  Spark runs inside a new data-source table's `CreateDataSourceTableAsSelectCommand` carries no
  `CatalogTable` at all, so `TableCreations` hands it the identity the outer command's check
  saw (noted only once that check passed, claimed once, at most `Capacity` waiting).
- **`PlanFacts`** gathers an `ir.Plan`'s reads, unknown nodes, aggregates, joins and
  filters in one iterative pre-order pass. `ContractEnforcementRule` builds one per checked
  write and hands it to `StructuralVerifier`, `PlanRuleVerifier` (previously one full walk
  per declared rule), `StaticDataQualityVerifier` and `RoleConsistencyVerifier`. Order is the
  same as the recursive walks it replaced, and a very deep plan no longer risks a stack overflow.
  A node with children that several parents share (an adapter for a graph-shaped engine, such
  as Beam, hands over such plans; Spark's translation never does) is visited once, by
  reference, so the walk is linear in the graph rather than in its paths; a node with no
  children (a read) is still listed each time it is reached, so a table read on both sides of
  a join stays two reads and a tree's lists are unchanged.
- **Lineage, the property analysis and the fingerprint** resolve each column name once per
  plan node (`ir.IdentityMemo`; docs/TRANSFORMATION_IR.md's "A plan is a graph"). Before,
  a column defined from itself twice, repeated (`withColumn("v", col("v") + col("v"))`
  22 times), took about 4 s each in lineage and the property analysis, doubling per step,
  and its fingerprint inlined `2^k` copies of the bottom definition: reachable from an
  ordinary Spark job with `staticDataQuality`, `roleConsistency`, sensitivity propagation
  or `computeFingerprint` on. Now about 2 ms, and the fingerprint is a per-node hash
  (fingerprint version 4).

`StructuralVerifier.scala` was one 1,200-line file holding the result model, the violation
vocabulary, `verify` (a ~230-line method) and the catalog checks. It is now an orchestrator over:

- **`VerificationModel.scala`** — `Violation`, `ViolationType`, `VerificationOptions`,
  `VerificationResult`, `UnverifiableInput` and the role/data-quality verdict types, moved
  verbatim (same package, same class names, so binary compatibility is unaffected). Almost no
  mutants live here: the vocabulary is string constants.
- **`InputChecker.scala`** — the input half of `verify`: which declared inputs weren't read
  (and which of those are unverifiable rather than missing), undeclared reads, input schemas,
  input catalog registrations. Small named functions, strung together in report order.
- **`OutputChecker.scala`** — the output half: location, format, save mode, catalog, schema,
  plus `expectedOutputFor`/`matchOutput`, the one home of "which declared output does this
  location belong to". This replaced a four-element tuple of `List[Violation]` (which the compiler
  could not tell apart) with a flat, ordered list.
- **`CatalogChecker.scala`** — declared vs. actual catalog registration, for inputs and outputs,
  typed by the same `SchemaChecker.Side` the schema check uses.

`verify` itself is now about 15 lines. The split was behavior-neutral: the same 76 end-to-end
`StructuralVerifierSpec` tests passed unchanged before any new test was added. Each new file also has
a spec that calls its small functions directly (`CatalogCheckerSpec`, `InputOutputCheckerSpec`).
Mutation-tested against `StructuralVerifierSpec` alone (see "Experiment: mutation-testing
`StructuralVerifier` against its own spec only"), `CatalogChecker`, `InputChecker` and `OutputChecker`
each scored 100% in about 3 minutes for all four files together; `StructuralVerifier.scala` is down to 4
mutants, so its shard is no longer the longest.

Not changed here: `ContractInference` (dry-run only) still matches observed qualifiers to
inferred inputs with the linear `matchesAny`, and `Lineage.trace` (in `ir`) walks the plan
itself.

The single-output rule is deliberate: a contract with one declared output checks a write
against it whatever the write's location (`expectedOutputFor`), so a mistyped location comes
back with every finding at once. It used to be justified only by a connector test that declared
a location which never matched; that test now declares its table's real location and the rule is
pinned in `StructuralVerifierSpec`.

#### Experiment: mutation-testing `StructuralVerifier` against its own spec only

`StructuralVerifier.scala` was the longest mutation shard (93 min in CI). Stryker4s runs, for
each mutant, the tests that cover it — and a mutant in `verify` is reached by most of the
integration suites (real Delta/Iceberg/Hive sessions, minutes each). Stryker4s 1.1.1 has a
`--test-filter` option ("a glob expression of tests to run"; found in the plugin's own CLI
options, the docs site being unreachable from the dev environment), so the same file was
mutated with only `StructuralVerifierSpec` selected, on identical code, 3 runners, same machine:

| | tests run per mutant | wall-clock | mutants killed |
|---|---|---|---|
| all tests (the CI default) | whole suite | 72 min (4,325 s) | 68 / 68 (100%) |
| `--test-filter *StructuralVerifierSpec` | the unit spec only | 3 min (175 s) | 66 / 68 (97.1%) |

The two the unit spec does not kill: a performance shortcut that is semantically equivalent
(`scopedInputs eq contract.inputs`, which the full run only "kills" by timeout) and
`matchesAny`, a helper `ContractInference` uses and `ContractInferenceSpec` tests. So for this
file the unit spec is within three points of the whole suite at about 1/25th of the cost. A
filtered run can only score lower than a full one (a mutant killed solely by an integration suite
survives), which makes it the stricter test of the *unit* suite — and the first filtered run, before
any test was added, scored 86.8% and named seven real gaps in code written the same day (tie-breaks
among several matching schemas/reads, the `derivedFrom` remediation wording, the single- vs
multi-output location-mismatch wording), now covered. It was not measured which of those seven the
integration suites would also have killed.

Not adopted in CI yet: it changes what the gate means for the file (integration suites would stop
protecting `StructuralVerifier` from mutants), and each file needs its own spec mapping and the same
check. See the findings table in PR #92.

#### Runner memory and runner loss

Five of the twelve most recent `main` runs before this change had at least one
mutation shard die with GitHub's "The runner has received a shutdown signal"
(the job ends `failure`, with the single annotation "The operation was
canceled." — a real test failure instead ends "Process completed with exit
code 1."). It was not a flaky test: running the old shard-3 file set locally on
a 4 vCPU / 16 GB machine (the same as `ubuntu-latest`) with the same
`--concurrency 4` reproduced it, with 14 GB in use and kernel OOM kills.

What the memory was: Stryker4s keeps `--concurrency` Spark test JVMs alive
at once, and every one of them was sitting at the JVM defaults — a heap sized
at a quarter of the machine's RAM (~4 GB) and G1's many GC threads — which a
Spark `local[*]` session happily fills. Run alone, each suite measured:

| Suite (run alone) | resident, defaults | resident, capped heap + `SerialGC` |
|---|---|---|
| `HiveConnectorSpec` | 4.8 GB (95th percentile) | 0.86 GB |
| `ContractEnforcementRuleSpec` | 3.4 GB | 1.25 GB |
| `SparkAdapterListenerSpec` | 3.5-4.5 GB | 0.66 GB |
| `SparkPlanAdapterSpec` | 4.2 GB | 0.55 GB |
| `IcebergConnectorSpec` | 3.8 GB | 0.71 GB |

(Capped columns: `-Xmx1536m -XX:+UseSerialGC` for Hive, `ContractEnforcementRuleSpec` and `SparkAdapterListenerSpec`; the same two plus `-Xss512k` and metaspace, code-cache and direct-memory limits for `SparkPlanAdapterSpec` and `IcebergConnectorSpec` — the extra limits made no measurable difference where both variants were run, so only the two flags were kept. Thread counts roughly halved too, from 330-600 to ~290.) The heaviest suites
were Hive, Iceberg, `ContractEnforcementRuleSpec`, `SparkAdapterListenerSpec`,
`SparkPlanAdapterSpec` and the fuzz suite — **not** ClickHouse, which peaked
around 1.2 GB — so the fix is on the test JVM as a whole rather than on any
one suite. `build.sbt` now sets `-Xmx1g -XX:+UseSerialGC` in
`Test / javaOptions`; the full 986-test suite passes under it in ~5 minutes.

That was necessary but not sufficient: a real Stryker run still leaves about
1 GB per test JVM outside the heap (class metadata, thread stacks, native
buffers), so four of them plus sbt's own JVM peaked at ~10 GB with the cap in
place (and ~11.6 GB with a 1.5 GB cap), against ~14 GB without. The whole-module
mutation job therefore also runs at `--concurrency 2` (~6 GB peak, measured the
same way) split across 10 shards instead of 5. A local 15-minute comparison on one shard suggested
4 and 2 runners test mutants at about the same rate, but the first CI run showed
that was too optimistic: the ten shards summed to ~505 runner-minutes against
~360 for the old five at `--concurrency 4` (about 1.4x the compute), plus five
more runners' worth of checkout/Spark download/`publishLocal` setup.

First CI run of the 10-way split (PR #92, all green, no runner lost), with the
line-count assignment: shard-1 (`StructuralVerifier` alone) 93 min, shard-4 85,
shard-10 69, shard-2 (`WriteCommandSupport` alone) 63, shard-6 51, shard-8 45,
shard-9 37, shard-3 22, shard-5 and shard-7 20 each; the incremental PR check 82.
`memwatch` on shard-1 reported a peak of 6.85 GB used (9.1 GB still available),
5.9 GB of it in Java processes, 694 threads — the ~6 GB the local measurement
predicted, against ~14 GB and a lost runner before.

The files were then reassigned from those times. Only shard totals are measured,
so per-file costs were estimated: the new run's ten shard times and the two
earlier `main` runs' times for the old five-way grouping (scaled by 1.35 for
the concurrency change) were fitted to per-file costs by non-negative least
squares, with line count as a weak prior. The ranking was stable when that scale
was varied between 1.2 and 1.5: `StructuralVerifier` (~90 min), `WriteCommandSupport`
(~63), `ContractEnforcementRule` (~50) and `SparkPlanAdapter` (~48) now each sit in
their own shard, and the other 30 files are packed into six shards of ~41-43 min.
Since `StructuralVerifier` alone is ~90 min, the wall-clock floor is unchanged;
rebalancing evens out runner usage and lowers the chance one long shard is the
only thing left running, but it does not shorten the run. Splitting
`StructuralVerifier` itself (Stryker4s accepts a line range after the file
name) is the lever that would, and `mutation-shard-drift-check` would need to
learn that a file may then appear in more than one shard. Re-fit from the next
run's shard times.

**A test that overflowed a 512 MB stack (December 2026).** shard-3 still lost a runner now and then: one test JVM went from
2.5 GB to 10 GB in under a minute, on some runs and not others. The JVM's own accounting (`-XX:NativeMemoryTracking=summary`)
put the growth in a thread's working memory, not the heap, and the thread dump taken with it named `DeepPlansSpec`, whose test
of `DeepPlans.onLargeStack` recursed without end on the real 512 MB stack. To unwind a full stack the JVM records every frame
outside the heap, where `-Xmx` does not reach. A 15-line Java program shows the same: 0.5 GB interpreted, 1.5 to 3.4 GB
compiled, and more than 11 GB with the recursion inlined further, so what a run needed depended on what the JIT had done by then.
The test now runs out of a 16 MB stack; its JVM, run alone, peaks at 0.5 GB instead of 3.6 GB. A test that means to overflow
a stack should give it a small one.

**A second pass that spent its time collecting garbage (December 2026).** Stryker's initial test run is the whole suite twice
in one JVM. The first pass took about 10 minutes and the second over 40, because the first left the 1 GB heap nearly full and
the JVM then collected almost without pause (36 minutes of it in two passes). A heap dump named what stayed: Invaract's own
records of ended applications (`DeclaredOutputs`, fixed), Delta's log cache (176 MB; capped in `build.sbt` with
`spark.databricks.delta.delta.log.cacheSize`), and the plans suites capture (about 85 MB; `ConnectorSpecBase.afterAll` clears
them, and a suite with a buffer of its own must too, because the runner holds every suite until the last has run). Two passes
now take 11 and 9 minutes, with under a minute of collection.

**`InitialTestRunFailedException` names no test.** Stryker reports only that something failed. The same suite runs in the
coverage and Spark-version jobs, whose logs do name it. One cause seen there was the ClickHouse server's download: GitHub
answered it 502 or 503 for a while, and it was tried once. `ClickHouseTestServer` now tries again, for up to three minutes.

Two guardrails make a future loss cheaper to diagnose and recover from:

- `.github/scripts/memwatch.sh` wraps every `sbt stryker` invocation and prints a
  `[memwatch]` line every 30 s (memory in use/available, swap, load, Java
  process count, resident memory and threads, free disk, the three biggest
  processes) into the live job log, plus a peak summary at the end. It streams
  rather than writes a file for a later step because a killed runner never runs
  later steps; the last lines before the kill are still in the log.
- `.github/workflows/rerun-on-runner-loss.yml` re-runs the failed jobs of a
  finished "Test and Build" run, once, only when every failed job (besides the
  "Test Summary" gate) shows the runner-loss signature and none shows a real
  step failure — classified by `.github/scripts/runner_loss.py`, which has unit
  tests run by the `workflow-scripts` CI job. A `workflow_run` workflow only
  takes effect from the default branch, so this one starts working once merged.

A plain `sbt test` shares the suites out over several JVMs at once, one per core and at most four
(`Test / testGrouping`, `build.sbt`): on four cores `sbt test` took 591 s in one JVM and 281 s in four. Starting
Spark is not what takes the time: the first session of a JVM and its first write take about seven seconds, every
session after them some 35 ms. It is Spark planning and running small jobs, one after another. Stryker4s is not
affected: it starts its own test JVMs, `--concurrency` of them, and each runs every suite, one after another.

Stryker4s is done with a mutant at the first suite that fails, so the order of the suites decides how long a mutant takes.
Left alone the order is a hash set's, so `testGrouping` cannot set it; `OrderedSuites` (a thin wrapper around ScalaTest's
framework, `src/test/scala`, used only for `sbt stryker`) runs the suites named after a mutated file first, then the
others, each with those `slowSuites` lists last. Measured on samples of real mutants, each run in both orders
with the same verdict every time: the mutants a test catches in `ContractEnforcementRule` took 2,439 s instead of 2,778 s
(13 mutants), and with the slow suites last but not yet a file's own first, those in `SparkPlanAdapter` 334 s instead of
2,157 s (14) and those in `WriteCommandSupport` 1,474 s instead of 1,553 s (13). A mutant no test catches takes as long as
before: every suite that covers it has to run.

#### Mutation testing: the expression-algebra rework

CLAUDE.md's per-PR 70% bar, scoped to the two touched files (not a
whole-module run):

```bash
cd spark-adapter
sbt 'set strykerMutate := Seq("src/main/scala/com/example/sparkadapter/SparkPlanAdapter.scala", "src/main/scala/com/example/sparkadapter/RuleVerifier.scala")' stryker
```

(`strykerExcludedMutations := Seq("StringLiteral")` from the whole-module
setting above still applies — 138 mutants generated, 90 excluded as
`StringLiteral`, 48 real behavioral mutants tested.)

First pass: 83.33% (of total)/85.11% (of covered code), 40/48 detected.
One real, addressable gap in genuinely new code, not the pre-existing
gaps below: `udfNameOf`'s `n.nonEmpty && n != "UDF" && n != "<lambda>"`
filter had two surviving `&&`→`||` mutants, because every existing UDF
test used a real, meaningful name (`"triple"`, `"calculateRisk"`) — for
an all-true predicate, `&&` and `||` compute the same result, so neither
operator distinguishes them. Real Spark UDF registration essentially
never surfaces the literal placeholder itself via reflection (an unnamed
UDF's `udfName` is `None`, not `Some("UDF")`), so proving the exclusion
logic actually works needed a `ScalaUDF` constructed directly with
`udfName = Some("UDF")` (and separately `Some("<lambda>")`) — ordinary
DataFrame-API test fixtures can't reach that state. Added as a dedicated
`SparkPlanAdapterSpec` test.

Second pass: **87.5%** (of total) / **89.36%** (of covered code), 42/48
detected. The 6 remaining survivors are all in `translateNonWritePlan`'s
pre-existing `Read`-relation location-fallback logic (`LogicalRelation`/
`HiveTableRelation`/`StreamingRelation`/`StreamingRelationV2`/`JDBCRelation`,
lines 247-400) — untouched by this rework, the same category of
already-investigated gap this section documents elsewhere for other
sub-phases; none are in the `Cast`/`Arithmetic`/`Comparison`/
`BooleanExpr`/`Conditional`/`UDF`/`Alias`/`Limit` code this rework
actually added.

### API compatibility

This module's real, intended public surface is deliberately narrow:
`ContractEnforcementRule.forContract` (the installation entry point),
`SparkAdapterListener` (the reporting entry point), and the result/error
types both produce — `TranslationResult`, `Diagnostic`,
`ContractViolationException`, `VerificationResult`, `Violation`,
`VerificationOptions`, `ViolationType`. That list was arrived at by
grepping every cross-module reference before deciding what stays public,
not by guessing (see CLAUDE.md's "What's the product, and what's the
test harness" review that prompted it). `SparkPlanAdapter` and
`StructuralVerifier` — the raw Catalyst-to-IR translator and the raw
verification function — are `private[sparkadapter]`: nothing outside
this module ever called either directly, since a real user gets both
automatically via the installed extension.

This surface is checked by [MiMa](https://github.com/lightbend/mima) via
`sbt mimaReportBinaryIssues`, CI-enforced on every PR — see CLAUDE.md's
"API Compatibility Requirement" for the full mechanism (no Maven Central
release exists yet to compare against, so CI publishes the PR's base
branch to the runner's local Ivy cache first and diffs the PR's head
against that instead; a module that doesn't exist yet at the base commit
— true of all three, for this repo's own PR #1, whose base predates them
entirely — is skipped gracefully rather than special-cased).

One real limitation worth knowing, discovered while narrowing
`SparkPlanAdapter`/`StructuralVerifier`: `private[sparkadapter]` is a
Scala-compiler-enforced restriction, not a JVM one. `javap` on the
compiled classes shows they stay `public final class` in raw bytecode
either way (confirmed directly, not assumed) — Scala's qualified-private,
when the qualifier is the symbol's own containing package, doesn't
correspond to a bytecode access-flag change for a top-level object.
MiMa compares bytecode, so it cannot see this narrowing as a change at
all — `mimaReportBinaryIssues` reports zero issues for it, not because
an exclusion covers it, but because nothing detectable to MiMa actually
changed. The narrowing is still worth doing: it stops real Scala code
from depending on either class by accident, which is the failure mode
that actually matters. It just isn't a MiMa-enforced guarantee the way
the module's real public API is.

To see the translation adapter running against the actual demo pipeline:

```bash
./dev/test
# Console output includes "Transformation IR (translated from the real
# Spark logical plan):" followed by the rendered plan.
# demo/output/report.json's "transformationIR" section has the full
# rendered plan, lineage, and diagnostics.
```

### Spark version compatibility

`SparkPlanAdapter` translates Catalyst's `LogicalPlan` — an API this module
does not own and Spark does not guarantee stable node-by-node across
releases (see "Empirical findings" above: "Catalyst's node shapes vary
across Spark versions and are not fully specified"). Passing tests against
the single Spark patch `build.sbt`'s `sparkVersion` happens to be pinned to
proves nothing about any other patch — a real risk this module already
works around structurally in a few places (`WriteFiles` unwrapped by
`getClass.getSimpleName` rather than a typed import, Delta/Hive command
recognition by class name rather than a compile-time dependency — see
"The write path wraps the query in an internal `WriteFiles` node" above and
"Write command recognition: a single registry"), but that's a design
mitigation, not proof it actually holds across versions. ROADMAP.md named
this gap explicitly: a multi-Spark-version compatibility matrix was
still-outstanding future scope until now.

CI's `spark-version-matrix` job (`.github/workflows/test.yml`) closes it
for the currently-supported floor, Spark 3.5.x: it runs this module's
**full** `sbt test` suite — the same suite `sbt test` runs locally, no
subset — against every 3.5.x patch this repo claims to support (currently
3.5.6, 3.5.7, 3.5.9, 3.5.10), one job per patch; 3.5.9, the primary one, is what
every other job runs on, so the `test` job is its leg. `spark-adapter/build.sbt`'s
`sparkVersion` val reads an `INVARACT_TEST_SPARK_VERSION` environment
variable (falling back to `supported-versions.properties`' `spark.primary`,
`3.5.9` today's real pin, when unset — so a plain local `sbt test` is
unaffected):

```scala
val sparkVersion = sys.env.getOrElse("INVARACT_TEST_SPARK_VERSION", primaryVersion("spark.primary"))
```

(`3.5.7` was the pin until CVE-2026-32773 / GHSA-9437-39hj-3c93 — a Spark
History Server stored-XSS issue patched in 3.5.8 — showed 3.5.7 was still
affected; see `docs/CVE_REMEDIATION.md`'s worked example for the full
detail. 3.5.9 was already this repo's newest `spark.verified` entry with
its own passing matrix leg, so the fix promotes to it rather than the
bare-minimum 3.5.8.)

Run a single leg locally with:

```bash
cd spark-adapter
INVARACT_TEST_SPARK_VERSION=3.5.6 sbt test
```

**Why the floor is 3.5.6, not 3.5.1**: the matrix's own first real run
tried 3.5.1 and failed with a `ClassNotFoundException` on
`org.apache.spark.sql.catalyst.plans.logical.SupportsNonDeterministicExpression`
inside `DeltaSparkSessionExtension`, aborting every spec that builds a
Delta-extended session (`ContractEnforcementRuleSpec`,
`SparkAdapterListenerSpec`, `IcebergConnectorSpec`, `SparkPlanAdapterSpec`).
Root cause: `delta-spark` 3.3.3 (this module's own pinned `deltaVersion`)
is only built against Spark 3.5.6+ — `build.sbt`'s own `deltaVersion`
comment already documented this ("3.3.3 against 3.5.6 — the closest
published delta-spark release to our new Spark 3.5.7") before the matrix
existed to prove it by actually failing at 3.5.1. 3.5.6 is the real,
CI-confirmed floor for this module's full suite, not an assumption.

**Why the full suite, not just the connector-agnostic specs**: Iceberg/
ClickHouse/Hive/Avro's own test-scope dependencies
(`iceberg-spark-runtime-3.5_2.12`, `clickhouse-spark-runtime-3.5`,
`spark-hive`/`spark-avro` at `sparkVersion`) are published per-Spark-
*minor*-line, not per-patch, so they stay resolvable and correct across
every patch in the matrix — Delta is the one exception, and its own
lower bound (3.5.6) is now the matrix's floor rather than something
patched around per-leg. Splitting the suite into a "core" subset would
only be necessary for a different Spark *minor* line (3.4.x, or a
hypothetical future line), where connector artifacts might not exist or
might not have been validated at all — out of scope for now, since Spark
3.5.x is the confirmed supported floor (see the "No Spark binary
install" note in `spark-version-matrix`'s own comment in
`test.yml`: this job resolves Spark as an ordinary managed dependency and
never needs `spark-submit`, unlike the `test`/`mutation-testing-spark-
adapter`/`docker-regression` jobs).

**Spark 4.1 (beta).** Spark 4 is built for Scala 2.13 only, and its
plans differ from 3.5's, so it is not an additional matrix leg but a jar of its
own, `invaract-spark-adapter-4.1_2.13`, released with the 3.5 one.
[SPARK_4_STUDY.md](SPARK_4_STUDY.md) has the trial, the plan and what is left.
`INVARACT_TEST_SPARK_VERSION=4.1.4` makes this module, `plugin`, `runner`,
`lineage-crosscheck` and the `dev/` scripts build for it. CI holds it to what
3.5 is held to:

| | CI job |
|---|---|
| The adapter's tests, coverage, Windows, Java 17 | `spark-4` |
| Blocking real jobs (`dev/regression`), the wrong jar, Spark Connect, a standalone cluster | `spark-4-jobs` |
| The same jobs on YARN, with their data in HDFS | `spark-4-yarn` |
| Every TPC-DS and TPC-H query; memory over thousands of writes | the Spark 4 legs of `lineage-crosscheck` |
| JDBC against real databases | the Spark 4 leg of `jdbc-databases` |
| Lineage of every job, compared with the other tools and with Spark 3.5; driver memory | the Spark 4 legs of `lineage-crosscheck` and `lineage-crosscheck-pyspark` |
| Mutation testing of what only Spark 4 compiles | `mutation.yml`'s `spark-4` shard |

**On a cluster.** Every other real job in CI runs with `local[*]`, driver and tasks in one process.
`.github/scripts/check_spark_cluster.py` starts a standalone master and two workers and submits jobs that know nothing of Invaract, in
client and in cluster mode: the jar, settings and contract have to reach a driver wherever it starts, the plugin loads in every
executor, and an executor dies half way through a write. With `--yarn HADOOP_HOME` the cluster is Hadoop's instead: a resource
manager, two node managers, and HDFS for the data, with a contract sent by `--files` and one read from HDFS besides. The processes
share one machine, so a network, Kubernetes and the managed platforms are not covered. It runs on any Spark the jar is for
(`--spark-home`, `--jar`).

**Benchmark queries.** `BenchmarkQueriesSpec` (`lineage-crosscheck`) takes each TPC-DS and TPC-H query, 125 statements nobody here
wrote, through adoption: a dry run drafts a contract, whose inputs have to be the tables the query's text names; enforcing the draft
lets the query through; with an input, then a column, taken out of it, the query is refused and what was there before is left alone.
Every result is held to the same query's without Invaract, and every logic fingerprint to one file on both Sparks.

**Applications that go on.** A server or a stream writes for months, so nothing may be kept of each write or each session.
`LongRunSpec` (`lineage-crosscheck`) makes thousands of writes in one driver, many in sessions of their own, and holds how fast the
live heap grows to that of the same application without Invaract. `ParallelSessionsSpec` has 32 sessions with a contract each write at
once, some refused: no contract decides another session's write, and no event names another's. What this needs of the code:

- one notification sink per distinct configuration in a process (`AttachSetup`), and one dry-run reporter per application, client and
  settings (`DryRunReporter.installFor`), not one per session;
- a session is asked for its streams (`SparkSession.streams`) only once it reads one (`StreamingProgressReporter.onFirstStream`): Spark
  adds the session to the application's listeners when it is first asked, and never takes it off;
- `DeclaredOutputs` keeps which outputs are still unwritten, not every write, and an OpenLineage run the first 1,000 datasets
  (`OpenLineageMapper.maxRunDatasets`).

The Spark version chooses the Scala version in
`build.sbt`, and which security pins apply (`docs/CVE_REMEDIATION.md`, section
7ao). The source is shared but for a few small files per Spark major version
(`src/main/scala-spark-3` and `src/main/scala-spark-4`): `SparkClasses`, the
classes Spark 4 renamed or moved, and one for each thing below that Spark 3
does not have. Test code that
differs per Scala version is in `src/test/scala-2.12` and
`src/test/scala-2.13`.

**A jar on the wrong Spark.** Spark takes an extension it cannot load for a
missing one: it logs a warning and runs the job. So a jar for another Spark,
attached with `spark.sql.extensions`, let every write through unchecked, in both
directions. `SparkRelease.check` now runs first in every way Invaract is
installed. It is Java, and so is `BuiltFor`, which `build.sbt` writes, because Scala's own classes may
not link on the other Scala version. It throws an `IllegalStateException`, which
Spark does not take for a missing extension. The 3.5 jar on another Spark 3.x
only warns, as before. `check_wrong_spark.py` runs real jobs with the right and
the wrong jar, attached both ways.

**The session a plan is of.** Spark 4 has no active session while the application
is stopping, which is when a job's last write is often reported: its table was
then named without its warehouse. `SparkAdapterListener.activeSession` is the
session the write came from, and what is read while translating uses that, not
`SparkSession.active`.

**Projections Spark 4 adds.** Spark 4 puts a projection that copies every column
on top of an insert into a table, and an operation column into an Iceberg `DELETE`
or `UPDATE`. `AddedProjections` takes them off, so that moving to Spark 4 does not
move a job's `logic` fingerprint. An Iceberg copy-on-write `MERGE` still moves:
Spark 4 rewrites it differently (`Corpus.fingerprintsOnSpark4`).

**`CALL` on Spark 4.** Spark 4 runs a procedure while it analyses the
statement, before any check rule, which is given only what the procedure
returned. So `ContractEnforcementRule.install` also adds a hint rule, the first
an extension can add. It analyses each such statement once beforehand in the
form `EXPLAIN` uses, resolved and not run. That analysis ends with the check
rules, so the contract is asked before the procedure runs, and a refusal stops
it. A procedure Invaract does not know is refused, as on Spark 3.5. A rule given
to `injectCheckRule` directly cannot do this: `forContract` then logs that
`CALL` is not checked in that session. `install` also has the rule built once
for a session, because Spark 4 asks for it twice.

**New commands in Spark 4.** Each command that Spark 4.1, Delta 4.5 and Iceberg
1.12 have is either on `FailClosedCommands`' safe list or named in
`Spark4StatementsSpec` as one that is not. That test reads the classes from the
jars, so a new version's commands fail it until each is judged.

| Statement | Under a contract | Why |
|---|---|---|
| Table constraints, `CLUSTER BY`, default collations, a view's schema binding, `UNSET DBPROPERTIES` | Passes | Metadata: no row changes |
| `SHOW PROCEDURES`, `DESCRIBE PROCEDURE`, `DESCRIBE ... AS JSON`, `SHOW TABLE EXTENDED`, Delta's `SHOW PARTITIONS` | Passes | Only reads metadata |
| `CREATE FUNCTION ... RETURN` | Passes | Calling it is checked: `SqlFunctionBody` translates a call as what the function does, so a table it reads is an input of the write |
| `DECLARE VARIABLE`, `SET VARIABLE`, `DROP TEMPORARY VARIABLE`, and a script's variables and `FOR` loops | Passes | Where each value came from is followed ([below](#sql-variables-on-spark-4)) |
| `VALUES (x)`, `EXECUTE IMMEDIATE` given `x`, when `x` has a value from a table | Refused | Spark puts the value in place of the variable before any check sees it |
| A SQL script | Its statements are checked one at a time | |
| `CREATE MATERIALIZED VIEW`, `CREATE STREAMING TABLE`, `CREATE FLOW` | Refused | They produce tables; Spark runs them only in a declarative pipeline |

Two expressions differ as well. Spark 4 keeps `x BETWEEN a AND b` as a node of its own, and `BETWEEN` and `NULLIF` name the value they
use twice (`With`, `CommonExpressionRef`) where Spark 3.5 writes it out. `SqlFunctionBody` translates both as what they stand for, so a
range proves what it proved, and a query keeps its fingerprint. The benchmark queries found this: 48 of the 125 use one of them.

#### SQL variables on Spark 4

A plan that uses a variable names it and holds its value; nothing in it says
which table the value came from. `SqlVariableSources` follows that, in the check
rule, and puts the query a variable was set from in the plan where the variable
is used, as `CheckpointRegistry` does for a checkpoint. Everything after that
(reads, schemas, lineage, fingerprints) works on the plan the job would have had
with the query written there.

| What | How |
|---|---|
| Did a `SET` run? | It is seen before it runs, and may fail or only be explained. Spark gives a variable a new `VariableDefinition` each time it is set, so the next use tells. Until then the statement is only *announced*; if several were, all of them count |
| A value computed from other variables | It has their sources, so a loop that adds to a variable a thousand times has one source for each query in it, not a thousand |
| A DataFrame written later | Each use is marked, in the first plan it is seen in, with the sources its variable had then |
| A `FOR` loop's row | Spark sets the loop's variables, named as its query's columns, to constants. They come from every query the script has run with a column of that name. A script's queries are kept as long as Spark keeps its variables |
| `VALUES (x)`, `EXECUTE IMMEDIATE` | Spark evaluates `x` while it analyses these. The hint rule that sees `CALL` first asks the check rules about a `LostVariables` that names the variables in them |
| A plan kept in a command's own field (Delta's `MERGE`), a subquery in a command's own expressions (a Delta `UPDATE`'s new value) | Both are looked in. The second is read by the translator for any command, on Spark 3.5 too |

Anything not known is refused, not passed: a variable set by nothing the rule
saw, one that takes its value from it, and every variable of the session once
following a statement that sets one has failed. (A stream's `foreachBatch`
session starts without the job's variables, so Spark finds none there.) In a session with only `injectCheckRule`, which has no hint rule, nothing
is followed, and a `SET` from a table or a script's `DECLARE` is refused.

