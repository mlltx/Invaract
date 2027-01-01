A job and a contract that work with 0.12.1 work with this version, with three exceptions:

- a job that deletes every row with a predicate such as `WHERE 1 = 1`, under a contract that forbids it;
- a contract whose data-quality rules only looked proven, such as a column called never null because it is a cast;
- a contract with a misspelt rule type (`oneof`), which is now invalid.

Each is described below. If your contracts have `constraints`, do a run with `spark.invaract.requireProvenConstraints=false` first:
the driver's log then names each rule that is not proven, and goes on.

There was no 0.12.2 release. Download the jar for your Spark, check it against its
`.sha256`, and use it in place of the old one. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

| Your Spark | Jar |
|---|---|
| 3.5, Scala 2.12 (verified on 3.5.6, 3.5.7, 3.5.9 and 3.5.10) | `invaract-spark-adapter-0.13.0.jar` |
| 4.1, Scala 2.13 (**beta**, verified on 4.1.4) | `invaract-spark-adapter-4.1_2.13-0.13.0.jar` |

## New

- **Spark 4.1, as a beta.** The same settings, contracts and violations as on Spark 3.5. It is tested on small
  standalone and YARN clusters, but not across several machines, on Kubernetes or on a managed platform: try it there in dry run first.
  [Use with Spark 4](https://mlltx.github.io/Invaract/guides/using-invaract-with-spark-4/) says what changes when a job moves,
  and the two uses of SQL variables that are refused.
- **SQL variables and scripts are followed, on Spark 4.1.** A write that uses a variable is checked, and its lineage shown, as
  if it read the tables the variable's value came from. The same goes for a script's variables and the row of its `FOR` loops.
- **Spark Connect, on Spark 4.1.** Attach Invaract to the server, and every client's writes are checked. Events name the
  client that wrote, and a client's dry-run summary is sent when it disconnects.
- **Dry run checks your organizational policy.** Set `spark.invaract.orgPolicy` on a dry run, and each draft contract's
  `selfCheck` says whether the policy would refuse it, before anything is enforced. A dry run still never stops a job. If you
  already set a policy on dry runs, where it was ignored, some drafts that were `PASSED` are now `FAILED` with an
  `ORG_POLICY_VIOLATION`.
- **Data-quality rules are proven for everyday code.** `WHERE amount >= 0` on a double column, `OR`, `greatest`/`least` clamps,
  `coalesce`, `count`, `sum`, `row_number`, `lpad`, `length(code) = 2`, a `fieldRange` a filter or a join compares, and more:
  jobs whose rules came out as not proven, and were refused, now pass as they are.
  [Data Quality Rule Examples](https://mlltx.github.io/Invaract/guides/data-quality-rule-examples/) has about a hundred queries, each
  with the rule it guarantees or breaks.
- **Spark 3.5.10 is verified**, so Invaract no longer warns about it, and `spark.invaract.requireVerifiedVersions=true`
  accepts it.
- **One call to install Invaract from code:** `.withExtensions(ContractEnforcementRule.install(_, rule))`. It replaces
  `.withExtensions(_.injectCheckRule(rule))`, which still works the same on Spark 3.5; on Spark 4.1 only the new call checks
  `CALL` statements.
- **Contract metadata is in the logged draft too.** `spark.invaract.contract.metadata.owner=...` only reached the drafts sent
  to a sink.

## Fixed

- **Some data-quality rules were `Guaranteed` when nothing guaranteed them.** `CAST(text AS INT)`, `try_cast`, `nullif`, a division,
  `to_date` and `get_json_object` were called never null, though each gives null for some input; a `UNION` whose branches have
  their columns in another order carried a rule to the wrong column; and `upper()` was taken to keep a text's length. These are now
  not proven, so by default a write that relied on one is refused with `DATA_QUALITY_UNPROVEN`. Add a `coalesce` or a filter, as
  the examples show.
- **Some correct jobs were refused with `DATA_QUALITY_VIOLATION`**: a filter wider than the rule (`WHERE amount >= 0` for a rule of 0
  to 100, now not proven), `WHERE quantity > 0` for `gte: 1`, a date constant, and `5.00` for a rule of `5`.
- **A constraint type Invaract does not know was ignored without a word.** A misspelt one (`oneof`) now makes the contract invalid,
  and the message has the right name. Any other (`pattern`) draws a warning when the job starts.
- **On Spark 3.5, a refused `df.write.mode("overwrite").saveAsTable(...)` left no table at all**, unless it was a Delta or Iceberg
  table: Spark drops the old table before it plans the new write. Invaract now checks the write before the drop, so the old table
  keeps its rows. This needs a job started with `spark-submit`, on Java 9 or later; elsewhere a warning in the log says so.
  [What Invaract Cannot See](https://mlltx.github.io/Invaract/concepts/what-invaract-cannot-see/#replacing-a-table-with-saveastable-on-spark-35)
  has the two cases that are left.
- **A job with the jar for another Spark could write unchecked.** Attached with `spark.sql.extensions`, an Invaract jar that
  Spark could not load left one warning in the log, and the job went on. A job with the wrong jar now stops when it starts,
  and the message names both versions. If you already moved jobs to Spark 4 with an older jar, search their logs for
  `Cannot use com.invaract.sparkadapter.InvaractSparkSessionExtension to configure session extensions`.
- **`forbid_unconditional_delete` let `DELETE FROM t WHERE 1 = 1` through.** A predicate that is true for every row now
  counts as no predicate, so the delete is refused with `RULE_UNCONDITIONAL_DELETE`.
- **A `MERGE` that only inserts was refused on Iceberg tables**, with `UNDECLARED_INPUT` for the table it writes to. Spark runs
  such a `MERGE` as an append, and Invaract took its look at the target for a read of another table.
- **`rowCount`, `bytesWritten` and `fileCount` were missing from `WRITE` events** of Parquet, CSV, JSON and ORC writes whose
  query joins or aggregates.
- **Some writes sent two `WRITE` events.** `saveAsTable`, `CREATE TABLE ... AS SELECT`, `INSERT OVERWRITE DIRECTORY`, and
  `spark.sql("INSERT ...").collect()` now each send one, with the rows, bytes and files written. A new Delta table's event has its
  `deltaVersion`, which was -1. If you halved your own counts to make up for this, stop.
- **`spark.invaract.failOnMissingOutput=true` had no effect in YARN cluster mode.** The driver exited with a failure, but YARN had
  already been told the job succeeded. YARN now reports a failure, with the reason.
- **A driver that starts many sessions kept them all in memory.** With a notification sink or OpenLineage on, each session a
  Thrift server, notebook server or similar started stayed in memory until the application ended, and had a sink of its own (with the
  Kafka sink, a connection each). Sessions are now let go of, and share a sink. A dry run's sessions also share one
  `DRY_RUN_SUMMARY`, where each used to send its own.
- **An application that never ends kept a record of every write**, to report outputs it never wrote. It now keeps only what is
  still unwritten. An OpenLineage run's closing event lists the first 1,000 datasets of a run.
- **Some fingerprints could change from one run to the next.** A query that reads a table twice, once in a subquery whose `HAVING`
  uses an aggregate it does not select (`WHERE id IN (SELECT id FROM t GROUP BY id HAVING sum(qty) > 1)`), had a fingerprint that
  depended on what else the driver had run before it. It no longer does, and fingerprints now say `version` 7. **After you upgrade,
  take a new baseline:** fingerprints of two versions are not compared. Only such a query's value differs from version 6.
- **OpenLineage's `emission=endOfRun` repeated the `errorMessage` facet** in the closing event of a run with several refused writes.
  It now has the last one.
- **A short stream's last report could be lost.** If a stream ended before Spark passed on its progress, the rows it wrote
  were never reported to your notification sink or OpenLineage. They now are.
- **Dry run's log keeps each finding on one line.** With no sink, a line break in a location, a policy's description or an
  error message could start a new log line that looked like Invaract's own. It is now written as `\n`.
