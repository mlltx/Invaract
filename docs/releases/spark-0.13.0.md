A job and a contract that work with 0.12.1 work with this version, unless the job deletes every row with a predicate such as
`WHERE 1 = 1` under a contract that forbids it (below). There was no 0.12.2 release. Download the jar for your Spark, check it against its
`.sha256`, and use it in place of the old one. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

| Your Spark | Jar |
|---|---|
| 3.5, Scala 2.12 (verified on 3.5.6, 3.5.7, 3.5.9 and 3.5.10) | `invaract-spark-adapter-0.13.0.jar` |
| 4.1, Scala 2.13 (**beta**, verified on 4.1.4) | `invaract-spark-adapter-4.1_2.13-0.13.0.jar` |

## New

- **Spark 4.1, as a beta.** The same settings, contracts and violations as on Spark 3.5. It is tested on a small standalone
  cluster, but not across several machines or on a managed platform: try it there in dry run first.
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
- **Spark 3.5.10 is verified**, so Invaract no longer warns about it, and `spark.invaract.requireVerifiedVersions=true`
  accepts it.
- **One call to install Invaract from code:** `.withExtensions(ContractEnforcementRule.install(_, rule))`. It replaces
  `.withExtensions(_.injectCheckRule(rule))`, which still works the same on Spark 3.5; on Spark 4.1 only the new call checks
  `CALL` statements.
- **Contract metadata is in the logged draft too.** `spark.invaract.contract.metadata.owner=...` only reached the drafts sent
  to a sink.

## Fixed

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
- **`spark.sql("INSERT ...").collect()` sent a second `WRITE` event**, with a `rowCount` of 0. It now sends one.
- **A short stream's last report could be lost.** If a stream ended before Spark passed on its progress, the rows it wrote
  were never reported to your notification sink or OpenLineage. They now are.
- **Dry run's log keeps each finding on one line.** With no sink, a line break in a location, a policy's description or an
  error message could start a new log line that looked like Invaract's own. It is now written as `\n`.
