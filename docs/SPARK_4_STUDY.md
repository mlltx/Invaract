# Spark 4: feasibility study

**Date:** 2026-12-25. **Code studied:** `main` at `df22d4a` (Spark adapter 0.12.2). The trial edits were made in a throwaway
copy. What has been done since is in ["What it would take"](#what-it-would-take); the first release with a Spark 4 jar, a beta, is 0.13.0.

## The answer

**It is feasible, and smaller than expected.** The Spark adapter, moved to Scala 2.13 with about 30 changed lines, passes 97% of its
own tests on Spark 4.1.4, and it already checks and blocks real PySpark jobs on Spark 4.1.4 and 4.3.0.

**What stood in the way.** On Spark 4, an Iceberg `CALL` such as `rollback_to_snapshot` runs before a check rule is asked about it, so
in the trial a call the contract forbids went through. That is now closed (below, and step 4).

**Recommendation:** go ahead, for Spark 4.1 and later, with a jar per Spark minor release beside the Spark 3.5 one.

## What was measured

| Step | Result |
|---|---|
| Shared modules on Scala 2.13.17 (`contract`, `ir`, `fingerprint`, `verification-core`, `adapter-testkit`) | All 2,603 tests pass. No source changes; deprecation warnings had to be muted, since `fingerprint` treats warnings as errors |
| Spark adapter against Spark 4.1.4: compiling | 31 errors, fixed by changing 24 lines in 8 files |
| Its tests, first run | 1,222 pass, 67 fail, 29 canceled (the same number as on 3.5: they need external databases or are opt-in) |
| Its tests, after four more small fixes | 1,255 pass, 34 fail |
| The same source compiled against other releases | 4.2.1 and 4.3.0: no errors. 4.0.5: 17 errors, all from streaming classes that moved in 4.1 |
| Real PySpark jobs, one jar, on 4.1.4 and 4.3.0 | Dry run drafts a contract; a good contract lets the write through; a bad one blocks it with nothing written |
| New ways to run SQL: `EXECUTE IMMEDIATE`, SQL scripts, a loop in a script | A forbidden write is blocked in each, on both releases |
| Today's jar (0.12.2, Scala 2.12) on Spark 4.1.4 | The job stops with `NoClassDefFoundError: scala/Serializable`. Nothing is written, but the message does not say why |

The tests ran with every dependency version pin removed (see "What it would take", step 3). Not measured in the trial, and since then
held in CI: the lineage cross-check, mutation testing, coverage, Windows and Spark Connect. So are a
standalone cluster and YARN with HDFS, their processes on one machine, Java 17, JDBC against real databases, every TPC-DS and TPC-H
query, and an application that makes thousands of writes. Still not measured: several machines, Kubernetes, or any managed platform.

## The gap that matters: Iceberg `CALL`

Spark 4 runs a stored procedure while it is still analysing the statement (`InvokeProcedures`). Invaract's check rule comes after
analysis and sees only the procedure's result. In the trial, a rollback the contract forbids removed the rows.

- **Affected:** Iceberg procedures that change a table: rollback, cherry-pick, set current snapshot, fast forward, publish
  changes, add files, migrate, snapshot. On Spark 3.5 these are all checked today.
- **An earlier hook fixes it.** `injectResolutionRule` is too late: it never sees the call. `injectHintResolutionRule` runs first. A
  prototype there refused the rollback and all the rows were still in the table.
- **Done (step 4).** The rule there analyses the call once in the form `EXPLAIN` uses, which resolves it without running it, and
  the check rules then see it as on Spark 3.5 (`EagerStatements`, docs/SPARK_ADAPTER.md). A job that installs Invaract in its own code has
  to use `ContractEnforcementRule.install`; with `injectCheckRule` alone it gets a warning.
- **Nothing else runs this way** in 4.1.4 or 4.3.0: `Call` is the only command Spark marks `ExecutableDuringAnalysis`.

A second gap was found and closed in the trial. An Iceberg copy-on-write `UPDATE` of a column the contract does not allow went
through, because Spark 4.1 wraps the plan in one more layer (`__row_operation`) and `updatedColumnsOfReplaceData` then found no
changed columns. It now answers "cannot tell", which is refused, whenever it does not recognise the plan, on Spark 3.5 too.

## The 34 tests that failed

All were dealt with in step 4, and the adapter's tests pass on 4.1.4.

**16 needed work in the adapter:**

| Cause | Tests |
|---|---|
| Iceberg `CALL`, above | 6 |
| Delta 4: `TRUNCATE` has a new command name, so it is refused as unverifiable instead of being judged; the column lineage of a schema-evolving `MERGE` is lost | 3 |
| Spark 4 builds a session's rules twice, so a dry run publishes its summary twice, one of them empty | 2 |
| One `saveAsTable` gets two write keys, so it would be counted as two writes | 2 |
| ClickHouse tables are now named with their catalog (`ch.db.table`), so a contract written for 3.5 may not match | 1 |
| Function parameters that are new in Spark 4 need classifying for fingerprints | 1 |
| Iceberg now accepts an append with missing columns that Spark 3.5 rejected; check that the contract still catches it | 1 |

**18 were put down to the tests alone.** One group was not: the ANSI mode ones, below.

| Cause | Tests |
|---|---|
| Spark 4 turns ANSI mode on by default, and the tests expect it off. Spark 4.1 also moved the setting into another object for arithmetic, so the configuration fingerprint missed it there: fixed in the adapter | 6 |
| Spark's or ClickHouse's own refusal has other wording or another type, or a CSV charset name is no longer accepted | 6 |
| Compiled code and map comparison differ on Scala 2.13 (fixed in step 2) | 2 |
| A test-only step that Spark 4 analyses more strictly | 2 |
| Iceberg's test catalog needs a new setting | 1 |
| Spark 4.1 itself keeps a stopped application in memory (it does so without Invaract). The test is canceled where that is so | 1 |

Spark 4.1 also has 27 commands that 3.5 did not. Three were handled in the trial, and the rest were refused under a contract. Each has
now been looked at ([docs/SPARK_ADAPTER.md](SPARK_ADAPTER.md), "New commands in Spark 4"). Two could not simply be allowed: a
variable set from a table, and the variables of a SQL script, bring a table's rows to a write with nothing to say where they came from. So where a
variable's value came from is followed ("SQL variables on Spark 4" there).

## Connectors

| | Spark 4.0 | 4.1 | 4.2 | 4.3 |
|---|---|---|---|---|
| Delta Lake | 4.4.1 | 4.5.0 | 4.5.0 | 4.5.0 |
| Iceberg | 1.12.0 | 1.12.0 | none yet | none yet |
| ClickHouse | 0.11.0 | 0.11.0 | 0.11.0 | none yet |

The newest release of each on Maven Central on the date above. Spark 4.1 is the newest line with all three.

## What it would take

Five steps, each its own pull request or a few, and each leaving the Spark 3.5 jar for Scala 2.12 as it is. Changed on 2026-12-27 after
[a comparison with other projects](#how-other-projects-do-it): Scala and Spark now move one at a time, and there is a jar per Spark
minor release.

1. **Build the shared modules for both Scala versions. Done:** each has `crossScalaVersions`, and CI's `scala-213` job tests them on
   2.13. No main code changed.
2. **Build the adapter for Scala 2.13, still on Spark 3.5. Done:** two lines of main code changed, the source is the same for both
   Scala versions, and the same CI job runs its tests. What differs in the tests is in `src/test/scala-2.12` and
   `src/test/scala-2.13`.
3. **Build it for Spark 4.1, then 4.2. Done for 4.1:** the adapter and its tests compile for 4.1, in CI too. The Spark version chooses the
   Scala version, so a wrong pair cannot be built. Five classes that Spark 4 renamed or moved are named in one file per Spark major
   version, `SparkClasses`; the rest of the source is shared but for a few small files. The versions pinned to fix known
   vulnerabilities were worked out again for 4.1, and its libraries are scanned on their own (`docs/CVE_REMEDIATION.md`, section 7ao).
   4.2 waits for Iceberg to release for it.
4. **Close the gaps. Done:** the `CALL` hook, the rest of the 34, and a decision on each new command. CI runs the adapter's tests on
   4.1.4.
5. **Release it as a beta. Done:** the rule for how long a version is supported and when one is dropped is in the user documentation
   ("Engine Version Support"), `invaract-spark-adapter-4.1_2.13` is in each
   `spark-v` release from 0.13.0, a job with the wrong jar stops with a message naming both versions, and the user documentation has
   "Use with Spark 4". In the trial the wrong jar did not always stop a job: attached with `spark.sql.extensions` it wrote unchecked.
6. **Take it out of beta.** CI holds 4.1 to the checks 3.5 is held to (docs/SPARK_ADAPTER.md, "Spark version compatibility"). On a
   cluster too (`check_spark_cluster.py`). Left: the managed platforms users run, each tested on its own, and some weeks of real jobs.

## How other projects do it

Read from the builds of Delta Lake, Iceberg, Hudi, Comet and OpenLineage, and of Spark 3.5 itself, on 2026-12-27.

| Question | What they do | Here |
|---|---|---|
| Code that no Spark version changes | Delta builds it once, apart from its Spark modules | The same: the shared modules |
| Code that differs per Spark version | Delta and Comet add source folders per version, or per range of versions, to one shared codebase; Hudi has a module per version. Iceberg copies the whole integration per version, about 150,000 lines each | Folders. A file moves to one only when it has to differ |
| Code that differs per Scala version | Spark 3.5 has `scala-2.12` and `scala-2.13` folders for a few files | The same, needed only in tests so far |
| Scala's patch version | Comet's guide: exactly the one Spark is built with, or `NoSuchMethodError` at run time | 2.13.17 is Spark 4.1's; 4.2 and 4.3 have 2.13.18. See below |
| Jars | One per Spark minor release for Delta, Iceberg, Hudi and Comet. OpenLineage has one for all | One per minor release |
| Adding a Spark version | Comet's guide: compile, then its own tests, then Spark's, then announce it as experimental. Iceberg has beta, maintained, deprecated and end of life | Steps 3 to 5 |
| CI on a pull request | Delta tests the oldest and newest Spark version and only compiles those between, and tests all of them on `master` | To decide in step 3 |

**Scala first, then Spark.** The trial moved both at once and could not tell their failures apart. On Spark 3.5 with only Scala changed,
1,280 of the adapter's tests passed and 9 failed, all from Scala. Seven had one cause: `SchemaDdlSupport` finds
`CatalogV2Util.applySchemaChanges` by its parameter types, and `Seq` is another type on 2.13, so every `ALTER TABLE` on a declared output
was refused.

**The Scala patch version.** Build with the oldest one among the Spark versions a jar is for: a newer library on the cluster is fine, an
older one may lack something. Including Spark 4.0 would mean 2.13.16. Spark 3.5 for Scala 2.13 comes with 2.13.8, which the tests do not
show, since they bring their own. Measured on 2026-12-27: all 33,335 references to Scala's library in the 2.13 jar exist in 2.13.8, and under
Spark 3.5.9's own `spark-submit` for Scala 2.13 a PySpark job was checked, a bad contract blocked it, and its fingerprints were those of the
2.12 jar.

**Why not one jar for all of Spark 4.** It would load: every one of the 2,274 references to Spark in the trial's classes exists in 4.1.4,
4.2.1 and 4.3.0. But the `CALL` gap was a change in what Spark does, with no missing method to show for it. OpenLineage can skip what it does
not recognise; Invaract has to stop a write. A jar that names its Spark version says what was tested.

## Decisions to make

1. **Which Spark 4 versions?** Spark now has a feature release every quarter, and most get fixes for six months
   ([its policy](https://spark.apache.org/versioning-policy.html)). Recommended: release for 4.1, the only line with Delta, Iceberg and
   ClickHouse, and for 4.2, which gets 18 months; test on 4.3 without releasing for it; then release for 4.5, the long-term one, planned for
   early 2027. Skipping 4.0 avoids another variant of the streaming code. Check first which versions your managed platforms run: if one is
   on 4.0, include it.
2. **Fingerprints.** ANSI mode being on by default changes a job's configuration fingerprint when it moves to Spark 4. That is
   accurate, since the job can behave differently, but users should be told. A Scala function's code fingerprint can move too, when the job
   is compiled for 2.13. The rest stays the same: 40 PySpark writes run on 3.5.9 and on 4.1.4 (joins, windows, aggregates,
   subqueries, casts, dates, JSON, nested and higher-order functions) had equal logic, code, equivalent and overall fingerprints, and with
   ANSI mode the same on both, equal configuration fingerprints too (measured 2026-12-27). The cross-check's corpus then found writes whose
   logic fingerprint did move: SQL inserts into tables and Iceberg deletes and updates, fixed, and an Iceberg copy-on-write `MERGE`, which
   Spark 4 runs another way and which users are told about.
3. **How long to keep Spark 3.5.** Spark itself fixes its security problems until November 2027. Nothing here forces an answer now.
