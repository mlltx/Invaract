# Positioning and Messaging

How Invaract is described, why, and what is left to fix. For anyone writing a page, a README, a talk or a
release note. The copy itself lives where readers see it: the homepage is `docs-site/src/content/docs/index.mdx`,
the worked examples are `docs-site/src/content/docs/introduction/three-bad-writes.md`, and the word list is in
`docs-site/DOCUMENTATION.md`. This document holds the reasoning and is not a second copy.

Checked against `main` on 2027-01-02. The Spark and Python examples were run that day.

## 1. The position

> **Invaract is an execution assurance layer for data jobs.** A contract says what a job should do. Invaract
> checks what it is about to do, and refuses a write that doesn't match.

Tagline:

> **Stop a data job from writing the wrong thing, before the write happens.**

For a platform team or an architect:

> Invaract checks Spark, Beam and Python jobs against one contract format, at the moment they run. A platform can
> attach it to Spark and Beam jobs without changing them, and a check an engine can't make is refused, not skipped.

### What changed from the proposal

| Proposed | Verdict | Why |
|---|---|---|
| "An execution assurance layer for data workloads" | Keep, with "jobs" for "workloads" | The category is accurate and unclaimed by the tools near it. "Workloads" promises queries, notebooks, training and dbt, which nothing here covers, and every page already says "job". |
| "Data contracts describe what a workload should do. Invaract verifies what it actually does." | Change both halves | Most data contracts (ODCS, dbt) describe a **dataset**; only an Invaract contract describes a job. And "actually does" is what a lineage tool reports, afterwards. Invaract's advantage is that it checks what a job is **about to do**. |
| "Stop a data job from writing the wrong thing, before the write happens." | Keep as it is | True on all three engines for writes Invaract sees. In Python the data reaches a staging area first, but no reader sees it until the run passes. |

"Assurance" needs care. It means "checked against what was agreed". It never means the results are correct, and it
is not a security boundary: see section 3.

## 2. The problem

A job carries expectations: what it reads, where it writes, which rows it changes. They live in a wiki, a ticket or
someone's memory. Nothing compares them with the job when it runs, so a job that breaks them succeeds.

| Approach | Question it answers | Why it misses a job writing valid rows to the wrong table |
|---|---|---|
| Data quality | Are these values good? | The values are good |
| Lineage, observability | What happened? | It reports the write, after it |
| Metadata, catalogs, governance | What is this data, and who owns it? | It describes the table, not this job |
| Table constraints | May this row go in this table? | The row may; the job may not |
| Storage permissions | May this identity write here? | Jobs often share an identity that may write to both |
| **Execution assurance** | May this job do what it is about to do? | It doesn't miss it |

Say what the others do better. Only they see rows, every writer, and jobs Invaract isn't attached to.

## 3. What is true today

Use this to check a claim. `docs-site/.../reference/what-each-engine-checks.md` is generated from each adapter's
declaration and is the authority; if the two differ, it wins.

| Area | Implemented | Partial, or with a condition | Not built |
|---|---|---|---|
| **Contract** | Inputs, outputs, locations, schemas, format, save mode, partitioning, CSV options, rules, value constraints, versions and compatibility | `ref://` and `registry://` need a platform to set them up; the registry server is a separate repository | Reading an ODCS or dbt file as it is |
| **Spark 3.5** | Checks the plan of each write before it runs. Attached by launch settings. Delta, Iceberg, Parquet, CSV, Hive, Avro, JDBC, Kafka, ClickHouse | Streaming writes; Iceberg merge-on-read `UPDATE`; ClickHouse `UPDATE` and `MERGE` are not translated | Seeing RDD writes, or code on executors |
| **Spark 4.1** | The same checks | **Beta**: not run on managed platforms or across machines | Spark 4.0, 4.2 |
| **Beam** | Checks the whole pipeline before its runner gets it. Java and Python | Columns only where the pipeline states them; transformation rules in Java only, for schema transforms | Value checks, column lineage, fingerprints |
| **Python** | Checks each read and write made through the `invaract` package; publishes a run's outputs together or not at all; can check every row's values | Reads and writes around the package are caught only with the lint or strict mode on. Not on PyPI | Anything between a read and a write |
| **Transformation IR** | One form for Spark and Beam plans. Unknown steps are kept as unknown, never dropped | A Python job's own code is one unknown step | |
| **Enforcement** | Refuses a violation, and refuses what it can't check | On Spark, writes made before the refused one have happened. Undeclared reads and added columns are refused by default on Spark only | |
| **Fingerprints** | Spark, opt-in: a hash of a job's logic, to see what changed between runs | | Beam, Python |
| **Lineage** | OpenLineage events with the contract's verdict, on every engine | Column lineage on Spark only | |
| **Values** | Spark: proves some rules from the code. Python: checks rows | | Statistics, freshness, volumes, on any engine |
| **Where a job runs** | Spark: country, region and hosting | | Where data is stored; masking |

### Spark and Python are not the same product experience

This is the easiest thing to get wrong, so never describe them in one sentence without the difference.

| | Spark | Python |
|---|---|---|
| The job changes | No | Yes: each read and write goes through `invaract` |
| Invaract sees | the engine's plan, including joins and filters | the reads, the writes and the frames passed in |
| A refusal stops | the write before it starts | publication of the run's outputs; the code has run |
| A missed write | one made without a query plan | one made around the package |

### Claims to avoid

| Don't say | Because | Say |
|---|---|---|
| "Guarantees", "proves your pipeline is correct" | It compares a job with a contract | "Checks that a job matches its contract" |
| "Prevents any unauthorized write" | RDD writes, file code and detached jobs are unseen | "Refuses a write that doesn't match, for writes it can see" |
| "No code changes" without naming the engine | Python needs them | "On Spark and Beam, without changing the job's code" |
| "Blocks reads" | An undeclared read stops the write that uses it | "Refuses a write that used data it shouldn't have" |
| "Nothing was written" on Spark, for a job with several writes | Earlier writes stand | "That write didn't happen" |
| "Works on Databricks, EMR, Glue" | Never run there by this project | "Tested on open-source Spark" |
| "Production-ready", "enterprise-grade" | Early-stage | Say what is tested |

## 4. Three levels of message

Keep them apart. A page for one level links to the next; it doesn't blend them.

| Level | Reader | Message | Evidence |
|---|---|---|---|
| **Today, for one job** | Data engineer | A mistake fails your job, with the fix in the error, instead of breaking someone's dashboard. Start with a dry run that drafts the contract. | Three Bad Writes, Stopped |
| **Today, for a platform** | Platform engineer, architect | One contract format and one set of organization-wide rules for Spark, Beam and Python jobs you didn't write. Watch first, then enforce job by job. Settings can be locked so a job can't turn them off. | Roll Out Across Your Platform; What Each Engine Checks |
| **Later** | Someone judging direction | The checks don't depend on an engine, so new kinds of job need an adapter, not a new product. | `ROADMAP.md`, always labeled as not built |

On AI: one claim is true today. Invaract checks what a job does, so it makes no difference whether a person or an AI
wrote it. Agent interfaces are on the roadmap. Contracts for model training, documents and images are an idea with no
plan behind them, and must be labeled that way.

## 5. Terms

The short list for writers is in `docs-site/DOCUMENTATION.md`. These are the decisions behind it.

- **Contract.** What one job is expected and allowed to do. It contains schemas and may contain rules for values, but
  its subject is the job. Say "contract" after the first "data contract", because "data contract" makes readers think
  of a dataset's schema.
- **Job / workload.** "Job". Use "pipeline" for Beam, which is Beam's own word. Keep "workload" out of the docs.
- **Execution.** One run of a job. In prose, "run".
- **Verification / enforcement.** Verification is the comparison; enforcement is refusing the write because of it. A dry run does
  neither: it records. In guides, "check" and "refuse" say the same with less effort.
- **Transformation IR.** "A common form of every engine's jobs", then the name and a link. Never in a tagline.
- **Adapter.** The part that understands one engine. Readers need the word only to see why engines differ.
- **Violation.** One disagreement between a job and its contract, with a code such as `OUTPUT_LOCATION_MISMATCH`.
  A write Invaract can't check is a violation too (`UNVERIFIABLE_WRITE`).
- **Policy.** Always "organizational policy" (rules about contracts) or "data location policy" (where a job may run).
  A contract's own rules are "rules".
- **Data product.** Don't use it. Invaract has no such thing: it has outputs.

## 6. Homepage structure

| # | Section | The reader leaves knowing |
|---|---|---|
| 1 | Hero | What it is, what it does, where to click |
| 2 | The job succeeded. The data was gone. | The problem, and why their tools miss it |
| 3 | With Invaract, the write never starts | The difference, as a contract and a real refusal |
| 4 | Try it on a job you have | It takes a jar and two settings |
| 5 | How it works | Contract, adapter, common form, compare |
| 6 | What it can stop | Whether it covers their worry |
| 7 | One contract format, three kinds of job | What their engine gets, honestly |
| 8 | It works with what you have | They needn't replace anything |
| 9 | What it doesn't do | Whether to trust the rest |
| 10 | Where it could go next | Direction, labeled as not built |
| 11 | Start here | Their own starting page |

Two departures from the brief. **Trying it comes fourth, not last**: a developer who is convinced by the example should
not scroll past the architecture to act. **Limits get their own section**: an architect looks for them, and a page that
volunteers them is easier to believe.

## 7. Examples

| Example | Shows | Checks that would pass it |
|---|---|---|
| A backfill aimed at the live table | **The lead.** Preventing beats detecting: 12 rows of history became 2, with exit status 0 | Data quality, schema, constraints |
| A report that starts reading customer data | Dependencies are part of a contract | A schema check: the output is unchanged |
| A `MERGE` that misses half its key | Looking at the job, not the data | A value check: every status is valid |

A plain Python example is in the Python quick start, where one bad output stops both from being published.

## 8. What to do next

Done with this document: the homepage, the examples page, the README, the contract concept page, the category table in How
It Compares, and the writers' word list.

| Priority | Change | Why |
|---|---|---|
| **1. Now** | Publish `spark-v0.15.0`, or point the docs at `0.14.0` until it is | The Spark quick start's `curl` returns 404: on 2027-01-02 the newest `spark-v` release was 0.14.0. Every reader who tries Spark stops there. |
| **1. Now** | Publish `invaract` to PyPI (the one-time setup is in `docs/RELEASING.md`) | The Python quick start begins with a JDK, sbt and seven sbt builds, which most Python developers won't do. |
| **2. Soon** | Fill in the GitHub repository's description and topics | Both are empty, so search results and link previews say nothing. Suggested: "Stop a data job from writing the wrong thing, before the write happens. Execution assurance for Spark, Beam and Python." Topics: `data-contracts`, `apache-spark`, `apache-beam`, `data-engineering`, `pyspark`. |
| **2. Soon** | Check in CI that every download URL in the docs exists | It would have caught the first row. |
| **2. Soon** | Rewrite `MISSION.md` | It says "proven to conform" and "make data transformations provable", which the engine doesn't do, and it has dbt and governance examples that aren't built. |
| **3. Later** | Merge *Why use it?* into *What is Invaract?* and the homepage | Three pages now make the same case. |
| **3. Later** | Add the lead example to `demo/` with a `dev/` command | Readers could run it themselves, and CI would keep the page true. |
| **3. Later** | Update `docs/COMPATIBILITY.md` | Its quick reference names Spark 3.5.7 as primary; it is 3.5.9. |
