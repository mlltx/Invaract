---
title: What is Invaract?
description: What Invaract does, what it checks, what it doesn't, and who it is for.
sidebar:
  order: 1
---

Invaract stops a data job from writing something it wasn't supposed to write. It is an **execution
assurance** layer: it checks that a job does what was agreed, at the moment the job runs.

You describe what a job may read and write in a **data contract**, a YAML file. Invaract checks
each write against it **before the write happens**. If they disagree, the write is refused, the
target keeps what it had, and the error says what is wrong and how to fix it.

It works with **Apache Spark** jobs, **Apache Beam** pipelines (Java and Python) and **plain
Python** jobs (pandas, Polars, DuckDB). On Spark and Beam you attach it with launch settings;
the job's code doesn't change. A Python job makes one change: it reads and writes through the
`invaract` package.

## How it works

1. **You get a contract.** A [dry run](/guides/dry-run-mode/) drafts one from what the job
   really does, and you review it.
2. **You attach Invaract to the job**: a `--conf` on `spark-submit`, or a `--runner` option on
   Beam, or its reads and writes moved to the `invaract` package in Python.
3. **Invaract reads the job's plan**, the engine's own description of what it is about to do,
   and compares it with the contract. A plain Python job has no plan, so there Invaract checks
   each read and write as the job makes it.
4. **A write that matches runs as usual. One that doesn't is refused.** This is a real refusal:

   ```
   Contract violation: 'orders_daily@0.1.0' rejected this transformation. Write aborted.
   ...
   Why it violates the contract (1 violation):
     1. [OUTPUT_LOCATION_MISMATCH] contract declares output location '/data/paid_orders_wrong' but the plan writes to 'file:/data/paid_orders'
   ```

[Three Bad Writes, Stopped](/introduction/three-bad-writes/) shows complete jobs, with and without Invaract.

## What it checks

| Question | Declared as |
|---|---|
| Does the job read only what it should? | `inputs` |
| Does it write to the right place, in the right format and save mode? | `outputs` |
| Does the output have the right columns and types, and no extra ones? | `schema` |
| Does it join, group and filter on the right columns? | [transformation rules](/guides/enforcing-transformation-rules/) |
| Does a `MERGE`, `UPDATE` or `DELETE` touch only what it should? | [row-level rules](/guides/enforcing-dml-rules/) |
| Does the job's code guarantee a value rule, such as "status is one of these"? | [`constraints`](/guides/verifying-static-data-quality/) |
| Does the contract itself follow your organization's rules? | an [organizational policy](/guides/enforcing-organizational-policy/) |

Not every engine can check everything:
[What Each Engine Checks](/reference/what-each-engine-checks/) has the full table.

## What it verifies today

The checks above are about the **shape** of a job, not whether its answers are right:

- It can't tell you that a `SUM` is the correct sum.
- On Spark it doesn't scan rows, so it can't find that 2% of a column is blank. Use a data
  quality tool for that; [How Invaract Compares](/introduction/how-it-compares/) shows how they
  fit together.
- It doesn't enforce masking, or where data is stored. Where a Spark job may *run* it does check:
  [Restrict Where a Job Runs](/guides/restricting-where-a-job-runs/).
- It can't see data written outside a Spark query, such as `rdd.saveAsTextFile`:
  [What Invaract on Spark Cannot See](/concepts/what-invaract-cannot-see/).

## Who it's for

- **Teams that own jobs**, who want a mistake to fail their job instead of breaking someone
  else's dashboard.
- **Platform teams**, who want one guarantee across jobs they didn't write and can't change.

## Project status

Invaract is early-stage and open source (Apache 2.0). It is tested on every change against real
jobs on [these Spark and Beam versions](/reference/spark-version-support/) and
[these connectors](/reference/connector-support/). Released Spark jars are on
[GitHub](https://github.com/mlltx/Invaract/releases), not yet on Maven Central. The
Python package is not on PyPI yet: you
[build its wheel](/getting-started/python-quick-start/#get-the-package).

## Next

- **One job:** [Run Invaract on Your Spark Platform](/getting-started/run-on-your-platform/)
- **Many jobs:** [Roll Out Across Your Platform](/getting-started/roll-out-across-your-platform/)
- **Not Spark:** [Beam pipelines](/getting-started/run-on-beam/), in Java or Python, or
  [Python jobs](/getting-started/python-quick-start/)
