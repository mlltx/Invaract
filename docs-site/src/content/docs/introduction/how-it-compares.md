---
title: How Invaract Compares
description: What Invaract does that data quality tools, dbt contracts, schema registries, Delta constraints and lineage agents don't, what they do that it doesn't, and which to use together.
sidebar:
  order: 3
---

If you already use a data quality tool, dbt contracts or a lineage agent, you probably don't
need to replace it. Invaract answers a different question, at a different moment:

> Is this job about to read and write what its contract says?

We call that **execution assurance**. Put beside its neighbours:

| | The question it answers | Looks at |
|---|---|---|
| Data quality | Are these values good? | rows |
| Observability and lineage | What happened? | past runs |
| Governance and catalogs | What is this data, and who owns it? | descriptions |
| Table constraints | May this row or column go into this table? | one table |
| **Execution assurance** | May *this job* do what it is about to do? | the job |

It reads the plan of the job, not the rows, and it answers **before** the write runs. Tools
that look at rows answer questions Invaract can't, such as "are 2% of these emails blank
today?"

## At a glance

| Tool | What it checks | When | On a failure |
|---|---|---|---|
| **Invaract** | What a Spark job, Beam pipeline or Python job reads and writes: datasets, locations, columns, types, save mode, and rules on joins, grouping and `MERGE`/`DELETE` | Before each write (on Beam, before the pipeline starts) | The write doesn't happen |
| [Great Expectations](https://docs.greatexpectations.io/docs/core/trigger_actions_based_on_results/run_a_checkpoint/), [Soda](https://docs.soda.io/reference/data-source-reference-for-soda-core/spark-dataframe), [Deequ](https://github.com/awslabs/deequ) | The rows of a table or DataFrame: nulls, ranges, uniqueness, volumes | Where you call it, in the pipeline or on a schedule | Reported; your pipeline decides what to do |
| [Pandera](https://pandera.readthedocs.io/) | A pandas or Polars frame's columns, types and values, against a schema in Python code | Where you call `validate` | An exception in your code |
| [Data Contract CLI](https://github.com/datacontract/datacontract-cli) | A table, against an ODCS contract | When you run `datacontract test` | The command fails |
| [dbt model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts) | The column names and types a dbt model returns | Before dbt builds the model | The model doesn't build |
| [Lakeflow expectations](https://docs.databricks.com/aws/en/ldp/expectations) | Each row of a dataset in a Lakeflow pipeline | While the pipeline runs | Warn, drop the row, or stop the update |
| [Delta schema enforcement](https://delta.io/blog/2022-11-16-delta-lake-schema-enforcement/) and [constraints](https://delta.io/blog/2022-11-21-delta-lake-contraints-check/) | The columns and rows written to one Delta table | As the table is written | The write fails |
| A [schema registry](https://docs.confluent.io/platform/current/schema-registry/fundamentals/data-contracts.html) | The messages in a topic | As they are serialized and read | The message is rejected |
| [openlineage-spark](https://openlineage.io/docs/integrations/spark/), [Spline](https://absaoss.github.io/spline/) | Nothing: they record what a job read and wrote | As the job runs | Not applicable |

## When to add Invaract

Invaract is worth adding when one of these is true:

- **You want to stop a bad write, not hear about it.** The target keeps what it held before.
- **You can't change the jobs.** On Spark and Beam, Invaract attaches through the job's launch settings. The job
  needs no import, decorator or extra step.
- **You care how the data was made.** A schema check can't tell that a job read a table it
  shouldn't have, joined without a key, or ran a `DELETE` with no filter.
- **You need one rule across every team.** An
  [organizational policy](/guides/enforcing-organizational-policy/) applies to every contract,
  and a contract's author can't switch it off.
- **Your outputs aren't all in one format.** The same contract works for Delta, Iceberg,
  Parquet, CSV, Hive, JDBC and others: see [Connector Support](/reference/connector-support/).

## When to keep what you have

- **Checks on values.** Keep Pandera, Great Expectations, Soda or Deequ for null rates,
  freshness, row counts and anything statistical. On Spark, Invaract can only show that a value
  rule holds when the job's own code guarantees it
  ([Verify Static Data Quality](/guides/verifying-static-data-quality/)). On Beam it makes no value
  checks. It doesn't scan rows on either.
  In a plain Python job it can check each row against simple rules, such as a range, a list of
  values or a unique key ([Check Data Values at Run Time](/guides/checking-data-values-at-run-time/)).
- **dbt projects.** Invaract has no dbt adapter. Keep dbt's contracts for dbt models, and use
  Invaract for the Spark, Beam and Python jobs around them.
- **A schema registry.** It protects every message from every producer, including ones Invaract never
  sees. Invaract adds which topics a job reads, and the tables and files it writes. In a Beam Java
  pipeline it sees a Kafka record's `key` and `value`, not the fields inside an encoded message.
- **Constraints on a Delta table.** They hold for every writer, including ones Invaract isn't
  attached to. Keep them.
- **Data that doesn't come from a job you launch**, such as a file a supplier uploads. Check it
  with a tool that reads the data.

Lineage agents are the exception: Invaract publishes OpenLineage itself, so it can replace
one. [Move from openlineage-spark or Spline](/guides/move-from-openlineage-spark-or-spline/)
shows how to run both and compare first.

## Using them together

A common arrangement for a Spark job:

1. Invaract checks each write as it starts. A write to the wrong place, or with a missing or
   mistyped column, stops there.
2. The job writes.
3. Your data quality tool checks the rows, and no longer needs to check that columns exist.

In a plain Python job, run a Great Expectations checkpoint or a Pandera `validate` on the frame
before `invaract.write`. If it raises, the run fails and none of its outputs are published.

## Next

- Run Invaract on one of your [Spark jobs](/getting-started/run-on-your-platform/) or
  [Beam pipelines](/getting-started/run-on-beam/). It starts in dry run, which blocks nothing and
  drafts the contract for you.
- [Quick Start for Python](/getting-started/python-quick-start/), for a pandas, Polars, DuckDB or
  pyarrow job.
- [Bring your existing contracts and rules](/guides/bring-existing-contracts/) from ODCS, dbt,
  Pandera or a data quality tool.
- [What Invaract on Spark Cannot See](/concepts/what-invaract-cannot-see/): its limits, before
  you rely on it.
