---
title: Why use it?
description: The problem Invaract solves, why it checks before the write, and when it is and isn't a good fit.
sidebar:
  order: 2
---

## The problem

Someone changes a job. A column disappears, a type changes, or the output lands in the wrong
folder. The job succeeds. Hours or days later a report breaks, and somebody works backwards to
find out why.

Most teams have tools near this problem, but none that stops it:

- a **contract** or a wiki page says what the dataset should look like;
- a **lineage tool** records what the job did, afterwards;
- a **data quality tool** looks at the rows, usually once they are written;
- a **catalog** lists the dataset.

Nothing compares the job with the promise before the data lands. That is what Invaract does.

## Why check before the write

Once bad data has landed, someone may already have read it, and putting it right means finding
every copy. A write that was refused needs no cleaning up: the target still holds what it held
before. On Spark the check happens while the query is analyzed; on Beam, before the pipeline is
handed to its runner. A plain Python job's outputs are held back until the whole run has
passed.

This goes for values too. On Spark, Invaract reads from the job's code whether `amount` can ever be
negative, or an order appear twice, [without reading a row](/guides/verifying-static-data-quality/).

## Why check the job, not just the schema

Comparing two schemas can't show **how** the data was made: that a `MERGE` missed a key, a
`DELETE` had no filter, or a job read a table it shouldn't have. Invaract reads the engine's own
plan of the job, so it sees all three. A plain Python
job has no such plan: there, Invaract checks each read and write but can't see the code between
them ([what it checks](/guides/using-invaract-with-python/#what-it-checks)).

## Why you can trust a pass

A checker that lets through what it doesn't understand gives false confidence. Invaract
[refuses what it can't verify](/concepts/fail-closed/), and is open about
[what it can't see at all](/concepts/what-invaract-cannot-see/).

## When Invaract is a good fit

- You want a bad write to fail, not to log a warning.
- You run Spark, Beam or Python jobs that write to
  [connectors it supports](/reference/connector-support/).
- You need the same guarantee on jobs you don't own.

You don't need to have contracts already. A dry run drafts them.

## When it isn't (yet)

- **You need to know the numbers are right.** Invaract doesn't check business logic.
- **You need checks on the rows themselves**, on Spark or Beam, such as how many are missing. Use a data quality tool,
  alongside Invaract if it helps: see [How Invaract Compares](/introduction/how-it-compares/).
- **You use another engine**, such as Flink's own API, dbt or a warehouse's SQL. There is no
  adapter for those.
- **You use Spark 4.0, or Spark 3.5 built for Scala 2.13.** Invaract runs on
  [Spark 3.5 for Scala 2.12, and Spark 4.1 as a beta](/reference/spark-version-support/).

## Next

[Run Invaract on one of your jobs](/getting-started/run-on-your-platform/). It starts with a dry
run, which blocks nothing.
