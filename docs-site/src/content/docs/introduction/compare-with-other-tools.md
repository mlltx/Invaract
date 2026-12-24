---
title: Using Other Tools Already?
description: How Invaract fits next to Great Expectations, Soda, dbt contracts, a schema registry or a lineage tool, and when you don't need it.
sidebar:
  order: 3
---

Invaract checks one thing: that a Spark job, Beam pipeline or Python job is about to write what
its contract says, **before it writes**. Most teams who try it already have a tool for data
quality, schemas or lineage. In most cases you keep that tool and add Invaract in front of it.

## At a glance

| You use | It looks at | When | Invaract adds |
|---|---|---|---|
| [Great Expectations](https://docs.greatexpectations.io/docs/core/introduction/gx_overview/) or [Soda](https://docs.soda.io/data-testing/git-managed-data-contracts/verify-a-contract) | The values in a batch or table | When you run a validation on data that exists | A check of the job itself, before there is any data |
| [dbt model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts) | The columns and types a dbt model returns | Before dbt builds the model | The same kind of check for Spark, Beam and Python jobs that dbt doesn't run |
| A [schema registry](https://docs.confluent.io/platform/current/schema-registry/fundamentals/data-contracts.html) | The messages in a topic | As they are serialized and read | Where the job reads and writes, and outputs that aren't topics: files, tables, BigQuery |
| A lineage tool, such as [OpenLineage](https://openlineage.io/docs/) with Marquez or DataHub | What a job read and wrote | As it runs | A verdict that can stop the job, published to the same place |
| Your own schema assertions in code | What the author remembered to check | Wherever they put it | One format for every job, attached without editing the job |

## If you use Great Expectations or Soda

Keep it for what it does and Invaract does not: rules about **values**, such as "amount is never
negative" or "at most 1% of emails are missing". On Beam, Invaract makes no value checks at all.

What Invaract takes over is **structure**: the wrong folder, a missing or renamed column, a
changed type, the wrong format. You find those out at launch, without paying for the run and
without bad data to clean up. A common split:

1. Invaract checks the pipeline in CI and again at launch.
2. The pipeline runs.
3. Great Expectations or Soda checks the values it wrote.

## If you use dbt model contracts

Keep them for your dbt models: Invaract has no dbt adapter. Use Invaract for the pipelines that
load the tables those models read, so that both sides of the hand-over are under a contract.

## If you use a schema registry

Keep it. It protects every message from every producer, including ones Invaract never sees.
Invaract checks the pipeline as a whole: which topics it reads, which tables and files it writes,
and that each declared output is written at all. For Kafka in a Beam Java pipeline it sees the
`key` and `value` columns, not the fields inside an encoded message.

A schema registry is not the same thing as Invaract's
[contract registry](/guides/using-a-contract-registry/), which stores whole contracts by id and
version.

## If you use a lineage tool

Keep your backend. Invaract publishes [OpenLineage events](/guides/openlineage/) itself, with the
contract verdict attached, so passes and refusals show up next to the lineage you have. On Spark it also publishes
column lineage, and you can [move over from openlineage-spark or Spline](/guides/move-from-openlineage-spark-or-spline/)
step by step. On Beam it publishes the datasets a pipeline reads and writes, without column
lineage.

## If you already have contracts

Contracts shaped after the Open Data Contract Standard are close to Invaract's format but not
identical: see [Can I use my existing ODCS contracts as-is?](/troubleshooting/faq/#can-i-use-my-existing-odcs-contracts-as-is).
If you have none, you don't start from a blank page: a
[dry run](/guides/dry-run-mode/) drafts one from a job you already have.

## When you don't need Invaract

- All your transformations are dbt models or warehouse SQL. There is no adapter for those.
- Your only concern is the values in the data, not where it lands or what shape it has.
- You need proof that the business logic is right. Invaract
  [doesn't check that](/introduction/what-is-this/#what-it-verifies-today).

## Try it without risk

You can try Invaract on a job that is already covered by another tool. A dry run blocks nothing,
and on Beam you can check a pipeline without running it at all.

- [Run it on a Beam pipeline](/getting-started/run-on-beam/)
- [Run it on a Spark job](/getting-started/run-on-your-platform/)
- [Use it with a Python job](/guides/using-invaract-with-python/)
