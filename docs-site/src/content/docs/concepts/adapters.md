---
title: "Adapters: What Each Engine Can See"
description: How Invaract attaches to Spark, Apache Beam and plain Python jobs, what each can inspect, and where each can stop a job.
sidebar:
  order: 2
---

An adapter is the engine-specific part of Invaract. It finds out what a job is about to do and
describes it in the [IR](/concepts/transformation-ir/); everything after that is shared. Adapters
differ because engines do: Spark can describe every column of a query, a Beam pipeline describes
its steps but not what is inside a function, and a Python script describes nothing at all.

## Comparison

| | Spark | Beam | Python |
|---|---|---|---|
| **Attached by** | `spark.plugins` setting | `--runner` option | `invaract` package calls |
| **Code changes** | None | None | Each read and write |
| **Inspects** | Analyzed query plans and commands | The built pipeline graph | Each call to the package |
| **Sees the logic** | Yes; user functions are opaque | Steps; functions are opaque | No |
| **Schemas from** | Spark's types | What the pipeline states | The data frame |
| **Decides** | Before each write | Once, before submission | Per call; publishes at the end |
| **On refusal** | That write doesn't happen; earlier ones stay | Nothing runs | Nothing is published |
| **Output never written** | Reported at job end | Refused up front | Nothing is published |
| **Undeclared input** | Refused by default | Refused if option set | Always refused |
| **Undeclared output column** | Refused by default | Refused if option set | Refused if option set |
| **Rules on logic** | Yes | Java only, partly | No |
| **`MERGE` rules** | Delta, Iceberg | Doesn't apply | Doesn't apply |
| **Value constraints** | Proved from the plan | Not checked | Checked on rows, if on |
| **Lineage, fingerprints** | Yes | No | No |

The options are `rejectUndeclaredInputs` and `rejectUndeclaredFields`.

The full list, check by check, is generated from each adapter's own declaration:
[What Each Engine Checks](/reference/what-each-engine-checks/). Note the undeclared column and
input rows: **the defaults are not the same**. To hold every engine to the same strictness, set
both options explicitly.

Whatever the engine, a contract that relies on a check the adapter declares it can't make is
refused with `UNSUPPORTED_CONTRACT_FEATURE`, not run with that part skipped. Reports that only
inform, such as fingerprints, are left out with a warning instead.

## Spark

- **Integrates** as a Spark plugin that installs a check on every query Spark analyzes. Use
  [`spark.plugins`](/guides/installing-the-enforcement-rule/): Spark fails to start if it can't load
  the plugin, whereas a missing `spark.sql.extensions` class is only a warning and the job runs
  unchecked.
- **Inspects** writes from the DataFrame API and SQL, row-level changes, streaming writes, some
  table statements (`DROP`, `TRUNCATE`, `ALTER`) and Iceberg procedures. See
  [Connector Support](/reference/connector-support/).
- **Enforces** by throwing `ContractViolationException` while Spark is still planning the query.
- **Limits:** anything with no query plan (RDD actions, code on executors, data collected to the
  driver) is [not seen](/concepts/what-invaract-cannot-see/). Spark Connect works because the check
  runs on the server. Spark 4.1 support is [beta](/guides/using-invaract-with-spark-4/).

## Apache Beam

- **Integrates** as a wrapper runner. It receives the finished pipeline, checks it, and passes it to
  the runner you name. Python pipelines are sent to the same checker in Beam's portable form.
- **Inspects** the IO steps it recognizes, and the columns the pipeline states for them.
- **Enforces** by not submitting the pipeline.
- **Limits:** a function's body is opaque, so lineage, fingerprints and value rules are not
  available. A write inside a function in the middle of a pipeline can't be seen. A write whose
  destination is computed per element is refused. A location is the one the IO states: for a file
  write, the file name **prefix** (`data/out/revenue`), not necessarily a folder.

Guides: [Java](/guides/using-invaract-with-apache-beam/),
[Python](/guides/using-invaract-with-beam-python/).

## Python jobs

- **Integrates** through calls the job makes. The package reads the input from the contract's
  location, and writes the output there, so the job names datasets rather than paths.
- **Inspects** what passes through those calls: names, columns, types and empty values. It does not
  read or parse the code between them, so the IR holds the reads, the write, and an unknown step
  labelled *the job's own Python code*.
- **Enforces** by staging each output and publishing all of them only if the whole run passed.
- **Limits:** a file written with pandas or `open()` directly bypasses the package. Two opt-in
  guards look for that: [`invaract-lint` and `INVARACT_STRICT`](/guides/python-unchecked-reads-and-writes/).
  Which reads fed which output is not known, so every read counts toward every later write.
  Publishing is not one transaction across storage systems: if publishing one output fails, those
  that can be [put back](/reference/python-storage/) are, and others stay published.

Guide: [Use Invaract with Python Jobs](/guides/using-invaract-with-python/).
