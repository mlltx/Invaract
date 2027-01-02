---
title: Verification vs. Enforcement
description: How a contract is evaluated against a job, and when and how each engine can act on the result.
sidebar:
  order: 4
---

**Verification** produces a verdict: pass, or a list of violations. **Enforcement** is what an
adapter does with it. Verification is the same code everywhere. Enforcement is not.

## Verification

For each write, Invaract collects every violation rather than stopping at the first:

1. Can this engine check everything the contract and settings ask for?
2. Which declared output is this write? Its location (or catalog table) must match one.
3. Are the declared inputs read, and nothing else?
4. Do format, save mode, partitioning, catalog registration and columns match?
5. Do the contract's rules hold for the transformation?
6. Can the value constraints be shown to hold? By default, one that can't be shown refuses the write
   ([`requireProvenConstraints`](/guides/verifying-static-data-quality/)).

Each [violation](/reference/violation-types/) has a type, a message and a way to correct it. The
refusal also prints what the contract expects and the plan Invaract saw.

Locations are compared as text after normalizing them, and a relative declared location matches any
location ending in it: see [Location matching](/reference/contract-format/#location-matching).

## Enforcement

| Engine | Where the decision is applied | How a failure appears |
|---|---|---|
| Spark | A check rule inside Spark, on each query's analyzed plan, before it runs | `ContractViolationException` from the line that wrote |
| Beam | A wrapper runner, before the pipeline is submitted | `ContractViolationException` (Java), `ContractViolation` (Python) |
| Python | The package, before staging and again before publishing | `ContractViolation`, exit status 1; `CheckNotRun`, exit status 2 |

"Dry run" turns enforcement off on every engine: nothing is refused, and drafts of contracts are
reported instead. See [Dry-Run Mode](/guides/dry-run-mode/).

## On Spark

Spark has two hooks, and Invaract uses each for what it can do:

| | Check rule | Query listener |
|---|---|---|
| Runs | Before a query executes | After it has executed |
| Can block | Yes | No |
| Used for | The verdict, and the `ContractValidationEvent` | The `WriteEvent`, with row counts and versions |

The check rule judges writes, and also statements that remove or change a table without writing
rows, Iceberg procedures, and any command it doesn't recognize. Ordinary queries that only read are
translated and let through.

`df.write.mode("overwrite").saveAsTable(...)` on Spark 3.5 drops the old table before planning the
new write. Invaract checks the write before the drop, with
[two exceptions](/concepts/what-invaract-cannot-see/#replacing-a-table-with-saveastable-on-spark-35).

## On Apache Beam

The runner checks every write in the built pipeline before submission. A violation stops the job
before anything has read or written data. There is no listener, so a `ContractValidationEvent` is
published per check and no `WriteEvent`. See
[Use Invaract with Apache Beam](/guides/using-invaract-with-apache-beam/).

## In a plain Python job

There is no plan to check in advance, so Invaract gates the moment data becomes visible.

```text
read -> check -> your code
write -> check -> stage
run ends
  pass: publish all
  fail: publish nothing
```

Your code does run, and may have worked for an hour before a refusal, but no reader sees output
that broke the contract. Side effects your code has on its own (an API call, a direct file write)
are not undone.
