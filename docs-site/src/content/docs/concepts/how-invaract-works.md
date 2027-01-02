---
title: How Invaract Works
description: The five parts of Invaract, and what happens from writing a job to a write going ahead or being refused.
sidebar:
  order: 0.5
---

Invaract compares what a job **does** with what a contract **allows**, and refuses what doesn't
match. This page follows that from one end to the other. Two things to hold on to:

- The contract and the checks are the same on every engine.
- What Invaract can see of a job, and the moment it can stop it, depend on the engine.

## Five parts

```text
Contract      what the job may do (YAML)
   |
Adapter       finds out what it is doing
   |
IR            one description for all engines
   |
Verification  compares it with the contract
   |
Enforcement   lets it happen, or refuses it
```

| Part | What it does | Depends on the engine? |
|---|---|---|
| [Contract](/concepts/data-contracts/) | Declares datasets, columns, and optionally rules about the transformation | No |
| [Adapter](/concepts/adapters/) | Hooks into the engine, and describes each write in the IR | Yes, completely |
| [Transformation IR](/concepts/transformation-ir/) | A small set of plan and expression nodes. What an adapter can't describe is marked unknown | The form doesn't; how much of it is filled in does |
| [Verification](/concepts/verification-vs-enforcement/) | Location, format, save mode, columns, catalog, rules, value constraints | No |
| [Enforcement](/concepts/verification-vs-enforcement/) | Aborts a write (Spark), holds back a submission (Beam), or publishes nothing (Python) | Yes |

Verification has no engine in it. Spark, Beam and the Python package hand it the same things, so
`OUTPUT_LOCATION_MISMATCH` means the same on all three. [The same contract on three
engines](/concepts/one-contract-three-engines/) shows it.

## From a job to a decision

| Step | What happens | Who does it |
|---|---|---|
| 1. A job is developed | An ordinary Spark job, Beam pipeline or Python script | You |
| 2. A contract is supplied | Written by hand, or drafted by a [dry run](/guides/dry-run-mode/) and reviewed. Named by a setting: a file path or `registry://<id>@<version>` | You, or a platform team |
| 3. The adapter attaches | Spark: `--conf spark.plugins=...`. Beam: `--runner=...`. Python: the job reads and writes through the `invaract` package | Configuration on Spark and Beam. **Code changes on Python** |
| 4. The contract is loaded | Parsed, [validated](#what-happens-to-the-contract) and completed from settings (locations, organizational policy) | Automatic |
| 5. The job's operations are inspected | Spark: each analyzed query plan. Beam: the built pipeline. Python: each `invaract.read` and `invaract.write` | Automatic |
| 6. They are described in the IR | Reads, writes, and as much of the transformation as the engine shows | Automatic |
| 7. The contract is evaluated | Every check the contract and settings ask for; all violations are collected together | Automatic |
| 8. A decision is made | Pass or fail. A contract that needs a check the engine can't make fails | Automatic |
| 9. The operation happens, or doesn't | See below | Automatic |

Step 3 is the only one where the engines differ in what you must do. With the Python package,
`INVARACT_AUTO_RUN=true` opens the run for a job that has no `@invaract.job()`, but only reads and
writes made through the package are checked.

## When each engine decides

### Spark: one write at a time

```text
df.write.parquet(path)
  -> Spark analyzes the query
  -> Invaract checks the analyzed plan
       pass: Spark runs it and commits
       fail: ContractViolationException;
             this query never runs
next write
  -> the same, for that write alone
application ends
  -> declared output never written?
```

Invaract does not see a plan of the whole job, because Spark never makes one. So **writes made
before a refused one have already happened**, and an output the job never writes is found only at
the end. Your code may catch the exception and carry on: the refused write still doesn't happen.

### Beam: the whole pipeline, before it is submitted

```text
pipeline is built
  -> InvaractRunner receives it
  -> every step is translated and checked
       pass: handed to the real runner
       fail: nothing is submitted
```

Nothing has read or written data when Beam's decision is made. Nothing is observed while the
pipeline runs.

### Python: as the job runs, published at the end

```text
read("orders")
  -> counts empty values
  -> checker: a declared input?
your code runs
write(df, "revenue")
  -> checker: names, columns, types
  -> staged where no reader looks
function returns
  -> checker: all outputs written?
       yes: publish every staged output
       no:  publish nothing
```

A refusal raises `ContractViolation` and **nothing the run wrote is published**. The checker is a
separate program that is told names, types and counts of empty values, not your rows. (With
[value checks at run time](/guides/checking-data-values-at-run-time/) on, the package evaluates
the constraints and reports how many rows broke each, with examples.)

## What happens to the contract

1. **Parsed.** A missing `id`, an unreadable `version` or a dataset with no `location` stops here.
2. **Validated.** Every problem is collected. Errors (duplicate names, a contract with no outputs)
   refuse the job; warnings (an unknown field type, a dataset with no fields) are logged.
3. **Completed.** `ref://` locations are resolved, and an
   [organizational policy](/guides/enforcing-organizational-policy/) can add rules and options or
   refuse the contract.
4. **Applied.** Each write is matched to a declared output by its location or catalog table name,
   then held to that output and to the inputs it may read.

## Records of each decision

With a [notification sink](/guides/notification-sinks/) configured, each check publishes an event
with its verdict and violations. Spark and Python also publish an event for each completed write.
[OpenLineage](/guides/openlineage/) events and, on Spark,
[fingerprints](/guides/fingerprinting-transformations/) are opt-in. None of these decides anything:
turning them on or off doesn't change what is allowed (unless you set `requireEventDelivery`).

## Next

- [Adapters: what each engine can see](/concepts/adapters/)
- [What Invaract guarantees, and what it doesn't](/concepts/guarantees/)
