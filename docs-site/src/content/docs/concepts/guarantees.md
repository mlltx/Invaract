---
title: What Invaract Guarantees, and What It Doesn't
description: The exact conditions under which a write is refused, where a check does not refuse, and what lies outside Invaract altogether.
sidebar:
  order: 5
---

## The guarantee

> A write that Invaract **sees**, and that does not meet the contract in a way the engine's adapter
> **can check**, is refused before it takes effect.

Both qualifications matter. This is not a promise that a pipeline is compliant. It is a check on the
operations that pass through the adapter.

## Conditions

All of these must hold:

1. **Invaract is loaded.** On Spark use `spark.plugins`. With only `spark.sql.extensions`, a missing
   jar or a misspelt class name is a warning in the log, and the job writes unchecked.
2. **It is enforcing.** Dry run blocks nothing.
3. **The operation goes through the adapter** (next section).
4. **The settings are the ones you meant.** A job can set `spark.invaract.*` or `INVARACT_*` itself.
   A platform team should [pin them](/guides/locking-settings-for-a-platform/).
5. **The job isn't trying to get round it.** Invaract runs inside the job's own process. It protects
   against mistakes. It is not a security boundary against code written to evade it. Use storage and
   catalog permissions for that.

## Inside and outside each adapter

| Engine | Checked | Outside its view |
|---|---|---|
| Spark | DataFrame and SQL writes, `MERGE`/`UPDATE`/`DELETE`, table drops and alterations | RDD actions, code on executors, data collected to the driver, file system calls ([list](/concepts/what-invaract-cannot-see/)) |
| Beam | Writes through recognized IO steps; unrecognized final steps are refused | A write made inside a function in the middle of the pipeline |
| Python | `invaract.read` and `invaract.write` | pandas, `open()`, database clients and so on used directly (unless [strict mode or the linter](/guides/python-unchecked-reads-and-writes/) is on) |

For example, on Spark this job writes outside its contract's location and **succeeds**:

```python
spark.read.parquet("data/in/orders").rdd.map(str).saveAsTextFile("data/out/finance")
```

An RDD action has no query plan. The only sign is a `MISSING_OUTPUT` in the driver's log when the
job ends, because the declared output was never written, and the exit status is still 0 (set
`spark.invaract.failOnMissingOutput=true` to make it 1).

## When compliance can't be established

Normally, not knowing means refusing:

| Situation | Result |
|---|---|
| A command Invaract doesn't recognize (Spark), or a final step it doesn't (Beam) | `UNVERIFIABLE_WRITE` |
| A plan too deeply nested to check | `UNVERIFIABLE_WRITE` |
| A write of a DataFrame built from an RDD, with undeclared inputs rejected (Spark's default) | `UNVERIFIABLE_WRITE` |
| The contract needs a check this engine can't make | `UNSUPPORTED_CONTRACT_FEATURE` |
| A value constraint nothing proves | `DATA_QUALITY_UNPROVEN` |
| A row-level rule, and the change can't be read from the plan | `RULE_UNVERIFIABLE_DML` |
| The Python or Beam-Python checker can't run | `CheckNotRun`: nothing is published or submitted |
| The contract is missing or invalid | The job is refused |

### Where a check does not refuse

- **A declared input that may be hidden.** If a Spark plan holds a cache or checkpoint Invaract
  can't see behind (one made before Invaract was installed, or evicted), a declared input not found
  is recorded as `unverifiableInputs` and the write goes ahead. The same boundary can hide a read
  the contract doesn't declare.
- **An unknown step that no check depends on.** Location and column checks don't need to understand
  the middle of a transformation.
- **A declared output never written (Spark).** Found at the end, after the other writes.
- **A setting you turned off**, such as `requireProvenConstraints=false`.
- **Events that can't be delivered** don't stop a job unless `requireEventDelivery` is set.

## What a pass does not mean

A pass says the job read what it may, wrote where and as it should, with the columns declared. It
does **not** say:

- the numbers are right. A `SUM` of the wrong column with the right name and type passes;
- the input data was correct, complete or fresh;
- the business logic is what anyone intended.

## Data quality is a different check

| | Question | When it can answer |
|---|---|---|
| Execution checks (Invaract) | Is this job doing what it is allowed to? | Before the write |
| Data quality validation | Are these values acceptable? | Once there are values |

Each misses what the other catches: a perfectly valid table can be written to the wrong place, and
the right job in the right place can load bad values from upstream. Invaract can prove some value
constraints from a Spark plan, and checks rows in Python jobs when asked, but neither replaces
validating your data.

## What is verified about Invaract itself

Each engine's declaration of what it checks is tested by running real jobs against a shared set of
scenarios: [What Each Engine Checks](/reference/what-each-engine-checks/). That is evidence for the
listed cases, not a proof that no job can get past a check. If you find one that does, please
[report it](https://github.com/mlltx/Invaract/issues).
