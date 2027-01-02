---
title: The Transformation IR
description: The common form every adapter describes a job in, what it keeps, what it loses, and what happens to operations it can't describe.
sidebar:
  order: 3
---

The **transformation IR** (intermediate representation) is a small tree of nodes that says what a
write does: what it reads, what it does to it, and where it puts the result. Each
[adapter](/concepts/adapters/) builds it from its engine's own description. The checks are written
against the IR, not against Spark or Beam, so there is one implementation of each check.

| Plan nodes | Expression nodes |
|---|---|
| `Read`, `Write`, `Project`, `Filter`, `Join`, `Aggregate`, `Union`, `Sort`, `Limit`, `Window`, `Generate`, `Expand`, `UnknownPlan` | `ColumnReference`, `Literal`, `Alias`, `Cast`, `Arithmetic`, `Comparison`, boolean `AND`/`OR`/`NOT`, `Conditional`, `Function`, `AggregateCall`, `UDF`, `StructField`, `StructConstruct`, `UnknownExpression` |

## The same write on two engines

Spark describes the whole transformation:

```text
Write(file:/srv/revenue/data/out/revenue, format=parquet, saveMode=overwrite)
└─ Aggregate
   ├─ Filter(file:/srv/revenue/data/in/orders.status = <hidden string>)
   │  └─ Read(file:/srv/revenue/data/in/orders)
   ├─ GROUP BY file:/srv/revenue/data/in/orders.region
   ├─ region = file:/srv/revenue/data/in/orders.region
   └─ total = SUM(file:/srv/revenue/data/in/orders.amount)
```

The same logic written as a Beam pipeline with Python functions:

```text
Write(data/out/revenue, format=parquet)
└─ UnknownPlan(row (ParDo))
   └─ UnknownPlan(sum (CombinePerKey))
      └─ UnknownPlan(key (ParDo))
         └─ UnknownPlan(paid (ParDo))
            └─ Read(data/in/orders)
```

Both know what is read and what is written, so both can check location, format and columns. Only
the first knows there is a filter and a sum, so only there can a rule such as
`required_filter_columns` be checked. In a Python job the middle is a single
`UnknownPlan(the job's own Python code)`.

(Literal values are shown as `<hidden string>` in messages when they are text.)

## What is kept, and what is lost

**Kept:** dataset locations and catalog identity, write format and save mode, join types and
conditions, filter conditions, grouping and aggregates, which columns each expression refers to.

**Not kept:**

- **Physical execution.** Shuffles, join strategies, partitions and optimizer choices are gone. The
  IR is what the job asks for, not how it runs.
- **Schemas.** A `Read` doesn't list its columns. Schemas are passed to verification separately,
  from the engine's own types.
- **The inside of functions.** A user-defined function is a `UDF` node that records its name and
  the columns passed in.
- **Data.** The IR is built from the description of a job, not from rows.

The IR describes structure, not meaning. It can show that `total` is `SUM(amount)`; it cannot say
whether `amount` was the right column.

## Operations an adapter can't describe

Translation doesn't fail on something unfamiliar. It marks it:

- An unfamiliar **plan** node becomes `UnknownPlan`, with its inputs still translated underneath,
  so a read is never hidden by the step above it.
- An unfamiliar built-in **function** becomes a `Function` with its name and arguments.

An unknown step does **not** by itself refuse a write. What matters is what the checks need from it:

| What is unknown | Result |
|---|---|
| A whole command or final step that may write data | Refused: [`UNVERIFIABLE_WRITE`](/concepts/fail-closed/) |
| A step in the middle, and the contract only checks locations and columns | Checked as usual |
| A step in the middle, and a value constraint must be proved through it | Refused: `DATA_QUALITY_UNPROVEN` |
| A rule about the transformation that the engine can't evaluate | Refused: `UNSUPPORTED_CONTRACT_FEATURE` |
| A cached or checkpointed Spark plan that hides what is behind it | A declared input not found is recorded as unverifiable, **not refused** ([see guarantees](/concepts/guarantees/#where-a-check-does-not-refuse)) |

## Column lineage

Lineage walks the IR and reports, for each output column, which source columns it comes from and
how: passed through, computed, or through something opaque. Spark only. It feeds
[sensitivity tags](/reference/contract-format/#sensitivity-tags),
[OpenLineage](/guides/openlineage/) and rules about how datasets are used. Spark puts a
`.checkpoint()`'s original plan back before translating, where it saw that plan being made.
