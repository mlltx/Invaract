---
title: Bring Contracts from ODCS, dbt or a Data Quality Tool
description: Turn an ODCS contract, a dbt model contract or a set of data quality checks into an Invaract contract, and know which rules to leave where they are.
sidebar:
  order: 2.5
---

You don't have to write contracts from nothing if you already describe your data somewhere.
There is no importer: Invaract drafts the contract from the job, and you copy across what your
existing source knows and the job doesn't.

## The quickest way

1. **Draft the contract from the job** with a dry run
   ([steps 2 and 3 here](/getting-started/run-on-your-platform/#get-it-running)). The draft
   already has every input, output, location, column and type, spelt the way Invaract reads them.
2. **Compare it with what you have.** A column in one and not the other, or with another type,
   is a disagreement between the job and its documentation. Find out which is right.
3. **Copy across what the draft can't know**, using the tables below: owners, descriptions,
   sensitivity, and which columns really are required.

## From ODCS

An [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard)
document can't be used as it is. ODCS describes a dataset. An Invaract contract describes a
**job**: what it reads (`inputs`) and what it writes (`outputs`). Given an unchanged ODCS
document, Invaract refuses the job's writes:

```
[INVALID_CONTRACT] contract '53581432-6c55-4ba2-a65f-72344a91553a@1.0.0' is invalid at 'outputs': Contract must declare at least one output dataset
```

Each ODCS schema object becomes an output of the job that produces it, or an input of a job
that reads it:

| ODCS (v3) | Invaract |
|---|---|
| `id`, `version`, `status` | the same keys |
| `servers[].location` (or its catalog, schema and table) | the dataset's `location` |
| `servers[].format` | the dataset's `format` |
| `schema[].name`, `description` | the dataset's `name`, `description` |
| `schema[].properties[]` | `schema.fields[]` |
| `physicalType: bigint` | `type: bigint` (or `long`): use the physical type, which is what Spark reports |
| `required: true` | `required: true` **and** `nullable: false`: see the note below |
| `primaryKey: true`, `unique: true` | `constraints: [{ type: unique }]`; for a key of several columns, on one of them, with `with: [the others]` |
| `logicalTypeOptions`: `minimum`, `maximum` | `constraints: [{ type: range, gte: ..., lte: ... }]` |
| `logicalTypeOptions`: `minLength`, `maxLength` | `constraints: [{ type: length, min: ..., max: ... }]` |
| `logicalTypeOptions`: `pattern` | `constraints: [{ type: pattern, regex: '...' }]` |
| `partitioned`, `partitionKeyPosition` | the same keys |
| `classification`, `tags` on a property | `sensitivityTags`, on the input field |
| `team`, `slaProperties`, `support`, ... | keep them at the top level. Invaract carries them and ignores them |
| `quality` | see [From a data quality tool](#from-a-data-quality-tool) |

:::note[required means two different things]
In ODCS, a `required` property may not be null. In Invaract, `required: true` says the
**column** must be there, and `nullable: false` says its **values** may not be null. Start with
`required: true, nullable: true`: Spark treats every column read from a file as nullable, so
`nullable: false` is refused unless the job itself rules nulls out, for example with
`WHERE customer IS NOT NULL` or `coalesce(customer, 'unknown')`.
:::

So this ODCS document:

```yaml
apiVersion: v3.0.2
kind: DataContract
id: paid_orders
version: 1.0.0
status: active
servers:
  - server: prod
    type: s3
    location: s3://bucket/paid_orders
    format: parquet
schema:
  - name: paid_orders
    properties:
      - name: order_id
        logicalType: integer
        physicalType: bigint
        required: true
      - name: customer
        logicalType: string
        physicalType: string
      - name: amount
        logicalType: number
        physicalType: double
```

becomes this contract for the job that writes it:

```yaml
id: paid_orders
version: "1.0.0"
status: active
inputs:
  - name: orders
    location: s3://bucket/orders
    format: csv
    schema:
      fields:
        - { name: order_id, type: long }
        - { name: customer, type: string }
        - { name: amount, type: double }
        - { name: status, type: string }
outputs:
  - name: paid_orders
    location: s3://bucket/paid_orders
    format: parquet
    saveMode: overwrite
    schema:
      fields:
        - { name: order_id, type: long, required: true, nullable: true }
        - { name: customer, type: string, required: true, nullable: true }
        - { name: amount, type: double, required: true, nullable: true }
```

`inputs` and `saveMode` are new: ODCS has nowhere to say them, and the dry run fills them in.

## From a dbt model contract

This is for a job outside dbt that should meet the same contract. Invaract doesn't check dbt
models.

| dbt | Invaract |
|---|---|
| the model's `name` | the output's `name` |
| the relation it builds (`catalog.schema.table`) | `location: catalog/schema/table`, with slashes: see [Tables](/reference/contract-format/#tables) |
| `columns[].name`, `data_type` | `schema.fields[].name`, `type` |
| a column being listed | `required: true` |
| constraint `not_null` | `nullable: false` (see the note above) |
| constraint `check` | sometimes `constraints`: see below |
| constraint `unique` | `constraints: [ { type: unique } ]`, with `with: [other, columns]` for a key of several |
| constraint `primary_key` | the same, with `nullable: false` on each column |
| constraint `foreign_key` | no equivalent: keep testing it on the data |
| `materialized: incremental` with `unique_key` | a [`merge_condition` rule](/guides/enforcing-dml-rules/) on those columns, if the job uses `MERGE` |

## From a Pandera schema

This schema and this contract output make the same checks:

```python
schema = pa.DataFrameSchema({
    "region": pa.Column(str, pa.Check.isin(["north", "south", "east"])),
    "total": pa.Column("int64", pa.Check.ge(0)),
})
```

```yaml
id: orders_report
version: "1.0.0"
outputs:
  - name: report
    location: data/out/report
    format: parquet
    saveMode: overwrite
    schema:
      fields:
        - name: region
          type: string
          required: true
          constraints:
            - { type: oneOf, values: [north, south, east] }
        - name: total
          type: long
          required: true
          constraints:
            - { type: range, gte: 0 }
```

| Pandera | In the contract |
|---|---|
| `Column(str)` | `type: string`, `required: true` |
| `Column("int64")`, `Column("float64")` | `type: long`, `type: double` |
| `nullable=True` | add `nullable: true` |
| `strict=True` | `INVARACT_REJECT_UNDECLARED_FIELDS=true` |
| `Check.isin([...])` | `constraints: [{ type: oneOf, values: [...] }]` |
| `Check.ge(0)`, `Check.le(100)` | `constraints: [{ type: range, gte: 0, lte: 100 }]` |
| `Check.notin([...])` | `constraints: [{ type: noneOf, values: [...] }]` |
| `Check.str_length(2, 10)` | `constraints: [{ type: length, min: 2, max: 10 }]` |
| `Check.str_matches(r"[A-Z]{2}$")` | `constraints: [{ type: pattern, regex: '^[A-Z]{2}$' }]`, with a `^`, as Pandera looks from the start of the text |
| `unique=True` | `constraints: [{ type: unique }]` |
| `DataFrameSchema(unique=["id", "day"])` | on `id`, `constraints: [{ type: unique, with: [day] }]` |
| `Check.unique_values_eq`, hypothesis tests, your own function | no equivalent: keep Pandera for these |

`schema.validate(df)` becomes `invaract.check(df, "report", contract="contract.yaml")` in a test or a notebook, and
`invaract.write(df, "report")` in the job. **Set `INVARACT_RUNTIME_DATA_QUALITY=true`** wherever a contract has `constraints`.
Without it, Python has nothing to check them with, and Invaract refuses the write rather than skip them.

For a frame with a region of `west` and a total of `-15`, both tools refuse it. Invaract says:

```text
Why it violates the contract (2 violations):
  1. [RUNTIME_DATA_QUALITY_VIOLATION] output field 'region' must meet its declared constraint (oneOf ['east', 'north', 'south']), but this write breaks it in 1 row(s), for example west
  2. [RUNTIME_DATA_QUALITY_VIOLATION] output field 'total' must meet its declared constraint (range gte 0), but this write breaks it in 1 row(s), for example -15
```

## From a data quality tool

Move the checks about the **shape** of the data. Keep the checks about its **values** where
they are, unless the job's own code guarantees them.

| The check, as Great Expectations names it | In Invaract |
|---|---|
| `ExpectColumnToExist` | `required: true`. Move it. |
| `ExpectColumnValuesToBeOfType` | the field's `type`. Move it. |
| the exact set of columns | Nothing to add: on Spark, a column the contract doesn't list is refused. Move it. |
| `ExpectColumnValuesToNotBeNull` | `nullable: false` if the job guarantees it. Otherwise keep it. |
| `ExpectColumnValuesToBeInSet` | a `oneOf` constraint if the job guarantees it (a `CASE` with fixed results). Otherwise keep it. |
| `ExpectColumnValuesToNotBeInSet` | a `noneOf` constraint if the job guarantees it (a filter). Otherwise keep it. |
| `ExpectColumnValuesToBeBetween` | a `range` constraint if the job guarantees it (a clamp). Otherwise keep it. |
| `ExpectColumnValueLengthsToBeBetween`, `...ToEqual` | a `length` constraint if the job guarantees it (a `substring`). Otherwise keep it. |
| `ExpectColumnValuesToMatchRegex` | a `pattern` constraint if the job filters on the same expression. Otherwise keep it. |
| `ExpectColumnValuesToBeUnique`, `ExpectCompoundColumnsToBeUnique` | a `unique` constraint if the job guarantees it (a `GROUP BY` on the key). Otherwise keep it. |
| `ExpectColumnPairValuesAToBeGreaterThanB` | a `fieldRange` constraint if the job guarantees it. Otherwise keep it. |
| anything with `mostly`, row counts, freshness, distributions | Keep it. |

Soda and Deequ checks divide the same way.

Don't copy value checks across in bulk. On Spark a `constraints` entry the job's code doesn't
guarantee refuses the write:

```
[DATA_QUALITY_UNPROVEN] the contract requires output field 'amount' to meet its declared constraint (>= 0), but nothing shows that it does
```

A plain Python job is different: there Invaract can check the rows themselves, with
[runtime data quality](/guides/checking-data-values-at-run-time/).

## Check the result

Run the job against the new contract in a test environment, then
[prove it blocks a bad write](/getting-started/run-on-your-platform/#get-it-running) (step 6).

## Next

- [Write a Contract](/guides/writing-a-contract/): the format, field by field.
- [How Invaract Compares](/introduction/how-it-compares/): which tool to use for what.
- [Roll Out Across Your Platform](/getting-started/roll-out-across-your-platform/): the same for
  many jobs.
