---
title: Invaract and Other Tools
description: How Invaract compares with Pandera, Great Expectations, Soda, dbt model contracts, the Data Contract CLI and lineage tools, and when to use which.
sidebar:
  order: 3
---

You may already check your data with another tool. This page says what Invaract adds, what it doesn't do, and how to
move a Pandera schema over. Most teams don't have to choose: Invaract can run beside any of these.

## The difference in one paragraph

Most data quality tools answer "is this data good?" for a table or a data frame you hand them. Invaract answers "did this
**job** do what its contract says?": what it read, where it wrote, in which format and save mode, and with which columns. It
answers before the output is visible to anyone, and refuses the write if the answer is no. A platform team can also require
things of every contract, across Spark, Beam and Python jobs, with one policy document.

## Side by side

| Tool | What it checks | When | Where Invaract differs |
|---|---|---|---|
| [Pandera](https://pandera.readthedocs.io/) | A data frame's columns, types and values, against a schema in Python code | Where you call `validate` | Also holds the job to its declared inputs, location, format and save mode, and publishes all of a run's outputs or none. The contract is YAML, shared with Spark and Beam jobs. Pandera has far richer value checks. |
| [Great Expectations](https://docs.greatexpectations.io/docs/core/introduction/gx_overview/) | A batch of data, against a suite of expectations | When you run a checkpoint, which returns results and runs the actions you configure | The write itself is refused; you don't connect a result to a decision. Great Expectations has far more kinds of check, and reports for people to read. |
| [Soda Core](https://github.com/sodadata/soda-core) | Data in a database, warehouse or DuckDB, against a YAML contract of its own | When you verify the contract | Checks the job before its output is published, rather than the data where it is stored. Soda has far more kinds of check. |
| [dbt model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts) | A model's columns and types | When dbt builds the model | Covers jobs dbt doesn't run: Python, Spark and Beam. Invaract has no dbt adapter. |
| [Data Contract CLI](https://cli.datacontract.com/) | Data in a server, against an ODCS contract | When you run `datacontract test` | Checks the job that produces the data. Invaract's contract has its own layout, so an ODCS file [needs converting](/troubleshooting/faq/#can-i-use-my-existing-odcs-contracts-as-is). |
| [OpenLineage](https://openlineage.io/) agents | Nothing: they record lineage | As the job runs | Invaract [publishes OpenLineage events](/guides/openlineage/) too, with each write's verdict. On Python, lineage stops at datasets: no column lineage. |

## Keep your current tool when

- you need **statistical or cross-row checks**: uniqueness, distributions, row counts against yesterday, freshness.
  Invaract's value checks are per row (`equals`, `oneOf`, `range`, `length`, and a comparison with another column);
- you check **data no job of yours writes**, such as a table a vendor loads;
- you want **reports and profiling** for people to browse.

## Use Invaract when

- a consumer has been broken by a renamed column, a changed type, or output written to the wrong place or in the wrong mode;
- half-finished output is a problem: one of a job's tables was replaced and the next one failed;
- a platform team needs the same rules on every job, including jobs it doesn't own;
- you run more than one of Spark, Beam and plain Python and want one contract format.

## Move a Pandera schema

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

## Run beside Great Expectations or Soda

Leave your suites and scans where they are. Move the job's reads and writes to Invaract, and drop the checks the contract now makes: column
names, types, empty values, allowed values, ranges. Keep the statistical ones. A Great Expectations checkpoint on a data frame
goes before `invaract.write`; if it raises, the run fails and nothing is published.

## Moving Spark lineage?

[Move from openlineage-spark or Spline](/guides/move-from-openlineage-spark-or-spline/) covers running Invaract beside either
one and switching over.

## Next

- [Quick Start for Python](/getting-started/python-quick-start/)
- [Run Invaract on Your Spark Platform](/getting-started/run-on-your-platform/)
- [What Each Engine Checks](/reference/what-each-engine-checks/)
