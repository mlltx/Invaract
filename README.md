<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
  <img src="assets/logo-light.svg" alt="Invaract" height="56">
</picture>

**Stop a data job from writing the wrong thing, before the write happens.**

Invaract is an execution assurance layer for data jobs. A contract says what a
job should do. Invaract checks what it is *about to do*, and refuses a write
that doesn't match. It works with Apache Spark, Apache Beam and plain Python jobs.

**[Documentation](https://invaract.com/)** ·
[What it stops, in three real jobs](https://invaract.com/introduction/three-bad-writes/) ·
[How it compares](https://invaract.com/introduction/how-it-compares/) ·
[What it can't see](https://invaract.com/concepts/what-invaract-cannot-see/)

## What it does

A backfill job should write to a staging folder. Its contract says so:

```yaml
outputs:
  - name: backfill
    location: /data/staging/daily_revenue
    format: parquet
    saveMode: overwrite
```

Someone launches it with the live folder as its target. Without Invaract, it
overwrites the finance history and exits with status 0. With Invaract:

```
Contract violation: 'revenue_backfill@1.0.0' rejected this transformation. Write aborted.
...
Why it violates the contract (1 violation):
  1. [OUTPUT_LOCATION_MISMATCH] contract declares output location '/data/staging/daily_revenue' but the plan writes to 'file:/data/finance/daily_revenue'
```

The finance folder is untouched. The rows were fine, so a data quality check would
have passed them, and only after the overwrite.

## Try it on a Spark job

No build, and no change to the job. Run it once in dry run, which blocks nothing
and prints a draft contract in the driver log:

```bash
spark-submit \
  --jars invaract-spark-adapter-0.15.0.jar \
  --conf spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin \
  --conf spark.invaract.dryRun=true \
  your_job.py
```

Review the draft, save it, and replace `spark.invaract.dryRun=true` with
`spark.invaract.contract=<path>` to enforce it.
**[Every step, including the download](https://invaract.com/getting-started/run-on-your-platform/)**.

| If you | Start here |
|---|---|
| have an Apache Beam pipeline (Java or Python) | [Run it on your Beam pipelines](https://invaract.com/getting-started/run-on-beam/) |
| have a pandas, Polars, DuckDB or pyarrow job | [Quick start for Python](https://invaract.com/getting-started/python-quick-start/) |
| run Spark for other teams | [Roll out across your platform](https://invaract.com/getting-started/roll-out-across-your-platform/) |
| use Great Expectations, Soda, Pandera, dbt or OpenLineage | [What overlaps, and what to keep](https://invaract.com/introduction/how-it-compares/) |

## What it checks, and where

| | Spark | Beam | Plain Python |
|---|---|---|---|
| Attached by | launch settings | launch settings | using the `invaract` package to read and write |
| Inputs, outputs, locations, columns, types | ✅ | ✅ where the pipeline states them | ✅ |
| Joins, filters and grouping | ✅ | partly in Java, not in Python | not checked |
| `MERGE`, `UPDATE`, `DELETE` | ✅ Delta, Iceberg | doesn't apply | doesn't apply |
| A refusal means | that write doesn't happen | nothing runs | none of the run's outputs are published |

A write Invaract can't check is refused, not passed. [What Each Engine
Checks](https://invaract.com/reference/what-each-engine-checks/) has the full list.

**It doesn't** prove your numbers are right, scan rows on Spark or Beam, or see writes a Spark
job makes without a query plan, such as `rdd.saveAsTextFile`.

## Status

Early-stage, open source, and tested on every change against real jobs.

| | |
|---|---|
| Spark 3.5 (Scala 2.12) | Supported. Jars on [GitHub releases](https://github.com/mlltx/Invaract/releases), not yet on Maven Central |
| Spark 4.1 | [Beta](https://invaract.com/guides/using-invaract-with-spark-4/) |
| Beam, Java and Python | Jars and wheels on GitHub releases |
| Plain Python | Works; [build the wheel yourself](https://invaract.com/getting-started/python-quick-start/#get-the-package) until it is on PyPI |
| Other engines (SQL warehouses, dbt) | Not built. See the [roadmap](ROADMAP.md) |

## Run the demo from a clone

```bash
git clone https://github.com/mlltx/Invaract.git
cd Invaract
./dev/test         # build everything, run a job that keeps its contract, print what it read and wrote
./dev/regression   # prove that jobs which break their contracts are stopped
```

Needs JDK 21, sbt, and Spark 3.5.9 on your `PATH`
([Build from Source](https://invaract.com/getting-started/installation/)). Without them, use
[GitHub Codespaces](https://github.com/features/codespaces), whose container has all three, or
`./dev/regression-docker`, which needs only Docker.

## How it is built

```
engine adapter  →  transformation IR  →  verification  →  run or refuse
(Spark, Beam,      (one form for         (against the
 Python)            every engine)         contract)
```

| Directory | What it is |
|---|---|
| `contract/`, `ir/`, `verification-core/`, `fingerprint/` | The contract format, the common form of a job, and the checks. No engine dependency |
| `spark-adapter/`, `beam-adapter/`, `pythonio-adapter/` | One adapter per engine |
| `adapter-testkit/` | The scenarios every adapter must pass |
| `registry-client/`, `notification-kafka/` | Optional extras |
| `plugin/`, `runner/`, `demo/` | The demo job. Not part of the product |
| `docs-site/`, `docs/` | User documentation, and design documents |

To work on Invaract, start with [CONTRIBUTING.md](CONTRIBUTING.md),
[ARCHITECTURE.md](ARCHITECTURE.md) and the [development guide](CLAUDE.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
