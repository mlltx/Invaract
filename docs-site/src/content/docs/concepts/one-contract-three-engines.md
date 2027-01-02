---
title: The Same Contract on Three Engines
description: One contract applied to a Spark job, a plain Python job and a Beam pipeline, with the output of real runs.
sidebar:
  order: 6
---

One job, "total paid orders by region", written three ways, with one contract. Every message below
is from a real run (paths shortened).

## The contract

```yaml title="contract.yaml"
id: daily_revenue
version: "1.0.0"
inputs:
  - name: orders
    location: data/in/orders
    format: parquet
    schema:
      fields:
        - { name: region, type: string }
        - { name: amount, type: long }
        - { name: status, type: string }
outputs:
  - name: revenue
    location: data/out/revenue
    format: parquet
    schema:
      fields:
        - { name: region, type: string }
        - { name: total,  type: long, required: true, nullable: true }
```

`nullable: true` is there because Spark reports columns read from Parquet as nullable, and a
`required` field is otherwise expected to hold no nulls. No `saveMode` is declared, because Beam's
file writes have none to compare it with.

## Spark

The job mentions nothing of Invaract:

```python title="spark_job.py"
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
orders = spark.read.parquet("data/in/orders").where("status = 'paid'")
orders.groupBy("region").agg(F.sum("amount").alias("total")) \
      .write.mode("overwrite").parquet("data/out/revenue")
```

```bash
spark-submit \
  --jars invaract-spark-adapter-<version>.jar \
  --conf spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin \
  --conf spark.invaract.contract=contract.yaml \
  spark_job.py
```

It passes, and writes `data/out/revenue`.

### A write the contract doesn't allow

Change the target to `data/out/finance`. The job stops, and nothing is written:

```text wrap
Contract violation: 'daily_revenue@1.0.0' rejected this transformation. Write aborted.
...
  1. [OUTPUT_LOCATION_MISMATCH] contract declares output location 'data/out/revenue' but the plan writes to 'file:/srv/revenue/data/out/finance'
```

### A source the contract doesn't name

Union in a second dataset:

```python
refunds = spark.read.parquet("data/in/refunds")
orders = orders.select("region", "amount").unionByName(refunds)
```

```text wrap
  1. [UNDECLARED_INPUT] plan reads 'file:/srv/revenue/data/in/refunds' which is not declared as a contract input
```

Spark also logs `MISSING_OUTPUT` when such a job ends, since `revenue` was never written.

## Plain Python

Here the job changes: it reads and writes by the contract's names, and never names a path.

```python title="python_job.py"
import invaract

@invaract.job("contract.yaml")
def main():
    orders = invaract.read("orders")
    paid = orders[orders["status"] == "paid"]
    total = paid.groupby("region", as_index=False).agg(total=("amount", "sum"))
    invaract.write(total, "revenue")

main()
```

```bash
python python_job.py
```

(See the [Python quick start](/getting-started/python-quick-start/) to install the package and its
checker.) Rename the aggregate to `revenue` and the run publishes nothing:

```text wrap
Contract violation: 'daily_revenue@1.0.0' rejected this transformation. Write aborted.
...
  Write(data/out/revenue, format=parquet, saveMode=overwrite)
  └─ UnknownPlan(the job's own Python code)
     └─ Read(data/in/orders)
...
  1. [MISSING_OUTPUT_FIELD] required field 'total' is absent from the actual OUTPUT schema
```

Spark reports the same violation for the same mistake, and also `UNDECLARED_OUTPUT_COLUMN` for
`revenue`. Python reports that only with `rejectUndeclaredFields` set. The contract is the same;
[the defaults are not](/concepts/adapters/#comparison).

## Apache Beam

```python title="beam_job.py"
import sys
import apache_beam as beam
import pyarrow as pa
from apache_beam.options.pipeline_options import PipelineOptions

with beam.Pipeline(options=PipelineOptions(sys.argv[1:])) as p:
    (p
     | "read orders" >> beam.io.ReadFromParquet("data/in/orders/*", columns=["region", "amount", "status"])
     | "paid" >> beam.Filter(lambda o: o["status"] == "paid")
     | "key" >> beam.Map(lambda o: (o["region"], o["amount"]))
     | "sum" >> beam.CombinePerKey(sum)
     | "row" >> beam.Map(lambda kv: {"region": kv[0], "total": kv[1]})
     | "write revenue" >> beam.io.WriteToParquet(
           "data/out/revenue", pa.schema([("region", pa.string()), ("total", pa.int64())])))
```

```bash
python beam_job.py \
  --runner=invaract_beam.InvaractRunner \
  --invaract_contract=contract.yaml
```

It passes. Beam writes *files named from* `data/out/revenue` (such as
`data/out/revenue-00000-of-00001`) where Spark and the Python package write into a folder of that
name, so the three share a contract but not a file layout. Writing to `data/out/finance` is refused
with `OUTPUT_LOCATION_MISMATCH` before anything runs.

Adding a second, undeclared source to a Beam pipeline **passes** unless
`--invaract_reject_undeclared_inputs=true` is set; with it:

```text wrap
  1. [UNDECLARED_INPUT] plan reads 'data/in/refunds' which is not declared as a contract input
```

## What carries across, and what doesn't

| Same everywhere | Depends on the engine |
|---|---|
| The contract file, violation types, location matching, column and type comparison | Defaults for undeclared inputs and columns, the moment of the decision, what is left behind after a failure, rules about the transformation |
