---
title: Three Bad Writes, Stopped
description: Three real Spark jobs that would have succeeded and done damage, the contract each one broke, and what Invaract did.
sidebar:
  order: 1.5
---

Each job on this page is ordinary PySpark that never mentions Invaract. Each was run twice: once as it is,
and once with Invaract attached from the command line. Without Invaract, every one of them exits
with status 0.

The output is from those runs (Spark 3.5.9, Invaract 0.15.0), with folder paths shortened to `/data`.

## 1. A backfill aimed at the live table

**What it should do.** Rebuild daily revenue from `orders`, into a staging folder.

```python
# backfill.py
import sys
from pyspark.sql import SparkSession, functions as F

data, target = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName("revenue_backfill").getOrCreate()
orders = spark.read.parquet(data + "/orders")
revenue = orders.groupBy("order_date").agg(F.sum("amount").alias("revenue"))
revenue.write.mode("overwrite").parquet(target)
```

**What its contract says.** It may write one thing, in one place:

```yaml
# backfill.yaml
id: revenue_backfill
version: 1.0.0
inputs:
  - name: orders
    location: /data/orders
    format: parquet
outputs:
  - name: backfill
    location: /data/staging/daily_revenue
    format: parquet
    saveMode: overwrite
    schema:
      fields:
        - {name: order_date, type: string, required: true, nullable: true}
        - {name: revenue, type: double, required: true, nullable: true}
```

**What it tries to do.** Someone passes the live folder, `/data/finance/daily_revenue`, as the target:

```bash
spark-submit \
  --jars invaract-spark-adapter-0.15.0.jar \
  --conf spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin \
  --conf spark.invaract.contract=backfill.yaml \
  backfill.py /data /data/finance/daily_revenue
```

**What Invaract finds.**

```text wrap
Why it violates the contract (1 violation):
  1. [OUTPUT_LOCATION_MISMATCH] contract declares output location '/data/staging/daily_revenue' but the plan writes to 'file:/data/finance/daily_revenue'

How to correct it:
  1. Write to '/data/staging/daily_revenue' instead, or update the contract's declared output location to 'file:/data/finance/daily_revenue' if this location change is intentional.
```

**What happens next.**

| | Exit status | Rows in the finance folder (12 before) |
|---|---|---|
| Without Invaract | 0 | **2**: the history was overwritten |
| With Invaract | 1 | **12**: untouched |

A check on the written rows would have passed. There is nothing wrong with the two rows, except that ten others are gone. By the time
any check of the result can run, the overwrite has happened.

## 2. A report that starts reading customer data

**What it should do.** Count orders by region, from `orders` alone.

**What its contract says.** There is one input:

```yaml
# segments.yaml
id: revenue_by_region
version: 1.0.0
inputs:
  - name: orders
    location: /data/orders
    format: parquet
outputs:
  - name: region_report
    location: /data/region_report
    format: parquet
    saveMode: overwrite
    schema:
      fields:
        - {name: region, type: string, required: true, nullable: true}
        - {name: count, type: long, required: true, nullable: true}
```

**What it tries to do.** A change adds a join to `customers`, which holds email addresses:

```python
orders = spark.read.parquet(data + "/orders")
customers = spark.read.parquet(data + "/customers")          # new in this change
report = orders.join(customers, "customer").groupBy("region").count()
report.write.mode("overwrite").parquet(data + "/region_report")
```

The report's columns are the same as before, so a schema check sees no difference.

**What Invaract finds.**

```text wrap
Why it violates the contract (1 violation):
  1. [UNDECLARED_INPUT] plan reads 'file:/data/customers' which is not declared as a contract input

How to correct it:
  1. Declare 'file:/data/customers' as an input in the contract, or remove this read from the transformation.
```

**What happens next.** The report is not written. If the new dependency is wanted, someone adds it to
the contract, where a reviewer can see it. Invaract checks reads when the job writes: a job that reads
`customers` and writes nothing isn't refused.

## 3. A MERGE that misses half its key

**What it should do.** Update order statuses in a Delta table. An order number is unique only within a
region, so the key is both columns.

**What its contract says.** A rule names the key:

```yaml
# merge.yaml (inputs and outputs left out)
rules:
  - type: merge_condition
    columns: [order_id, region]
```

**What it tries to do.** Match on the order number alone, to mark order 1 in the UK as shipped:

```sql
MERGE INTO delta.`/data/order_status` t USING updates s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.status = s.status
```

**What Invaract finds.**

```text wrap
Why it violates the contract (1 violation):
  1. [RULE_MERGE_CONDITION_VIOLATION] contract requires the MERGE to match on order_id, region, but its ON condition does not include an equality match on region

How to correct it:
  1. Add a 'target.region = source.region'-style equality to the MERGE's ON condition for region, or update the contract's merge_condition rule if matching on fewer columns is intentional.
```

**What happens next.**

| | Exit status | Order 1, UK | Order 1, US |
|---|---|---|---|
| Without Invaract | 0 | SHIPPED | **SHIPPED**: wrong |
| With Invaract | 1 | NEW | NEW |
| With Invaract, and `AND t.region = s.region` added | 0 | SHIPPED | NEW |

`SHIPPED` is a valid status, so a check on values finds nothing wrong with the US order.

## Outside Spark

[Beam](/getting-started/run-on-beam/) refuses the first mistake too, before the pipeline reaches its runner, and the
second once you [turn on the check for undeclared inputs](/reference/configuration/#making-the-checks-stricter),
which is off by default there. Beam has no `MERGE`.

A plain Python job differs more. Its code runs, and each write is checked and held back. Nothing is
published unless the whole run passes, so a job with one good output and one bad one publishes neither. The
[Quick Start for Python](/getting-started/python-quick-start/) shows that with a pandas job.

## Next

- [Run Invaract on Your Spark Platform](/getting-started/run-on-your-platform/): try it on a job of yours
- [Write a Contract](/guides/writing-a-contract/)
- [What Invaract on Spark Cannot See](/concepts/what-invaract-cannot-see/): the writes it won't catch
