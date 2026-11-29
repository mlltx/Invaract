# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""The PySpark corpus: jobs PySparkCrossCheckSpec runs, each in a process of its own with Invaract, openlineage-spark and
Spline's agent capturing it, configured as the Scala corpus's jobs are (Harness.scala). A job is a function of the session
and the shared inputs' directory returning the DataFrame written, as Parquet, to the job's `out`.

Run as: python corpus.py <job id> <settings JSON file> <inputs directory> <output directory>
"""
import json
import sys

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import pandas_udf, udf

JOBS = {}


def job(fn):
    JOBS[fn.__name__.replace("_", "-")] = fn
    return fn


def orders(spark, inputs):
    return spark.read.parquet(f"{inputs}/orders")


def customers(spark, inputs):
    return spark.read.parquet(f"{inputs}/customers")


@job
def python_udf(spark, inputs):
    @udf("long")
    def plus_one(x):
        return x + 1

    return orders(spark, inputs).select("id", plus_one("amount").alias("next"))


@job
def pandas_scalar_udf(spark, inputs):
    @pandas_udf("long")
    def doubled(s: pd.Series) -> pd.Series:
        return s * 2

    return orders(spark, inputs).select("id", doubled("amount").alias("doubled"))


@job
def pandas_grouped_agg_udf(spark, inputs):
    @pandas_udf("double")
    def mean(s: pd.Series) -> float:
        return s.mean()

    return orders(spark, inputs).groupBy("status").agg(mean("amount").alias("mean"))


@job
def map_in_pandas(spark, inputs):
    def tripled(batches):
        for pdf in batches:
            yield pdf.assign(amount=pdf.amount * 3)[["id", "amount"]]

    return orders(spark, inputs).mapInPandas(tripled, "id long, amount long")


@job
def map_in_arrow(spark, inputs):
    def ids(batches):
        for batch in batches:
            yield batch.select(["id"])

    return orders(spark, inputs).mapInArrow(ids, "id long")


@job
def apply_in_pandas(spark, inputs):
    def total(pdf):
        return pd.DataFrame({"customer_id": [pdf.customer_id.iloc[0]], "total": [pdf.amount.sum()]})

    return orders(spark, inputs).groupBy("customer_id").applyInPandas(total, "customer_id long, total long")


@job
def cogroup_apply_in_pandas(spark, inputs):
    def matched(left, right):
        return pd.DataFrame({"customer_id": left.customer_id.head(1), "name": right.name.head(1)})

    return (orders(spark, inputs).groupBy("customer_id")
            .cogroup(customers(spark, inputs).groupBy("customer_id"))
            .applyInPandas(matched, "customer_id long, name string"))


@job
def pandas_on_spark(spark, inputs):
    import pyspark.pandas as ps
    psdf = ps.read_parquet(f"{inputs}/orders")
    psdf["doubled"] = psdf["amount"] * 2
    return psdf.to_spark()


@job
def pandas_on_spark_sequence_index(spark, inputs):
    import pyspark.pandas as ps
    with ps.option_context("compute.default_index_type", "sequence"):
        psdf = ps.read_parquet(f"{inputs}/orders")
        return psdf[psdf["amount"] > 60][["id", "amount"]].to_spark()


@job
def sql_from_python(spark, inputs):
    orders(spark, inputs).createOrReplaceTempView("orders")
    return spark.sql("SELECT customer_id, SUM(amount) AS total FROM orders WHERE status = 'paid' GROUP BY customer_id")


@job
def from_pandas(spark, inputs):
    pdf = orders(spark, inputs).toPandas()
    return spark.createDataFrame(pdf[pdf.amount > 60][["id", "amount"]])


if __name__ == "__main__":
    job_id, settings, inputs, out = sys.argv[1:5]
    builder = SparkSession.builder.master("local[1]").appName(job_id)
    with open(settings) as f:
        for key, value in json.load(f).items():
            builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    status = 0
    try:
        JOBS[job_id](session, inputs).write.mode("overwrite").parquet(f"{out}/out")
    except Exception as e:  # a contract refusal is reported, as the Scala harness reports it
        if "ContractViolationException" in repr(e) or "rejected this transformation" in str(e):
            print("INVARACT-REFUSED " + str(e).replace("\n", " "))
            status = 3
        else:
            raise
    finally:
        session.stop()
    sys.exit(status)
