The first versioned release of Invaract for Apache Spark. Download the jar, check it against its `.sha256`, and follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/).

Verified on Spark 3.5.6, 3.5.7 and 3.5.9, Scala 2.12. Spark 4 is not supported.

## If you used an earlier `spark-jars-latest` jar, read this first

Enforcement is now strict by default, so a job that passed before can be refused:

| A job that | Is refused with | To allow it |
|---|---|---|
| reads a dataset the contract does not declare | `UNDECLARED_INPUT` | `spark.invaract.rejectUndeclaredInputs=false` |
| writes a column its output does not declare | `UNDECLARED_OUTPUT_COLUMN` | `spark.invaract.rejectUndeclaredFields=false` |
| writes an output with `constraints` that nothing proves | `DATA_QUALITY_UNPROVEN` | `spark.invaract.requireProvenConstraints=false` |
| writes a DataFrame built from an RDD | `UNVERIFIABLE_WRITE` | `spark.invaract.rejectUndeclaredInputs=false` |

Also:

- An application launched with a contract now holds its settings: `spark.conf.set` and `newSession()` can no longer
  switch to dry run or name another contract.
- The optional Kafka notification sink (built from source) now uses Kafka client 4.2.2, for two security
  advisories, and so needs Java 11 or newer and Kafka brokers 2.1 or newer.
- The jar no longer bundles Scala's library, and its SnakeYAML is renamed, so neither can clash with your cluster's.
