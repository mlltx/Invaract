A job and a contract that work with 0.12.2 work with this version. Download the jar for your Spark, check it against its
`.sha256`, and use it in place of the old one. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

| Your Spark | Jar |
|---|---|
| 3.5, Scala 2.12 (verified on 3.5.6, 3.5.7, 3.5.9 and 3.5.10) | `invaract-spark-adapter-0.13.0.jar` |
| 4.1, Scala 2.13 (**beta**, verified on 4.1.4) | `invaract-spark-adapter-4.1_2.13-0.13.0.jar` |

## New

- **Spark 4.1, as a beta.** The same settings, contracts and violations as on Spark 3.5. It has not been run on a cluster of
  several machines or on a managed platform: try it there in dry run first.
  [Use with Spark 4](https://mlltx.github.io/Invaract/guides/using-invaract-with-spark-4/) says what changes when a job moves,
  and which statements about SQL variables are refused.
- **Spark Connect, on Spark 4.1.** Attach Invaract to the server, and every client's writes are checked. Events name the
  client that wrote, and a client's dry-run summary is sent when it disconnects.

## Fixed

- **A job with the jar for another Spark could write unchecked.** Attached with `spark.sql.extensions`, an Invaract jar that
  Spark could not load left one warning in the log, and the job went on. A job with the wrong jar now stops when it starts,
  and the message names both versions. If you already moved jobs to Spark 4 with an older jar, search their logs for
  `Cannot use com.invaract.sparkadapter.InvaractSparkSessionExtension to configure session extensions`.
