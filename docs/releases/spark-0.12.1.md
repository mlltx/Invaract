Fixes only: a job and a contract that work with 0.12.0 work with this version. Download the jar, check it against its
`.sha256`, and use it in place of the 0.12.0 jar. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

Verified on Spark 3.5.6, 3.5.7 and 3.5.9, Scala 2.12. Spark 4 is not supported.

## Fixed

- **Dry run called some writes ready that enforcement refuses.** A write of a DataFrame built from an RDD
  (`createDataFrame(rdd)`, `rdd.toDF`) was reported with `selfCheck: PASSED`, and then refused with `UNVERIFIABLE_WRITE`
  once a contract was enforced. It is now `FAILED`, with that violation. If you judged a job ready from a 0.12.0 dry run,
  run it once more.
- **A policy property Invaract doesn't read was ignored without a word.** A property that is misspelt, or nested under
  `properties:`, left the rule running with its defaults. It now draws a warning that says what the rule reads.
- **An organizational policy's warnings are in the job's log**, not only in the lint's output. A policy that already had
  one, such as an exemption past its date, starts logging it. Nothing more is blocked.
- **Memory held after an application ends.** A JVM that starts several Spark applications kept each stopped one in memory.
