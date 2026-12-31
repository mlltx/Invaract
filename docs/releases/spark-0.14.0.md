A job and a contract that work with 0.13.0 work with this version. Download the jar for your Spark, check it against its `.sha256`, and
use it in place of the old one. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

| Your Spark | Jar |
|---|---|
| 3.5, Scala 2.12 (verified on 3.5.6, 3.5.7, 3.5.9 and 3.5.10) | `invaract-spark-adapter-0.14.0.jar` |
| 4.1, Scala 2.13 (**beta**, verified on 4.1.4) | `invaract-spark-adapter-4.1_2.13-0.14.0.jar` |

## New

- **A data-quality verdict says why, and whose guarantee it is.** Each entry of an event's `dataQuality` has a `reason`, such as `the job
  writes -1`, and a guarantee says whether the job's code ensures it (`guaranteedBy: job`) or it rests on a rule the contract declares of an
  input (`input`, with the columns). A refusal gives the reason too. Texts from the job's code are hidden unless your rule names them.
  [Read the results](https://mlltx.github.io/Invaract/guides/verifying-static-data-quality/#read-the-results)
- **See the rules you haven't declared.** With `spark.invaract.guaranteedRules=true`, each event lists the rules the job's code guarantees and
  the contract does not declare (`undeclaredRules`), ready to copy into it, and a dry run's draft declares them. It is off by default
  because it shows values from the job's code.
  [Find the rules you haven't declared](https://mlltx.github.io/Invaract/guides/verifying-static-data-quality/#find-the-rules-you-havent-declared)

## Changed

- **Filtering nulls out is enough for `nullable: false`.** `WHERE id IS NOT NULL`, or an inner join on `id`, was refused with
  `OUTPUT_FIELD_NULLABILITY_MISMATCH` unless the job also wrapped the column in a `coalesce`, because Spark's schema goes on saying it may be
  null. The write now goes ahead.
- **A dry run merges two writes to one location that differ only in whether a column may be null.** The merged draft allows nulls. It was a
  conflict before.
