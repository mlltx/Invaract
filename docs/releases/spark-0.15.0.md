A job and a contract that work with 0.14.0 work with this version. Download the jar for your Spark, check it against its `.sha256`, and
use it in place of the old one. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

| Your Spark | Jar |
|---|---|
| 3.5, Scala 2.12 (verified on 3.5.6, 3.5.7, 3.5.9 and 3.5.10) | `invaract-spark-adapter-0.15.0.jar` |
| 4.1, Scala 2.13 (**beta**, verified on 4.1.4) | `invaract-spark-adapter-4.1_2.13-0.15.0.jar` |

## Fixed

- **OpenLineage called an unproven data-quality rule a success.** A rule the job's code neither guarantees nor breaks was sent as
  `success: true`, with the real verdict only in its description, so a dashboard could show it as passing. It is now `success: false` with
  `severity: warn`, and a broken rule is still `severity: error`. **A dashboard or alert that counts failed assertions may show more after
  you upgrade**, for the same jobs: leave out `severity: warn` to count only what is broken.

## New

- **The rules your contract doesn't declare are in OpenLineage and the driver's log too.** With `spark.invaract.guaranteedRules=true`, each rule
  the job's code guarantees and the contract does not declare is an assertion on the output, named `invaract_undeclared_rule`. With no
  notification sink, they are one line in the driver's log.
- **An OpenLineage assertion says why**, and whether the job's code guarantees the rule or it rests on a rule declared of an input.
  [Data quality assertions](https://mlltx.github.io/Invaract/guides/openlineage/#data-quality-assertions)
