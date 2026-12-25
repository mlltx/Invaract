---
title: FAQ
description: Frequently asked questions about Invaract.
sidebar:
  order: 2
---

### Is there a published library I can add as a dependency?

Not on Maven Central yet. For Spark, download the released jar from GitHub and pass it to
`spark-submit` ([Run Invaract on Your Spark Platform](/getting-started/run-on-your-platform/)), or
add it to your build ([Use the Jar from Maven or Gradle](/guides/using-prebuilt-jars-without-sbt/)).
Plain Python jobs use `pip install invaract`. For Beam, in Java or
Python, the jars are on GitHub too, and the Beam Python package installs with `pip` straight from
the repository ([Run Invaract on Your Beam Pipelines](/getting-started/run-on-beam/)).

### Which engines does Invaract work with?

Apache Spark 3.5, Apache Beam (Java and Python pipelines) and plain Python jobs. Each engine
checks a slightly different set of things; [What Each Engine Checks](/reference/what-each-engine-checks/)
lists them side by side, and a contract that relies on something an engine can't check is
refused rather than half-checked. Another engine needs its own adapter: the
transformation IR the checks run on is engine-independent (see
[The Transformation IR](/concepts/transformation-ir/)).

### Can I turn Invaract on without changing the job's code?

Yes, and that is the intended way. On Spark, add the jar, `spark.plugins` and
`spark.invaract.contract` to `spark-submit`; on Beam, set `--runner` and the contract option.
For a plain Python job, install the `invaract` package and set `INVARACT_AUTO_RUN=true` and
`INVARACT_CONTRACT`: only the reads and writes the job makes through the package are checked
against the contract, and strict mode refuses or reports the others (see [Decide how Invaract
attaches to your jobs](/guides/using-invaract-with-python/#decide-how-invaract-attaches-to-your-jobs)).
Every other setting works the same way: see [Configuration Settings](/reference/configuration/).

### Can I try it on a job without blocking anything?

Yes: [dry-run mode](/guides/dry-run-mode/) blocks nothing and writes out the contract each
write would need. It is the usual way to start on an existing job.

### Can I check a Beam pipeline in CI, without running it?

Yes. `--invaractCheckOnly=true` (Java) or `--invaract_check_only=true` (Python) checks the
pipeline and stops before handing it to a runner, so the build needs no data, cluster or
credentials. See the [Java](/guides/using-invaract-with-apache-beam/#check-a-pipeline-in-ci-without-running-it)
and [Python](/guides/using-invaract-with-beam-python/#check-a-pipeline-in-ci-without-running-it) guides.

### Does Invaract verify that my transformation's logic is *correct*, not just its shape?

Not in general. The checks are structural: does each output land at the right location,
with the right schema, format and save mode; does the job read what the contract says;
do declared rules about the transformation hold (grouping and join keys, filters, and on
Spark row-level `MERGE`/`UPDATE`/`DELETE`). Narrow value properties, such as "this column is
never null", can be proved from the job's logic on Spark
([Verify Static Data Quality](/guides/verifying-static-data-quality/)). See
[What is Invaract?](/introduction/what-is-this/#what-it-verifies-today).

### What happens if my job writes to a connector or in a shape Invaract doesn't recognize?

The write is rejected, not silently allowed through — see
[Fail-Closed by Default](/concepts/fail-closed/). Check
[Connector Support](/reference/connector-support/) for what's recognized today.

### Can I use my existing ODCS contracts as-is?

No. An ODCS document describes a dataset, and an Invaract contract describes a job's inputs and
outputs, so an unchanged ODCS document is refused. Most of its content carries over:
[Bring Contracts from ODCS, dbt or a Data Quality Tool](/guides/bring-existing-contracts/) shows
how.

### Do I still need Great Expectations, Soda or Deequ?

If you use them to check values (null rates, uniqueness, freshness), yes. On Spark, Invaract
checks what a job is about to do, not the rows. See
[How Invaract Compares](/introduction/how-it-compares/).

### Does it slow my jobs down?

Invaract reads the query plan on the driver before each write. It doesn't scan your data or add
a Spark job. [Driver Memory](/reference/driver-memory/) has measurements of the memory it uses.

### Who should own the contract?

The team that owns the job. A platform team owns the rules every contract must meet: see
[who does what](/getting-started/roll-out-across-your-platform/#who-does-what).

### How do I turn it off for one job in an emergency?

Remove Invaract's settings from the job and run it again. If they are locked, remove the driver's
`INVARACT_PINNED_CONF` variable, and `spark.plugins.defaultList` if it is set for that job.

### Does a passing contract mean my job's output is definitely correct?

It means the job's actual write matches what the contract declares. It doesn't verify
business logic (that an aggregation computed the right value, for instance). Treat it as
"the shape is what was promised," not "the values are right." And it covers what the job
does through Spark's query plans: see
[What Invaract on Spark Cannot See](/concepts/what-invaract-cannot-see/) for what a job can
do around them.

### Where do I report a bug or request a connector?

Open an issue on [GitHub](https://github.com/mlltx/Invaract/issues).
