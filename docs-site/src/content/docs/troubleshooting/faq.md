---
title: FAQ
description: Frequently asked questions about Invaract.
sidebar:
  order: 2
---

### Is there a published library I can add as a dependency?

Not on Maven Central yet. You can build the modules from source
([Installation](/getting-started/installation/)), or download prebuilt Spark jars from the
project's GitHub releases and use them from Maven, Gradle or plain `spark-submit`
([Use Prebuilt Jars Without sbt](/guides/using-prebuilt-jars-without-sbt/)). The Beam Python
package installs with `pip` straight from the repository
([Beam Python pipelines](/guides/using-invaract-with-beam-python/#what-a-job-needs)). The `invaract` package for plain Python jobs is not on PyPI
yet: [build its wheel](/getting-started/python-quick-start/#get-the-package) once and install that.

### Which engines does Invaract work with?

Apache Spark 3.5, Apache Beam (pipelines written in Java or Python), and plain Python jobs that use pandas, Polars, DuckDB or
pyarrow. Each engine
checks a slightly different set of things; [What Each Engine Checks](/reference/what-each-engine-checks/)
lists them side by side, and a contract that relies on something an engine can't check is
refused rather than half-checked. Another engine needs its own adapter: the
transformation IR the checks run on is engine-independent (see
[The Transformation IR](/concepts/transformation-ir/)).

### Can I turn Invaract on without changing the job's code?

On Spark and Beam, yes, and that is the intended way. On Spark, add `spark.sql.extensions` and
`spark.invaract.contract` to `spark-submit`; on Beam, set `--runner` and the contract option.
For a plain Python job, partly. With no code change you can see what a job reads and writes, and refuse a job that doesn't use
Invaract. To check its data against a contract, its reads and writes have to go through the `invaract` package, a one-line
change for each (see [Set Up Invaract for a Python Platform](/guides/python-platform-setup/)).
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

Not as they are. Invaract's format is shaped after ODCS, but it lists a job's datasets under `inputs` and `outputs`, so an ODCS v3
file, with its `servers` and `schema`, is refused for having no outputs. There is no converter. Move each `schema` entry to an
output: its `properties` become `schema.fields`, each `logicalType` a `type`, and the server's path the `location`. Or let a
[dry run](/guides/dry-run-mode/) draft the contract from the job, and copy your descriptions over.

Fields Invaract doesn't recognize are kept, not rejected (see [Data Contracts](/concepts/data-contracts/)). It interprets the
locations, schemas, formats and save modes of inputs and outputs, field constraints,
catalog requirements, dataset types, and its own rule types
([transformation shape](/guides/enforcing-transformation-rules/) and
[row-level DML](/guides/enforcing-dml-rules/) rules). Other fields (SLAs, governance
policies) parse and are kept, but aren't enforced.

### Does a passing contract mean my job's output is definitely correct?

It means the job's actual write matches what the contract declares. It doesn't verify
business logic (that an aggregation computed the right value, for instance). Treat it as
"the shape is what was promised," not "the values are right." And it covers what the job
does through Spark's query plans: see
[What Invaract on Spark Cannot See](/concepts/what-invaract-cannot-see/) for what a job can
do around them.

### How is Invaract different from Pandera, Great Expectations or Soda?

Those check data you hand them. Invaract checks what a job reads and writes, and refuses the write. They work together: see
[Invaract and Other Tools](/introduction/invaract-and-other-tools/).

### Does Invaract send my data anywhere?

No service is involved: the checker runs beside the job. Events go only where your notification settings say, and describe
datasets, columns and types, and with `INVARACT_LINT` or `INVARACT_STRICT` on, the lines of the job's code that read or write around
Invaract. The exception is [run-time data quality](/guides/checking-data-values-at-run-time/), whose violations
quote up to five of the values that broke a constraint.

### Where do I report a bug or request a connector?

Open an issue on [GitHub](https://github.com/mlltx/Invaract/issues).
