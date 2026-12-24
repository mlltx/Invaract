# invaract

Reads and writes a Python job's data by the names its [Invaract](https://github.com/mlltx/Invaract) data contract gives,
and publishes what the job writes only if the contract allows it.

```bash
pip install "invaract[pandas]"     # or invaract[polars], or invaract for pyarrow alone
```

Not on PyPI yet? [Build the wheel from the repository](https://mlltx.github.io/Invaract/getting-started/python-quick-start/#get-the-package).

| You want to | Read |
|---|---|
| See it pass and refuse a job | [Quick Start for Python](https://mlltx.github.io/Invaract/getting-started/python-quick-start/) |
| Move a job of yours | [Use Invaract with Python Jobs](https://mlltx.github.io/Invaract/guides/using-invaract-with-python/) |
| Set it up for a platform, with an organizational policy | [Set Up Invaract for a Python Platform](https://mlltx.github.io/Invaract/guides/python-platform-setup/) |
| Compare it with Pandera, Great Expectations or Soda | [Invaract and Other Tools](https://mlltx.github.io/Invaract/introduction/invaract-and-other-tools/) |
| Look up a function or an argument | [Python Package API](https://mlltx.github.io/Invaract/reference/python-api/) |

```python
import invaract

@invaract.job("contract.yaml")                    # INVARACT_CONTRACT overrides it
def main():
    orders = invaract.read("orders")              # pandas by default; as_="polars", "polars-lazy" or "arrow"
    invaract.write(report(orders), "report")      # checked now, staged, published when the run ends
```

The contract holds the locations, formats, save modes and columns; the job holds only names. Each read is checked against
the contract as it is made, and each write before anything is staged and again once it is (a required column must hold no
empty value). When the job returns, every staged output is published, or none if anything was refused. A refusal raises
`invaract.ContractViolation` (exit status 1); a check that could not be made raises `invaract.CheckNotRun` (exit status 2).

`invaract.write` takes anything that offers an Arrow stream: a pandas, Polars or DuckDB frame, a Polars LazyFrame (run
batch by batch into staging), a pyarrow Table or RecordBatchReader. A pandas frame's named index
level is written when the contract declares a column of that name; any other index is not.

**The checker.** The checks are Invaract's own, made by its checker program. The package starts it once per run and
describes each read and write to it (names, columns, types, empty values; not the data, except up to five values that break a constraint when
`INVARACT_RUNTIME_DATA_QUALITY` is on). The wheels for Linux (x86_64,
aarch64; glibc 2.34 or later) and macOS 11 or later (arm64, x86_64) carry it as a native program. On any other platform the wheel carries it as a Java
program, which needs Java 11 or later (`JAVA_HOME`, or `java` on the `PATH`). `INVARACT_CHECKER` names a checker of your
own instead: a native program, or `java -jar invaract-pythonio-checker-<version>.jar`. A source checkout carries none, so
it needs `INVARACT_CHECKER` (`cd pythonio-adapter && sbt assembly` builds the jar).

**Formats and storage.** Files in Parquet, CSV, JSON lines, ORC, Avro (`pip install "invaract[avro]"`), Feather and Excel
(`"invaract[excel]"`) on local and mounted file systems and HDFS (renamed into place) and on
object storage (copied into place with `_SUCCESS` written last, as Spark does); Delta Lake and Iceberg tables
(`pip install "invaract[delta]"`, `"invaract[iceberg]"`), each output committed in one transaction when the run passes and
created if it does not exist; PostgreSQL and SQLite tables (`"invaract[postgres]"`, `"invaract[sqlite]"`), published in one
transaction. An Iceberg location is `<catalog>.<namespace>.<table>`, with the catalog configured as
pyiceberg configures any (`PYICEBERG_CATALOG__<NAME>__*`). S3, GCS, Azure and HDFS are tested end to end against their
emulators and a single-node cluster (a Delta table on GCS excepted).

**Settings** come from the environment, so a platform can configure a job it does not own: `INVARACT_CONTRACT`,
`INVARACT_DRY_RUN`, `INVARACT_NOTIFY_CONFIG`, `INVARACT_LOCATION_MAP`, `INVARACT_ORG_POLICY`, `INVARACT_REGISTRY_URL` and
the rest of `invaract/_settings.py`.

**Migrating a job with no contract yet.** Replace each read and write, keeping its path as `location=`
(`invaract.read("orders", location="data/in/orders")`), and run it with `INVARACT_DRY_RUN=true`: the job reads and writes as
before, and a draft contract is published to the notification sink. Review it, commit it, and remove the `location=`
arguments. With a contract in force, a `location=` or `format=` that disagrees with it is refused.

`examples/orders_job` is a job over three files (`load.py`, `build.py`, `main.py`) written this way.

**Working on the package**: [docs/PYTHONIO_PACKAGE.md](https://github.com/mlltx/Invaract/blob/main/docs/PYTHONIO_PACKAGE.md)
(its layout, conventions, tests and common changes) and
[docs/PYTHONIO_PROTOCOL.md](https://github.com/mlltx/Invaract/blob/main/docs/PYTHONIO_PROTOCOL.md) (how it talks to its
checker, with the protocol's JSON Schema). The design is `docs/PYTHON_IO_ADAPTER_DESIGN.md`, what was built
`docs/PYTHONIO_ADAPTER.md`.
