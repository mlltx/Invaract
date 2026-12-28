#!/usr/bin/env python3
"""Checks Invaract on a real Spark cluster: a master, two workers, and jobs whose driver and executors are processes of their own.

Everything else that runs a real job here runs it with `local[*]`, driver and tasks in one process. On a cluster Invaract's jar,
settings and contract have to reach the driver wherever it starts, its plugin loads in every executor too, and an executor can die.
The jobs know nothing of Invaract, which is attached by `spark-submit` alone; each is submitted in client and in cluster mode. The
processes share this machine and its disk: what a network, a scheduler such as YARN or a managed platform adds is not checked.

Usage: check_spark_cluster.py --spark-home DIR --jar INVARACT_JAR [--table-jars DELTA_AND_ICEBERG_JARS ...]
"""
import argparse
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from check_spark_connect import PLUGIN, contract, read_events, sink, wait_for

HERE = Path(__file__).resolve().parent
MODES = ("client", "cluster")
TABLES = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension,org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.catalog.ice": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.ice.type": "hadoop",
}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Cluster:
    """A standalone master and two workers, each a process of its own."""

    def __init__(self, spark_home, directory):
        self.spark_home, self.directory, self.processes = spark_home, directory, []
        self.url = f"spark://127.0.0.1:{free_port()}"

    def _start(self, name, *command):
        log = self.directory / f"{name}.log"
        env = {**os.environ, "SPARK_HOME": str(self.spark_home), "SPARK_DAEMON_MEMORY": "512m"}
        with open(log, "w") as out:
            self.processes.append(subprocess.Popen([str(self.spark_home / "bin" / "spark-class"), *command], cwd=self.directory, env=env,
                                                   stdout=out, stderr=subprocess.STDOUT))
        return log

    def __enter__(self):
        try:
            master = self._start("master", "org.apache.spark.deploy.master.Master", "--host", "127.0.0.1", "--port", self.url.rpartition(":")[2],
                                 "--webui-port", str(free_port()))
            wait_for("the master", lambda: "New state: ALIVE" in master.read_text(), 90)
            for n in (1, 2):
                self._start(f"worker{n}", "org.apache.spark.deploy.worker.Worker", "--host", "127.0.0.1", "--cores", "6", "--memory", "8g",
                            "--webui-port", str(free_port()), "--work-dir", str(self.directory / f"worker{n}"), self.url)
            wait_for("two workers", lambda: master.read_text().count("Registering worker") == 2, 90)
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_):
        for p in reversed(self.processes):
            p.terminate()
        for p in self.processes:
            try:
                p.wait(30)
            except subprocess.TimeoutExpired:
                p.kill()


class Ended:
    """How a job ended: whether it succeeded, and everything its driver printed."""

    def __init__(self, succeeded, log):
        self.succeeded, self.log = succeeded, log


class Job:
    """One case: a directory of its own, holding what it writes."""

    def __init__(self, args, cluster, inputs, name, mode):
        self.args, self.cluster, self.inputs, self.mode = args, cluster, inputs, mode
        self.name = f"{name}-{mode}"
        self.dir = cluster.directory / "jobs" / self.name
        self.dir.mkdir(parents=True)
        self.out, self.events_file = self.dir / "out", self.dir / "events.jsonl"

    def submit(self, *application, settings=None, env=None, attached=True):
        conf = {
            "spark.ui.enabled": "false", "spark.cores.max": "2", "spark.executor.cores": "1", "spark.executor.memory": "640m",
            "spark.driver.memory": "768m", "spark.sql.shuffle.partitions": "4", "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.warehouse.dir": str(self.dir / "warehouse"), "spark.standalone.submit.waitAppCompletion": "true",
            "spark.eventLog.enabled": "false",
        }
        jars = list(self.args.table_jars) if self.args.table_jars and settings and "spark.sql.extensions" in settings else []
        if attached:
            jars.append(self.args.jar)
            conf["spark.plugins"] = PLUGIN.partition("=")[2]
        conf.update(settings or {})
        command = [str(self.args.spark_home / "bin" / "spark-submit"), "--master", self.cluster.url, "--deploy-mode", self.mode, "--name", self.name]
        if jars:
            command += ["--jars", ",".join(map(str, jars))]
        for key, value in conf.items():
            command += ["--conf", f"{key}={value}"]
        done = subprocess.run([*command, *map(str, application)], cwd=self.dir, capture_output=True, text=True, timeout=300,
                              env={**os.environ, "SPARK_HOME": str(self.args.spark_home), **(env or {})})
        log, succeeded = done.stdout + done.stderr, done.returncode == 0
        if self.mode == "cluster":
            # Spark's own: here spark-submit exits with 0 whatever became of the driver, and says what did
            succeeded = re.search(r"State of driver driver-\S+ is FINISHED", log) is not None
            driver = re.search(r"driver-\d+-\d+", log)
            assert driver, f"no driver was started:\n{log[-3000:]}"
            logs = list(self.cluster.directory.glob(f"worker*/{driver.group()}/std*"))
            assert logs, f"no worker ran {driver.group()}"
            log += "".join(p.read_text() for p in logs)
        return Ended(succeeded, log)

    def sql(self, *statements, **how):
        return self.submit("--class", "ClusterJob", self.args.job_jar, *statements, **how)

    def contract(self, outputs, inputs=("orders", "customers")):
        """The settings that hold the job to a contract that may read `inputs`."""
        path = contract(self.dir / "contract.yaml", "cluster", {i: self.inputs[i] for i in inputs}, outputs)
        return {"spark.invaract.contract": path, "spark.invaract.notifyConfig": sink(self.dir / "sink.properties", self.events_file)}

    def events(self, kind):
        return [e for e in read_events(self.events_file) if e["eventType"] == kind]

    def wrote(self, ended, rows):
        """The job ended well, its write landed whole, and was reported by one that says where it ran."""
        assert ended.succeeded, f"it failed:\n{ended.log[-3000:]}"
        checks, writes = self.events("CONTRACT_VALIDATION"), self.events("WRITE")
        assert [e["status"] for e in checks] == ["PASSED"], checks
        assert len(writes) == 1 and writes[0]["job"]["engineDetails"]["deployMode"] == self.mode, writes
        assert writes[0]["job"]["engineDetails"]["master"].startswith("spark://"), writes
        assert writes[0]["rowCount"] == rows, writes

    def refused(self, ended, violation, *untouched):
        assert not ended.succeeded, f"it was not refused:\n{ended.log[-3000:]}"
        assert violation in ended.log and "How to correct it" in ended.log, f"no {violation}:\n{ended.log[-3000:]}"
        for path in untouched or [self.out]:
            assert not path.exists(), f"a refused write left {path} behind"


def total(out, udf="cents", extra="", source="orders", inputs=None):
    return (f"{out}=SELECT region, sum({udf}(amount)) AS cents{extra} "
            f"FROM parquet.`{inputs[source][0]}` JOIN parquet.`{inputs['customers'][0]}` USING (customer) GROUP BY region")


# Each case is given a job of its own to submit, and fails by raising.

def good(job):
    ended = job.sql(total(job.out, inputs=job.inputs), settings=job.contract({"out": (job.out, ["region", "cents"])}))
    job.wrote(ended, 3)
    assert (job.out / "_SUCCESS").exists()
    # its tasks ran in executors on both workers, each of which loaded the plugin
    ran = {p.relative_to(job.cluster.directory).parts[0] for p in job.cluster.directory.glob("worker*/app-*/*/stderr") if "Finished task" in p.read_text()}
    assert ran == {"worker1", "worker2"}, f"tasks ran only on {ran}"


def undeclared_column(job):
    ended = job.sql(total(job.out, extra=", count(*) AS n", inputs=job.inputs), settings=job.contract({"out": (job.out, ["region", "cents"])}))
    job.refused(ended, "UNDECLARED_OUTPUT_COLUMN")
    assert {e["status"] for e in job.events("CONTRACT_VALIDATION")} == {"FAILED"}


def undeclared_input(job):
    ended = job.sql(total(job.out, source="payroll", inputs=job.inputs), settings=job.contract({"out": (job.out, ["region", "cents"])}))
    job.refused(ended, "UNDECLARED_INPUT")


def lost_executor(job):
    ended = job.sql(total(job.out, udf="cents_after_a_crash", inputs=job.inputs), settings=job.contract({"out": (job.out, ["region", "cents"])}))
    assert "Lost executor" in ended.log or "Lost task" in ended.log, "no executor died"
    job.wrote(ended, 3)


def missing_output(job):
    settings = {**job.contract({"out": (job.out, ["region", "cents"])}), "spark.invaract.failOnMissingOutput": "true"}
    ended = job.sql(f"CREATE TEMPORARY VIEW v AS SELECT * FROM parquet.`{job.inputs['orders'][0]}`", settings=settings)
    assert not ended.succeeded, "a job that did not write its output ended as if all were well"
    assert "MISSING_OUTPUT" in ended.log, ended.log[-3000:]


def pinned(job):
    """Settings from the file the driver's environment names: what the job asks for instead has no effect."""
    pins = job.dir / "pins.properties"
    pins.write_text("".join(f"{k}={v}\n" for k, v in job.contract({"out": (job.out, ["region", "cents"])}).items()))
    ended = job.sql(total(job.out, source="payroll", inputs=job.inputs), settings={"spark.invaract.dryRun": "true"}, env={"INVARACT_PINNED_CONF": str(pins)})
    job.refused(ended, "UNDECLARED_INPUT")
    assert "INVARACT_PINNED_CONF is in force" in ended.log


def contract_by_uri(job):
    """The contract named by a URI, which is how a driver on another machine gets it (a standalone cluster does not send --files to it)."""
    settings = job.contract({"out": (job.out, ["region", "cents"])})
    settings["spark.invaract.contract"] = settings["spark.invaract.contract"].as_uri()
    job.wrote(job.sql(total(job.out, inputs=job.inputs), settings=settings), 3)


def dry_run(job):
    settings = {**job.contract({"out": (job.out, ["region", "cents"])}), "spark.invaract.dryRun": "true"}
    del settings["spark.invaract.contract"]
    ended = job.sql(total(job.out, inputs=job.inputs), settings=settings)
    assert ended.succeeded and (job.out / "_SUCCESS").exists(), ended.log[-3000:]
    assert job.events("CONTRACT_INFERENCE") and len(job.events("DRY_RUN_SUMMARY")) == 1, read_events(job.events_file)


def sql_variable(job):
    ended = job.sql("DECLARE VARIABLE v BIGINT", f"SET VAR v = (SELECT max(amount) FROM parquet.`{job.inputs['payroll'][0]}`)",
                    f"{job.out}=SELECT v AS cents", settings=job.contract({"out": (job.out, ["cents"])}, inputs=()))
    job.refused(ended, "UNDECLARED_INPUT")


def python_job(job):
    """PySpark, whose function runs in Python processes beside the executors. A standalone cluster takes Python jobs in client mode only."""
    script = job.dir / "job.py"
    script.write_text(
        "import sys\nfrom pyspark.sql import SparkSession, functions as F\nspark = SparkSession.builder.getOrCreate()\n"
        "tax = F.udf(lambda amount: amount * 2, 'bigint')\n"
        "spark.read.parquet(sys.argv[1]).repartition(4).select('customer', tax('amount').alias(sys.argv[3])).write.parquet(sys.argv[2])\n")
    settings = job.contract({"out": (job.out, ["customer", "taxed"])}, inputs=("orders",))
    python = {"PYSPARK_PYTHON": sys.executable}
    job.refused(job.submit(script, job.inputs["orders"][0], job.out, "wrong", settings=settings, env=python), "UNDECLARED_OUTPUT_COLUMN")
    job.events_file.unlink()
    job.wrote(job.submit(script, job.inputs["orders"][0], job.out, "taxed", settings=settings, env=python), 1000)


def tables(job):
    """Delta and Iceberg tables, whose commits a driver makes for its executors: a MERGE the contract allows and one it does not."""
    delta, ice = job.dir / "delta_t", "ice.db.t"
    warehouse = {**TABLES, "spark.sql.catalog.ice.warehouse": str(job.dir / "ice")}
    orders, payroll = (f"parquet.`{job.inputs[i][0]}`" for i in ("orders", "payroll"))
    made = job.sql(*(f"CREATE TABLE {t} USING {f} AS SELECT customer, amount FROM {orders} LIMIT 10" for t, f in ((f"delta.`{delta}`", "delta"), (ice, "iceberg"))),
                   settings=warehouse, attached=False)
    assert made.succeeded, made.log[-3000:]
    columns = ["customer", "amount"]
    settings = {**warehouse, **job.contract({"delta": (delta, columns), "ice": ("db/t", columns)}, inputs=("orders",))}

    def merge(table, source):
        return (f"MERGE INTO {table} t USING (SELECT customer, max(amount) AS amount FROM {source} GROUP BY customer) s "
                "ON t.customer = s.customer WHEN MATCHED THEN UPDATE SET amount = s.amount "
                "WHEN NOT MATCHED THEN INSERT (customer, amount) VALUES (s.customer, s.amount)")
    for table in (f"delta.`{delta}`", ice):
        ended = job.sql(merge(table, payroll), settings=settings)
        job.refused(ended, "UNDECLARED_INPUT", job.out)
    job.events_file.unlink()
    ended = job.sql(merge(f"delta.`{delta}`", orders), merge(ice, orders), settings=settings)
    assert ended.succeeded, ended.log[-3000:]
    assert {e["status"] for e in job.events("CONTRACT_VALIDATION")} == {"PASSED"} and len(job.events("WRITE")) == 2, read_events(job.events_file)


CASES = [
    ("a write the contract allows, by tasks on both workers", good, MODES),
    ("a write with a column the contract does not have", undeclared_column, MODES),
    ("a write that reads what the contract does not name", undeclared_input, MODES),
    ("a write whose executor dies half way", lost_executor, MODES),
    ("a job that never writes its output", missing_output, MODES),
    ("settings pinned by the platform", pinned, MODES),
    ("a contract named by a URI", contract_by_uri, MODES),
    ("a dry run", dry_run, MODES),
    ("a PySpark job with a function of its own", python_job, ("client",)),
]


def make_inputs(args, cluster):
    job = Job(args, cluster, {}, "inputs", "client")
    where = {name: job.dir / name for name in ("orders", "customers", "payroll")}
    ended = job.sql(
        f"{where['orders']}=SELECT id % 50 AS customer, id AS amount FROM range(1000)",
        f"{where['customers']}=SELECT id AS customer, id % 3 AS region FROM range(50)",
        f"{where['payroll']}=SELECT id % 50 AS customer, id AS amount FROM range(100)", attached=False)
    assert ended.succeeded, ended.log[-3000:]
    return {"orders": (where["orders"], ["customer", "amount"]), "customers": (where["customers"], ["customer", "region"]),
            "payroll": (where["payroll"], ["customer", "amount"])}


def compile_job(spark_home, directory):
    classes = directory / "classes"
    classes.mkdir()
    javac = Path(os.environ["JAVA_HOME"]) / "bin" / "javac" if "JAVA_HOME" in os.environ else "javac"  # the Java the cluster runs on
    subprocess.run([str(javac), "-nowarn", "-cp", str(spark_home / "jars" / "*"), "-d", str(classes), str(HERE / "cluster-job" / "ClusterJob.java")], check=True)
    jar = directory / "cluster-job.jar"
    shutil.make_archive(str(jar), "zip", classes)
    return Path(f"{jar}.zip").rename(jar)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--spark-home", required=True, type=Path)
    p.add_argument("--jar", required=True, type=Path)
    p.add_argument("--table-jars", type=Path, nargs="+", default=[], help="Delta's and Iceberg's jars, to check tables of theirs too")
    p.add_argument("--keep", type=Path, help="an empty directory for the cluster's and the jobs' files, which are then kept")
    p.add_argument("--only", help="run the cases whose function has this name")
    args = p.parse_args(argv)
    args.spark_home, args.jar, args.table_jars = args.spark_home.resolve(), args.jar.resolve(), [j.resolve() for j in args.table_jars]
    for jar in [args.jar, *args.table_jars]:
        if not jar.is_file():
            p.error(f"no such jar: {jar}")
    cases = list(CASES)
    if any((args.spark_home / "jars").glob("spark-core_2.13-4.*.jar")):
        cases.append(("a write of a SQL variable set from what the contract does not name", sql_variable, MODES))
    if args.table_jars:
        cases.append(("MERGE into a Delta and an Iceberg table", tables, MODES))
    failed = False
    with tempfile.TemporaryDirectory() as tmp:
        directory = (args.keep or Path(tmp)).resolve()
        args.job_jar = compile_job(args.spark_home, directory)
        with Cluster(args.spark_home, directory) as cluster:
            inputs = make_inputs(args, cluster)

            def run(case):
                what, check, mode = case
                try:
                    check(Job(args, cluster, inputs, check.__name__, mode))
                except Exception as e:  # reported with the others
                    return f"{type(e).__name__}: {str(e)[:6000]}"
                return None
            todo = [(what, check, mode) for what, check, modes in cases for mode in modes if args.only in (None, check.__name__)]
            # two jobs at a time: each is a driver and two executors
            with ThreadPoolExecutor(2) as pool:
                for (what, _, mode), problem in zip(todo, pool.map(run, todo)):
                    print(f"{'FAIL' if problem else 'ok'}: {what} ({mode} mode)" + (f"\n{problem}" if problem else ""), flush=True)
                    failed = failed or bool(problem)
    if not failed:
        print("Spark cluster: every check passed.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
