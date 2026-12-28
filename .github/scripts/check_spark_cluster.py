#!/usr/bin/env python3
"""Checks Invaract on a real Spark cluster: a master, two workers, and jobs whose driver and executors are processes of their own.

The cluster is Spark's own (standalone), or with --yarn, Hadoop's YARN with the data in HDFS. Everything else that runs a real job here runs it with `local[*]`, driver and tasks in one process. On a cluster Invaract's jar,
settings and contract have to reach the driver wherever it starts, its plugin loads in every executor too, and an executor can die.
The jobs know nothing of Invaract, which is attached by `spark-submit` alone; each is submitted in client and in cluster mode. The
processes share this machine: what a network, Kubernetes or a managed platform adds is not checked.

Usage: check_spark_cluster.py --spark-home DIR --jar INVARACT_JAR [--yarn HADOOP_HOME] [--table-jars DELTA_AND_ICEBERG_JARS ...]
"""
import argparse
import getpass
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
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
        self.data = directory / "data"  # where jobs read and write
        self.url = f"spark://127.0.0.1:{free_port()}"
        self.env = {"SPARK_HOME": str(spark_home)}

    def _run(self, name, command, env):
        """Starts a process of the cluster's, and returns its log."""
        log = self.directory / f"{name}.log"
        with open(log, "w") as out:
            self.processes.append(subprocess.Popen(command, cwd=self.directory, env={**os.environ, **env}, stdout=out, stderr=subprocess.STDOUT))
        return log

    def _start(self, name, *command):
        return self._run(name, [str(self.spark_home / "bin" / "spark-class"), *command], {**self.env, "SPARK_DAEMON_MEMORY": "512m"})

    def settings(self, mode, env):
        """The settings a job needs here, beside its own; `env` is what its driver's environment has to have."""
        return {"spark.cores.max": "2", "spark.standalone.submit.waitAppCompletion": "true"}

    def ended(self, mode, status, log):
        """What became of a job, from what spark-submit returned and printed."""
        if mode == "client":
            return Ended(status == 0, log)
        # Spark's own: here spark-submit exits with 0 whatever became of the driver, and says what did
        driver = re.search(r"driver-\d+-\d+", log)
        assert driver, f"no driver was started:\n{log[-3000:]}"
        logs = list(self.directory.glob(f"worker*/{driver.group()}/std*"))
        assert logs, f"no worker ran {driver.group()}"
        return Ended(re.search(r"State of driver driver-\S+ is FINISHED", log) is not None, log + "".join(p.read_text() for p in logs))

    def ran_tasks(self):
        """The workers whose executors ran tasks."""
        return {p.relative_to(self.directory).parts[0] for p in self.directory.glob("worker*/app-*/*/stderr") if "Finished task" in p.read_text()}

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


class HdfsPath:
    """A path in the cluster's HDFS, with as much of `Path` as the cases use, asked over WebHDFS."""

    def __init__(self, hdfs, web, path):
        self.hdfs, self.web, self.path = hdfs, web, path

    def __truediv__(self, name):
        return HdfsPath(self.hdfs, self.web, f"{self.path}/{name}")

    def __str__(self):
        return self.hdfs + self.path

    @property
    def name(self):
        return self.path.rpartition("/")[2]

    def _ask(self, op, method="GET"):
        return self._open(urllib.request.Request(f"{self.web}/webhdfs/v1{self.path}?op={op}&user.name={getpass.getuser()}", method=method))

    def _open(self, request):
        return urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=30)

    def exists(self):
        try:
            self._ask("GETFILESTATUS").close()
            return True
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False
            raise

    def mkdir(self, parents=True):
        self._ask("MKDIRS", "PUT").close()

    def write_text(self, text):
        with self._ask("CREATE&overwrite=true&noredirect=true", "PUT") as answer:  # which says what datanode to send it to
            node = json.load(answer)["Location"]
        self._open(urllib.request.Request(node, method="PUT", data=text.encode())).close()


class Yarn(Cluster):
    """YARN with two node managers, and HDFS for the data: what Amazon EMR and Google Dataproc run jobs on."""

    def __init__(self, spark_home, directory, hadoop_home):
        super().__init__(spark_home, directory)
        self.hadoop_home, self.url = hadoop_home, "yarn"
        self.rpc, self.web = free_port(), free_port()
        self.data = HdfsPath(f"hdfs://127.0.0.1:{self.rpc}", f"http://127.0.0.1:{self.web}", "/data")
        self.env.update({"HADOOP_CONF_DIR": str(directory / "conf"), "YARN_CONF_DIR": str(directory / "conf")})

    def _configure(self, name, **more):
        """A directory of Hadoop's configuration files, the same for every process but for `more`."""
        here, conf = "127.0.0.1", self.directory / name
        conf.mkdir()
        rm = {f"yarn.resourcemanager.{k}.address": f"{here}:{port}" for k, port in self.ports.items()}
        files = {
            "core-site": {"fs.defaultFS": self.data.hdfs, "hadoop.tmp.dir": self.directory / "hadoop"},
            "hdfs-site": {"dfs.replication": 1, "dfs.namenode.http-address": f"{here}:{self.web}", "dfs.namenode.rpc-address": f"{here}:{self.rpc}",
                          "dfs.datanode.address": f"{here}:0", "dfs.datanode.http.address": f"{here}:0", "dfs.datanode.ipc.address": f"{here}:0",
                          "dfs.namenode.secondary.http-address": f"{here}:0", "dfs.permissions.enabled": "false"},
            "yarn-site": {**rm, "yarn.resourcemanager.hostname": here, "yarn.resourcemanager.am.max-attempts": 1,
                          "yarn.nodemanager.resource.memory-mb": 8192, "yarn.nodemanager.resource.cpu-vcores": 8, "yarn.scheduler.minimum-allocation-mb": 256,
                          "yarn.nodemanager.vmem-check-enabled": "false", "yarn.nodemanager.pmem-check-enabled": "false",
                          # a small runner's disk is always nearly full, which YARN takes for a broken one
                          "yarn.nodemanager.disk-health-checker.enable": "false",
                          "yarn.nodemanager.address": f"{here}:0", "yarn.nodemanager.localizer.address": f"{here}:0", "yarn.nodemanager.webapp.address": f"{here}:0",
                          "yarn.nodemanager.log.retain-seconds": 86400, "yarn.nodemanager.env-whitelist": "JAVA_HOME,HADOOP_CONF_DIR,PATH,LANG", **more},
            "capacity-scheduler": {"yarn.scheduler.capacity.root.queues": "default", "yarn.scheduler.capacity.root.default.capacity": 100,
                                   "yarn.scheduler.capacity.maximum-am-resource-percent": 1.0},
        }
        for file, properties in files.items():
            body = "".join(f"<property><name>{k}</name><value>{v}</value></property>" for k, v in properties.items())
            (conf / f"{file}.xml").write_text(f"<configuration>{body}</configuration>")
        (conf / "log4j.properties").write_text("log4j.rootLogger=INFO,console\nlog4j.appender.console=org.apache.log4j.ConsoleAppender\n"
                                               "log4j.appender.console.layout=org.apache.log4j.PatternLayout\nlog4j.appender.console.layout.ConversionPattern=%d %p %c: %m%n\n")
        return conf

    def _hadoop(self, name, program, *command, conf="conf"):
        # YARN's own web pages need this from Java 17 on
        env = {"HADOOP_CONF_DIR": str(self.directory / conf), "HADOOP_HOME": str(self.hadoop_home), "HADOOP_HEAPSIZE_MAX": "384m",
               "HADOOP_PID_DIR": str(self.directory / f"pid-{name}"), "HADOOP_LOG_DIR": str(self.directory / "hadoop-logs"),
               "HADOOP_OPTS": "--add-opens=java.base/java.lang=ALL-UNNAMED -Djava.net.preferIPv4Stack=true"}
        return self._run(name, [str(self.hadoop_home / "bin" / program), *command], env)

    def __enter__(self):
        self.ports = {k: free_port() for k in ("scheduler", "resource-tracker", "admin", "webapp")}
        self.ports_client = free_port()
        try:
            shared = {"yarn.resourcemanager.address": f"127.0.0.1:{self.ports_client}"}
            self._configure("conf", **shared)
            formatted = self._hadoop("format", "hdfs", "namenode", "-format", "-nonInteractive")
            assert self.processes.pop().wait(120) == 0, formatted.read_text()[-2000:]
            self._hadoop("namenode", "hdfs", "namenode")
            self._hadoop("datanode", "hdfs", "datanode")
            manager = self._hadoop("resourcemanager", "yarn", "resourcemanager")
            for n in (1, 2):
                node = self.directory / f"node{n}"
                self._configure(f"conf{n}", **shared, **{"yarn.nodemanager.local-dirs": node / "local", "yarn.nodemanager.log-dirs": node / "logs"})
                self._hadoop(f"nodemanager{n}", "yarn", "nodemanager", conf=f"conf{n}")

            def writable():
                assert all(p.poll() is None for p in self.processes), "a process of the cluster's ended"
                try:
                    self.data.mkdir()
                    (self.data / "started").write_text("")
                    return True
                except (OSError, KeyError):  # refused, or in safe mode, or with no datanode yet
                    return False
            wait_for("HDFS", writable, 120)
            wait_for("two node managers", lambda: manager.read_text().count("NEW to RUNNING") == 2, 120)
        except BaseException:
            for log in self.directory.glob("*.log"):
                print(f"== {log.name}\n{log.read_text()[-1500:]}", file=sys.stderr)
            self.__exit__()
            raise
        return self

    def settings(self, mode, env):
        driver = {f"spark.yarn.appMasterEnv.{k}": v for k, v in env.items()} if mode == "cluster" else {}
        return {"spark.executor.instances": "2", "spark.yarn.jars": f"local:{self.spark_home}/jars/*", "spark.yarn.submit.waitAppCompletion": "true",
                "spark.yarn.am.memory": "512m", **{f"spark.executorEnv.{k}": v for k, v in env.items() if k.startswith("PYSPARK")}, **driver}

    def ended(self, mode, status, log):
        if mode == "client":
            return Ended(status == 0, log)
        application = re.search(r"application_\d+_\d+", log)
        assert application, f"no application was submitted:\n{log[-3000:]}"
        logs = list(self.directory.glob(f"node*/logs/{application.group()}/container_*_000001/std*"))
        assert logs, f"no node ran {application.group()}"
        return Ended(status == 0, log + "".join(p.read_text() for p in logs), log)

    def ran_tasks(self):
        return {p.relative_to(self.directory).parts[0].replace("node", "worker")
                for p in self.directory.glob("node*/logs/application_*/container_*/stderr") if "Finished task" in p.read_text()}


class Ended:
    """How a job ended: whether it succeeded, everything its driver printed, and what whoever submitted it was told."""

    def __init__(self, succeeded, log, told=None):
        self.succeeded, self.log, self.told = succeeded, log, log if told is None else told


class Job:
    """One case: a directory of its own, holding what it writes."""

    def __init__(self, args, cluster, inputs, name, mode):
        self.args, self.cluster, self.inputs, self.mode = args, cluster, inputs, mode
        self.name = f"{name}-{mode}"
        self.dir = cluster.directory / "jobs" / self.name
        self.dir.mkdir(parents=True)
        self.data = cluster.data / self.name
        self.out, self.events_file = self.data / "out", self.dir / "events.jsonl"

    def submit(self, *application, settings=None, env=None, attached=True, options=()):
        conf = {
            "spark.ui.enabled": "false", "spark.executor.cores": "1", "spark.executor.memory": "640m",
            "spark.driver.memory": "768m", "spark.sql.shuffle.partitions": "4", "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.warehouse.dir": str(self.data / "warehouse"), "spark.eventLog.enabled": "false", **self.cluster.settings(self.mode, env or {}),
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
        done = subprocess.run([*command, *options, *map(str, application)], cwd=self.dir, capture_output=True, text=True, timeout=300,
                              env={**os.environ, **self.cluster.env, **(env or {})})
        return self.cluster.ended(self.mode, done.returncode, done.stdout + done.stderr)

    def sql(self, *statements, **how):
        # encoded, because YARN starts a driver through a shell, for which Spark leaves a backtick as it is
        return self.submit("--class", "ClusterJob", self.args.job_jar, *(urllib.parse.quote(str(s)) for s in statements), **how)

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
        assert writes[0]["job"]["engineDetails"]["master"] == self.cluster.url, writes
        assert writes[0]["rowCount"] == rows, writes

    def refused(self, ended, violation, *untouched):
        assert not ended.succeeded, f"it was not refused:\n{ended.log[-3000:]}"
        assert violation in ended.log and "How to correct it" in ended.log, f"no {violation}:\n{ended.log[-3000:]}"
        for path in untouched or [self.out]:
            assert not path.exists(), f"a refused write left {path} behind"


def total(out, udf="cents", extra="", source="orders", inputs=None):
    return (f"write {out}=SELECT region, sum({udf}(amount)) AS cents{extra} "
            f"FROM parquet.`{inputs[source][0]}` JOIN parquet.`{inputs['customers'][0]}` USING (customer) GROUP BY region")


# Each case is given a job of its own to submit, and fails by raising.

def good(job):
    ended = job.sql(total(job.out, inputs=job.inputs), settings=job.contract({"out": (job.out, ["region", "cents"])}))
    job.wrote(ended, 3)
    assert (job.out / "_SUCCESS").exists()
    # its tasks ran in executors on both workers, each of which loaded the plugin
    ran = job.cluster.ran_tasks()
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
    # and one that writes it does well, and one that fails by itself is still reported with its own failure
    job.events_file.unlink()
    job.wrote(job.sql(total(job.out, inputs=job.inputs), settings=settings), 3)
    ended = job.sql("SELECT no_such_column FROM range(1)", settings=settings)
    assert not ended.succeeded and "no_such_column" in ended.told, ended.told[-3000:]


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


def shipped_contract(job):
    """The contract sent along with --files and named by its file name, as the installation guide says for YARN."""
    settings = job.contract({"out": (job.out, ["region", "cents"])})
    elsewhere = job.dir / "elsewhere"  # not where spark-submit runs, or a driver there would find it anyway
    elsewhere.mkdir()
    shipped = settings["spark.invaract.contract"].rename(elsewhere / "shipped.yaml")
    settings["spark.invaract.contract"] = shipped.name
    job.wrote(job.sql(total(job.out, inputs=job.inputs), settings=settings, options=["--files", str(shipped)]), 3)


def contract_in_hdfs(job):
    """The contract, and where the job's own events go, named by HDFS URIs."""
    settings = job.contract({"out": (job.out, ["region", "cents"])})
    remote = job.data / "contract.yaml"
    remote.write_text(settings["spark.invaract.contract"].read_text())
    settings["spark.invaract.contract"] = remote
    job.wrote(job.sql(total(job.out, inputs=job.inputs), settings=settings), 3)


def dry_run(job):
    settings = {**job.contract({"out": (job.out, ["region", "cents"])}), "spark.invaract.dryRun": "true"}
    del settings["spark.invaract.contract"]
    ended = job.sql(total(job.out, inputs=job.inputs), settings=settings)
    assert ended.succeeded and (job.out / "_SUCCESS").exists(), ended.log[-3000:]
    assert job.events("CONTRACT_INFERENCE") and len(job.events("DRY_RUN_SUMMARY")) == 1, read_events(job.events_file)


def sql_variable(job):
    ended = job.sql("DECLARE VARIABLE v BIGINT", f"SET VAR v = (SELECT max(amount) FROM parquet.`{job.inputs['payroll'][0]}`)",
                    f"write {job.out}=SELECT v AS cents", settings=job.contract({"out": (job.out, ["cents"])}, inputs=()))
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
    delta, ice = job.data / "delta_t", "ice.db.t"
    warehouse = {**TABLES, "spark.sql.catalog.ice.warehouse": str(job.data / "ice")}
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
    where = {name: job.data / name for name in ("orders", "customers", "payroll")}
    ended = job.sql(
        f"write {where['orders']}=SELECT id % 50 AS customer, id AS amount FROM range(1000)",
        f"write {where['customers']}=SELECT id AS customer, id % 3 AS region FROM range(50)",
        f"write {where['payroll']}=SELECT id % 50 AS customer, id AS amount FROM range(100)", attached=False)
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
    p.add_argument("--yarn", type=Path, metavar="HADOOP_HOME", help="run the jobs on YARN, with their data in HDFS, instead of a standalone cluster")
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
    if args.yarn:  # which sends files to a driver, and runs a Python one, wherever it is
        cases = [(what, check, MODES if check is python_job else modes) for what, check, modes in cases]
        cases += [("a contract sent with --files", shipped_contract, ("cluster",)), ("a contract in HDFS", contract_in_hdfs, MODES)]
    failed = False
    with tempfile.TemporaryDirectory() as tmp:
        directory = (args.keep or Path(tmp)).resolve()
        args.job_jar = compile_job(args.spark_home, directory)
        with Yarn(args.spark_home, directory, args.yarn.resolve()) if args.yarn else Cluster(args.spark_home, directory) as cluster:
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
        print(f"Spark on {'YARN' if args.yarn else 'a standalone cluster'}: every check passed.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
