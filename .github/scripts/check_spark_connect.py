#!/usr/bin/env python3
"""Checks Invaract on a real Spark Connect server, from real Python clients (docs/SPARK_ADAPTER.md, "Spark Connect").

Starts two servers with Invaract attached through configuration alone: one started with a contract, one whose clients each
bring their own. The clients are this Python's: it needs `pyspark-client` of the server's version.

Usage: check_spark_connect.py --spark-home DIR --jar INVARACT_JAR
"""
import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PLUGIN = "spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin"


def contract(path, name, inputs, outputs):
    """Writes a contract of `long` columns: {dataset: (location, [column, ...])} each way."""
    def datasets(of):
        return "".join(f"  - {{name: {d}, location: {where}, schema: {{fields: [" + ", ".join(f"{{name: {c}, type: long, nullable: true}}" for c in columns)
                       + "]}}\n" for d, (where, columns) in of.items())
    path.write_text(f'id: {name}\nversion: "1.0.0"\n' + (f"inputs:\n{datasets(inputs)}" if inputs else "") + f"outputs:\n{datasets(outputs)}")
    return path


def sink(path, events):
    path.write_text(f"sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\nsink.property.path={events}\n")
    return path


def read_events(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def wait_for(what, condition, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        found = condition()
        if found:
            return found
        time.sleep(0.2)
    raise AssertionError(f"{what}: not within {seconds} seconds")


class Server:
    def __init__(self, args, directory, name, settings):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.log = directory / f"{name}.log"
        command = [str(args.spark_home / "bin" / "spark-submit"), "--master", "local[2]", "--name", name,
                   "--class", "org.apache.spark.sql.connect.service.SparkConnectServer", "--jars", str(args.jar)]
        for setting in ["spark.ui.enabled=false", f"spark.connect.grpc.binding.port={self.port}",
                        f"spark.sql.warehouse.dir={directory / 'warehouse'}", "spark.sql.shuffle.partitions=1", PLUGIN, *settings]:
            command += ["--conf", setting]
        with open(self.log, "w") as log:
            self.process = subprocess.Popen([*command, "spark-internal"], cwd=directory, env={**os.environ, "SPARK_HOME": str(args.spark_home)},
                                            stdout=log, stderr=subprocess.STDOUT)

    def ready(self):
        def started():
            if self.process.poll() is not None:
                raise AssertionError(f"the server stopped:\n{self.log.read_text()[-3000:]}")
            return "Spark Connect server started" in self.log.read_text()
        wait_for("the server to start", started, 120)
        return self

    def client(self, user, app, **settings):
        from pyspark.sql import SparkSession
        builder = SparkSession.builder.remote(f"sc://127.0.0.1:{self.port}/;user_id={user}").appName(app)
        for name, value in settings.items():
            builder = builder.config(f"spark.invaract.{name}", str(value))
        return builder.create()

    def stop(self):
        self.process.terminate()
        try:
            self.process.wait(60)
        except subprocess.TimeoutExpired:
            self.process.kill()


def refusal(action):
    """What the client is told when `action` is refused; fails when it is not."""
    try:
        action()
    except Exception as e:  # whatever class this pyspark raises for a server's error
        return str(e)
    raise AssertionError("it was not refused")


def write(frame, where):
    frame.write.mode("overwrite").parquet(str(where))


def check(args, tmp):
    good, other, theirs, given = tmp / "good", tmp / "other", tmp / "theirs", tmp / "given"
    events, own_events = tmp / "events.jsonl", tmp / "own_events.jsonl"
    of_server = contract(tmp / "server.yaml", "server", {}, {"good": (good, ["id"])})
    of_client = contract(tmp / "client.yaml", "client", {}, {"theirs": (theirs, ["id"])})
    fixed = Server(args, tmp, "fixed", [f"spark.invaract.contract={of_server}", f"spark.invaract.notifyConfig={sink(tmp / 'a.properties', events)}"])
    open_ = Server(args, tmp, "open", [])
    try:
        fixed.ready(), open_.ready()

        yield "a server started with a contract"
        ana, bo = fixed.client("ana", "orders_daily"), fixed.client("bo", "refunds")
        write(ana.range(3), good)
        assert (good / "_SUCCESS").exists(), "a write the contract allows did not happen"
        told = refusal(lambda: write(ana.range(3).withColumnRenamed("id", "wrong"), good))
        assert "UNDECLARED_OUTPUT_COLUMN" in told and "How to correct it" in told, told[:800]
        refusal(lambda: write(bo.range(3), other))
        assert not other.exists(), "a refused write left files behind"

        yield "a client cannot switch its server's contract off"
        for settings in ({"dryRun": "true"}, {"contract": of_client}, {"rejectUndeclaredFields": "false"}):
            refusal(lambda: write(fixed.client("eve", "x", **settings).range(3), theirs))
            assert not theirs.exists(), f"{settings} let a write through"

        yield "a client's SQL variable is followed to the table its value came from"
        ana.sql("DECLARE VARIABLE v BIGINT DEFAULT 0").collect()
        ana.sql(f"SET VAR v = (SELECT max(id) FROM parquet.`{good}`)").collect()
        told = refusal(lambda: write(ana.sql("SELECT v AS id"), good))
        assert "UNDECLARED_INPUT" in told and str(good) in told, told[:800]

        yield "each client's events name it"
        write(bo.range(2), good)
        writes = wait_for("both writes' events", lambda: (lambda w: w if len(w) >= 2 else None)([e for e in read_events(events) if e["eventType"] == "WRITE"]))
        jobs = {e["job"]["user"]: e["job"] for e in writes}
        assert set(jobs) == {"ana", "bo"}, jobs
        assert (jobs["ana"]["name"], jobs["bo"]["name"]) == ("orders_daily", "refunds"), jobs
        assert jobs["ana"]["runId"] != jobs["bo"]["runId"], jobs

        yield "a server without a contract"
        assert "A contract is required" in refusal(lambda: write(open_.client("ana", "x").range(3), other))
        assert not other.exists()
        own = open_.client("ana", "own", contract=of_client, notifyConfig=sink(tmp / "b.properties", own_events))
        write(own.range(3), theirs)
        assert (theirs / "_SUCCESS").exists()
        assert "UNDECLARED_OUTPUT_COLUMN" in refusal(lambda: write(own.range(3).withColumnRenamed("id", "wrong"), theirs))

        yield "a client's dry run ends when it disconnects, with the server still running"
        dry = open_.client("cy", "drafting", dryRun="true", notifyConfig=sink(tmp / "c.properties", given))
        write(dry.range(3), other)
        assert other.exists(), "a dry run stopped a write"
        kinds = [e["eventType"] for e in read_events(given)]
        assert "CONTRACT_INFERENCE" in kinds and "DRY_RUN_SUMMARY" not in kinds, kinds
        dry.stop()
        summary = wait_for("its summary", lambda: [e for e in read_events(given) if e["eventType"] == "DRY_RUN_SUMMARY"])
        assert len(summary) == 1 and summary[0]["job"]["user"] == "cy", summary
        assert open_.process.poll() is None

        yield "a client that disconnects without writing its contract's output is reported"
        lazy = open_.client("di", "idle", contract=of_client, notifyConfig=sink(tmp / "d.properties", tmp / "idle.jsonl"))
        lazy.range(3).count()
        lazy.stop()
        missing = wait_for("the report", lambda: [e for e in read_events(tmp / "idle.jsonl") if e["eventType"] == "CONTRACT_VALIDATION"])
        assert "MISSING_OUTPUT" in json.dumps(missing) and missing[0]["job"]["user"] == "di", missing
    finally:
        fixed.stop(), open_.stop()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--spark-home", required=True, type=Path)
    p.add_argument("--jar", required=True, type=Path)
    args = p.parse_args(argv)
    args.spark_home, args.jar = args.spark_home.resolve(), args.jar.resolve()
    with tempfile.TemporaryDirectory() as tmp:
        directory, step = Path(tmp), "starting the servers"
        try:
            for step in check(args, directory):
                print(f"- {step}", flush=True)
        except Exception as e:
            print(f"FAILED at: {step}\n{type(e).__name__}: {str(e)[:3000]}", file=sys.stderr)
            return 1
    print("Spark Connect: every check passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
