#!/usr/bin/env python3
"""Checks that a job with the Invaract jar for another Spark stops, saying so, and writes nothing.

Spark takes an extension that cannot be loaded for a missing one: it logs a warning and runs the job unchecked. So
this runs a real job on a real Spark with the wrong jar, attached in both ways a platform can attach it, and with the
right jar, which has to let the same job write.

Usage: check_wrong_spark.py --spark-home DIR --right JAR --wrong JAR [JAR ...]
"""
import argparse
import os
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ATTACH = {
    "spark.sql.extensions": "com.invaract.sparkadapter.InvaractSparkSessionExtension",
    "spark.plugins": "com.invaract.sparkadapter.InvaractSparkPlugin",
}
REFUSAL = "Invaract: this jar is for Spark"


def run_job(spark_home, jar, setting, out):
    """Runs a job that writes to `out`: its exit status and what it printed."""
    env = {**os.environ, "SPARK_HOME": str(spark_home)}
    command = [
        str(Path(spark_home) / "bin" / "spark-sql"), "--master", "local[1]", "--jars", str(jar),
        "--conf", f"spark.driver.extraClassPath={jar}", "--conf", f"{setting}={ATTACH[setting]}",
        "--conf", "spark.invaract.dryRun=true", "--conf", "spark.ui.enabled=false",
        "-e", f"INSERT OVERWRITE DIRECTORY '{out}' USING parquet SELECT 1 AS id",
    ]
    done = subprocess.run(command, env=env, cwd=out.parent, capture_output=True, text=True, timeout=600)
    return done.returncode, done.stdout + done.stderr


def problems(wrong, status, output, wrote):
    """What is wrong with how a job with a wrong (or the right) jar ended, one line each."""
    if not wrong:
        return [] if status == 0 and wrote else [f"the right jar's job did not write (exit {status})"]
    found = []
    if wrote:
        found.append("the job wrote its output, unchecked")
    if status == 0:
        found.append("the job ended as if all were well (exit 0)")
    if REFUSAL not in output:
        found.append(f"nothing said why: no '{REFUSAL} ...'")
    return found


def try_jar(spark_home, jar, wrong, setting):
    """A job of its own with `jar`: what is wrong with how it ended, and what it printed."""
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "out"
        status, output = run_job(spark_home, jar.resolve(), setting, out)
        return problems(wrong, status, output, out.exists()), output


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--spark-home", required=True, type=Path)
    p.add_argument("--right", required=True, type=Path)
    p.add_argument("--wrong", required=True, type=Path, nargs="+")
    args = p.parse_args(argv)
    jars = [(args.right, False)] + [(jar, True) for jar in args.wrong]
    cases = [(jar, wrong, setting) for jar, wrong in jars for setting in ATTACH]
    failed = False
    # two at a time: each is a Spark driver
    with ThreadPoolExecutor(2) as pool:
        for (jar, wrong, setting), (found, output) in zip(cases, pool.map(lambda case: try_jar(args.spark_home, *case), cases)):
            what = f"{jar.name} ({'wrong' if wrong else 'right'}) through {setting}"
            print(f"{'FAIL' if found else 'ok'}: {what}" + "".join(f"\n  {line}" for line in found), flush=True)
            if found:
                print(output[-3000:])
                failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
