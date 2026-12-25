#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Measures what checking a Beam pipeline costs, for the docs site's "Beam Check Time" page.

    python beam-adapter/native/measure.py --jar <invaract-beam-checker-*.jar> --native <invaract-beam-checker> [--java java]
        [--runs 5] [--launch "<label>=<command>"]...

Needs a Python with apache-beam and pyarrow. It builds pipelines of several shapes and sizes with the Python SDK (nothing is
read or written), runs each checker on each of them `--runs` times and prints a Markdown table of the median time and the peak
resident memory. With `--launch` it times whole commands instead, such as one pipeline launched with and without Invaract's
flags, taking them in turn so that a machine that slows down slows them all. Each run is a new process, as a real launch is.
"""
import argparse
import os
import shlex
import statistics
import subprocess
import sys
import tempfile
import time

CONTRACT = """id: large
version: 1.0.0
inputs: [{ name: orders, location: in/orders }]
outputs:
"""


PIPELINES = (("3 steps", "in_a_row", 1), ("100 steps in a row", "in_a_row", 100), ("500 steps in a row", "in_a_row", 500),
             ("2,000 steps in a row", "in_a_row", 2000), ("50 outputs", "outputs", 50), ("200 outputs", "outputs", 200),
             ("200 splits, each rejoined", "rejoined", 200))


def build(shape, size, path):
    """Writes the portable form of a pipeline of this shape and size, and a contract it keeps to, to ``path`` .pb and .yaml."""
    import apache_beam as beam
    import pyarrow as pa
    from apache_beam.options.pipeline_options import PipelineOptions

    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), ("amount", pa.int64())])

    def write(rows, name, output):
        rows | name >> beam.io.WriteToParquet(output, schema)

    def in_a_row(rows, steps):
        for i in range(steps):
            rows = rows | f"Step{i}" >> beam.Map(lambda row: row)
        write(rows, "WriteReport", "out/report")
        return ["out/report"]

    def outputs(rows, count):
        for i in range(count):
            write(rows | f"Step{i}" >> beam.Map(lambda row: row), f"Write{i}", f"out/report{i}")
        return [f"out/report{i}" for i in range(count)]

    def rejoined(rows, times):
        for i in range(times):
            rows = (rows | f"Left{i}" >> beam.Map(lambda row: row),
                    rows | f"Right{i}" >> beam.Map(lambda row: row)) | f"Both{i}" >> beam.Flatten()
        write(rows, "WriteReport", "out/report")
        return ["out/report"]

    p = beam.Pipeline(options=PipelineOptions([]))
    rows = p | "ReadOrders" >> beam.io.ReadFromParquet("in/orders/*.parquet", validate=False)
    written = {"in_a_row": in_a_row, "outputs": outputs, "rejoined": rejoined}[shape](rows, size)
    with open(path + ".pb", "wb") as f:
        f.write(p.to_runner_api().SerializeToString())
    with open(path + ".yaml", "w", encoding="utf-8") as f:
        f.write(CONTRACT + "".join(f"  - {{ name: o{i}, location: {o} }}\n" for i, o in enumerate(written)))


def run(command):
    """(seconds, peak resident MB of its largest process) of one run, which must succeed."""
    with tempfile.TemporaryFile() as output:
        start = time.perf_counter()
        process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT)
        _, status, usage = os.wait4(process.pid, 0)
        seconds = time.perf_counter() - start
        process.returncode = os.waitstatus_to_exitcode(status)
        if process.returncode != 0:
            output.seek(0)
            sys.exit(f"{shlex.join(command)} exited with {process.returncode}:\n{output.read()[-3000:].decode('utf-8', 'replace')}")
    return seconds, usage.ru_maxrss / (1024 * 1024 if sys.platform == "darwin" else 1024)


def median(commands, runs):
    """The median (seconds, MB) of each command, run in turn."""
    measured = [[run(command) for command in commands] for _ in range(runs)]
    return [tuple(statistics.median(figure) for figure in zip(*(turn[i] for turn in measured))) for i in range(len(commands))]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--jar")
    parser.add_argument("--native")
    parser.add_argument("--java", default="java")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--build", nargs=3, metavar=("SHAPE", "SIZE", "PATH"), help=argparse.SUPPRESS)
    parser.add_argument("--launch", action="append", default=[], metavar="LABEL=COMMAND")
    args = parser.parse_args()

    if args.build:
        return build(args.build[0], int(args.build[1]), args.build[2])
    if args.launch:
        launches = [launch.split("=", 1) for launch in args.launch]
        print("| Launch | Time | Peak memory |\n|---|---|---|")
        for (label, _), (seconds, mb) in zip(launches, median([shlex.split(command) for _, command in launches], args.runs)):
            print(f"| {label} | {seconds:.2f} s | {mb:.0f} MB |")
        return None
    if not (args.jar and args.native):
        parser.error("give --jar and --native, or --launch")
    print("| Pipeline | Native: time | Native: memory | With Java: time | With Java: memory |\n|---|---|---|---|---|")
    with tempfile.TemporaryDirectory() as folder:
        # Built by processes of their own, at once: Linux counts what this process held before it started a program as that
        # program's peak memory, so this one must never load Beam.
        paths = [os.path.join(folder, f"{shape}{size}") for _, shape, size in PIPELINES]
        building = [subprocess.Popen([sys.executable, os.path.abspath(__file__), "--build", shape, str(size), path])
                    for (_, shape, size), path in zip(PIPELINES, paths)]
        if any([process.wait() for process in building]):
            sys.exit("a pipeline could not be built: does this Python have apache-beam and pyarrow?")
        for (label, _, _), path in zip(PIPELINES, paths):
            check = [f"--pipeline={path}.pb", f"--invaract_contract={path}.yaml"]
            (native, native_mb), (java, java_mb) = median([[args.native, *check], [args.java, "-jar", args.jar, *check]], args.runs)
            print(f"| {label} | {native:.2f} s | {native_mb:.0f} MB | {java:.2f} s | {java_mb:.0f} MB |", flush=True)
    return None


if __name__ == "__main__":
    main()
