---
title: Beam Check Time
description: How much time and memory checking an Apache Beam pipeline takes, measured on real pipelines of up to 2,000 steps.
---

Invaract checks a Beam pipeline once, on the machine that launches it, before the pipeline goes to its runner. Your
workers never run it, so the time a pipeline takes on Dataflow, Flink or another cluster is unchanged. This page measures
what the check adds to the launch.

Measured on a 4-core Linux machine with Beam 2.77.0, Java 21 and Python 3.13. Every figure is the median of 5 runs, each
in a new process. Your times will differ with your machine; compare rows, not absolute figures.

## Launching a small pipeline

The pipeline from [Run Invaract on Your Beam Pipelines](/getting-started/run-on-beam/) reads one small Parquet file and
writes another. It runs on the `DirectRunner`, start to finish, without Invaract and then checked against its contract. Peak
memory is that of the largest process.

| Launch | Time | Peak memory |
|---|---|---|
| Java pipeline | 4.34 s | 665 MB |
| Java pipeline, checked | 5.14 s | 642 MB |
| Python pipeline | 3.27 s | 183 MB |
| Python pipeline, checked by the native program | 3.62 s | 183 MB |
| Python pipeline, checked with Java | 4.79 s | 183 MB |

A Java pipeline is checked inside its own process, which has to load the checker's code. A Python pipeline's checker is a
separate program that ends before the pipeline runs. On Linux and macOS it comes as a native program. Elsewhere it runs
with Java, which adds about a second to start.

## Larger pipelines

This is the Python checker alone, on pipelines that keep to their contracts: the native program, and the same checker run
with Java.

| Pipeline | Native: time | Native: memory | With Java: time | With Java: memory |
|---|---|---|---|---|
| 3 steps | 0.02 s | 49 MB | 1.02 s | 107 MB |
| 100 steps in a row | 0.02 s | 51 MB | 1.04 s | 109 MB |
| 500 steps in a row | 0.03 s | 59 MB | 1.04 s | 115 MB |
| 2,000 steps in a row | 0.07 s | 92 MB | 1.09 s | 138 MB |
| 50 outputs | 0.10 s | 95 MB | 1.24 s | 161 MB |
| 200 outputs | 0.80 s | 154 MB | 1.79 s | 257 MB |
| 200 splits, each rejoined | 0.03 s | 60 MB | 0.97 s | 114 MB |

Steps cost little. Outputs cost more, because every write is compared with the whole contract. A pipeline that splits and
joins its data many times is checked once per step, not once for every path through it.

For Java pipelines, the project's tests check a pipeline of 1,000 steps in a row, one with 200 outputs and one that splits and rejoins 200
times. For Python, they check one of 2,000 steps. Each must be checked and refused within a time limit on every change to
Invaract.

## Measure it yourself

From a copy of the repository, in an environment with `apache-beam` and `pyarrow` installed:

```bash
python beam-adapter/native/measure.py \
  --jar invaract-beam-checker-0.1.0.jar \
  --native "$(python -c 'import invaract_beam, os; print(os.path.dirname(invaract_beam.__file__))')/bin/invaract-beam-checker"
```

The checker jar is on the [release page](https://github.com/mlltx/Invaract/releases/tag/jars-latest); the native program comes
with the `invaract-beam` package on Linux and macOS. To time your own pipeline with and without Invaract, name each launch
command:

```bash
python beam-adapter/native/measure.py \
  --launch "without=python orders_job.py --root=." \
  --launch "with=python orders_job.py --root=. --runner=invaract_beam.InvaractRunner --invaract_contract=orders.yaml"
```

This really runs the pipeline.
