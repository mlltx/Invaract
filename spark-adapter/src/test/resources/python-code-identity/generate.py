# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Writes the pickles PythonPicklesSpec reads: what PySpark sends its workers for a Python UDF, cloudpickle's bytes of
(function, return type), for functions that differ in one thing each.

Run with each Python whose code layout the spec covers, with the cloudpickle PySpark 3.5 vendors (2.2.1):

    python3.10 -m pip install cloudpickle==2.2.1 && python3.10 generate.py
    python3.11 -m pip install cloudpickle==2.2.1 && python3.11 generate.py

Each function is defined as a driver script's function is: in __main__, from source compiled under a file path, so
cloudpickle pickles it by value with that path. Files are named <case>-py<major><minor>.pickle; `class_tracked` is
written by two separate processes (`-run1`, `-run2`), since the id cloudpickle tracks a class by is drawn per process.
`python3 generate.py values` writes `values-p<n>.pickle`: one value of every kind, by every pickle protocol.
"""
import os
import pickle
import subprocess
import sys
import types

import cloudpickle

HERE = os.path.dirname(os.path.abspath(__file__))
VERSION = f"py{sys.version_info.major}{sys.version_info.minor}"
RETURN_TYPE = "integer"  # stands for the return type PySpark pickles beside the function


def define(source, path, name="f", leading_lines=0):
    """`name` from `source`, as a driver script at `path` defines it, starting `leading_lines` lines down."""
    module = types.ModuleType("__main__")
    module.__file__ = path
    code = compile("\n" * leading_lines + source, path, "exec")
    exec(code, module.__dict__)
    return module.__dict__[name]


def write(case, obj):
    with open(os.path.join(HERE, f"{case}-{VERSION}.pickle"), "wb") as out:
        out.write(cloudpickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL))


DOUBLE = "def f(x):\n    return x * 2\n"
HELPER = "def helper(x):\n    return x + {n}\n\ndef f(x):\n    return helper(x) * 2\n"
RATE = "RATE = {rate}\n\ndef f(x):\n    return x * RATE\n"
CLASS = "class Scale:\n    factor = 2\n\ndef f(x):\n    return x * Scale.factor\n"


class Point:
    """An object pickled by protocols 0 and 1 with INST/OBJ and BUILD, by 2 and later with NEWOBJ."""

    def __init__(self, x):
        self.x = x


def values():
    """One value of every kind the pickle machine reads, written by every protocol (`values-p<n>.pickle`)."""
    shared = [1]
    return (1, 300, 70000, -5, 2 ** 70, 1.5, "s", "\u00fc", b"b", [1, 2], {"k": 2}, True, False, None,
            {3}, frozenset({4}), bytearray(b"x"), Point(7), shared, shared, ())


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "values":
        for protocol in range(0, pickle.HIGHEST_PROTOCOL + 1):
            with open(os.path.join(HERE, f"values-p{protocol}.pickle"), "wb") as out:
                out.write(pickle.dumps(values(), protocol=protocol))
        return
    if len(sys.argv) > 1 and sys.argv[1] == "class":
        write(f"class_tracked-{sys.argv[2]}", (define(CLASS, "/jobs/a/job.py"), RETURN_TYPE))
        return
    write("double", (define(DOUBLE, "/jobs/a/job.py"), RETURN_TYPE))
    # the same function in another file, further down, under another script path
    write("double_moved", (define(DOUBLE, "/mnt/yarn/app_0042/container_7/job.py", leading_lines=40), RETURN_TYPE))
    write("triple", (define("def f(x):\n    return x * 3\n", "/jobs/a/job.py"), RETURN_TYPE))
    write("lambda", (define("f = lambda x: x + 1\n", "/jobs/a/job.py"), RETURN_TYPE))
    write("helper_1", (define(HELPER.format(n=1), "/jobs/a/job.py"), RETURN_TYPE))
    write("helper_2", (define(HELPER.format(n=2), "/jobs/a/job.py"), RETURN_TYPE))
    write("rate_12", (define(RATE.format(rate=1.2), "/jobs/a/job.py"), RETURN_TYPE))
    write("rate_13", (define(RATE.format(rate=1.3), "/jobs/a/job.py"), RETURN_TYPE))
    write("default_1", (define("def f(x, k=1):\n    return x * k\n", "/jobs/a/job.py"), RETURN_TYPE))
    write("default_2", (define("def f(x, k=2):\n    return x * k\n", "/jobs/a/job.py"), RETURN_TYPE))
    # an importable module's function is pickled by reference: its code is not in the bytes
    write("by_reference", (os.path.join, RETURN_TYPE))
    for run in ("run1", "run2"):
        subprocess.run([sys.executable, __file__, "class", run], check=True)


if __name__ == "__main__":
    main()
