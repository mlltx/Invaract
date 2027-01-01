#!/usr/bin/env python3
"""Checks the spark-adapter jar carries nothing that would clash with Spark's own classes.

The jar is put beside Spark's on a job's classpath, so it must not bundle Scala's library, and the
SnakeYAML it carries must be renamed (spark-adapter/build.sbt's assembly settings).

Usage: check_spark_jar.py <jar>
"""
import sys
import zipfile

# Package folders that must not be in the jar, and why.
FORBIDDEN = {
    "scala/": "Scala's library, which every Spark distribution already has",
    "org/yaml/": "SnakeYAML under its own name, which Spark ships another version of",
}
# A folder that must be there: shows SnakeYAML was renamed rather than dropped.
REQUIRED = "com/invaract/shaded/snakeyaml/"


def problems(entries):
    """What is wrong with a jar holding `entries` (its file names), one line each."""
    classes = [name for name in entries if name.endswith(".class")]
    found = []
    for prefix, why in FORBIDDEN.items():
        count = sum(1 for name in classes if name.startswith(prefix))
        if count:
            found.append(f"{count} classes under {prefix}: {why}")
    if not any(name.startswith(REQUIRED) for name in classes):
        found.append(f"no classes under {REQUIRED}: the contract parser needs its renamed SnakeYAML")
    return found


def main(argv):
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    with zipfile.ZipFile(argv[1]) as jar:
        found = problems(jar.namelist())
    for line in found:
        print(f"{argv[1]}: {line}", file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
