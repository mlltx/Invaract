#!/usr/bin/env python3
"""Checks that the Beam jars work as a user gets them, before they are published.

Java pipelines put two jars beside the Beam they already have: the adapter and verification-core. Together they must hold
every class the adapter needs except Beam's own and the logging API Beam brings; `jdeps` lists what is missing. (The adapter
alone lacks Scala's library, and a pipeline launched without verification-core stops with NoClassDefFoundError.)

Python pipelines run the checker jar with `java -jar`. It must pass a recorded pipeline that keeps to its contract (exit
status 0) and refuse one that does not (exit status 1).

Usage: check_beam_jars.py <adapter jar> <verification-core jar> <checker jar> <recorded pipeline (.pb)>
"""
import re
import subprocess
import sys
import tempfile
from pathlib import Path

# What a Beam pipeline's own classpath provides: Beam, and what Beam's SDK core brings with it.
PROVIDED = ("org.apache.beam.", "org.slf4j.", "org.apache.avro.", "org.joda.time.", "com.fasterxml.jackson.")

CONTRACT = """id: jar_check
version: "1.0.0"
inputs:
  - name: orders
    location: in/orders
    format: parquet
outputs:
  - name: report
    location: {output}
    format: parquet
"""


def missing_classes(jdeps_output):
    """The classes `jdeps --missing-deps` says are not found, without those a pipeline's own classpath provides."""
    named = re.findall(r"->\s+(\S+)\s+not found", jdeps_output)
    return sorted({name for name in named if not name.startswith(PROVIDED)})


def verdict_problems(passing, refused):
    """What is wrong with the checker's exit statuses for the pipeline that should pass and the one that should not."""
    found = []
    if passing != 0:
        found.append(f"the checker exits with {passing}, not 0, for a pipeline that keeps to its contract")
    if refused != 1:
        found.append(f"the checker exits with {refused}, not 1, for a pipeline that breaks its contract")
    return found


def check_pair(adapter, core):
    done = subprocess.run(["jdeps", "--missing-deps", "--multi-release", "base", "--class-path", core, adapter],
                          stdout=subprocess.PIPE, text=True, check=True)
    return [f"{adapter} with {core} lacks {name}" for name in missing_classes(done.stdout)]


def check_checker(checker, pipeline):
    def status(output):
        with tempfile.TemporaryDirectory() as folder:
            contract = Path(folder, "contract.yaml")
            contract.write_text(CONTRACT.format(output=output))
            return subprocess.run(["java", "-jar", checker, f"--pipeline={pipeline}", "--sdk_version=2.77.0",
                                   "--runner=DirectRunner", f"--invaract_contract={contract}"], check=False).returncode

    return verdict_problems(status("out/report"), status("out/elsewhere"))


def main(argv):
    if len(argv) != 5:
        print(__doc__, file=sys.stderr)
        return 2
    adapter, core, checker, pipeline = argv[1:]
    found = check_pair(adapter, core) + check_checker(checker, pipeline)
    for line in found:
        print(line, file=sys.stderr)
    if not found:
        print("The Beam jars hold what they need, and the checker passes and refuses as it should.")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
