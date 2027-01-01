#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Holds the native Beam checker to the checker jar it was built from: the same exit status, verdict and events, on the
pipelines recorded in src/test/resources/portable (real Python pipelines, record_fixtures.py) and on every way a check can be
configured (docs/BEAM_PYTHON_ADAPTER.md, "The native checker").

    compare.py --jar CHECKER_JAR --native CHECKER [--java java] [--max-seconds S]

A native program holds only the classes and resources its build found or was told of (META-INF/native-image in this module), so
one that lacks something fails at run time where the jar does not. Every recorded pipeline is checked three times: inferring its
contract (a dry run), against that contract (it passes, or is refused for what no contract allows), and against that contract
with its outputs moved (refused). The settings are then each tried on one pipeline, against a local server that stands for the
contract registry, the location service, the HTTP sink and OpenLineage. --max-seconds fails a native check that takes longer.
"""
import argparse
import collections
import concurrent.futures
import glob
import http.server
import json
import os
import re
import select
import socket
import subprocess
import sys
import tempfile
import threading
import time

ADAPTER = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RECORDED = os.path.join(ADAPTER, "src", "test", "resources", "portable")
SINKS = "com.invaract.verification.notification."

CONTRACT = """id: orders_report
version: 1.0.0
inputs:
- name: orders
  location: {orders}
  format: parquet
outputs:
- name: report
  location: {report}
  format: parquet
"""

POLICY = """version: "1.0"
policies:
- id: owner-required
  type: require_extension
  key: owner
  description: Every contract names its owner.
"""

#: what differs between two runs of the same check: when it ran, the ids made for it, and this script's own folders
VARIES = [(re.compile(r'"(timestamp|startTimeMs|durationMs)": \d+'), r'"\1": 0'),
          (re.compile(r'"eventTime": "[^"]*"'), '"eventTime": ""'),
          (re.compile(r'"eventId": "[^"]*"'), '"eventId": ""'),
          (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"), "UUID")]

# status: what the jar must exit with, for a case that shows nothing otherwise; silent: its events are not ones this script sees
Case = collections.namedtuple("Case", "name pipeline flags files status silent", defaults=(None, False))
Outcome = collections.namedtuple("Outcome", "status verdict events")


class Services:
    """A local server for one run: the registry and the location service answer with what the checks ask for, and every event
    posted (an HTTP sink's or OpenLineage's) is kept."""

    def __init__(self):
        posted = self.posted = []
        answers = {
            "/contracts/orders_report/versions/1.0.0": CONTRACT.format(orders="data/in/orders", report="data/out/report"),
            "/locations/orders_dir": json.dumps({"location": "data/in/orders"}),
            "/locations/report_dir": json.dumps({"location": "data/out/report"}),
        }

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                body = answers.get(self.path, "").encode()
                self.answer(200 if body else 404, body)

            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                # A slow receiver, and an event counts only if its sender waited for the answer: a checker that exits with its
                # events still being sent loses them on every run, not on some.
                time.sleep(0.1)
                if not self.sender_gone():
                    posted.append(f"{self.path} {json.dumps(json.loads(body), sort_keys=True)}")
                    self.answer(200, b"")

            def sender_gone(self):
                try:
                    readable, _, _ = select.select([self.connection], [], [], 0)
                    return bool(readable) and not self.connection.recv(1, socket.MSG_PEEK)
                except ConnectionError:
                    return True

            def answer(self, status, body):
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        # close() waits for the next poll, and there is a server for every check
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def recorded(name):
    return os.path.join(RECORDED, name + ".pb")


def run(command, case):
    """What ``command`` makes of ``case``, and how long it took. ``${HERE}`` in a flag or a file is the run's own folder,
    ``${URL}`` its local server."""
    with tempfile.TemporaryDirectory(prefix="invaract-compare-") as here:
        services = Services()
        try:
            def fill(text):
                return text.replace("${HERE}", here.replace(os.sep, "/")).replace("${URL}", services.url)

            files = {"sink.properties": f"sink.enabled=true\nsink.class={SINKS}FileNotificationSink\nsink.property.path=${{HERE}}/events.jsonl\n",
                     **case.files}
            for name, text in files.items():
                with open(os.path.join(here, name), "w", encoding="utf-8") as f:
                    f.write(fill(text))
            flags = [f"--pipeline={case.pipeline}", "--sdk_version=2.77.0", "--runner=DataflowRunner", "--job_name=nightly",
                     "--invaract_notify_config=${HERE}/sink.properties", *case.flags]
            started = time.monotonic()
            done = subprocess.run([*command, *map(fill, flags)], cwd=here, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, encoding="utf-8", timeout=120, check=False)
            took = time.monotonic() - started
            events = sorted(services.posted)
            path = os.path.join(here, "events.jsonl")
            if os.path.exists(path):
                with open(path, encoding="utf-8") as f:
                    events += [json.dumps(json.loads(line), sort_keys=True) for line in f if line.strip()]

            def steady(text):
                for pattern, instead in VARIES:
                    text = pattern.sub(instead, text)
                return text.replace(here.replace(os.sep, "/"), "${HERE}").replace(here, "${HERE}").replace(services.url, "${URL}")

            return Outcome(done.returncode, steady(done.stdout), tuple(map(steady, events))), took, done.stderr
        finally:
            services.close()


def draft(outcome):
    """The contract a dry run inferred for the whole job; some other job's when it could infer none (writes it cannot place)."""
    [summary] = [e for e in map(json.loads, outcome.events) if e["eventType"] == "DRY_RUN_SUMMARY"]
    return summary["mergedContractYaml"] or CONTRACT.format(orders="data/in/orders", report="data/out/report")


def moved(contract):
    """``contract`` with every output somewhere the job does not write."""
    inputs, outputs = contract.split("outputs:\n", 1)
    return inputs + "outputs:\n" + re.sub(r"(?m)^(  location: .*)$", r"\1_elsewhere", outputs)


def settings():
    """Each setting, and each way a check fails to be made, on one recorded pipeline."""
    job = recorded("example_job")
    kept = CONTRACT.format(orders="data/in/orders", report="data/out/report")
    refs = CONTRACT.format(orders="ref://orders_dir", report="ref://report_dir")
    contract = "--invaract_contract=${HERE}/contract.yaml"
    return [
        Case("settings: registry", job, ["--invaract_contract=registry://orders_report@1.0.0", "--invaract_registry_url=${URL}"], {}),
        Case("settings: not in the registry", job, ["--invaract_contract=registry://orders_report@9.0.0", "--invaract_registry_url=${URL}"], {}, 2),
        Case("settings: location map", job, [contract, "--invaract_location_map=${HERE}/map.properties"],
             {"contract.yaml": refs, "map.properties": "orders_dir=data/in/orders\nreport_dir=data/out/report\n"}),
        Case("settings: location service", job, [contract, "--invaract_location_url=${URL}"], {"contract.yaml": refs}),
        Case("settings: HTTP sink", job, [contract],
             {"contract.yaml": kept, "sink.properties": f"sink.enabled=true\nsink.class={SINKS}HttpNotificationSink\nsink.property.url=${{URL}}/events\n"}),
        Case("settings: HTTP sink, a refusal", job, [contract],
             {"contract.yaml": moved(kept), "sink.properties": f"sink.enabled=true\nsink.class={SINKS}HttpNotificationSink\nsink.property.url=${{URL}}/events\n"}, 1),
        Case("settings: logging sink", job, [contract],
             {"contract.yaml": kept, "sink.properties": f"sink.enabled=true\nsink.class={SINKS}LoggingNotificationSink\n"}, 0, True),
        Case("settings: OpenLineage", job, [contract, "--invaract_open_lineage_url=${URL}", "--invaract_job_id=orders"], {"contract.yaml": kept}),
        Case("settings: organizational policy", job, [contract, "--invaract_org_policy=${HERE}/policy.yaml"],
             {"contract.yaml": kept, "policy.yaml": POLICY}, 1),
        Case("settings: strict", job, [contract, "--invaract_reject_undeclared_inputs=true", "--invaract_reject_undeclared_fields=true",
                                       "--invaract_require_event_delivery=true", "--invaract_job_attributes=team=orders", "--check_only=true"],
             {"contract.yaml": kept}),
        Case("settings: a fingerprint, which is not supported", job, [contract, "--invaract_compute_fingerprint=true"], {"contract.yaml": kept}),
        Case("not checked: no contract", job, [], {}, 2),
        Case("not checked: a contract that is not there", job, [contract], {}, 2),
        Case("not checked: a contract that is not one", job, [contract], {"contract.yaml": "id: [\n"}, 2),
        Case("not checked: an invalid contract", job, [contract], {"contract.yaml": kept.replace("version: 1.0.0\n", "")}, 2),
        Case("not checked: an unknown setting", job, [contract, "--invaract_contrcat=x"], {"contract.yaml": kept}, 2),
        Case("not checked: not a pipeline", os.path.abspath(__file__), [contract], {"contract.yaml": kept}, 2),
    ]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--jar", required=True)
    parser.add_argument("--native", required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--max-seconds", type=float)
    args = parser.parse_args(argv)
    # Without its performance data file: JVMs started side by side can clash over one, and say so among the checker's output.
    jar, native = [args.java, "-XX:-UsePerfData", "-jar", os.path.abspath(args.jar)], [os.path.abspath(args.native)]
    pipelines = sorted(os.path.splitext(os.path.basename(p))[0] for p in glob.glob(os.path.join(RECORDED, "*.pb")))
    if not pipelines:
        raise SystemExit(f"no recorded pipelines in {RECORDED}")

    with concurrent.futures.ThreadPoolExecutor(os.cpu_count() or 2) as pool:
        dry = [Case(f"{name}: dry run", recorded(name), ["--invaract_dry_run=true"], {}) for name in pipelines]
        by_jar = list(zip(dry, pool.map(lambda case: run(jar, case)[0], dry)))
        enforced = []
        for name, (_, outcome) in zip(pipelines, by_jar):
            contract = draft(outcome)
            for how, text, status in (("its own contract", contract, None), ("its outputs moved", moved(contract), 1)):
                enforced.append(Case(f"{name}: {how}", recorded(name), ["--invaract_contract=${HERE}/contract.yaml"], {"contract.yaml": text}, status))
        rest = enforced + settings()
        by_jar.extend(zip(rest, pool.map(lambda case: run(jar, case)[0], rest)))

    # one at a time, so that each check's own time is what is measured
    problems, times, statuses = [], [], collections.Counter()
    for case, expected in by_jar:
        actual, took, log = run(native, case)
        times.append(took)
        statuses[expected.status] += 1
        if actual != expected:
            problems.append(f"{case.name}: the native checker does not do what the jar does\n  jar:    {expected}\n  native: {actual}\n{log[-2000:]}")
        elif args.max_seconds and took > args.max_seconds:
            problems.append(f"{case.name}: took {took:.2f} s, over {args.max_seconds:g} s")
        if case.status is not None and expected.status != case.status:
            problems.append(f"{case.name}: the jar exits with {expected.status}, not {case.status}, so this case shows nothing")
        if expected.status != 2 and not case.silent and not expected.events:
            problems.append(f"{case.name}: the jar was checking the pipeline and none of its events arrived")
    for problem in problems:
        print(problem, file=sys.stderr)
    times.sort()
    print(f"{len(by_jar)} checks ({', '.join(f'{n} exiting with {s}' for s, n in sorted(statuses.items()))}), "
          f"{len(problems)} problem(s); a native check takes {1000 * times[len(times) // 2]:.0f} ms (the slowest {1000 * times[-1]:.0f} ms)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
