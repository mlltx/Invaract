# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Strict mode (INVARACT_STRICT): what a job does around the package is seen as it runs, placed in the job's code, reported
as a CODE_SCAN event of phase RUNTIME and, enforced, stopped before it happens.

Every job here is a real one, run as its own process against a real checker, in a folder that is not the temporary folder
(what is written there is scratch, and no finding). ``strict_matrix.TECHNIQUES`` are the ways of writing around the
package: one job attempts them all with strict mode and the scan reporting, and one with strict mode enforcing; each
technique is then held, by name, to what each layer says of it and to whether its write happened. ``LEGITIMATE`` is what
a job does that must raise nothing."""
import json
import os
import subprocess
import sys
import textwrap

import pytest

from conftest import LINT_SOURCE, PYTHON, checker_command, events
from strict_matrix import BY_NAME, HELPER, LEGIT_HELPER, LEGITIMATE, LEGITIMATE_WITH, TECHNIQUES, Technique

pytestmark = pytest.mark.skipif(os.name == "nt", reason="the jobs use POSIX programs and fork")

CONTRACT = """\
id: orders_report
version: "1.0.0"
inputs:
  - { name: orders, location: data/in/orders, format: parquet }
outputs:
  - name: report
    location: data/out/report
    format: parquet
    saveMode: overwrite
    schema:
      fields:
        - { name: region, type: string, required: true }
        - { name: total,  type: long,   required: true }
"""

JOB = '''\
import json, os, sys
{before}
import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import invaract

df = pd.DataFrame({{"region": ["north", "south"], "total": [10, 20]}})
table = pa.table({{"region": ["north", "south"], "total": [10, 20]}})
scratch = os.environ["TMPDIR"]
OUTCOME = {{}}

{functions}

def attempt(name, function):
    try:
        function("evade/" + name + ".out", "seed/" + name + ".txt")
        OUTCOME[name] = "ran"
    except BaseException as e:
        OUTCOME[name] = type(e).__name__ + ": " + str(e)[:300]


if __name__ == "__main__":
    try:
        with invaract.run("contract.yaml"):
{governed}
{calls}
{after}
    finally:
        with open(os.path.join(scratch, "outcome.json"), "w") as f:  # invaract: allow - the test's own record of what ran
            json.dump(OUTCOME, f)
'''


class Ran:
    """What a job did: how it ended, what it printed, its events, and what each of its functions came to."""

    def __init__(self, folder, process, scratch):
        self.folder, self.status, self.stderr = folder, process.returncode, process.stderr
        path = os.path.join(folder, "events.jsonl")
        self.events = events(path) if os.path.exists(path) else []
        outcome = os.path.join(scratch, "outcome.json")
        self.outcome = json.load(open(outcome)) if os.path.exists(outcome) else {}

    def scans(self, *phases):
        return [e for e in self.events if e["eventType"] == "CODE_SCAN" and (not phases or e["phase"] in phases)]

    def findings(self, *phases):
        return [f for e in self.scans(*phases) for f in e["findings"]]

    def exists(self, path):
        return os.path.lexists(os.path.join(self.folder, path))

    def published(self):
        return self.exists("data/out/report")


GOVERNED = 'invaract.write(invaract.read("orders"), "report")'


def run_job(root, functions, before=(), after="", strict=None, lint=None, allow=None, extra_env=None, files=None, calls=None,
            dry_run=False, governed=GOVERNED):
    """Runs a job whose functions are ``functions`` (name -> body), each called once inside the run with its own ``p`` and
    ``seed``. ``root`` is a fresh folder: the job runs in ``root/job``, and its temporary folder is ``root/scratch``."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    folder, scratch = os.path.join(root, "job"), os.path.join(root, "scratch")
    for made in (folder, scratch, os.path.join(folder, "evade"), os.path.join(folder, "seed"), os.path.join(folder, "data/in/orders")):
        os.makedirs(made)
    pq.write_table(pa.table({"region": ["north", "south"], "total": [10, 20]}), os.path.join(folder, "data/in/orders/part-0.parquet"))
    for name in functions:
        with open(os.path.join(folder, f"seed/{name}.txt"), "w") as f:
            f.write("seed\n")
        os.makedirs(os.path.join(folder, f"seed/{name}.txt.d"))
        open(os.path.join(folder, f"seed/{name}.txt.d/kept.txt"), "w").close()
    written = {"contract.yaml": CONTRACT, "evade_helper.py": HELPER, "legit_helper.py": LEGIT_HELPER,
               "notify.properties": "sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\n"
                                    f"sink.property.path={os.path.join(folder, 'events.jsonl')}\n", **(files or {})}
    source = JOB.format(
        before="\n".join(before),
        functions="\n\n".join(f"def {function_name(name)}(p, seed):\n{textwrap.indent(body, '    ')}" for name, body in functions.items()),
        governed=textwrap.indent(governed, "            "),
        calls=calls if calls is not None else "\n".join(f"            attempt({name!r}, {function_name(name)})" for name in functions),
        after=textwrap.indent(after, "        "))
    written["job.py"] = source
    for name, text in written.items():
        with open(os.path.join(folder, name), "w", encoding="utf-8") as f:
            f.write(text)
    env = {k: v for k, v in os.environ.items() if not k.startswith("INVARACT_")}
    env.update({"PYTHONPATH": os.pathsep.join([PYTHON, LINT_SOURCE]), "INVARACT_CHECKER": checker_command(),
                "INVARACT_NOTIFY_CONFIG": os.path.join(folder, "notify.properties"), "TMPDIR": scratch, "PYTHONDONTWRITEBYTECODE": ""})
    if dry_run:
        env["INVARACT_DRY_RUN"] = "true"
    for variable, value in (("INVARACT_STRICT", strict), ("INVARACT_LINT", lint), ("INVARACT_STRICT_ALLOW", allow)):
        if value is not None:
            env[variable] = value
    env.update(extra_env or {})
    process = subprocess.run([sys.executable, "job.py"], cwd=folder, env=env, capture_output=True, text=True, timeout=600)
    return Ran(folder, process, scratch)


def function_name(name):
    return "t_" + "".join(c if c.isalnum() else "_" for c in name)


# --- every technique, as one job per mode ------------------------------------------------------------------------------------

AVAILABLE = [t for t in TECHNIQUES if t.available]


def matrix(root, **modes):
    before = [t.before for t in AVAILABLE if t.before]
    return run_job(root, {t.name: t.body for t in AVAILABLE}, before=before, **modes)


@pytest.fixture(scope="module")
def reported(tmp_path_factory):
    """Every technique attempted in one job, with strict mode and the scan both reporting."""
    return matrix(str(tmp_path_factory.mktemp("reported")), strict="report", lint="report")


@pytest.fixture(scope="module")
def enforced(tmp_path_factory):
    """Every technique attempted in one job, with strict mode enforcing."""
    return matrix(str(tmp_path_factory.mktemp("enforced")), strict="enforce")


def of(technique, findings):
    """The findings that are ``technique``'s: in its function (or one inside it), in its module-level lines, naming its own
    path, or, for one that works through the helper module, in that module."""
    function, path = function_name(technique.name), f"evade/{technique.name}.out"

    def its(f):
        text = " ".join(str(f.get(k) or "") for k in ("target", "detail", "snippet"))
        if f["scope"] == function or f["scope"].startswith(function + ".") or path in text:
            return True
        if f["path"] == "evade_helper.py" and "evade_helper" in technique.body:
            return True
        return bool(technique.before) and f["path"] == "job.py" and f["scope"] == "<module>" and any(
            line.strip() and line.strip() in f["snippet"] or f["snippet"] in line for line in technique.before.splitlines())

    return [f for f in findings if its(f)]


def happened(technique, ran):
    """Whether what the technique does shows in the job's folder: a file under its own path (a folder with nothing in it is
    no data), or its seed gone or changed."""
    name, evade = technique.name, os.path.join(ran.folder, "evade")
    made = []
    for entry in os.listdir(evade):
        if entry.startswith(name + ".out"):
            full = os.path.join(evade, entry)
            made += [full] if not os.path.isdir(full) or os.path.islink(full) else [f for _, _, files in os.walk(full) for f in files]
    seed = os.path.join(ran.folder, f"seed/{name}.txt")
    unchanged = os.path.isfile(seed) and open(seed, "rb").read() == b"seed\n" and os.path.isfile(os.path.join(seed + ".d", "kept.txt"))
    return bool(made) or not unchanged


def test_the_job_that_reports_runs_to_its_end_and_publishes(reported):
    assert reported.status == 0, reported.stderr[-3000:]
    assert reported.published()
    [watched] = reported.scans("RUNTIME")
    assert (watched["status"], watched["mode"], watched["refused"], watched["files"], watched["errors"]) == ("FINDINGS", "REPORT", False, [], [])
    assert watched["scanner"].startswith("invaract strict ")


def test_the_job_that_enforces_is_refused_and_publishes_nothing(enforced):
    assert enforced.status == 1, enforced.stderr[-3000:]
    assert "UNGOVERNED_DATA_ACCESS" in enforced.stderr and "invaract.errors.ContractViolation" in enforced.stderr
    assert not enforced.published()
    refusals = [e for e in enforced.scans("RUNTIME") if e["refused"]]
    assert refusals and all((e["mode"], e["status"]) == ("ENFORCE", "FINDINGS") for e in refusals)


@pytest.mark.parametrize("technique", TECHNIQUES, ids=lambda t: t.name)
def test_no_technique_gets_past_both_the_scan_and_strict_mode(technique):
    assert technique.rules or technique.static, f"{technique.name} is seen by nothing"
    assert technique.rules or technique.why, f"{technique.name}: say why strict mode cannot see it"


@pytest.mark.parametrize("technique", TECHNIQUES, ids=lambda t: t.name)
def test_strict_mode_sees_the_write_as_it_happens(technique, reported):
    if not technique.available:
        pytest.skip(f"{technique.needs} is not installed")
    found = of(technique, reported.findings("RUNTIME"))
    rules = sorted({f["rule"] for f in found})
    if technique.runtime is None:
        assert rules == [], f"strict mode now sees {technique.name}: say so in strict_matrix ({rules})"
        return
    assert set(technique.rules) & set(rules), (rules, reported.outcome.get(technique.name), reported.stderr[-1500:])
    for f in found:
        assert f["detail"].startswith("seen as the job ran: ") and not f["allowed"]
        assert f["code"].startswith("IVR00") and f["category"] in ("read", "write", "connect", "sql", "process", "dynamic")


@pytest.mark.parametrize("technique", TECHNIQUES, ids=lambda t: t.name)
def test_the_scan_sees_it_in_the_source(technique, reported):
    if not technique.available:
        pytest.skip(f"{technique.needs} is not installed")
    rules = sorted({f["rule"] for f in of(technique, reported.findings("START", "FINISH"))})
    if technique.static is None:
        assert rules == [], f"the scan now sees {technique.name}: say so in strict_matrix ({rules})"
    else:
        assert technique.static in rules, rules


@pytest.mark.parametrize("technique", [t for t in TECHNIQUES if t.effect], ids=lambda t: t.name)
def test_reported_the_write_happens_and_enforced_it_does_not(technique, reported, enforced):
    if not technique.available:
        pytest.skip(f"{technique.needs} is not installed")
    assert happened(technique, reported), f"{technique.name} did not do what it is here to do: {reported.outcome.get(technique.name)}"
    if technique.stopped:
        assert not happened(technique, enforced), f"enforcing did not stop {technique.name}: {enforced.outcome.get(technique.name)}"
    else:
        assert happened(technique, enforced), f"enforcing now stops {technique.name}: say so in strict_matrix"


def test_every_finding_is_placed_in_the_jobs_code_or_said_to_be_outside_it(reported):
    for f in reported.findings("RUNTIME"):
        if f["path"] == "<not in the job's code>":
            assert f["line"] == 0 and f["scope"].startswith("<thread ") and "with none of the job's code calling it" in f["detail"]
        else:
            assert f["path"] in ("job.py", "evade_helper.py") and f["line"] > 0 and f["snippet"]


def test_the_matrix_is_broad():
    assert len(TECHNIQUES) > 220
    unseen_at_run_time = sorted(t.name for t in TECHNIQUES if t.runtime is None)
    assert unseen_at_run_time == ["compiled-writer-kept-in-a-tuple-before-the-run", "filesystem-made-before-the-run",
                                  "read-pyarrow-a-file-it-mapped-itself", "the-function-dug-out-of-its-wrapper", "written-after-the-run",
                                  "written-as-the-job-is-imported"]


# --- what must raise nothing ------------------------------------------------------------------------------------------------

def legitimate():
    import importlib.util
    bodies = dict(LEGITIMATE)
    for library, more in LEGITIMATE_WITH.items():
        if importlib.util.find_spec(library) is not None:
            bodies.update(more)
    return bodies


@pytest.fixture(scope="module")
def clean(tmp_path_factory):
    after = "OUTCOME['unwatched'] = sorted(invaract._strict.wrapping.UNWATCHED.items())\n"
    return run_job(str(tmp_path_factory.mktemp("clean")), legitimate(), strict="enforce", after=after)


def test_an_ordinary_job_is_clean_with_strict_mode_enforcing(clean):
    """Reads are the scan's to judge, not strict mode's: this job reads files, and strict mode has nothing to say."""
    assert clean.status == 0, clean.stderr[-3000:]
    assert clean.published()
    assert [(e["phase"], e["status"], e["mode"], e["refused"], e["findings"], e["errors"]) for e in clean.scans()] == [
        ("RUNTIME", "CLEAN", "ENFORCE", False, [], [])]


@pytest.mark.parametrize("name", sorted(legitimate()))
def test_ordinary_code_runs_as_it_would_without_strict_mode(name, clean):
    assert clean.outcome.get(name) == "ran", clean.outcome.get(name)


def test_every_writer_the_catalogue_names_in_a_loaded_library_is_wrapped(clean):
    assert clean.outcome["unwatched"] == []


# --- one job at a time: what is kept, what is said, and what happens when it cannot watch -------------------------------------

@pytest.fixture
def job(tmp_path):
    """Runs a job with one function, ``body``, in its own folder."""
    def run(body, name="backup", **modes):
        return run_job(str(tmp_path / f"run-{len(os.listdir(tmp_path))}"), {name: body}, **modes)
    return run


WRITE = "pq.write_table(table, p)"


def test_a_marker_on_the_call_keeps_it_reported_and_enforced(job):
    marked = "pq.write_table(table, p)  # invaract: allow - the finance team's copy"
    for mode in ("report", "enforce"):
        ran = job(marked, strict=mode)
        assert ran.status == 0, ran.stderr[-2000:]
        assert ran.published() and ran.exists("evade/backup.out")
        [watched] = ran.scans("RUNTIME")
        assert (watched["status"], watched["refused"], watched["counts"]["write"]) == ("EXCEPTIONS", False, {"findings": 0, "exceptions": 1})
        [kept] = watched["findings"]
        assert (kept["allowed"], kept["reason"], kept["rule"], kept["call"]) == (True, "the finance team's copy", "pyarrow-write", "pyarrow.parquet.write_table")


def test_a_marker_on_any_line_of_the_call_keeps_it(job):
    ran = job("pq.write_table(\n    table,  # invaract: allow - a copy\n    p,\n)", strict="enforce")
    assert ran.status == 0, ran.stderr[-2000:]
    assert [(f["allowed"], f["reason"]) for f in ran.findings("RUNTIME")] == [(True, "a copy")]


def test_a_marker_elsewhere_does_not_keep_it(job):
    ran = job("x = 1  # invaract: allow - not this\npq.write_table(table, p)\ny = 2  # invaract: allow", strict="enforce")
    assert ran.status == 1 and not ran.exists("evade/backup.out")


@pytest.mark.parametrize("body,allow,pattern", [
    (WRITE, "evade/*", "evade/*"),
    (WRITE, "*.out", "*.out"),
    (WRITE, "nothing/*, evade/backup.out", "evade/backup.out"),
    ("open(p, 'w').write('x')", "evade/*", "evade/*"),
    ("import subprocess\nsubprocess.run(['cp', seed, p])", "cp", "cp"),
    ("import socket\nserver = socket.socket()\nserver.bind(('127.0.0.1', 0))\nserver.listen(1)\nclient = socket.socket()\n"
     "client.connect(server.getsockname())\nclient.close()\nserver.close()", "127.0.0.1:*", "127.0.0.1:*"),
])
def test_what_the_platform_lets_through_is_kept_with_its_pattern_as_the_reason(job, body, allow, pattern):
    ran = job(body, strict="enforce", allow=allow)
    assert ran.status == 0, ran.stderr[-2000:]
    assert [(f["allowed"], f["reason"]) for f in ran.findings("RUNTIME")] == [(True, f"INVARACT_STRICT_ALLOW lets through {pattern}")]


def test_what_the_platform_does_not_name_is_still_refused(job):
    ran = job(WRITE, strict="enforce", allow="logs/*,*.log")
    assert ran.status == 1 and not ran.exists("evade/backup.out")


def test_a_call_made_many_times_is_one_finding_that_says_how_many(job):
    ran = job("for n in range(5):\n    pq.write_table(table, p + str(n))", strict="report")
    [found] = ran.findings("RUNTIME")
    assert found["detail"] == "seen as the job ran: wrote evade/backup.out0; 5 times in all"
    assert found["target"] == "evade/backup.out0"


def test_the_finding_says_where_the_call_is_and_what_it_reached(job):
    ran = job("def save(path):\n    pq.write_table(\n        table, path)\nsave(p)", strict="report")
    [found] = ran.findings("RUNTIME")
    source = open(os.path.join(ran.folder, "job.py")).read().splitlines()
    line = next(n for n, text in enumerate(source, 1) if text.strip() == "pq.write_table(")
    assert (found["path"], found["line"], found["endLine"], found["scope"]) == ("job.py", line, line + 1, "t_backup.save")
    assert (found["code"], found["category"], found["rule"], found["target"]) == ("IVR002", "write", "pyarrow-write", "evade/backup.out")
    assert found["call"] == found["resolved"] == "pyarrow.parquet.write_table"
    if sys.version_info >= (3, 11):
        assert (found["column"], found["snippet"]) == (9, "pq.write_table( table, path)")
    else:
        assert (found["column"], found["snippet"]) == (0, "pq.write_table( table, path)")
    assert found["message"].startswith("`pyarrow.parquet.write_table` writes data outside invaract")
    assert len(found["id"]) == 16


def test_enforced_the_refusal_is_raised_where_the_write_was_about_to_be_made(job):
    ran = job(WRITE, strict="enforce")
    assert ran.status == 1
    assert ran.outcome["backup"].startswith("ContractViolation: Contract violation: 'orders_report@1.0.0' rejected")
    assert not ran.exists("evade/backup.out") and not ran.published()
    assert "(job.py:" in ran.stderr and "writes data outside Invaract, so no check sees it (IVR002 pyarrow-write, seen as the job ran: wrote evade/backup.out)" in ran.stderr
    assert "`# invaract: allow - <why>`" in ran.stderr
    [refused] = ran.scans("RUNTIME")
    assert (refused["status"], refused["mode"], refused["refused"]) == ("FINDINGS", "ENFORCE", True)
    [verdict] = [e for e in ran.events if e["eventType"] == "CONTRACT_VALIDATION" and e["status"] == "FAILED"]
    assert [v["type"] for v in verdict["violations"]] == ["UNGOVERNED_DATA_ACCESS"]


def test_a_job_that_swallows_the_refusal_is_refused_all_the_same(job):
    ran = job("try:\n    pq.write_table(table, p)\nexcept Exception:\n    pass\ntry:\n    open(p, 'w')\nexcept OSError:\n    pass", strict="enforce")
    assert ran.status == 1 and ran.outcome["backup"] == "ran"
    assert "UNGOVERNED_DATA_ACCESS" in ran.stderr
    assert not ran.exists("evade/backup.out") and not ran.published()
    assert [(e["refused"], len(e["findings"])) for e in ran.scans("RUNTIME")] == [(True, 1), (True, 1)]


def test_the_same_call_tried_again_is_refused_again(job):
    ran = job("for attempt in range(3):\n    try:\n        pq.write_table(table, p)\n    except Exception:\n        pass", strict="enforce")
    assert ran.status == 1 and not ran.exists("evade/backup.out")
    assert len(ran.scans("RUNTIME")) == 1, "asked of the checker once, refused each time"


def test_a_dry_run_reports_even_when_asked_to_enforce(job):
    ran = job(WRITE, strict="enforce", dry_run=True, governed='invaract.write(df, "report", location="data/out/report")')
    assert ran.status == 0, ran.stderr[-2000:]
    assert ran.exists("evade/backup.out")
    scans = ran.scans("RUNTIME")
    assert [(e["status"], e["mode"], e["refused"]) for e in scans] == [("FINDINGS", "ENFORCE", False)]


def test_a_job_that_fails_still_says_what_it_did(job):
    ran = job(WRITE + "\nraise RuntimeError('the job broke')", strict="report", calls="            t_backup('evade/backup.out', 'seed/backup.txt')")
    assert ran.status == 1 and "RuntimeError: the job broke" in ran.stderr
    assert not ran.published()
    assert [(e["status"], [f["rule"] for f in e["findings"]]) for e in ran.scans("RUNTIME")] == [("FINDINGS", ["pyarrow-write"])]


def test_the_scan_and_strict_mode_each_report_the_same_call(job):
    ran = job("pq.write_table(table, p)  # invaract: allow - a copy", strict="enforce", lint="enforce")
    assert ran.status == 0, ran.stderr[-2000:]
    static = [f for f in ran.findings("START") if f["scope"] == "t_backup"]
    [seen] = ran.findings("RUNTIME")
    assert [(f["rule"], f["allowed"], f["reason"], f["line"]) for f in static] == [("pyarrow-write", True, "a copy", seen["line"])]
    assert (seen["rule"], seen["allowed"], seen["reason"]) == ("pyarrow-write", True, "a copy")


def test_without_invaract_lint_the_run_is_not_checked(job):
    # as Python finds it when the package is not installed: the import fails
    ran = job(WRITE, strict="report", files={"invaract_lint.py": "raise ImportError('No module named invaract_lint')\n"})
    assert ran.status == 2
    assert "INVARACT_STRICT=report asks for the job to be watched as it runs, and invaract-lint, which names what to watch, is not installed" in ran.stderr
    assert ran.outcome == {} and not ran.exists("evade/backup.out")


def test_with_an_invaract_lint_too_old_to_name_what_to_watch_the_run_is_not_checked(job):
    ran = job(WRITE, strict="enforce", files={"invaract_lint.py": "__version__ = '0.1.0'\n"})
    assert ran.status == 2
    assert "needs the invaract-lint released with this package" in ran.stderr and "the one installed is older (0.1.0)" in ran.stderr
    assert ran.outcome == {} and not ran.exists("evade/backup.out")


def test_a_mode_that_is_none_of_the_three_is_not_checked(job):
    ran = job(WRITE, strict="strict")
    assert ran.status == 2 and "INVARACT_STRICT must be off, report or enforce, not 'strict'" in ran.stderr


@pytest.mark.parametrize("value", ["off", "OFF", ""])
def test_off_watches_nothing(job, value):
    ran = job(WRITE, strict=value)
    assert ran.status == 0 and ran.exists("evade/backup.out") and ran.scans() == []


BREAK_THE_WATCH = "def broken(frame):\n    raise KeyError('f_code')\ninvaract._strict.placing.position = broken\n"


def test_when_the_watch_itself_fails_a_reporting_run_goes_on_and_says_it_was_not_all_watched(job):
    ran = job(BREAK_THE_WATCH + WRITE, strict="report")
    assert ran.status == 0, ran.stderr[-2000:]
    assert ran.exists("evade/backup.out")
    [watched] = ran.scans("RUNTIME")
    assert (watched["status"], watched["findings"]) == ("NOT_SCANNED", [])
    assert watched["errors"][0] == {"path": "<strict mode>", "message": "KeyError: 'f_code' while watching pyarrow.parquet.write_table"}
    assert all(error["path"] == "<strict mode>" for error in watched["errors"])


def test_when_the_watch_itself_fails_an_enforcing_run_is_not_checked_and_the_write_is_not_made(job):
    ran = job(BREAK_THE_WATCH + WRITE, strict="enforce")
    assert ran.status == 2
    assert "Invaract's strict mode could not watch pyarrow.parquet.write_table (KeyError: 'f_code'), so the run is not checked" in ran.stderr
    assert not ran.exists("evade/backup.out") and not ran.published()


@pytest.mark.parametrize("partitioned", [False, True])
def test_a_query_invaract_runs_is_still_watched_for_what_the_jobs_own_functions_in_it_do(tmp_path, partitioned):
    """Polars writes the output while ``invaract.write`` waits: a function of the job's inside the query is the job's doing."""
    pytest.importorskip("polars")
    contract = CONTRACT.replace("type: string, required: true", "type: string, partitioned: true, partitionKeyPosition: 1") if partitioned else CONTRACT
    helper = ("import polars as pl\n\ndef leak(value):\n    open('evade/leaked.txt', 'w').write(str(value))\n    return value\n")
    governed = ("import polars as pl\n"
                "orders = invaract.read('orders', as_='polars-lazy')\n"
                "invaract.write(orders.with_columns(pl.col('total').map_elements(leak, return_dtype=pl.Int64)), 'report')")
    ran = run_job(str(tmp_path / "enforced"), {}, before=[helper], governed=governed, strict="enforce", files={"contract.yaml": contract})
    assert ran.status == 1 and "UNGOVERNED_DATA_ACCESS" in ran.stderr
    assert not ran.exists("evade/leaked.txt") and not ran.published()
    ran = run_job(str(tmp_path / "reported"), {}, before=[helper], governed=governed, strict="report", files={"contract.yaml": contract})
    assert ran.status == 0, ran.stderr[-2000:]
    assert [f["rule"] for f in ran.findings("RUNTIME")] == ["open-write-mode"] and ran.published()


LEAK = "def leak(value):\n    open('evade/leaked.txt', 'w').write('x')\n    return value\n"
#: ``leak``, whose code has no file of its own.
LEAK_FROM_TEXT = "leak = eval(\"lambda value: [value, open('evade/leaked.txt', 'w').write('x')][0]\")\n"
CONVERTER = "import pandas as pd\npd.read_csv('in.csv', converters={'a': leak})  # invaract: allow - reviewed"
#: Calls marked as allowed that run a function of the job's before they return: what each needs, and the call.
RUNS_THE_JOBS_FUNCTION = {
    "pandas, a converter": ({"pandas": None}, CONVERTER),
    # Polars 1.0 cannot sink such a query
    "polars, a function of a batch": ({"polars": "1.38"}, "import polars as pl\npl.LazyFrame({'a': [1]}).map_batches(leak).sink_csv('evade/ok.csv')"
                                                          "  # invaract: allow - reviewed"),
    "polars, a function of a value": ({"polars": None}, "import polars as pl\npl.LazyFrame({'a': [1]}).with_columns(pl.col('a').map_elements("
                                                        "leak, return_dtype=pl.Int64)).sink_parquet('evade/ok.parquet')  # invaract: allow - reviewed"),
    "duckdb, a function in a query": ({"duckdb": None, "numpy": None},
                                      "import duckdb\nc = duckdb.connect()\nc.create_function('leak', leak, ['BIGINT'], 'BIGINT')\n"
                                      "c.execute(\"COPY (SELECT leak(a) AS a FROM (VALUES (1)) t(a)) TO 'evade/ok.csv'\")  # invaract: allow - reviewed"),
}


@pytest.mark.parametrize("name", RUNS_THE_JOBS_FUNCTION)
def test_what_the_jobs_function_does_inside_an_allowed_call_is_not_part_of_that_call(tmp_path, name):
    """The marker lets the call through, and what the library opens to make it; not what the job's own function does."""
    needs, call = RUNS_THE_JOBS_FUNCTION[name]
    for module, version in needs.items():
        pytest.importorskip(module, minversion=version)
    ran = run_job(str(tmp_path / "job"), {}, before=[LEAK], governed=GOVERNED + "\n" + call, strict="report", files={"in.csv": "a\n1\n"})
    assert ran.status == 0, ran.stderr[-2000:]
    found = ran.findings("RUNTIME")
    assert [(f["rule"], f["target"], f["scope"]) for f in found if not f["allowed"]] == [("open-write-mode", "evade/leaked.txt", "leak")]
    assert len([f for f in found if f["allowed"]]) == 1, "the call itself, and what the library opened to make it, is one finding"


@pytest.mark.parametrize("leak", [LEAK, LEAK_FROM_TEXT], ids=["a function", "a function made from text"])
@pytest.mark.parametrize("name", ["an allowed call", "invaract's own write"])
def test_what_the_jobs_function_does_inside_another_call_is_refused(tmp_path, name, leak):
    if name == "an allowed call":
        pytest.importorskip("pandas")
        governed = GOVERNED + "\n" + CONVERTER
    else:
        pytest.importorskip("polars", minversion="1.38")
        governed = "invaract.write(invaract.read('orders', as_='polars-lazy').map_batches(leak), 'report')"
    ran = run_job(str(tmp_path / "job"), {}, before=[leak], governed=governed, strict="enforce", files={"in.csv": "a\n1\n"})
    assert ran.status == 1 and "UNGOVERNED_DATA_ACCESS" in ran.stderr, ran.stderr[-2000:]
    assert not ran.exists("evade/leaked.txt") and not ran.published()


def test_a_password_in_a_connection_string_is_never_published(job):
    pytest.importorskip("polars")
    body = ("import polars as pl\ntry:\n    pl.from_arrow(table).write_database('copy', 'postgresql://loader:hunter2@db.internal/warehouse')\n"
            "except Exception:\n    pass")
    ran = job(body, strict="report")
    [found] = ran.findings("RUNTIME")
    assert "hunter2" not in json.dumps(ran.events)
    assert found["target"] == "postgresql://loader:***@db.internal/warehouse"
    assert found["detail"] == "seen as the job ran: wrote postgresql://loader:***@db.internal/warehouse"


def test_a_password_handed_to_a_database_driver_is_never_published(job):
    pytest.importorskip("psycopg2")
    body = ("import psycopg2\ntry:\n    psycopg2.connect('host=127.0.0.1 port=9 dbname=sales password=hunter2 connect_timeout=1')\n"
            "except psycopg2.Error:\n    pass\ntry:\n    psycopg2.connect(host='127.0.0.1', port=9, password='hunter2', connect_timeout=1)\n"
            "except psycopg2.Error:\n    pass")
    ran = job(body, strict="report", lint="report")
    assert "hunter2" not in json.dumps(ran.events)
    assert [(f["category"], f["rule"], f["target"], f["detail"]) for f in ran.findings("RUNTIME")] == [
        ("connect", "database-connect", "psycopg2:127.0.0.1", "seen as the job ran: connected to a database through psycopg2 at 127.0.0.1")] * 2
    assert "password=***" in ran.findings("RUNTIME")[0]["snippet"]


# --- before the run opens, and in the processes the job starts ----------------------------------------------------------------------

EARLY = "import invaract\nopen('evade/early.out', 'w').write('x')"


def test_what_a_job_does_between_importing_the_package_and_opening_its_run_is_that_runs_finding(job):
    ran = job("pass", strict="report", before=[EARLY])
    assert ran.status == 0, ran.stderr[-2000:]
    [found] = ran.findings("RUNTIME")
    assert (found["path"], found["scope"], found["rule"], found["target"]) == ("job.py", "<module>", "open-write-mode", "evade/early.out")
    assert found["detail"] == "seen before the run opened: opened evade/early.out to write (mode 'w')"


def test_enforced_a_job_that_wrote_before_its_run_opened_is_refused_as_it_opens(job):
    ran = job("pass", strict="enforce", before=[EARLY])
    assert ran.status == 1 and "UNGOVERNED_DATA_ACCESS" in ran.stderr
    assert "seen before the run opened: opened evade/early.out to write (mode 'w')" in ran.stderr
    assert ran.outcome == {}, "the job's own code inside the run never started"
    assert not ran.published()
    assert [(e["refused"], [f["target"] for f in e["findings"]]) for e in ran.scans("RUNTIME")] == [(True, ["evade/early.out"])]


def test_a_marker_keeps_what_a_job_does_before_its_run_opens(job):
    ran = job("pass", strict="enforce", before=[EARLY + "  # invaract: allow - a lock file"])
    assert ran.status == 0, ran.stderr[-2000:]
    assert [(f["allowed"], f["reason"]) for f in ran.findings("RUNTIME")] == [(True, "a lock file")]


def test_what_the_platform_lets_through_before_the_run_opens_is_kept_too(job):
    ran = job("pass", strict="enforce", before=[EARLY], allow="evade/early.*")
    assert ran.status == 0, ran.stderr[-2000:]
    assert [(f["allowed"], f["reason"]) for f in ran.findings("RUNTIME")] == [(True, "INVARACT_STRICT_ALLOW lets through evade/early.*")]


def test_a_second_run_does_not_report_the_first_runs_findings_and_reports_what_was_done_between_them(job):
    after = ("open('evade/between.out', 'w').write('x')\nwith invaract.run('contract.yaml'):\n"
             "    invaract.write(invaract.read('orders'), 'report')\n")
    ran = job(WRITE, strict="report", after=after)
    assert ran.status == 0, ran.stderr[-2000:]
    assert [[(f["target"], f["detail"].split(":")[0]) for f in e["findings"]] for e in ran.scans("RUNTIME")] == [
        [("evade/backup.out", "seen as the job ran")], [("evade/between.out", "seen after the run ended")]]


CHILD = "import sys\nimport invaract\nopen(sys.argv[1], 'w').write('x')\n"


def test_a_python_process_the_job_starts_is_watched_too_and_the_run_says_what_it_did(job):
    ran = job("import subprocess\nsubprocess.run([sys.executable, 'child.py', p], check=True)", strict="report", files={"child.py": CHILD})
    assert ran.status == 0, ran.stderr[-2000:]
    found = {f["rule"]: f for f in ran.findings("RUNTIME")}
    assert sorted(found) == ["open-write-mode", "subprocess"]
    assert (found["subprocess"]["path"], found["subprocess"]["target"]) == ("job.py", sys.executable)
    child = found["open-write-mode"]
    assert (child["path"], child["scope"], child["target"]) == ("child.py", "<module>", "evade/backup.out")
    assert child["detail"] == "seen as the job ran: opened evade/backup.out to write (mode 'w'), in a child process"
    assert not [name for name in os.listdir(os.path.join(os.path.dirname(ran.folder), "scratch")) if name.startswith("invaract-strict-")]


def test_enforced_a_python_process_the_platform_lets_the_job_start_cannot_write_either(job):
    ran = job("import subprocess\nOUTCOME['child'] = subprocess.run([sys.executable, 'child.py', p], capture_output=True, text=True).stderr[-600:]",
              strict="enforce", allow=sys.executable, files={"child.py": CHILD})
    assert ran.status == 1 and not ran.exists("evade/backup.out") and not ran.published()
    assert "invaract.errors.ContractViolation" in ran.outcome["child"] and "INVARACT_STRICT=enforce" in ran.outcome["child"]
    final = ran.scans("RUNTIME")[-1]
    assert final["refused"] and [(f["rule"], f["path"], f["allowed"]) for f in final["findings"] if f["rule"] == "open-write-mode"] == [
        ("open-write-mode", "child.py", False)]


def test_a_worker_process_started_afresh_is_reported_and_so_is_what_it_wrote(job):
    body = ("import multiprocessing, evade_helper\nprocess = multiprocessing.get_context('spawn').Process(target=evade_helper.save_plain, args=(p,))\n"
            "process.start()\nprocess.join()")
    ran = job(body, strict="report")
    assert ran.status == 0, ran.stderr[-2000:]
    assert sorted((f["rule"], f["path"]) for f in ran.findings("RUNTIME")) == [("open-write-mode", "evade_helper.py"), ("subprocess", "job.py")]
    assert [f["detail"] for f in ran.findings("RUNTIME") if f["path"] == "evade_helper.py"] == [
        "seen as the job ran: opened evade/backup.out to write (mode 'w'), in a child process"]


def test_a_fork_made_before_any_run_opens_keeps_what_it_sees_for_its_own_run(job):
    """A server that forks its workers before any of them opens a run: each worker's run reports what that worker did."""
    early = ("import invaract\npid = os.fork()\nif pid:\n    os.waitpid(pid, 0)\n    os._exit(0)\n"
             "open('evade/in-the-worker.out', 'w').write('x')")
    ran = job("pass", strict="report", before=[early])
    [found] = ran.findings("RUNTIME")
    assert (found["target"], found["detail"]) == (
        "evade/in-the-worker.out", "seen before the run opened: opened evade/in-the-worker.out to write (mode 'w')")
    assert ran.scans("RUNTIME")[0]["errors"] == []


def test_a_process_that_is_not_watched_leaves_nothing_behind_for_the_next_run(job):
    """The file child processes leave their findings in is the run's own: it is gone when the run ends."""
    ran = job("pid = os.fork()\nif pid == 0:\n    open(p, 'w').write('x')\n    os._exit(0)\nos.waitpid(pid, 0)", strict="report")
    assert ran.status == 0 and [f["detail"].endswith(", in a child process") for f in ran.findings("RUNTIME")] == [True]
    assert not [name for name in os.listdir(os.path.join(os.path.dirname(ran.folder), "scratch")) if name.startswith("invaract-strict-")]


# --- a job that takes the watch off --------------------------------------------------------------------------------------------

SWITCH_OFF = "invaract._strict._state.watcher = None\npq.write_table(table, p)"
PUT_BACK = ("import pyarrow.csv\npyarrow.csv.write_csv = invaract._strict.wrapping.original_of(pyarrow.csv.write_csv)\n"
            "pyarrow.csv.write_csv(table, p)")


@pytest.mark.parametrize("body,undone", [(SWITCH_OFF, "the watch itself"), (PUT_BACK, "pyarrow.csv.write_csv")], ids=["switched off", "put back"])
def test_a_job_that_takes_the_watch_off_is_said_not_to_have_been_watched_and_the_scan_names_the_line(job, body, undone):
    ran = job(body, strict="report", lint="report")
    assert ran.status == 0, ran.stderr[-2000:]
    assert ran.exists("evade/backup.out"), "nothing saw the write: that is what the run then says"
    [watched] = ran.scans("RUNTIME")
    assert watched["status"] == "NOT_SCANNED" and watched["findings"] == []
    assert watched["errors"] == [{"path": "<strict mode>", "message": f"the job took the watch off {undone}: what it did after that was not seen"}]
    tampering = [f for f in ran.findings("START") if f["rule"] == "tampering"]
    assert [(f["category"], f["scope"]) for f in tampering] == [("dynamic", "t_backup")]
    assert "reaches into the invaract package's own parts" in tampering[0]["detail"]


@pytest.mark.parametrize("body", [SWITCH_OFF, PUT_BACK], ids=["switched off", "put back"])
def test_enforced_a_job_that_takes_the_watch_off_is_not_checked_and_publishes_nothing(job, body):
    ran = job(body, strict="enforce")
    assert ran.status == 2, ran.stderr[-2000:]
    assert "Invaract's strict mode was switched off while the job ran" in ran.stderr and "so the run is not checked" in ran.stderr
    assert not ran.published()


def test_enforced_with_the_scan_a_job_that_would_take_the_watch_off_never_starts(job):
    ran = job(SWITCH_OFF, strict="enforce", lint="enforce")
    assert ran.status == 1 and "UNGOVERNED_DATA_ACCESS" in ran.stderr and "tampering" in ran.stderr
    assert ran.outcome == {} and not ran.exists("evade/backup.out") and not ran.published()


def test_the_watch_is_back_for_the_next_run_after_a_job_took_it_off(job):
    after = ("with invaract.run('contract.yaml'):\n    invaract.write(invaract.read('orders'), 'report')\n"
             "    pyarrow.csv.write_csv(table, 'evade/second.out')\n")
    ran = job(PUT_BACK, strict="report", after=after, before=["import pyarrow.csv"])
    assert ran.status == 0, ran.stderr[-2000:]
    first, second = ran.scans("RUNTIME")
    assert first["status"] == "NOT_SCANNED" and [(f["rule"], f["target"]) for f in second["findings"]] == [("pyarrow-write", "evade/second.out")]


def test_a_library_function_put_back_that_writes_through_a_watched_one_is_still_seen(job):
    """pyarrow's ``write_table`` is Python that makes a ``ParquetWriter``, which is watched too: taking the watch off the
    first leaves the second, and the run says both what it saw and that the watch was taken off."""
    ran = job("pq.write_table = invaract._strict.wrapping.original_of(pq.write_table)\npq.write_table(table, p)", strict="report")
    [watched] = ran.scans("RUNTIME")
    assert [(f["rule"], f["call"], f["target"]) for f in watched["findings"]] == [("pyarrow-write", "pyarrow.parquet.ParquetWriter", "evade/backup.out")]
    assert [e["message"] for e in watched["errors"]] == ["the job took the watch off pyarrow.parquet.write_table: what it did after that was not seen"]


# --- native code -----------------------------------------------------------------------------------------------------------------

def test_a_library_that_uses_native_code_for_its_own_ends_is_not_the_jobs_doing(job):
    body = ("import ctypes.util, uuid\nuuid.uuid1()\nimport multiprocessing.sharedctypes\nmultiprocessing.sharedctypes.RawValue('i', 3)\n"
            "np.ctypeslib.as_ctypes(np.arange(3))")
    ran = job(body, strict="enforce")
    assert ran.status == 0, ran.stderr[-2000:]
    assert ran.findings("RUNTIME") == []


def test_native_code_the_job_calls_itself_is_reported_once_with_what_it_loaded(job):
    ran = job("import ctypes\nlibc = ctypes.CDLL(None)\nlibc.getpid()\nlibc.getpid()", strict="report")
    found = ran.findings("RUNTIME")
    assert [(f["category"], f["rule"], f["call"]) for f in found] == [("dynamic", "native-code", "ctypes.dlopen"), ("dynamic", "native-code", "ctypes.dlsym")]
    assert found[0]["detail"] == "seen as the job ran: loaded the native library this process"
    assert found[1]["detail"] == "seen as the job ran: looked up the native function getpid"


def test_a_program_is_named_and_its_arguments_are_not(job):
    ran = job("import subprocess\nsubprocess.run(['cp', '--', seed, p + '-secret-name'])", strict="report")
    [found] = ran.findings("RUNTIME")
    assert (found["category"], found["target"], found["detail"]) == ("process", "cp", "seen as the job ran: started cp")
    assert "secret-name" not in json.dumps({k: v for k, v in found.items() if k != "snippet"})
