# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""A run: the checker started at its beginning, every read and write described to it as it is made, each output staged
(beside its location, or uncommitted in its Delta or Iceberg table), and at the end every staged output published, or, if
anything was refused or the job failed, none."""
import collections
import contextlib
import functools
import importlib.metadata
import os
import platform
import sys
import threading
import time
import uuid

import pyarrow as pa

from . import _attach, _checks, _codescan, _csv, _datasets, _frames, _outputs, _pandas, _protocol, _strict
from ._checker import Checker, command
from ._settings import from_environment
from .errors import CheckNotRun, ContractViolation

SAVE_MODES = ("overwrite", "append", "error", "ignore")
#: The data libraries whose installed versions every event's ``job.engineDetails`` lists, by the name each is installed as.
LIBRARIES = ("pyarrow", "pandas", "polars", "duckdb", "deltalake", "pyiceberg", "fastavro", "openpyxl",
             "adbc-driver-postgresql", "adbc-driver-sqlite")
#: The save mode of a write whose contract declares none: what the pandas or Polars call it replaces does.
DEFAULT_SAVE_MODE = "overwrite"

#: The run open in this process, once it is open (``current``).
_current = None
#: The run opening or open in this process: runs do not nest.
_claimed = None
_starting = threading.Lock()


class Run:
    """One run of a job: a context manager (``with invaract.run():``), or what ``@invaract.job`` wraps the entry point in."""

    def __init__(self, contract=None, name=None, checking=False, implicit=False, scanned=None):
        self._default_contract = contract
        #: a run Invaract opened for the job (INVARACT_AUTO_RUN), which lasts until the process ends
        self.implicit = implicit
        #: the job's code, already scanned as the process ends: ``(scanner, its start request)`` (``_attach``)
        self._scanned = scanned
        #: a check (``invaract.check``): its own checker, no events, nothing staged or published, and no run of its own
        self.checking = checking
        self.name = name or _script_name()
        self.run_id = _run_id()
        self.mode = None
        self.contract = None
        self._failure = None
        self._outputs = {}
        #: each output's rows staged, and seconds spent staging and publishing it, for its write event
        self._rows = collections.Counter()
        self._seconds = collections.Counter()
        self._asking = threading.Lock()
        self._checker = None
        #: the scanner of the job's own code (INVARACT_LINT), or None
        self._scanner = None
        #: the watcher of what the job does as it runs (INVARACT_STRICT), or None
        self._watcher = None

    # the run's beginning and end

    def __enter__(self):
        global _claimed, _current
        #: the process the run is open in: a process forked from it shares its checker, and must never speak to it
        self._pid = os.getpid()
        if not self.checking:
            with _starting:
                if _claimed is not None and _claimed.ours():
                    if _claimed.implicit:
                        raise CheckNotRun("this job reads or writes through Invaract outside its own run and then opens one: "
                                          "move those calls inside the run, or remove the annotation and let the platform's "
                                          "run (INVARACT_AUTO_RUN) cover the whole job")
                    raise RuntimeError("an Invaract run is already in progress in this process; runs do not nest")
                _claimed = self
        try:
            _exit_status_on_check_not_run()
            if not self.checking:
                _attach.check()
                _attach.opened()
            settings = from_environment(self._default_contract)
            # a check judges one frame, not the job's code
            self._scanner, scanned = self._scanned or (None if self.checking else _codescan.from_environment(), None)
            watcher = None if self.checking else _strict.from_environment()
            if self.checking:
                # a check judges against the contract, and tells no one: it is the job's author's question, not a run
                settings = {k: v for k, v in settings.items() if k not in ("dryRun", "notifyConfig") + _PUBLISHING}
            if self.implicit:
                # every event says the platform opened this run, and how Invaract attached to the job
                settings["jobAttributes"] = _attach.attributes(settings.get("jobAttributes"))
            self._checker = Checker(command())
            reply = self._ask(_protocol.open_run(settings, self._job(), check=self.checking))
            if reply.get("protocol") != _protocol.VERSION:
                # a checker from another release (INVARACT_CHECKER) could read this package's requests otherwise than meant
                raise CheckNotRun(f"Invaract's checker ({self._checker.describe()}) speaks protocol version "
                                  f"{reply.get('protocol', 'unknown')}, and this package version {_protocol.VERSION}: install the "
                                  f"invaract package and its checker from the same release")
            self.mode, self.contract = reply["mode"], reply.get("contract")
            if self._scanner is not None:
                # before the job reads anything: a refusal here stops it before it starts
                self._ask(scanned or self._scanner.start())
            if watcher is not None:
                # from here until the job returns, what it does is watched
                self._watcher = watcher
                watcher.start(self)
        except BaseException:
            self._end_unpublished()
            raise
        if not self.checking:
            _current = self  # only now: a thread reading meanwhile waits for it (``_attach.implicit_run``) or has none
        return self

    def ours(self):
        """Whether the run was opened in this process, not in the one this process was forked from."""
        return getattr(self, "_pid", None) == os.getpid()

    def __exit__(self, exc_type, exc, tb):
        if not self.ours():
            return False  # a forked process leaving the run's block: the run is its parent's, and goes on there
        if self.checking:
            self._end_unpublished()
            return False
        # the job has returned: the watch ends, and says what it saw that it has not yet said
        watched = self._watcher.stop() if self._watcher is not None else None
        if exc_type is not None or self._failure is not None:
            # the job failed, or swallowed a refusal: nothing is published, and the run ends refused
            if watched is not None:
                with contextlib.suppress(CheckNotRun):
                    self._checker.ask(watched)
            self._end_unpublished()
            if exc_type is None:
                raise self._failure
            return False
        try:
            late = self._scanner.finish() if self._scanner is not None else None
            if late is not None:
                # the job's own code it imported while it ran, scanned before anything is published
                self._ask(late)
            if watched is not None:
                # what the job did around the package as it ran: enforced, a child process's write refuses the run here
                self._ask(watched)
        except BaseException:
            self._end_unpublished()
            raise
        try:
            if self._ask(_protocol.finish(completed=True)).get("publish"):
                self._publish()
        finally:
            self._end_unpublished(finished=True)
        return False

    def _end_unpublished(self, finished=False):
        """Discards what is still staged and lets the checker deliver its events and stop. Every step is taken even if an
        earlier one fails, and a failure is raised only once they all have been, so one output that cannot be discarded
        leaves neither the others' staged data nor the checker behind."""
        with contextlib.ExitStack() as steps:
            # taken last to first: each output discarded, in the order first written, then the checker, then the run ended
            steps.callback(self._release)
            if self._checker is not None:
                steps.callback(self._stop_checker, finished)
            for out in reversed(list(self._outputs.values())):
                steps.callback(out.discard)

    def _stop_checker(self, finished):
        if not finished:
            try:
                self._checker.ask(_protocol.finish(completed=False))
            except CheckNotRun:
                pass
        self._checker.close()

    def _release(self):
        global _current, _claimed
        if self._watcher is not None:
            self._watcher.stop()
        if _current is self:
            _current = None
        if _claimed is self:
            _claimed = None

    # reads and writes

    @property
    def dry_run(self):
        return self.mode == "dry-run"

    def read(self, name, as_, location, fmt, dtype_backend=None, chunksize=None, csv=None):
        """``invaract.read``: the input ``name`` described to the checker, then handed over as the frame ``as_`` names."""
        _check_read_arguments(as_, dtype_backend, chunksize)
        declared = self._declared("inputs", name)
        where = self._where(name, declared, location)
        if where is None:
            # a name the contract does not declare, or a dry run with nowhere to read: the checker refuses it
            self._ask(_protocol.read(name, location, schema=[]))
            raise CheckNotRun(f"Invaract has nowhere to read '{name}' from")
        # the job's format if it names one, else the contract's: what is reported is what is read
        fmt = (fmt or declared.get("format") or _datasets.format_of(where)).lower()
        used = _csv_options(name, fmt, declared, csv)
        describe = functools.partial(_protocol.read, name, location, fmt, catalog=_catalog(where, fmt), csv=used)
        if declared.get("format") and declared["format"].lower() != fmt:
            # refused on its description, before anything is read: the checker is never told columns the package did not read
            self._ask(describe())
            raise CheckNotRun(f"Invaract's checker did not refuse reading '{name}' as {fmt}, which its contract does not declare")
        fields, partition_by = declared.get("fields", []), declared.get("partitionBy", [])
        try:
            return self._read(where, fmt, fields, partition_by, used, describe, as_, dtype_backend, chunksize)
        except pa.ArrowInvalid as e:
            unread = e
        # a value of a text file that is not of its column's declared type: the checker is told the type the column has, and
        # refuses it as it would a Parquet file's
        found = _datasets.as_found(where, fmt, fields, partition_by, used)
        if found is not None:
            table = _datasets.read_table(where, fmt, found, partition_by, used)
            self._ask(describe(schema=_protocol.columns(table.schema, _nulls(table))))
        raise unread

    def _read(self, where, fmt, fields, partition_by, used, describe, as_, dtype_backend, chunksize):
        """The input at ``where`` as the frame ``as_`` names, once the checker has accepted what ``describe`` says of it."""
        if chunksize is not None:
            # the checker is told the input's empty values before any of it is handed over: one pass counts them, a
            # second reads the chunks, and neither holds the whole input in memory
            schema, batches = _datasets.read_batches(where, fmt, fields, partition_by, used)
            self._ask(describe(schema=_protocol.columns(schema, _frames.count_nulls(schema, batches))))
            return (_frames.as_frame(chunk, as_, dtype_backend) for chunk in _frames.chunks(schema, batches(), chunksize))
        if as_ == "polars-lazy":
            # nothing is read yet but the files' footers, which say how many empty values each column holds
            scanned = _datasets.scan(where, fmt, fields, partition_by)
            if scanned is not None:
                self._ask(describe(schema=_protocol.columns(scanned.schema, scanned.nulls)))
                return scanned.frame
        table = _datasets.read_table(where, fmt, fields, partition_by, used)
        self._ask(describe(schema=_protocol.columns(table.schema, _nulls(table))))
        return _frames.as_frame(table, as_, dtype_backend)

    def write(self, frame, name, location, fmt, save_mode, partition_by=None, partition_overwrite=None, csv=None):
        """``invaract.write``: ``frame`` described to the checker, staged, and its empty values (and data checks) reported."""
        declared = self._declared("outputs", name)
        # a pandas or Polars frame is written as the contract declares where no value changes (_pandas, _polars)
        described = _frames.stream(frame, declared.get("fields", []), dry_run=self.dry_run)
        if described is None:
            kind = f"{type(frame).__module__}.{type(frame).__qualname__}"
            self._ask(_protocol.unverifiable_write(name, f"a {kind} offers no Arrow stream (__arrow_c_stream__)", location))
            raise CheckNotRun(f"Invaract could not describe the table handed to invaract.write('{name}')")
        schema = described.schema
        target = self._target(name, declared, location, fmt, save_mode, partition_by, partition_overwrite)
        used = _csv_options(name, target.format.lower(), declared, csv)

        def describe(schema, notes):
            with _noted(described.library, notes):
                self._ask(_protocol.write(name, location, target.format, target.mode, _protocol.columns(schema), target.layout,
                                          _catalog(target.where, target.format), used))

        # the pre-check, before anything is staged: everything but the empty values, which only the data shows
        describe(schema, described.notes)
        out = self._output(name, target, used)
        required = {f["name"] for f in declared.get("fields", []) if f.get("required")}
        # with runtimeDataQuality on, the checker sent this output's data checks: each batch is evaluated as it is staged
        checks = _checks.Evaluation(declared["checks"]) if "checks" in declared else None
        started = time.monotonic()
        try:
            nulls = self._stage(name, out, described, required, checks)
        except Exception as e:
            unconverted = described.polars.unconverted(e) if described.polars is not None else None
            if unconverted is None:
                raise
            # a value a LazyFrame's query produced does not fit the declared type: the column is not of that type, which the
            # checker is told as it would have been of a frame already collected
            describe(*unconverted)
            raise
        self._seconds[name] += time.monotonic() - started
        with _noted(described.library, described.notes):
            self._ask(_protocol.written(name, nulls, checks.results() if checks else None))
        # staging stopped at the first empty value of a column that may have none, for the checker to refuse: one that let it
        # through would publish part of the table
        empty = sorted(column for column in required if nulls.get(column))
        if empty:
            raise CheckNotRun(f"the checker let '{name}' through with empty values in {', '.join(empty)}, which the contract does not allow: "
                              "only part of it was written, and nothing is published")

    def _stage(self, name, out, described, required, checks):
        """Stages the frame ``described`` in ``out``, its rows counted and its ``checks`` evaluated, and returns the empty values
        each column held: by Polars itself where it can write the output's files, else a batch at a time."""
        # a partition key is not in the files its checks would read
        if described.polars is not None and not (checks and checks.columns() & set(out.layout.keys)):
            sunk = out.sink(described.polars, required)
            if sunk is not None:
                for file in sunk.files:
                    self._rows[name] += file.rows
                    if checks:
                        checks.evaluate_file(out.staged_path(file.path))
                return sunk.nulls
        batches = checks.observe(described.batches) if checks else described.batches
        return out.stage(described.schema, self._counted(name, batches), required)

    def _target(self, name, declared, location, fmt, save_mode, partition_by, partition_overwrite):
        """Where and how a write goes: what the job says (``location=``, ``format=``, ...), else what the contract declares,
        else the defaults. It is what the checker is told, so a job that says otherwise than its contract is refused."""
        where = self._where(name, declared, location)
        fmt = fmt or declared.get("format") or (_datasets.format_of(where) if where is not None else _datasets.DEFAULT_FORMAT)
        mode = save_mode or declared.get("saveMode") or DEFAULT_SAVE_MODE
        keys = partition_by if partition_by is not None else declared.get("partitionBy", [])
        overwrite = partition_overwrite or declared.get("partitionOverwriteMode") or "static"
        return _Target(where, fmt, mode, _outputs.Layout(tuple(keys), overwrite.lower()))

    def _output(self, name, target, csv):
        """The output ``name`` stages into: made by its first write, and the same for every later one, which must share its
        layout. A write the package cannot make (no location, a format or save mode it does not write, data already where
        the save mode is ``error``) is not made."""
        if target.where is None:
            raise CheckNotRun(f"Invaract has nowhere to write '{name}'")
        fmt, mode = target.format.lower(), target.mode.lower()
        if fmt not in _datasets.FORMATS or mode not in SAVE_MODES:
            raise CheckNotRun(f"Invaract cannot yet write '{name}' as {fmt} with save mode {mode}: it writes {', '.join(_datasets.FORMATS)}, "
                              f"with save mode {', '.join(SAVE_MODES)}")
        out = self._outputs.get(name)
        if out is None:
            out = self._outputs[name] = (_Checked(target.where, mode, target.layout) if self.checking
                                         else _datasets.output(target.where, fmt, mode, self.run_id, target.layout, csv))
        if out.layout != target.layout:
            raise CheckNotRun(f"invaract.write('{name}') is {target.layout.describe()}, but an earlier write of it in this run is "
                              f"{out.layout.describe()}: one output has one layout")
        if out.mode == "error" and out.has_data():
            raise FileExistsError(f"invaract.write('{name}'): its save mode is error, and {out.target} already holds data")
        return out

    # talking to the checker

    def _ask(self, request):
        """Sends ``request`` (``_protocol``) and returns the checker's reply; a refusal raises ``ContractViolation``, a request
        that could not be checked ``CheckNotRun``, and either one stops the run from publishing anything."""
        with self._asking:
            reply = self._checker.ask(request)
        if reply.get("ok"):
            return reply
        if reply.get("status") == "refused":
            failure = ContractViolation(reply.get("violations", []), reply.get("explanation", ""))
        else:
            failure = CheckNotRun(f"Invaract could not check '{request['op']}': {reply.get('reason', reply)}")
        self._failure = self._failure or failure
        raise failure

    def _counted(self, name, batches):
        """``batches``, each one's rows counted toward the output ``name``."""
        for batch in batches:
            self._rows[name] += batch.num_rows
            yield batch

    def _declared(self, side, name):
        """The dataset the contract declares as ``name`` among its ``inputs`` or ``outputs``; ``{}`` when it declares none."""
        return next((d for d in (self.contract or {}).get(side, []) if d["name"] == name), {})

    def _where(self, name, declared, location):
        """Where a read or write goes: the job's ``location=`` in a dry run; else the declared dataset's location (the job's
        own is only reported, so a location that disagrees with the contract is refused, never followed). A declared location
        that changes from run to run (``landing/{yyyy-MM-dd}``) is no place on its own: the job's says which it is this time,
        and the checker holds it to the declared one."""
        if self.dry_run:
            return location
        if declared.get("locationVaries"):
            if location is None:
                raise CheckNotRun(f"the contract's location for '{name}' changes from run to run ({declared['location']}): "
                                  "say which it is this time with location=")
            return location
        return declared.get("location")

    def _job(self):
        """The job, as every event names it (``job``): its name, this run's id, the Python version, and the installed version
        of each data library it could use (``LIBRARIES``), found without importing any of them."""
        return _job(self.name, self.run_id)

    # publishing

    def _publish(self):
        """Every staged output put in place, in the order first written, and the checker told what each put there. An
        ``error`` output that has gained data since it was written stops the publish before anything moves. If an output
        fails to publish, those already published are put back where their storage can undo it (``Output.restore``), the
        checker is told what stays published, and the failure is raised."""
        published = {}
        try:
            for out in self._outputs.values():
                if out.mode == "error" and out.has_data():
                    raise FileExistsError(f"Invaract published nothing: the save mode of {out.target} is error, and it already holds data")
            for name, out in self._outputs.items():
                started = time.monotonic()
                result = out.publish()
                self._seconds[name] += time.monotonic() - started
                if result is not None:
                    published[name] = result
        except BaseException:
            for name in reversed(list(published)):
                if self._outputs[name].restore():
                    del published[name]
            with contextlib.suppress(CheckNotRun, ContractViolation):
                # the publish's own failure is the one to raise
                self._tell_published(published)
            raise
        self._tell_published(published)
        for out in self._outputs.values():
            out.forget_previous()

    def _tell_published(self, published):
        self._ask(_protocol.published(
            (name, self._rows[name], round(self._seconds[name] * 1000), result) for name, result in published.items()))


#: Where and how one write goes (``Run._target``): its location, format, save mode and partition layout.
_Target = collections.namedtuple("_Target", ["where", "format", "mode", "layout"])


def _check_read_arguments(as_, dtype_backend, chunksize):
    if as_ not in _frames.FRAME_KINDS:
        raise ValueError(f"invaract.read cannot return as_={as_!r}: give one of {', '.join(_frames.FRAME_KINDS)}")
    _pandas.check_dtype_backend(dtype_backend, as_)
    if chunksize is not None and (isinstance(chunksize, bool) or not isinstance(chunksize, int) or chunksize < 1):
        raise ValueError(f"invaract.read takes chunksize as a number of rows, 1 or more, not {chunksize!r}")


def _nulls(table):
    """How many empty values each column of ``table`` holds."""
    return {n: table.column(n).null_count for n in table.column_names}


def _csv_options(name, fmt, declared, given):
    """The CSV options a read or write of ``name`` uses (``_csv.options``): none for a dataset that is not CSV, where giving
    some is a mistake worth saying."""
    if fmt != "csv":
        if given:
            raise ValueError(f"csv= is for a CSV dataset, and '{name}' is {fmt}")
        return {}
    return _csv.options(declared.get("csv"), given)


class _Checked(_outputs.Output):
    """What a check "writes" to: nothing. Staging only counts the empty values, which the checker judges."""

    def has_data(self):
        return False

    def stage(self, schema, batches, required):
        return _frames.take(schema, _frames.with_required(schema, required), batches, required, lambda batch: None)

    def publish(self):
        return None

    def discard(self):
        pass


def check(frame, name, contract=None, csv=None):
    """``invaract.check``: ``frame`` judged as a write of the output ``name`` would be, then nothing written."""
    if contract is None and _current is not None:
        # inside a run: the run's own contract, as the job named it
        contract = _current._default_contract
    with Run(contract, f"invaract.check('{name}')", checking=True) as run:
        if run.mode != "enforce":
            raise CheckNotRun("invaract.check needs a contract: name one, or set INVARACT_CONTRACT")
        run.write(frame, name, None, None, None, csv=csv)


@contextlib.contextmanager
def _noted(library, notes):
    """Adds ``notes`` (what the package knows of how ``library`` held the frame) to a refusal raised inside."""
    try:
        yield
    except ContractViolation as refused:
        if notes:
            refused.add_notes(f"In {library}", notes)
        raise


def _catalog(location, fmt):
    """The catalog a request says a catalog table is registered in (``_datasets.catalog_of``), or ``None``."""
    return _datasets.catalog_of(location, fmt) if location is not None else None


def _job(name, run_id):
    return {"name": name, "runId": run_id, "pythonVersion": platform.python_version(), "libraries": _installed()}


def _run_id():
    return uuid.uuid4().hex[:16]


def _installed():
    versions = {}
    for library in LIBRARIES:
        try:
            versions[library] = importlib.metadata.version(library)
        except importlib.metadata.PackageNotFoundError:
            pass
    return versions


#: How long the report of a job that opened no run may take, as the job ends: it changes nothing, so it never holds the
#: job up for long.
REPORT_SECONDS = 120


#: The settings that publish a run's lineage: a check, which tells no one, drops them as it drops ``notifyConfig``.
_PUBLISHING = ("openLineageUrl", "openLineageConfig", "openLineageNamespace")


def report_without_run(scan):
    """Sends what the watch saw of a job that opened no run (``scan``) to a checker opened only to publish it
    (``_protocol.open_run``'s ``observe``), when the platform set where notifications go. A checker that takes longer
    than ``REPORT_SECONDS`` is stopped."""
    settings = {k: v for k, v in from_environment().items() if k not in ("contract", "dryRun")}
    if "notifyConfig" not in settings:
        return
    settings["jobAttributes"] = _attach.attributes(settings.get("jobAttributes"), run="none")
    checker = Checker(command())
    limit = threading.Timer(REPORT_SECONDS, checker.kill)
    limit.daemon = True
    limit.start()
    try:
        opening = _protocol.open_run(settings, _job(_script_name(), _run_id()), observe=True)
        for request in (opening, scan, _protocol.finish(completed=False)):
            reply = checker.ask(request)
            if not reply.get("ok"):
                raise CheckNotRun(f"its checker answered {reply}")
    finally:
        try:
            checker.close()
        finally:
            limit.cancel()


def _script_name():
    main = sys.modules.get("__main__")
    spec = getattr(main, "__spec__", None)
    if spec is not None and spec.name:
        return spec.name
    return os.path.basename(sys.argv[0]) if sys.argv and sys.argv[0] else "python"


def _function_name(fn):
    """``fn`` as a job is named: its module and name (``orders_job.main``); a script's own function, whose module is
    ``__main__``, by the script's name instead (``main.main`` for ``python main.py``)."""
    module = fn.__module__
    if module == "__main__":
        script = _script_name()
        module = script[:-len(".py")] if script.endswith(".py") else script
    return f"{module}.{fn.__qualname__}"


def _exit_status_on_check_not_run():
    """An uncaught ``CheckNotRun`` ends the process with exit status 2, so a scheduler can tell "refused" (1) from "not
    checked" (2). Python ends with 1 for every uncaught exception, so the status is set from ``sys.excepthook``, after the
    traceback is printed as usual."""
    previous = sys.excepthook
    if getattr(previous, "_invaract", False):
        return

    def hook(kind, value, tb):
        previous(kind, value, tb)
        if isinstance(value, CheckNotRun):
            raise SystemExit(CheckNotRun.exit_status)

    hook._invaract = True
    sys.excepthook = hook


def implicit_current():
    """The run Invaract opened for the job, when one is open in this process."""
    run = _current
    return run if run is not None and run.implicit and run.ours() else None


def current(verb):
    """The run in progress, for ``invaract.read`` and ``invaract.write``; with ``INVARACT_AUTO_RUN=true``, the one Invaract
    opens for the job when it has none."""
    run = _current
    if run is not None and run.ours():
        return run
    if run is not None:
        raise RuntimeError(f"invaract.{verb} cannot be called in a process forked from a job's run: the run is the parent "
                           "process's. Read and write in the parent, or open a run of the forked process's own")
    opened = _attach.implicit_run()
    if opened is not None:
        return opened
    where = " (this process was started by a job: its run is the parent process's)" if _attach.started_by_a_job() else ""
    raise RuntimeError(f"invaract.{verb} needs a run: decorate the job's entry point with @invaract.job(), or use "
                       f"'with invaract.run():'{where}")


def job(contract=None, *, name=None):
    """Decorates a job's entry point: each call is one run (``@invaract.job()``, ``@invaract.job("contract.yaml")``, or bare
    ``@invaract.job``). ``contract`` is the default contract (a path, or ``registry://<id>@<version>``);
    ``INVARACT_CONTRACT`` overrides it. ``name`` names the job in its events (by default, the entry point's module and
    name). The run publishes what the job wrote when the function returns, and nothing if it raises."""
    if callable(contract) and not isinstance(contract, (str, bytes, os.PathLike)):
        return job()(contract)

    def decorate(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            with Run(contract, name or _function_name(fn)):
                return fn(*args, **kwargs)

        return wrapper

    return decorate
