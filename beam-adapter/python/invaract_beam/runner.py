# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""The wrapper runner: checks a pipeline against its data contract before the real runner gets it.

A job is switched over with ``--runner=invaract_beam.InvaractRunner`` and the ``--invaract_*`` flags (``InvaractOptions``),
with no change to its code. When the job runs its pipeline, Beam hands the constructed pipeline to this runner, which:

1. writes the pipeline's portable form (the language-neutral description every Beam SDK produces) to a temporary file;
2. runs Invaract's checker on it (``checker_command``: the native program this package carries for the platform or, where it
   carries none, the checker jar with Java), which translates and verifies it exactly as the Java adapter does - all the
   checking is there, none of it here;
3. hands the pipeline to the real runner (``--invaract_delegate``) only if the checker lets it through.

With ``--invaract_check_only=true`` there is no third step: the pipeline is checked and ``run`` returns a finished result
(``CheckedOnly``) without creating the delegate, so a CI build can check a job with its production command line and one
more flag, and nothing runs.

Anything other than a pass stops the job before any step runs: a refusal raises ``ContractViolation`` with the checker's
explanation, and a check that could not be made (no Java, no checker, a setting the checker does not know) raises
``CheckNotRun``. A job is never submitted unchecked.
"""
import logging
import os
import shlex
import subprocess
import tempfile

import collections

import apache_beam as beam
from apache_beam.metrics.metric import MetricResults
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.runners.runner import PipelineResult, PipelineRunner, PipelineState, create_runner

from . import pandas_csv
from .options import SETTINGS, InvaractOptions

_LOG = logging.getLogger(__name__)

_HERE = os.path.dirname(os.path.abspath(__file__))

#: The native checker a platform wheel carries.
BUNDLED = os.path.join(_HERE, "bin", "invaract-beam-checker")

#: The checker jar the pure-Python wheel carries, for a platform with no native checker; it runs with Java.
BUNDLED_JAR = os.path.join(_HERE, "lib", "invaract-beam-checker.jar")

#: The checker's main class, run directly when the JVM options give a classpath and no checker jar is named.
CHECKER_MAIN = "com.invaract.beamadapter.PortableCheck"

#: Where the checker jar is found when ``--invaract_checker_jar`` is not given.
CHECKER_JAR_ENV = "INVARACT_BEAM_CHECKER_JAR"

# The checker's exit statuses: let the pipeline through; the contract refuses it. Anything else: it could not be checked.
PASSED = 0
REFUSED = 1


class ContractViolation(RuntimeError):
    """The data contract refuses the pipeline. Nothing was submitted; the message says what failed and how to fix it."""


class CheckNotRun(RuntimeError):
    """The pipeline could not be checked, so it was not submitted."""


class InvaractRunner(PipelineRunner):
    """Checks the pipeline against its contract, then hands it to ``--invaract_delegate``."""

    def run_pipeline(self, pipeline, options):
        delegate = options.view_as(InvaractOptions).invaract_delegate
        if delegate in ("InvaractRunner", "invaract_beam.InvaractRunner", "invaract_beam.runner.InvaractRunner"):
            raise CheckNotRun("--invaract_delegate names InvaractRunner itself; name the runner the job should run on (DataflowRunner).")
        only = check_only(options.view_as(InvaractOptions))
        check(pipeline, options)
        if only:
            _LOG.info("Invaract: the pipeline was checked against its contract and, as --invaract_check_only asks, not run")
            return CheckedOnly()
        return create_runner(delegate).run_pipeline(pipeline, options)


class CheckedOnly(PipelineResult):
    """What ``run`` returns for a pipeline that was only checked (``--invaract_check_only=true``): nothing ran, so it is
    finished at once, cannot be cancelled, and has no metrics. A job that waits for its pipeline and reads its metrics goes
    on as after a run that did nothing."""

    def __init__(self):
        super().__init__(PipelineState.DONE)

    def wait_until_finish(self, duration=None):
        return self.state

    def cancel(self):
        return self.state

    def metrics(self):
        return _NoMetrics()


class _NoMetrics(MetricResults):
    """No metric of any kind: whatever kind a job asks for (counters, distributions, gauges, ...) is an empty list."""

    def query(self, filter=None):
        return collections.defaultdict(list)


def check_only(settings):
    """Whether ``--invaract_check_only`` asks for the pipeline only to be checked. A value other than true or false stops the
    job, naming the flag, rather than being read as false: a check-only run that went on to run the job would write where CI
    should not."""
    value = (settings.invaract_check_only or "").strip()
    if not value or value.lower() == "false":
        return False
    if value.lower() == "true":
        return True
    raise CheckNotRun(f"--invaract_check_only={value} must be true or false, so the pipeline is not submitted.")


def check(pipeline, options):
    """Runs the checker on ``pipeline``; returns when it passes, raises ``ContractViolation`` or ``CheckNotRun`` otherwise."""
    command = checker_command(options.view_as(InvaractOptions))
    with tempfile.TemporaryDirectory(prefix="invaract-") as folder:
        path = os.path.join(folder, "pipeline.pb")
        with open(path, "wb") as f:
            # with what the portable form leaves out of a pandas CSV read or write stated on its step (pandas_csv)
            f.write(pandas_csv.annotate(pipeline, pipeline.to_runner_api()).SerializeToString())
        try:
            # the checker's log goes to the job's own standard error; what it prints to standard output is its verdict
            done = subprocess.run(command + checker_arguments(path, options), stdout=subprocess.PIPE, text=True, check=False)
        except OSError as e:
            needs = "" if command == [BUNDLED] else " This checker needs Java 11 or later where the job is submitted."
            raise CheckNotRun(f"Invaract could not start its checker ({command[0]}: {e}), so the pipeline is not submitted.{needs}") from e
    verdict = done.stdout.strip()
    if done.returncode == PASSED:
        _LOG.info("Invaract: the pipeline was checked against its contract and passed")
        return
    # the checker always says why it refuses; Java itself also exits with 1, saying nothing here, when it cannot start a program
    if done.returncode == REFUSED and verdict:
        raise ContractViolation(verdict)
    raise CheckNotRun(verdict or f"Invaract's checker stopped with exit status {done.returncode}, so the pipeline is not submitted.")


def checker_command(settings):
    """The checker's command line. What the job or the platform names comes first: a checker jar (``--invaract_checker_jar``, or
    the environment variable), then the checker's main class on the classpath ``--invaract_java_options`` gives. Otherwise
    what this package carries: the native checker, else the jar. A source checkout carries neither."""
    java_options = shlex.split(settings.invaract_java_options or "")
    jar = settings.invaract_checker_jar or os.environ.get(CHECKER_JAR_ENV)
    if not jar:
        if _gives_classpath(java_options):
            return [_java(settings), *java_options, CHECKER_MAIN]
        if os.access(BUNDLED, os.X_OK):
            return [BUNDLED]
        if not os.path.isfile(BUNDLED_JAR):
            raise CheckNotRun("Invaract has no checker to run, so the pipeline is not submitted: install the invaract-beam wheel, "
                              f"which carries one, or give the checker jar (--invaract_checker_jar, or {CHECKER_JAR_ENV}).")
        jar = BUNDLED_JAR
    return [_java(settings), *java_options, "-jar", jar]


def _java(settings):
    if settings.invaract_java:
        return settings.invaract_java
    return os.path.join(os.environ["JAVA_HOME"], "bin", "java") if os.environ.get("JAVA_HOME") else "java"


def _gives_classpath(java_options):
    """Whether the JVM options say where the checker's classes are (``@file`` holds options of its own)."""
    return any(option in ("-cp", "-classpath", "--class-path") or option.startswith(("--class-path=", "@")) for option in java_options)


def checker_arguments(path, options):
    """The pipeline file, what the checker's events say about the job, and each Invaract setting the job was given."""
    settings = options.view_as(InvaractOptions)
    arguments = [f"--pipeline={path}", f"--sdk_version={beam.__version__}", f"--runner={settings.invaract_delegate}"]
    job_name = options.view_as(GoogleCloudOptions).job_name
    if job_name:
        arguments.append(f"--job_name={job_name}")
    if check_only(settings):
        arguments.append("--check_only=true")
    for name in SETTINGS:
        value = getattr(settings, "invaract_" + name)
        if value is not None:
            arguments.append(f"--invaract_{name}={value}")
    return arguments
