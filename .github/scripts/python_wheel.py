# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Builds and checks the wheels of the `invaract` package (docs/RELEASING.md, "The Python packages"; release-python.yml) and, with
`--package invaract-beam` before the command, of `invaract-beam` (beam-python-wheels.yml).

    python_wheel.py version                       # the release version, after checking every place that states it agrees
    python_wheel.py native --checker BIN --out D  # a platform wheel carrying the native checker
    python_wheel.py java --jar JAR --out D        # the pure-Python wheel, carrying the checker jar it runs with Java
    python_wheel.py smoke --wheel W --expect native|java [--extra pandas]
                                                  # installs W in a new virtual environment and runs the example job

A platform wheel's tag is read from the checker itself, so it can never claim more than the program runs on: the CPU from
its header, and on Linux the newest glibc symbol version it needs (manylinux_<x>_<y>), on macOS its minimum OS version
(macosx_<major>_0, the form pip matches from macOS 11 on). The package's version must be the checker's (its module's
build.sbt) and, for `invaract`, invaract-lint's, since one tag releases all three.
"""
import argparse
import hashlib
import base64
import dataclasses
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import venv
import zipfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, os.pardir))
BUILD_TOOLS = os.path.join(ROOT, ".github", "python-build", "requirements.txt")

_ELF_MACHINES = {62: "x86_64", 183: "aarch64"}
_MACHO_CPUS = {0x01000007: "x86_64", 0x0100000C: "arm64"}
_LC_VERSION_MIN_MACOSX = 0x24
_LC_BUILD_VERSION = 0x32


@dataclasses.dataclass(frozen=True)
class Package:
    """A Python package whose wheels carry a checker."""
    folder: str        # the package's project, relative to the repository's root
    module: str        # the package itself, in it
    checker: str       # what the module calls the checker it carries: bin/<checker>, or lib/<checker>.jar
    versions: tuple    # (what states the version, the file, the pattern that finds it)


PACKAGES = {
    "invaract": Package("pythonio-adapter/python", "invaract", "invaract-pythonio-checker", (
        ("invaract", "pythonio-adapter/python/invaract/__init__.py", r'^__version__ = "([^"]+)"'),
        ("the checker", "pythonio-adapter/build.sbt", r'^ThisBuild / version := "([^"]+)"'),
        ("invaract-lint", "pythonio-adapter/lint/invaract_lint/__init__.py", r'^__version__ = "([^"]+)"'))),
    "invaract-beam": Package("beam-adapter/python", "invaract_beam", "invaract-beam-checker", (
        ("invaract-beam", "beam-adapter/python/invaract_beam/__init__.py", r'^__version__ = "([^"]+)"'),
        ("invaract-beam's distribution", "beam-adapter/python/pyproject.toml", r'^version = "([^"]+)"'),
        ("the checker", "beam-adapter/build.sbt", r'^ThisBuild / version := "([^"]+)"'))),
}
INVARACT = PACKAGES["invaract"]


# ---- versions --------------------------------------------------------------------------------------------------------

def _read(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


def _one(pattern, text, what):
    found = re.search(pattern, text, re.MULTILINE)
    if not found:
        raise SystemExit(f"cannot find {what}")
    return found.group(1)


def versions(root=ROOT, package=INVARACT):
    """The version each place states: the package, its checker, and whatever is released with them."""
    return {f"{what} ({path})": _one(pattern, _read(os.path.join(root, path)), f"the version of {what} in {path}")
            for what, path, pattern in package.versions}


def release_version(root=ROOT, package=INVARACT):
    """The one version they all state; exits naming each when they differ."""
    found = versions(root, package)
    if len(set(found.values())) != 1:
        raise SystemExit("the versions differ, and one release publishes them all:\n" +
                         "\n".join(f"  {where}: {v}" for where, v in found.items()))
    return next(iter(found.values()))


# ---- platform tags ---------------------------------------------------------------------------------------------------

def linux_tag(data):
    """``manylinux_<x>_<y>_<cpu>`` for an ELF program: the newest ``GLIBC_x.y`` it names. A string that is not a symbol
    version could only raise the tag, which narrows where pip installs the wheel; it never claims too much."""
    if data[:4] != b"\x7fELF" or data[4] != 2 or data[5] != 1:
        raise ValueError("not a 64-bit little-endian ELF program")
    machine = struct.unpack_from("<H", data, 18)[0]
    if machine not in _ELF_MACHINES:
        raise ValueError(f"an ELF program for machine {machine}, which no wheel is built for")
    needed = {(int(a), int(b)) for a, b in re.findall(rb"GLIBC_(\d+)\.(\d+)", data)}
    if not needed:
        raise ValueError("an ELF program that names no glibc version: a statically linked checker needs its own tag")
    major, minor = max(needed)
    return f"manylinux_{major}_{minor}_{_ELF_MACHINES[machine]}"


def macos_tag(data):
    """``macosx_<major>_<minor>_<cpu>`` for a Mach-O program, from its minimum OS version (``LC_BUILD_VERSION``, or the
    older ``LC_VERSION_MIN_MACOSX``). From macOS 11 on pip matches only ``<major>_0``, so the minor is dropped there."""
    magic, cpu, _, _, ncmds = struct.unpack_from("<IiiII", data, 0)
    if magic != 0xFEEDFACF:
        raise ValueError("not a 64-bit Mach-O program")
    if cpu not in _MACHO_CPUS:
        raise ValueError(f"a Mach-O program for CPU {cpu:#x}, which no wheel is built for")
    offset, minos = 32, None
    for _ in range(ncmds):
        cmd, size = struct.unpack_from("<II", data, offset)
        if cmd == _LC_BUILD_VERSION:
            minos = struct.unpack_from("<I", data, offset + 12)[0]
        elif cmd == _LC_VERSION_MIN_MACOSX:
            minos = struct.unpack_from("<I", data, offset + 8)[0]
        offset += size
    if minos is None:
        raise ValueError("a Mach-O program that states no minimum macOS version")
    major, minor = minos >> 16, (minos >> 8) & 0xFF
    if major >= 11:
        minor = 0
    return f"macosx_{major}_{minor}_{_MACHO_CPUS[cpu]}"


def platform_tag(path):
    with open(path, "rb") as f:
        data = f.read()
    return macos_tag(data) if data[:4] == b"\xcf\xfa\xed\xfe" else linux_tag(data)


# ---- building --------------------------------------------------------------------------------------------------------

def build(package, out, carry, name, mode):
    """Builds ``package``'s wheel with ``carry`` inside it at ``<module>/<name>``, into ``out``; returns its path."""
    os.makedirs(out, exist_ok=True)
    with tempfile.TemporaryDirectory() as work:
        source = os.path.join(work, "source")
        shutil.copytree(os.path.join(ROOT, package.folder), source, ignore=shutil.ignore_patterns(
            "tests", "examples", "build", "*.egg-info", "__pycache__", ".pytest_cache", "bin", "lib"))
        target = os.path.join(source, package.module, name)
        os.makedirs(os.path.dirname(target))
        shutil.copyfile(carry, target)
        os.chmod(target, mode)
        dist = os.path.join(work, "dist")
        # the build tools at their pinned versions, checked against their hashes; without isolation pip fetches no others
        tools = os.path.join(work, "tools")
        venv.create(tools, with_pip=True)
        python = os.path.join(tools, "Scripts" if os.name == "nt" else "bin", "python")
        subprocess.run([python, "-m", "pip", "install", "--quiet", "--require-hashes", "--only-binary", ":all:", "-r", BUILD_TOOLS], check=True)
        subprocess.run([python, "-m", "pip", "wheel", "--no-deps", "--no-build-isolation", "--wheel-dir", dist, source], check=True)
        [built] = os.listdir(dist)
        return shutil.move(os.path.join(dist, built), os.path.join(out, built))


def retag(wheel, platform):
    """The pure wheel ``wheel`` as a platform wheel for ``platform``: its ``WHEEL`` file's tag and its file name changed,
    every entry (and its permissions) kept. Returns the new path; the old file is removed."""
    folder, name = os.path.split(wheel)
    distribution, version, _python, _abi, _platform = name[:-len(".whl")].split("-")
    tag = f"py3-none-{platform}"
    renamed = os.path.join(folder, f"{distribution}-{version}-{tag}.whl")
    info = f"{distribution}-{version}.dist-info/"
    with zipfile.ZipFile(wheel) as old, zipfile.ZipFile(renamed, "w", zipfile.ZIP_DEFLATED) as new:
        record, wheel_file = None, None
        for entry in old.infolist():
            data = old.read(entry)
            if entry.filename == info + "WHEEL":
                text = data.decode("utf-8")
                text = re.sub(r"^Root-Is-Purelib: .*$", "Root-Is-Purelib: false", text, flags=re.MULTILINE)
                text = re.sub(r"^Tag: .*\n?", "", text, flags=re.MULTILINE).rstrip("\n") + f"\nTag: {tag}\n"
                data, wheel_file = text.encode("utf-8"), (entry, text.encode("utf-8"))
            if entry.filename == info + "RECORD":
                record = entry
                continue
            new.writestr(entry, data)
        digest = base64.urlsafe_b64encode(hashlib.sha256(wheel_file[1]).digest()).rstrip(b"=").decode()
        lines = [line for line in old.read(record).decode("utf-8").splitlines() if line]
        lines = [f"{info}WHEEL,sha256={digest},{len(wheel_file[1])}" if line.startswith(info + "WHEEL,") else line
                 for line in lines]
        new.writestr(record, "\n".join(lines) + "\n")
    os.remove(wheel)
    return renamed


# ---- smoke test ------------------------------------------------------------------------------------------------------

_SMOKE = """
import os, sys
import invaract._checker as c
command = c.command(os.environ)
print("checker:", " ".join(command))
expected = {"native": [c.BUNDLED], "java": [c.BUNDLED_JAR]}[sys.argv[1]]
sys.exit(0 if command[-1:] == expected else "the wheel's own checker is not the one the package runs")
"""


_SMOKE_BEAM = """
import sys
from apache_beam.options.pipeline_options import PipelineOptions
from invaract_beam import InvaractOptions, runner
command = runner.checker_command(PipelineOptions([]).view_as(InvaractOptions))
print("checker:", " ".join(command))
sys.exit(0 if command[-1] == {"native": runner.BUNDLED, "java": runner.BUNDLED_JAR}[sys.argv[1]] else "the wheel's own checker is not the one the package runs")
"""

_ORDERS = """
import sys, pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"id": [1, 2], "amount": [10, 20]}), sys.argv[1])
"""

_BEAM_CONTRACT = """id: orders_report
version: 1.0.0
inputs:
- {{name: orders, location: "{root}/in/orders", format: parquet}}
outputs:
- {{name: report, location: "{root}/out/report", format: parquet}}
"""


def beam_version(root=ROOT):
    """The Beam release Python pipelines are first tested with: ``beam.python.primary`` in the adapter's list."""
    return _one(r"^beam\.python\.primary=(\S+)", _read(os.path.join(
        root, "beam-adapter", "src", "main", "resources", "supported-beam-versions.properties")), "beam.python.primary")


def _installed(work, which_checker, expect, *requirements):
    """A new virtual environment in ``work`` with ``requirements`` installed, whose package must run the checker its wheel carries
    (``which_checker``, a program given ``expect``): its Python, and an environment that names no checker and no other package."""
    folder = os.path.join(work, "venv")
    venv.create(folder, with_pip=True)
    python = os.path.join(folder, "Scripts" if os.name == "nt" else "bin", "python")
    subprocess.run([python, "-m", "pip", "install", "--quiet", *requirements], check=True)
    environ = {k: v for k, v in os.environ.items() if not k.startswith("INVARACT_") and k != "PYTHONPATH"}
    subprocess.run([python, "-c", which_checker, expect], check=True, env=environ, cwd=work)
    return python, environ


def smoke_beam(wheel, expect, extras):
    """Installs ``wheel`` (with ``extras``) beside Beam in a new virtual environment and, naming no checker, runs the example pipeline: checked by
    the checker the wheel carries (``expect``), written by Beam's own runner when it keeps to its contract, and refused,
    writing nothing, when it does not."""
    tests = os.path.join(ROOT, PACKAGES["invaract-beam"].folder, "tests")
    with tempfile.TemporaryDirectory() as work:
        python, environ = _installed(work, _SMOKE_BEAM, expect, wheel, f"apache-beam=={beam_version()}", *extras)
        orders = os.path.join(work, "in", "orders")
        os.makedirs(orders)
        subprocess.run([python, "-c", _ORDERS, os.path.join(orders, "a.parquet")], check=True, env=environ, cwd=work)
        contract = os.path.join(work, "contract.yaml")
        with open(contract, "w", encoding="utf-8") as f:
            f.write(_BEAM_CONTRACT.format(root=work.replace(os.sep, "/")))
        job = [python, os.path.join(tests, "example_job.py"), f"--root={work}", "--runner=invaract_beam.InvaractRunner",
               f"--invaract_contract={contract}"]
        subprocess.run(job, check=True, env=environ, cwd=work)
        if not [f for f in os.listdir(os.path.join(work, "out")) if f.startswith("report")]:
            raise SystemExit("the example pipeline kept to its contract and wrote nothing")
        refused = subprocess.run([*job, "--output=out/elsewhere"], env=environ, cwd=work, stderr=subprocess.PIPE, text=True)
        written = [f for f in os.listdir(os.path.join(work, "out")) if f.startswith("elsewhere")]
        if refused.returncode == 0 or written or "OUTPUT_LOCATION_MISMATCH" not in refused.stderr:
            raise SystemExit(f"a pipeline breaking its contract was not refused (exit status {refused.returncode}):\n{refused.stderr[-2000:]}")
    print(f"{os.path.basename(wheel)}: installs, finds its checker, runs a pipeline that keeps to its contract and refuses one that does not")


def smoke(wheel, expect, extras):
    """Installs ``wheel`` (with ``extras``) in a new virtual environment and, with no ``INVARACT_CHECKER``, runs the example
    job: it must run the checker the wheel carries (``expect``: ``native`` or ``java``), publish both outputs, and refuse a
    broken report."""
    with tempfile.TemporaryDirectory() as work:
        python, environ = _installed(work, _SMOKE, expect, wheel, *extras)
        # the start-up hook: idle unless the platform asks for Invaract, and attached before the job's code when it does
        attached = "import sys; print('invaract' in sys.modules)"
        for asked, expected in (({}, "False"), ({"INVARACT_STRICT": "report"}, "True")):
            said = subprocess.run([python, "-c", attached], check=True, env={**environ, **asked}, cwd=work, capture_output=True, text=True)
            if said.stdout.strip() != expected:
                raise SystemExit(f"the start-up hook did not {'stay idle' if expected == 'False' else 'attach'} ({asked}): {said.stdout}{said.stderr}")
        job = os.path.join(work, "orders_job")
        shutil.copytree(os.path.join(ROOT, INVARACT.folder, "examples", "orders_job"), job)
        subprocess.run([python, "main.py"], check=True, env=environ, cwd=job)
        for output in ("report", "audit"):
            if not os.listdir(os.path.join(job, "data", "out", output)):
                raise SystemExit(f"the example job published nothing to data/out/{output}")
        shutil.rmtree(os.path.join(job, "data", "out"))
        contract = os.path.join(job, "contract.yaml")
        with open(contract, encoding="utf-8") as f:
            text = f.read()
        broken = re.sub(r"(name: total,\s+type: )long", r"\1string", text)
        if broken == text:
            raise SystemExit("the smoke test's contract change no longer applies to examples/orders_job/contract.yaml")
        with open(contract, "w", encoding="utf-8") as f:
            f.write(broken)
        refused = subprocess.run([python, "main.py"], env=environ, cwd=job)
        if refused.returncode != 1 or os.path.exists(os.path.join(job, "data", "out", "report")):
            raise SystemExit(f"a report breaking the contract was not refused (exit status {refused.returncode})")
    print(f"{os.path.basename(wheel)}: installs, finds its checker, publishes a passing run and refuses a failing one")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--package", choices=sorted(PACKAGES), default="invaract")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("version")
    native = commands.add_parser("native")
    native.add_argument("--checker", required=True)
    native.add_argument("--out", required=True)
    java = commands.add_parser("java")
    java.add_argument("--jar", required=True)
    java.add_argument("--out", required=True)
    check = commands.add_parser("smoke")
    check.add_argument("--wheel", required=True)
    check.add_argument("--expect", required=True, choices=("native", "java"))
    check.add_argument("--extra", action="append", default=[])
    args = parser.parse_args(argv)
    package = PACKAGES[args.package]

    if args.command == "version":
        print(release_version(package=package))
    elif args.command == "native":
        release_version(package=package)
        tag = platform_tag(args.checker)
        print(retag(build(package, args.out, args.checker, os.path.join("bin", package.checker), 0o755), tag))
    elif args.command == "java":
        release_version(package=package)
        print(build(package, args.out, args.jar, os.path.join("lib", package.checker + ".jar"), 0o644))
    else:
        {"invaract": smoke, "invaract-beam": smoke_beam}[args.package](os.path.abspath(args.wheel), args.expect, args.extra)


if __name__ == "__main__":
    main()
