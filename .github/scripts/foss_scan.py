#!/usr/bin/env python3
"""FOSS scan: every open-source component an sbt module uses, checked against the OSV vulnerability database.

Run through dev/foss-scan (which installs the pinned OSV-Scanner); CI runs the same thing (.github/workflows/foss-scan.yml).
docs/CVE_REMEDIATION.md, section 9, describes the report and the baseline for the people who act on them.

What is scanned - the coverage, which the scan checks and reports on rather than assumes:

  1. Every module sbt resolves for the build, in every configuration (compile, runtime, provided, test, the compiler),
     after dependencyOverrides and evictions: the exact versions the build uses, read from sbt's own `updateFull` with
     the modules that pull each one in. The module's own dependency list, not a guess from build files.
  2. Every jar among them, opened: a library bundled or shaded inside another jar (Hadoop's client runtime, Iceberg's
     and ClickHouse's Spark runtimes, Spark's own Jetty) is a copy no dependency list shows, and no version override reaches.
  3. The sbt plugins of the module's build (project/), which run on CI and developers' machines.
  4. With --shipped-jar, the module's assembled jar: every class in it must come from a component scanned above (its own
     com/invaract classes aside), so nothing the published jar carries is missed. The assembly drops META-INF, so the jar
     cannot be scanned by its own metadata.
  5. A canary: a known-vulnerable component (log4j-core 2.14.1) must come back with Log4Shell, or the scanner or the
     database is not working and an empty result would mean nothing.

Each finding is one advisory against one component (a resolved one, or a copy found inside a jar), with its severity,
where the component reaches (shipped in the published jar, provided by the user's Spark, test-only, build tools), how
it gets in, the first release that fixes it and how to apply that fix in this build.

The baseline (<module>/foss-baseline.txt) lists every finding the project knows of, each with its disposition. A finding
not in it is new; an entry no longer found is stale. Both fail the scan, except on a pull request that changes no build
file of the module or of a module it is built from: its dependencies are the base branch's, so a new finding there is an
advisory published since, not something the pull request added, and is reported as a warning. --update-baseline
rewrites the baseline from the scan, keeping each known entry's disposition and adding new ones as `untriaged`.

Python standard library only.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import shutil
import subprocess
import sys
import zipfile
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Optional

# ---------------------------------------------------------------------------------------------------------------------
# Collecting what sbt resolved
# ---------------------------------------------------------------------------------------------------------------------

DUMP_FILE = "foss-dependencies.tsv"
DUMP_TASK = "fossDumpDependencies"

# One `set` command (sbt reads one per argument), defining a task that writes every module of every configuration of
# updateFull - the update report with each module's callers, which plain `update` leaves empty under Coursier - as
# tab-separated lines: configuration, organization, name, revision, evicted, artifacts (classifier=path|...), callers
# (organization:name:revision,...). It is defined on the command line so that no module's build has to carry it.
# jars a build lists by path (sbt's unmanagedJars): the dump gives them this group. One inside the repository is another
# module's output, scanned as that module; one outside it cannot be scanned, and fails the scan.
UNMANAGED_GROUP = "unmanaged"

DUMP_SETTING = (
    'set TaskKey[Unit]("' + DUMP_TASK + '") := { '
    'val out = target.value / "' + DUMP_FILE + '"; '
    "val lines = for { c <- updateFull.value.configurations; m <- c.modules } yield Seq("
    "c.configuration.name, m.module.organization, m.module.name, m.module.revision, m.evicted.toString, "
    'm.artifacts.map(a => a._1.classifier.getOrElse("") + "=" + a._2.getPath).mkString("|"), '
    'm.callers.map(x => x.caller.organization + ":" + x.caller.name + ":" + x.caller.revision).mkString(",")'
    ').mkString("\\t"); '
    # jars a build lists by path (unmanagedJars): not resolved from a repository, so they carry no coordinates
    'val own = for { a <- (Compile / unmanagedJars).value } yield Seq("compile", "' + UNMANAGED_GROUP + '", '
    'a.data.getName, "0", "false", "=" + a.data.getPath, "").mkString("\\t"); '
    "IO.writeLines(out, (lines ++ own).toSeq) }"
)

# The project's own modules: scanned as source elsewhere (they are this repository), not as open-source components.
OWN_GROUP = "com.invaract"
OWN_CLASS_PREFIX = "com/invaract/"

SHIPPED, PROVIDED, TEST, BUILD = "shipped", "provided", "test", "build"
REACHES = [SHIPPED, PROVIDED, TEST, BUILD]
ENGINE = "Spark"  # what `provided` components come from; modules.json's "engine" for the module being scanned
REACH_LABEL = {
    SHIPPED: "Shipped",
    PROVIDED: "Provided by Spark",
    TEST: "Test only",
    BUILD: "Build tools",
}
REACH_MEANING = {
    SHIPPED: "inside the published jar and its POM: every user gets it",
    PROVIDED: "on the compile classpath as `provided`: users run whatever their own Spark installation ships",
    TEST: "test classpath only: CI and developers' machines, never users",
    BUILD: "build tooling (sbt plugins, the compiler): CI and developers' machines, never users",
}


def set_engine(name: str) -> None:
    """Words the `provided` reach with the engine whose libraries those are (Spark, Beam, ...)."""
    global ENGINE
    ENGINE = name
    REACH_LABEL[PROVIDED] = f"Provided by {name}"
    REACH_MEANING[PROVIDED] = (f"on the compile classpath as `provided`: users run whatever their own {name} "
                               f"installation ships")
    REACH_SHORT[PROVIDED] = f"from {name}"


def module_engine(root: Path, module: str) -> str:
    """The engine a module's `provided` libraries come from: its "engine" in modules.json, Spark when it names none."""
    for m in json.loads((root / "modules.json").read_text())["modules"]:
        if m["name"] == module:
            return m.get("engine", "Spark")
    raise ScanError(f"{module} is not in modules.json")


# A module in modules.json with "spark4" is also built for the next Spark, whose libraries are others: scanned a second time, under
# this name after the module's (`spark-adapter@spark4`), with a baseline and a report of its own.
SPARK4 = "@spark4"


class Target:
    """What is scanned: a module, or a module's Spark 4 build."""

    def __init__(self, root: Path, name: str):
        self.name = name
        self.spark4 = name.endswith(SPARK4)
        self.module = name[: -len(SPARK4)] if self.spark4 else name
        self.module_dir = root / self.module
        suffix = "-spark4" if self.spark4 else ""
        self.baseline = self.module_dir / f"foss-baseline{suffix}.txt"
        self.out = self.module_dir / "target" / f"foss{suffix}"

    def spark_version(self) -> str:
        """The Spark version the Spark 4 build is built with."""
        properties = self.module_dir / "src" / "main" / "resources" / "supported-versions.properties"
        for line in properties.read_text().splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "spark4.spark.primary":
                return value.strip()
        raise ScanError(f"{properties} has no spark4.spark.primary")

    def sbt(self) -> tuple[dict, Path]:
        """The environment that makes sbt build this, and where that build writes."""
        if not self.spark4:
            return {}, self.module_dir / "target"
        version = self.spark_version()
        line = ".".join(version.split(".")[:2])
        return {"INVARACT_TEST_SPARK_VERSION": version}, self.module_dir / "target" / f"spark-{line}"


def run_sbt_dump(target: Target, sbt: str = "sbt") -> tuple[Path, Path]:
    """Writes the main build's and the plugin build's dumps in one sbt run; returns their paths."""
    module_dir = target.module_dir
    env, built = target.sbt()
    cmd = [sbt, "-batch", DUMP_SETTING, DUMP_TASK, "reload plugins", DUMP_SETTING, DUMP_TASK]
    result = subprocess.run(cmd, cwd=module_dir, env={**os.environ, **env})
    if result.returncode != 0:
        raise ScanError(f"sbt could not resolve {target.name}'s dependencies (exit {result.returncode})")
    main, meta = built / DUMP_FILE, module_dir / "project" / "target" / DUMP_FILE
    for p in (main, meta):
        if not p.is_file():
            raise ScanError(f"sbt finished but wrote no {p}")
    return main, meta


class ScanError(Exception):
    """The scan could not run, or its coverage checks failed: the result cannot be trusted."""


@dataclass
class Component:
    group: str
    artifact: str
    version: str
    configs: set = field(default_factory=set)
    jars: list = field(default_factory=list)  # paths of the jar files sbt resolved (classifiers included)
    callers_by_config: dict = field(default_factory=dict)  # config -> set of "group:artifact"
    meta: bool = False  # from the plugin build (project/)
    bundled: bool = False  # `provided`, but copied into the module's assembled jar, so every user of that jar gets it

    @property
    def name(self) -> str:
        return f"{self.group}:{self.artifact}"

    @property
    def coord(self) -> str:
        return f"{self.name}@{self.version}"

    @property
    def purl(self) -> str:
        return f"pkg:maven/{self.group}/{self.artifact}@{self.version}"

    @property
    def reach(self) -> str:
        base = reach_of(self.configs, self.meta)
        return SHIPPED if self.bundled and base == PROVIDED else base

    def callers(self, configs: Optional[Iterable[str]] = None) -> set:
        keys = self.callers_by_config.keys() if configs is None else configs
        out = set()
        for c in keys:
            out |= self.callers_by_config.get(c, set())
        return out


def reach_of(configs: set, meta: bool) -> str:
    """Where a component reaches, from the configurations sbt resolved it in; the widest reach wins."""
    if meta:
        return BUILD
    if configs & {"compile", "runtime"}:
        return SHIPPED
    if configs & {"provided", "optional"}:
        return PROVIDED
    if configs & {"test"}:
        return TEST
    return BUILD  # scala-tool (the compiler) and plugin configurations


def configs_for_reach(reach: str) -> set:
    return {
        SHIPPED: {"compile", "runtime"},
        PROVIDED: {"provided", "optional"},
        TEST: {"test"},
    }.get(reach, set())


def parse_dump(text: str, meta: bool = False) -> dict:
    """The dump's lines -> {group:artifact@version: Component}, evicted modules left out."""
    comps: dict = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        f = line.split("\t")
        if len(f) < 7:
            f += [""] * (7 - len(f))
        config, group, artifact, version, evicted, artifacts, callers = f[:7]
        if evicted == "true" or not (group and artifact and version):
            continue
        key = f"{group}:{artifact}@{version}"
        c = comps.setdefault(key, Component(group, artifact, version, meta=meta))
        c.configs.add(config)
        for a in filter(None, artifacts.split("|")):
            path = a.split("=", 1)[1] if "=" in a else a
            if path.endswith(".jar") and path not in c.jars:
                c.jars.append(path)
        callers_set = c.callers_by_config.setdefault(config, set())
        for caller in filter(None, callers.split(",")):
            parts = caller.split(":")
            callers_set.add(":".join(parts[:2]))
    return comps


def merge_components(main: dict, meta: dict) -> dict:
    """The main build's components and the plugin build's; one also in the main build keeps the main build's reach."""
    out = dict(main)
    for key, c in meta.items():
        if key in out:
            continue
        out[key] = c
    return out


def open_source(comps: dict) -> list:
    return sorted((c for c in comps.values() if c.group not in (OWN_GROUP, UNMANAGED_GROUP)), key=lambda c: c.coord)


def unmanaged_jars(comps: dict, root: Path, module_dir: Path) -> tuple:
    """The jars the build lists by path (relative to the module's directory, as sbt reports them): (those inside the
    repository, which are another module's output, and the problems for those outside it, which no scan reaches).
    Each one's path is made absolute."""
    inside, problems = [], []
    for c in comps.values():
        if c.group != UNMANAGED_GROUP or c.meta:
            continue
        c.jars = [str((module_dir / j).resolve()) for j in c.jars]
        for j in c.jars:
            try:
                Path(j).relative_to(root)
                inside.append(c)
            except ValueError:
                problems.append(f"{c.artifact} is a jar listed by path from outside the repository ({j}), so its "
                                f"libraries cannot be scanned")
    return inside, problems


def path_to(comp: Component, comps: dict) -> list:
    """The shortest chain of modules from the build's root to `comp` (group:artifact names), through the callers
    recorded in the configurations of its reach (all of them when none match)."""
    by_name: dict = {}
    for c in comps.values():
        if c.meta == comp.meta:
            by_name.setdefault(c.name, c)
    configs = configs_for_reach(comp.reach)

    def parents(c: Component) -> set:
        scoped = c.callers(configs & set(c.callers_by_config)) if configs else set()
        return scoped or c.callers()

    start = comp.name
    seen = {start: None}
    queue = deque([start])
    while queue:
        name = queue.popleft()
        node = by_name.get(name)
        ps = sorted(parents(node)) if node is not None else []
        if node is None or not ps:
            chain = []
            while name is not None:
                chain.append(name)
                name = seen[name]
            return chain
        for p in ps:
            if p not in seen:
                seen[p] = name
                queue.append(p)
    return [start]


# ---------------------------------------------------------------------------------------------------------------------
# Maven versions
# ---------------------------------------------------------------------------------------------------------------------

_QUALIFIER_RANK = {
    "alpha": 0, "a": 0, "beta": 1, "b": 1, "milestone": 2, "m": 2, "rc": 3, "cr": 3, "snapshot": 4,
    "ga": 5, "final": 5, "release": 5, "sp": 6,
}
_RELEASE = 5
_UNKNOWN = 7


def _tokens(v: str) -> list:
    return re.findall(r"\d+|[a-z]+", v.lower())


def _qualifier(tok: str) -> tuple:
    rank = _QUALIFIER_RANK.get(tok, _UNKNOWN)
    return (rank, tok if rank == _UNKNOWN else "")


def _cmp(a, b) -> int:
    return (a > b) - (a < b)


def _cmp_token(x: Optional[str], y: Optional[str]) -> int:
    if x is None and y is None:
        return 0
    if x is None:
        return -_cmp_token(y, None)
    if x.isdigit():
        if y is None:
            return 1 if int(x) > 0 else 0
        if y.isdigit():
            return _cmp(int(x), int(y))
        return 1  # a number sorts after any qualifier: 1.0.1 > 1.0-rc1
    if y is None:
        return _cmp(_qualifier(x), (_RELEASE, ""))
    if y.isdigit():
        return -1
    return _cmp(_qualifier(x), _qualifier(y))


def compare_versions(a: str, b: str) -> int:
    """Maven's ordering, closely enough to pick fixed releases: numbers numerically, alpha < beta < milestone < rc <
    snapshot < release < sp < any other qualifier, a missing part equal to 0 or to a release."""
    ta, tb = _tokens(a), _tokens(b)
    for i in range(max(len(ta), len(tb))):
        c = _cmp_token(ta[i] if i < len(ta) else None, tb[i] if i < len(tb) else None)
        if c:
            return c
    return 0


class Version:
    def __init__(self, v: str):
        self.v = v

    def __lt__(self, other: "Version") -> bool:
        return compare_versions(self.v, other.v) < 0


def fixed_versions(record: dict, package: str, version: str) -> tuple:
    """(the first release that fixes `version`, every fixed release above it), from an OSV record's affected ranges.
    The first is None when the range `version` falls in has no fix (open, or ending in last_affected)."""
    intervals = []  # (introduced, end, kind) with kind "fixed", "last" or None (open)
    for affected in record.get("affected", []):
        if affected.get("package", {}).get("name") != package:
            continue
        for rng in affected.get("ranges", []):
            if rng.get("type") not in ("ECOSYSTEM", "SEMVER"):
                continue
            start = None
            for ev in rng.get("events", []):
                if "introduced" in ev:
                    if start is not None:
                        intervals.append((start, None, None))
                    start = ev["introduced"]
                elif "fixed" in ev and start is not None:
                    intervals.append((start, ev["fixed"], "fixed"))
                    start = None
                elif "last_affected" in ev and start is not None:
                    intervals.append((start, ev["last_affected"], "last"))
                    start = None
            if start is not None:
                intervals.append((start, None, None))

    def contains(iv) -> bool:
        start, end, kind = iv
        if start != "0" and compare_versions(version, start) < 0:
            return False
        if kind == "fixed":
            return compare_versions(version, end) < 0
        if kind == "last":
            return compare_versions(version, end) <= 0
        return True

    fixes = sorted({end for _, end, kind in intervals if kind == "fixed" and compare_versions(end, version) > 0}, key=Version)
    containing = [iv for iv in intervals if contains(iv)]
    if containing:
        firsts = [end for _, end, kind in containing if kind == "fixed"]
        first = min(firsts, key=Version) if firsts and len(firsts) == len(containing) else None
    else:
        first = fixes[0] if fixes else None
    return first, fixes


def same_flavour(fix: str, current: str) -> str:
    """A fixed release in the flavour the build uses: Guava's advisories name `-android` releases, and the JVM builds
    here use `-jre` (Guava before 22.0, which had no flavours, is replaced by the `-jre` one)."""
    m_fix = re.search(r"-(jre|android)$", fix)
    if not m_fix:
        return fix
    m_cur = re.search(r"-(jre|android)$", current)
    wanted = m_cur.group(1) if m_cur else "jre"
    return fix if m_fix.group(1) == wanted else fix[: m_fix.start()] + "-" + wanted


# ---------------------------------------------------------------------------------------------------------------------
# Severity
# ---------------------------------------------------------------------------------------------------------------------

SEVERITIES = ["Critical", "High", "Medium", "Low", "Unknown"]
_GHSA_SEVERITY = {"CRITICAL": "Critical", "HIGH": "High", "MODERATE": "Medium", "MEDIUM": "Medium", "LOW": "Low"}


def severity_of(record: dict, cvss: str) -> str:
    """The advisory's own rating (GitHub's, the one Dependabot shows), else the CVSS score's band."""
    label = _GHSA_SEVERITY.get(str(record.get("database_specific", {}).get("severity", "")).upper())
    if label:
        return label
    try:
        score = float(cvss)
    except (TypeError, ValueError):
        return "Unknown"
    if score >= 9.0:
        return "Critical"
    if score >= 7.0:
        return "High"
    if score >= 4.0:
        return "Medium"
    if score > 0.0:
        return "Low"
    return "Unknown"


# ---------------------------------------------------------------------------------------------------------------------
# Findings
# ---------------------------------------------------------------------------------------------------------------------


@dataclass
class Finding:
    advisory: str  # the GHSA id when there is one
    aliases: list
    summary: str
    details: str
    severity: str
    cvss: str
    cwes: list
    package: str  # group:artifact
    version: str
    reach: str
    container: Optional[str]  # group:artifact@version of the jar it was found inside, None for a resolved component
    path: list
    first_fix: Optional[str]
    fixes: list
    advice: str = ""
    status: str = "new"  # new | known
    disposition: str = ""
    manifest: str = ""  # package_scan.py: the package list it came from, a directory of the repository

    @property
    def where(self) -> str:
        if self.manifest:
            return f"from:{self.manifest}"
        return f"in:{self.container}" if self.container else "resolved"

    @property
    def key(self) -> str:
        return f"{self.advisory} {self.package}@{self.version} {self.where}"

    def to_json(self) -> dict:
        d = dict(self.__dict__)
        d["key"] = self.key
        d["reachLabel"] = REACH_LABEL[self.reach]
        return d


def pick_advisory_id(ids: list) -> str:
    ghsa = sorted(i for i in ids if i.startswith("GHSA-"))
    return ghsa[0] if ghsa else sorted(ids)[0]


def findings_from_osv(osv: dict, owner_of: callable, comps: dict) -> list:
    """OSV-Scanner's JSON -> findings. `owner_of(source_path, package_name, version)` returns (Component, container)
    for a package: the resolved component it is, with container None, or the component whose jar it was found in, with
    that component's coordinate; None to skip the package (a jar's own identity)."""
    out = []
    for result in osv.get("results", []):
        source = result.get("source", {}).get("path", "")
        for pkg in result.get("packages", []):
            vulns = pkg.get("vulnerabilities") or []
            if not vulns:
                continue
            name, version = pkg["package"]["name"], pkg["package"]["version"]
            owned = owner_of(source, name, version)
            if owned is None:
                continue
            owner, container = owned
            records = {v["id"]: v for v in vulns}
            for group in pkg.get("groups", []):
                ids = group.get("ids", [])
                advisory = pick_advisory_id(ids)
                record = records.get(advisory) or next((records[i] for i in ids if i in records), {})
                aliases = sorted(set(group.get("aliases", [])) - {advisory})
                first, fixes = fixed_versions(record, name, version)
                out.append(Finding(
                    advisory=advisory,
                    aliases=aliases,
                    summary=(record.get("summary") or "").strip() or "(no summary)",
                    details=(record.get("details") or "").strip(),
                    severity=severity_of(record, group.get("max_severity", "")),
                    cvss=str(group.get("max_severity", "") or ""),
                    cwes=list(record.get("database_specific", {}).get("cwe_ids", [])),
                    package=name,
                    version=version,
                    reach=owner.reach,
                    container=container,
                    path=path_to(owner, comps),
                    first_fix=same_flavour(first, version) if first else None,
                    fixes=[same_flavour(f, version) for f in fixes],
                ))
    return out


# ---------------------------------------------------------------------------------------------------------------------
# How to fix
# ---------------------------------------------------------------------------------------------------------------------


@dataclass
class Declaration:
    path: str
    line: int
    kind: str  # libraryDependencies | dependencyOverrides | addSbtPlugin | other


_SECTION = re.compile(r"\b(libraryDependencies|dependencyOverrides|excludeDependencies|addSbtPlugin)\b")


def find_declarations(files: dict, group: str, artifact: str) -> list:
    """Where a build file names group % artifact (or %% artifact without its Scala suffix): {path: text} -> list."""
    base = re.sub(r"_2\.1[0-9]$|_3$", "", artifact)
    pattern = re.compile(r'"' + re.escape(group) + r'"\s*%%?\s*"(' + re.escape(artifact) + "|" + re.escape(base) + r')"')
    out = []
    for path, text in sorted(files.items()):
        section = "other"
        for n, line in enumerate(text.splitlines(), 1):
            code = line.split("//", 1)[0]
            m = _SECTION.search(code)
            if m:
                section = m.group(1)
            if pattern.search(code):
                out.append(Declaration(path, n, section))
    return out


def advise(f: Finding, decls: list, module: str, top: Optional[Declaration] = None) -> str:
    """What to change, in this build, to fix the finding (or why it cannot be fixed here). `decls` are the build's
    declarations of the finding's own package; `top`, of the dependency the module declares that brings it in."""
    fix = f.first_fix
    top_at = f" (declared at `{top.path}:{top.line}`)" if top else ""
    target = f"`{fix}` or later" if fix else None
    other = [v for v in f.fixes if v != fix]
    also = f" (fixed releases: {', '.join(other[:6])})" if fix and other else ""
    if not fix and f.fixes:
        also = f" Releases with a fix: {', '.join(f.fixes[:6])} - none in the line this version is on."
    if f.container:
        container = f.container.split("@")[0]
        if not fix and not f.fixes:
            return (f"`{f.package}` is bundled inside `{f.container}`, and no fixed release of it is published yet. "
                    f"Record the risk in the baseline, with why it is acceptable, or drop `{container}`.")
        top_name = f.path[1] if len(f.path) > 2 else None
        via = (f", or the dependency that brings `{container}` in, `{top_name}`{top_at},") if top_name and top_name != container else (top_at and f"{top_at}")
        how = (f"`{f.package}` is bundled (shaded) inside `{f.container}`, so no version override can replace it: "
               f"upgrade `{container}`{via} to a release that bundles `{f.package}` {target or 'with a fix'}{also}")
        if f.reach == PROVIDED:
            how += f", which here means a {ENGINE} release that ships one"
        return how + ". Until then, record it in the baseline with why it is acceptable."
    if not fix:
        if f.fixes:
            return (f"No release in `{f.version}`'s line fixes it.{also} Moving to one of those is a major upgrade: "
                    f"check what depends on `{f.package}` first (docs/CVE_REMEDIATION.md, section 5), or record the "
                    f"risk in the baseline with why it is acceptable.")
        return (f"No fixed release of `{f.package}` is published yet. Remove the dependency if it is not needed, "
                f"or record the risk in the baseline with why it is acceptable, and re-check when a fix ships.")
    group, artifact = f.package.split(":", 1)
    override = next((d for d in decls if d.kind == "dependencyOverrides"), None)
    direct = next((d for d in decls if d.kind in ("libraryDependencies", "addSbtPlugin")), None)
    line = f'`"{group}" % "{artifact}" % "{fix}"`'
    if f.reach == PROVIDED:
        note = (f" It comes with {ENGINE} (`provided`), so users get whatever their {ENGINE} installation ships: this "
                f"only changes what the tests run against. The real fix is a {ENGINE} release with the fixed version, "
                f"and raising the supported {ENGINE} version to it.")
    else:
        note = ""
    if override:
        return f"Raise the existing pin at `{override.path}:{override.line}` (dependencyOverrides) to {target}{also}.{note}"
    if direct and len(f.path) <= 2:
        return f"Bump it where it is declared, `{direct.path}:{direct.line}`, to {target}{also}.{note}"
    via = " → ".join(f.path[1:-1]) if len(f.path) > 2 else None
    where = f"a `.sbt` file in `{module}/project/` (the plugin build)" if f.reach == BUILD else f"`{module}/build.sbt`"
    brought = f" It comes in through {via}{top_at}." if via else ""
    return (f"Add {line} to dependencyOverrides in {where}, or upgrade the dependency that brings it in to a release "
            f"that already uses {target}{also}.{brought}{note} Run the module's tests: an override can break the "
            f"library that asked for the older version (docs/CVE_REMEDIATION.md, section 5).")


def build_files(module_dir: Path) -> dict:
    files = {}
    for p in [module_dir / "build.sbt", *sorted((module_dir / "project").glob("*.sbt"))]:
        if p.is_file():
            files[str(p.relative_to(module_dir.parent))] = p.read_text()
    return files


# ---------------------------------------------------------------------------------------------------------------------
# Fix plan: the findings as the changes that clear them
# ---------------------------------------------------------------------------------------------------------------------


@dataclass
class Action:
    subject: str  # group:artifact@version to upgrade: the vulnerable component, or the jar that bundles it
    reach: str
    target: Optional[str]  # the lowest release clearing every fixable advisory, for a resolved component
    findings: list
    needs: dict  # for a bundling jar: bundled package@version -> the version it needs (None: no fix)

    @property
    def severity(self) -> str:
        return min((f.severity for f in self.findings), key=SEVERITIES.index)

    @property
    def unfixable(self) -> list:
        return [f for f in self.findings if not f.first_fix]

    def unfixed(self, copy: str) -> int:
        """For a bundled copy (package@version), how many of its advisories have no fix in its line."""
        return sum(1 for f in self.findings if f"{f.package}@{f.version}" == copy and not f.first_fix)

    def need_text(self, copy: str) -> str:
        v, missing = self.needs[copy], self.unfixed(copy)
        if v is None:
            return "no fix published"
        return v + (f" ({plural(missing, 'advisory', 'advisories')} with no fix)" if missing else "")

    def describe(self) -> str:
        name, _, version = self.subject.rpartition("@")
        if self.needs:
            parts = [f"`{p}` to {self.need_text(p)}" for p in sorted(self.needs)]
            return f"Upgrade `{name}` (now {version}) to a release that bundles " + ", ".join(parts)
        if self.target:
            return f"Upgrade `{name}` from {version} to {self.target} or later"
        return f"`{name}` {version}: no fixed release in this line"

    def to_json(self) -> dict:
        return {"subject": self.subject, "reach": self.reach, "severity": self.severity, "target": self.target,
                "needs": self.needs, "action": self.describe(), "advisories": [f.key for f in self.findings]}


def fix_plan(findings: list) -> list:
    """One action per component to upgrade: per resolved vulnerable component, the highest of its advisories' first
    fixes; per jar that bundles vulnerable copies, what each copy needs."""
    groups: dict = {}
    for f in findings:
        subject = f.container or f"{f.package}@{f.version}"
        groups.setdefault((subject, f.reach), []).append(f)
    actions = []
    for (subject, reach), fs in groups.items():
        fixes = [f.first_fix for f in fs if f.first_fix]
        if any(f.container for f in fs):
            by_copy: dict = {}
            for f in fs:
                by_copy.setdefault(f"{f.package}@{f.version}", []).append(f.first_fix)
            # a copy needs the highest of its advisories' first fixes (None when none has one); Action.unfixed counts
            # the advisories without
            needs = {k: (max(fixed, key=Version) if (fixed := [x for x in v if x]) else None) for k, v in by_copy.items()}
            actions.append(Action(subject, reach, None, fs, needs))
        else:
            target = max(fixes, key=Version) if fixes else None
            actions.append(Action(subject, reach, target, fs, {}))
    return sorted(actions, key=lambda a: (SEVERITIES.index(a.severity), REACHES.index(a.reach), -len(a.findings), a.subject))


# ---------------------------------------------------------------------------------------------------------------------
# Baseline and gate
# ---------------------------------------------------------------------------------------------------------------------

BASELINE_HEADER = """# FOSS scan baseline for {module} (dev/foss-scan; docs/CVE_REMEDIATION.md, section 9).
#
# Every known finding, one per line: <advisory> <package>@<version> <where> | <disposition>
#   where:       `resolved` (a dependency sbt resolves) or `in:<group:artifact@version>` (bundled inside that jar)
#   disposition: `untriaged`, or `accepted: <why the risk is acceptable, and what would end it>`,
#                or `fixing: <the change under way>`
#
# The scan fails on a finding missing here (new) and on an entry it no longer finds (stale: remove it).
# `dev/foss-scan {module} --update-baseline` rewrites this file from a scan, keeping every disposition.
"""


def parse_baseline(text: str) -> dict:
    """{key: disposition}; key is "<advisory> <package>@<version> <where>"."""
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, _, disposition = line.partition("|")
        key = " ".join(key.split())
        if len(key.split(" ")) != 3:
            raise ScanError(f"baseline line is not '<advisory> <package>@<version> <where> | <disposition>': {line}")
        out[key] = disposition.strip() or "untriaged"
    return out


def render_baseline(module: str, findings: list, old: dict) -> str:
    keys = sorted({f.key for f in findings})
    lines = [BASELINE_HEADER.format(module=module)]
    for k in keys:
        lines.append(f"{k} | {old.get(k, 'untriaged')}")
    return "\n".join(lines) + "\n"


def apply_baseline(findings: list, baseline: dict) -> list:
    """Marks each finding new or known; returns the stale baseline keys (entries no finding matches)."""
    found = set()
    for f in findings:
        if f.key in baseline:
            f.status, f.disposition = "known", baseline[f.key]
            found.add(f.key)
        else:
            f.status, f.disposition = "new", ""
    return sorted(set(baseline) - found)


def modules_built_from(root: Path, module: str) -> list:
    """The module and every module listed before it in modules.json, which is in dependency order: a superset of what
    the module is built from."""
    data = json.loads((root / "modules.json").read_text())
    names = [m["name"] for m in data["modules"]]
    if module not in names:
        raise ScanError(f"{module} is not in modules.json")
    return names[: names.index(module) + 1]


def dependency_files_changed(root: Path, base: str, modules: list, module: str, spark4: bool = False) -> list:
    """Files, changed since `base`, that can change what the module resolves: the build definitions of it and of the
    modules it is built from, and its baseline."""
    paths = []
    for m in modules:
        paths += [f"{m}/build.sbt", f"{m}/project"]
    paths.append(str(Target(root, module + (SPARK4 if spark4 else "")).baseline.relative_to(root)))
    if spark4:
        paths.append(f"{module}/src/main/resources/supported-versions.properties")  # names the Spark version
    r = subprocess.run(["git", "diff", "--name-only", base, "HEAD", "--", *paths], cwd=root, capture_output=True, text=True)
    if r.returncode != 0:
        raise ScanError(f"git diff against {base} failed: {r.stderr.strip()}")
    return [l for l in r.stdout.splitlines() if l.strip() and not l.strip().startswith(f"{module}/project/target")]


# What changes how every module is scanned: the scan's own files and the shared steps it runs
TOOLING_PATHS = ["dev/foss-scan", ".github/scripts/foss_scan.py", ".github/workflows/foss-scan.yml", ".github/actions"]


def plan_modules(root: Path, base: Optional[str] = None) -> list:
    """The modules to scan, in modules.json's order, each with its Spark 4 build after it if it has one. With a base commit (a pull request's, or a push's previous head),
    only those whose resolved dependencies can have changed since it (dependency_files_changed), or all of them when the
    scan itself changed; without one (the daily run, a manual run), all of them. When the base cannot be diffed (a
    branch's first push has none), all of them: a scan too many is cheaper than one missed."""
    names = [name for m in json.loads((root / "modules.json").read_text())["modules"]
             for name in [m["name"], *([m["name"] + SPARK4] if m.get("spark4") else [])]]
    if not base or set(base) == {"0"}:
        return names
    try:
        r = subprocess.run(["git", "diff", "--name-only", base, "HEAD", "--", *TOOLING_PATHS], cwd=root,
                           capture_output=True, text=True)
        if r.returncode != 0:
            return names
        if r.stdout.strip():
            return names
        targets = [Target(root, name) for name in names]
        return [t.name for t in targets
                if dependency_files_changed(root, base, modules_built_from(root, t.module), t.module, t.spark4)]
    except ScanError:
        return names


@dataclass
class Verdict:
    passed: bool
    enforced: bool
    reasons: list


def decide(findings: list, stale: list, enforced: bool, coverage_problems: list) -> Verdict:
    reasons = list(coverage_problems)
    new = [f for f in findings if f.status == "new"]
    gate = []
    if new:
        gate.append(f"{plural(len(new), 'finding', 'findings')} not in the baseline")
    if stale:
        gate.append(f"{len(stale)} baseline entr{'y' if len(stale) == 1 else 'ies'} no longer found (remove them)")
    if enforced:
        reasons += gate
    passed = not reasons
    return Verdict(passed, enforced, reasons if not passed else gate)


# ---------------------------------------------------------------------------------------------------------------------
# Coverage checks
# ---------------------------------------------------------------------------------------------------------------------

CANARY = ("org.apache.logging.log4j", "log4j-core", "2.14.1", "GHSA-jfh8-c2jp-5v3q")


def cyclonedx(components: list) -> dict:
    return {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "components": [
            {"type": "library", "bom-ref": c.purl, "group": c.group, "name": c.artifact, "version": c.version,
             "purl": c.purl}
            for c in components
        ],
    }


def scanned_packages(osv: dict) -> set:
    return {(p["package"]["name"], p["package"]["version"]) for r in osv.get("results", []) for p in r.get("packages", [])}


def check_sbom_coverage(components: list, osv: dict) -> list:
    """Every component written to the SBOM must come back from the scanner as a scanned package."""
    seen = scanned_packages(osv)
    missing = [c.coord for c in components if (c.name, c.version) not in seen]
    if missing:
        return [f"the scanner did not read {len(missing)} of the {len(components)} components: " + ", ".join(missing[:10])]
    return []


def check_canary(osv: dict) -> list:
    group, artifact, version, advisory = CANARY
    for r in osv.get("results", []):
        for p in r.get("packages", []):
            if p["package"]["name"] == f"{group}:{artifact}" and p["package"]["version"] == version:
                ids = {v["id"] for v in p.get("vulnerabilities") or []}
                ids |= {a for g in p.get("groups", []) for a in g.get("aliases", []) + g.get("ids", [])}
                if advisory in ids:
                    return []
    return [f"the canary ({group}:{artifact}@{version}) did not come back with {advisory} (Log4Shell): the scanner or its "
            f"database is not working, so an empty result would mean nothing"]


def jar_classes(path: str) -> set:
    try:
        with zipfile.ZipFile(path) as z:
            return {n for n in z.namelist() if n.endswith(".class")}
    except (zipfile.BadZipFile, OSError):
        return set()


def mark_bundled(comps: dict, shipped_jar: Path) -> list:
    """Marks each `provided` component whose classes are mostly in the assembled jar as bundled (so it ships), and returns
    them. A jar like beam-adapter's checker carries the libraries the library jar leaves to the job's own engine; the
    users of that jar get them, so they are held to the same bar. Most, not any: a class two libraries share is no proof."""
    classes = jar_classes(str(shipped_jar))
    found = []
    for c in comps.values():
        if c.meta or reach_of(c.configs, c.meta) != PROVIDED:
            continue
        own = set()
        for j in c.jars:
            own |= {n for n in jar_classes(j) if not n.startswith(OWN_CLASS_PREFIX)}
        if own and len(own & classes) * 2 > len(own):
            c.bundled = True
            found.append(c)
    return found


def check_shipped_jar(shipped_jar: Path, shipped: list) -> tuple:
    """Every class in the assembled jar, the project's own aside, must be in a shipped component's jar.
    Returns (problems, number of classes checked)."""
    known = set()
    for c in shipped:
        for j in c.jars:
            known |= jar_classes(j)
    classes = jar_classes(str(shipped_jar))
    if not classes:
        return [f"{shipped_jar} has no classes (not an assembled jar?)"], 0
    foreign = sorted(n for n in classes if not n.startswith(OWN_CLASS_PREFIX) and n not in known)
    if foreign:
        tops = sorted({"/".join(n.split("/")[:3]) for n in foreign})
        return [f"{len(foreign)} classes in {shipped_jar.name} come from no scanned component (so their library was "
                f"not scanned): " + ", ".join(tops[:10])], len(classes)
    return [], len(classes)


# ---------------------------------------------------------------------------------------------------------------------
# Running OSV-Scanner
# ---------------------------------------------------------------------------------------------------------------------


def osv_scan(scanner: str, db: Path, args: list, download: bool) -> dict:
    cmd = [scanner, "scan", "source", "--offline-vulnerabilities", "--local-db-path", str(db), "--format", "json",
           "--all-packages", "--verbosity", "error"]
    if download:
        cmd.append("--download-offline-databases")
    r = subprocess.run(cmd + args, capture_output=True, text=True)
    # 0: nothing found, 1: vulnerabilities found; anything else is the scanner failing
    if r.returncode not in (0, 1):
        raise ScanError(f"osv-scanner failed (exit {r.returncode}): {r.stderr.strip()[-2000:]}")
    try:
        return json.loads(r.stdout or "{}")
    except json.JSONDecodeError as e:
        raise ScanError(f"osv-scanner's output is not JSON: {e}")


def link_jars(components: list, into: Path) -> dict:
    """Each component's jars into a directory of its own (hard links, or copies across file systems): the scanner reads
    no symlinks. Returns {jar path in `into`: component}; raises when a resolved jar is missing."""
    if into.exists():
        shutil.rmtree(into)
    into.mkdir(parents=True)
    owners = {}
    missing = []
    for i, c in enumerate(components):
        for j, jar in enumerate(c.jars):
            src = Path(jar)
            if not src.is_file():
                missing.append(jar)
                continue
            d = into / f"{i}-{j}"
            d.mkdir()
            dst = d / src.name
            try:
                os.link(src, dst)
            except OSError:
                shutil.copy2(src, dst)
            owners[str(dst.resolve())] = c
    if missing:
        raise ScanError(f"{len(missing)} resolved jars are not on disk: " + ", ".join(missing[:5]))
    return owners


_MODIFIED = re.compile(rb'"modified"\s*:\s*"(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})')


def db_date(db: Path) -> str:
    """How fresh the database is: the newest `modified` time of any advisory in it (UTC). The zip's own entries carry
    no dates."""
    newest = None
    for z in db.rglob("all.zip"):
        try:
            with zipfile.ZipFile(z) as zf:
                for name in zf.namelist():
                    m = _MODIFIED.search(zf.read(name))
                    if m:
                        t = m.group(1).decode() + " " + m.group(2).decode()
                        newest = t if newest is None or t > newest else newest
        except zipfile.BadZipFile:
            continue
    return newest or "unknown"


def is_jar_itself(package: str, version: str, owner: Component) -> bool:
    """The jar's own identity, as the scanner reads it from its metadata or guesses it from its file name."""
    artifact = package.split(":", 1)[1] if ":" in package else package
    return artifact == owner.artifact and (version == owner.version or package == owner.name)


# ---------------------------------------------------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------------------------------------------------


def sort_key(f: Finding) -> tuple:
    try:
        score = -float(f.cvss)
    except ValueError:
        score = 0.0
    return (SEVERITIES.index(f.severity), REACHES.index(f.reach), f.status != "new", score, f.package, f.advisory,
            f.container or "")


def counts_table(findings: list) -> list:
    lines = ["| Severity | " + " | ".join(REACH_LABEL[r] for r in REACHES) + " | Total |",
             "|---|" + "---:|" * (len(REACHES) + 1)]
    for s in SEVERITIES:
        row = [sum(1 for f in findings if f.severity == s and f.reach == r) for r in REACHES]
        if sum(row) == 0 and s == "Unknown":
            continue
        lines.append(f"| {s} | " + " | ".join(str(n) for n in row) + f" | {sum(row)} |")
    total = [sum(1 for f in findings if f.reach == r) for r in REACHES]
    lines.append("| **Total** | " + " | ".join(f"**{n}**" for n in total) + f" | **{sum(total)}** |")
    return lines


def plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def _clip(text: str, n: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= n else text[: n - 1].rstrip() + "…"


def render_markdown(r: dict, findings: list, stale: list, verdict: Verdict, detail_chars: int = 700) -> str:
    out = []
    head = "PASSED" if verdict.passed else "FAILED"
    out.append(f"# FOSS scan: {r['module']} — {head}")
    out.append("")
    if verdict.reasons:
        label = "Fails because" if not verdict.passed else "Not enforced on this pull request (its dependencies are the base branch's)"
        out.append(f"**{label}:** " + "; ".join(verdict.reasons) + ".")
        out.append("")
    out.append(f"Scanned {r['scanned']} with OSV-Scanner {r['scanner']} against the OSV database of {r['dbDate']} (UTC). "
               f"{len(findings)} findings: {sum(f.status == 'new' for f in findings)} new, "
               f"{sum(f.status == 'known' for f in findings)} in the baseline "
               f"({sum(f.status == 'known' and f.disposition.startswith('untriaged') for f in findings)} untriaged).")
    out.append("")
    out.append("## By severity and reach")
    out.append("")
    out += counts_table(findings)
    out.append("")
    for reach in REACHES:
        out.append(f"- **{REACH_LABEL[reach]}**: {REACH_MEANING[reach]}.")
    out.append("")
    cov = r["coverage"]
    out.append("## Coverage")
    out.append("")
    out += [f"- {line}" for line in cov.get("lines", [])]
    if "jars" in cov:
        out.append(f"- {cov['components']} open-source components resolved: " +
                   ", ".join(f"{cov['byReach'].get(x, 0)} {REACH_LABEL[x][0].lower() + REACH_LABEL[x][1:]}" for x in REACHES) +
                   f" (every configuration, after overrides; the plugin build included).")
        out.append(f"- {cov['jars']} jars opened; {cov['bundled']} libraries found bundled inside them.")
    if cov.get("shippedJar"):
        out.append(f"- {cov['shippedJar']}")
    out.append(f"- Canary: {cov['canary']}.")
    for p in cov.get("problems", []):
        out.append(f"- **Coverage problem:** {p}")
    out.append("")
    if stale:
        out.append("## Stale baseline entries")
        out.append("")
        out.append("No longer found (fixed, or the advisory withdrawn): remove them from the baseline.")
        out.append("")
        for k in stale:
            out.append(f"- `{k}`")
        out.append("")
    actions = fix_plan(findings)
    if actions:
        out.append("## Fix plan")
        out.append("")
        out.append("The findings as the changes that clear them, most severe first. Each finding below says how to make "
                   "its change in this build.")
        out.append("")
        out.append("| # | Change | Reach | Worst | Advisories |")
        out.append("|---:|---|---|---|---:|")
        for i, a in enumerate(actions, 1):
            extra = f" ({len(a.unfixable)} with no fix)" if a.unfixable and not a.needs else ""
            out.append(f"| {i} | {a.describe()}{extra} | {REACH_LABEL[a.reach]} | {a.severity} | {len(a.findings)} |")
        out.append("")
    out.append("## Findings")
    out.append("")
    n = 0
    for s in SEVERITIES:
        group = [f for f in findings if f.severity == s]
        if not group:
            continue
        out.append(f"### {s} ({len(group)})")
        out.append("")
        for f in group:
            n += 1
            tag = "**NEW** · " if f.status == "new" else ""
            cve = [a for a in f.aliases if a.startswith("CVE-")]
            ids = f"[{f.advisory}](https://osv.dev/vulnerability/{f.advisory})" + (f" ({', '.join(cve)})" if cve else "")
            out.append(f"#### {n}. {tag}{f.package}@{f.version} — {_clip(f.summary, 140)}")
            out.append("")
            sev = f"{f.severity}" + (f", CVSS {f.cvss}" if f.cvss else "") + (f" · {', '.join(f.cwes)}" if f.cwes else "")
            out.append(f"- **Advisory:** {ids} · {sev}")
            where = REACH_LABEL[f.reach] + (f", bundled inside `{f.container}`" if f.container else "")
            out.append(f"- **Where:** {where}")
            out.append(f"- **How it gets in:** {' → '.join(f.path)}" + (f" → (inside) {f.package}" if f.container else ""))
            if f.first_fix:
                out.append(f"- **Fixed in:** {f.first_fix}" + (f" (all fixed releases above {f.version}: {', '.join(f.fixes[:8])})" if len(f.fixes) > 1 else ""))
            else:
                out.append("- **Fixed in:** " + (f"no release in this line; fixed releases: {', '.join(f.fixes[:8])}" if f.fixes else "no fixed release published"))
            out.append(f"- **How to fix:** {f.advice}")
            if f.status == "known":
                out.append(f"- **Baseline:** {f.disposition}")
            if f.details:
                out.append(f"- **Details:** {_clip(f.details, detail_chars)}")
            out.append("")
    if not findings:
        out.append("None.")
        out.append("")
    return "\n".join(out)


# The pull request comment: the same result, laid out for a phone - the verdict first, then what this pull request
# changed, each finding a collapsed section to tap open, then the top fixes and a link to the whole report. No wide
# tables. In CI, scan_comment.py puts the part about what is new in the one comment every scan shares.

COMMENT_MARKER = "<!-- invaract-foss-scan:{module} -->"
COMMENT_LIMIT = 60_000  # GitHub takes 65,536 characters
SEVERITY_ICON = {"Critical": "🔴", "High": "🟠", "Medium": "🟡", "Low": "⚪", "Unknown": "❔"}
REACH_SHORT = {SHIPPED: "shipped", PROVIDED: "from Spark", TEST: "tests only", BUILD: "build tools"}


def short_name(name: str) -> str:
    """group:artifact[@version] -> artifact: the part a reader recognises, on a narrow screen. An npm scope
    (@astrojs/mdx) is part of the name."""
    return name[:1] + name[1:].split("@", 1)[0] if name.startswith("@") else name.split("@", 1)[0].split(":")[-1]


def action_line(a: "Action") -> str:
    name, _, version = a.subject.rpartition("@")
    if a.needs:
        what = f"**{short_name(name)}** {version}: bundles {plural(len(a.needs), 'vulnerable library', 'vulnerable libraries')}"
    elif a.target:
        what = f"**{short_name(name)}** {version} → {a.target}"
    else:
        what = f"**{short_name(name)}** {version}: no fix in this line"
    return (f"{SEVERITY_ICON[a.severity]} {what} · {REACH_SHORT[a.reach]} · "
            f"{plural(len(a.findings), 'advisory', 'advisories')}")


def action_details(a: "Action") -> list:
    """One fix, collapsed: tapped open, how to make it and the advisories it clears."""
    lead = min(a.findings, key=lambda f: (SEVERITIES.index(f.severity), f.advisory))
    lines = ["<details>", f"<summary>{action_line(a)}</summary>", ""]
    if a.needs:
        container = a.subject.split("@")[0]
        top = lead.path[1] if len(lead.path) > 2 and lead.path[1] != container else None
        lines.append(f"Bundled inside `{a.subject}`, so no version override reaches these copies. Upgrade "
                     f"`{short_name(container)}`" + (f" (or `{short_name(top)}`, which brings it in)" if top else "") +
                     " to a release whose copies are fixed:")
        lines.append("")
        lines += [f"- {short_name(k)} {k.split('@')[1]} → {a.need_text(k)}" for k in sorted(a.needs)]
        if a.reach == PROVIDED:
            lines.append("")
            lines.append(f"It comes with {ENGINE}, so the fix is a {ENGINE} release that ships fixed copies.")
    else:
        lines.append(f"**How to fix:** {lead.advice}")
    dispositions = sorted({f.disposition for f in a.findings if f.status == "known" and not f.disposition.startswith("untriaged")})
    if dispositions:
        lines.append("")
        lines += [f"**Baseline:** {d}" for d in dispositions]
    lines.append("")
    for f in sorted(a.findings, key=lambda f: (SEVERITIES.index(f.severity), f.package, f.advisory)):
        cve = next((x for x in f.aliases if x.startswith("CVE-")), None)
        fix = f.first_fix or "no fix"
        lines.append(f"- {SEVERITY_ICON[f.severity]} [{f.advisory}](https://osv.dev/vulnerability/{f.advisory})"
                     + (f" {cve}" if cve else "") + (f" · {short_name(f.package)} {f.version}" if a.needs else "")
                     + f" · fixed {fix} · {_clip(f.summary, 90)}")
    lines += ["", "</details>"]
    return lines


def finding_details(f: Finding) -> list:
    cve = [a for a in f.aliases if a.startswith("CVE-")]
    where = REACH_LABEL[f.reach] + (f", inside {short_name(f.container)} {f.container.split('@')[1]}" if f.container else "")
    fix = f.first_fix or ("no fix in this line" if f.fixes else "no fix published")
    lines = [
        "<details>",
        f"<summary>{SEVERITY_ICON[f.severity]} {f.severity} · {short_name(f.package)} {f.version}</summary>",
        "",
        f"**[{f.advisory}](https://osv.dev/vulnerability/{f.advisory})**" + (f" ({', '.join(cve)})" if cve else "") +
        (f" · CVSS {f.cvss}" if f.cvss else ""),
        "",
        _clip(f.summary, 200),
        "",
        f"- **Package:** `{f.package}@{f.version}`",
        f"- **Where:** {where}",
        f"- **Fixed in:** {fix}",
        f"- **How to fix:** {f.advice}",
        "",
        "</details>",
    ]
    return lines


def render_comment(r: dict, findings: list, stale: list, verdict: Verdict, run_url: Optional[str] = None) -> str:
    module = r["module"]
    new = [f for f in findings if f.status == "new"]
    problems = r["coverage"].get("problems", [])
    out = [COMMENT_MARKER.format(module=module)]
    if problems:
        out.append(f"## ❌ FOSS scan: {module}")
        out.append("")
        out.append("**The scan's coverage checks failed, so its result can't be trusted:**")
        out += [f"- {p}" for p in problems]
    elif not verdict.passed:
        out.append(f"## ❌ FOSS scan: {module}")
        out.append("")
        parts = []
        if new:
            parts.append(f"**{plural(len(new), 'new finding', 'new findings')}** not in the baseline")
        if stale:
            parts.append(f"**{plural(len(stale), 'baseline entry', 'baseline entries')}** no longer found")
        out.append(" and ".join(parts) + ".")
        out.append("")
        out.append(f"Fix them, or record them: `./dev/foss-scan {module} --update-baseline`, then give each new line "
                   f"in `{r.get('baseline', f'{module}/foss-baseline.txt')}` a reason.")
    elif verdict.reasons:
        out.append(f"## ⚠️ FOSS scan: {module}")
        out.append("")
        out.append(f"Not caused by this pull request (it changes no {r.get('declaredIn', 'build file')}), so not blocking: "
                   + "; ".join(verdict.reasons) + ". Advisories published since the baseline was last updated.")
    else:
        out.append(f"## ✅ FOSS scan: {module}")
        out.append("")
        out.append("No new known vulnerabilities, and the baseline is up to date.")
    out.append("")

    if new:
        out.append(f"### New ({len(new)})")
        out.append("")
        for f in new:
            out += finding_details(f)
        out.append("")
    if stale:
        out.append(f"### No longer found ({len(stale)})")
        out.append("")
        out.append("Fixed, or the advisory was withdrawn. Remove these lines from the baseline:")
        out.append("")
        out += [f"- `{k}`" for k in stale]
        out.append("")

    out.append(f"### All known findings: {len(findings)}")
    out.append("")
    if findings:
        out.append(" · ".join(f"{SEVERITY_ICON[s]} {n} {s.lower()}" for s in SEVERITIES
                              if (n := sum(f.severity == s for f in findings))))
        out.append("")
        out.append(" · ".join(f"{n} {REACH_SHORT[x]}" for x in REACHES
                              if (n := sum(f.reach == x for f in findings)) or x == SHIPPED))
        untriaged = sum(f.status == "known" and f.disposition.startswith("untriaged") for f in findings)
        if untriaged:
            out.append("")
            out.append(f"{untriaged} still untriaged in the baseline.")
        actions = fix_plan(findings)
        out.append("")
        out.append(f"### Fixes ({len(actions)}), most severe first")
        out.append("")
        out.append("Tap one to see how to make it and the advisories it clears.")
        out.append("")
        for a in actions:
            out += action_details(a)
    out.append("")
    cov = r["coverage"]
    checks = f"{cov['components']} components" + (f", {cov['jars']} jars" if "jars" in cov else "")
    if cov.get("shippedJar"):
        checks += ", shipped jar fully scanned"
    checks += ", canary " + ("✓" if cov.get("canary", "").startswith("detected") else "✗")
    if run_url:
        out.append(f"📄 **[Full report: every finding and how to fix it]({run_url})**")
        out.append("")
    out.append(f"<sub>{checks} · OSV database {r['dbDate']} · OSV-Scanner {r['scanner']}</sub>")
    text = "\n".join(out) + "\n"
    if len(text) > COMMENT_LIMIT:
        cut = text[:COMMENT_LIMIT - 200]
        cut = cut[: cut.rfind("\n</details>") + len("\n</details>")] if "</details>" in cut else cut
        text = cut + "\n\n(Cut to fit a comment." + (f" [The full report]({run_url}) has everything." if run_url else "") + ")\n"
    return text


def render_console(r: dict, findings: list, stale: list, verdict: Verdict) -> str:
    out = [f"FOSS scan: {r['module']}: {'PASSED' if verdict.passed else 'FAILED'}"]
    if verdict.reasons:
        out.append(("  fails because: " if not verdict.passed else "  not enforced on this pull request: ") + "; ".join(verdict.reasons))
    out += ["  " + l for l in counts_table(findings)]
    actions = fix_plan(findings)
    if actions:
        out.append(f"  Fix plan ({len(actions)} changes):")
        for i, a in enumerate(actions, 1):
            out.append(f"  {i:>3}. [{a.severity}, {REACH_LABEL[a.reach]}, {plural(len(a.findings), 'advisory', 'advisories')}] {a.describe()}")
    out.append("  Findings:")
    for f in findings:
        mark = "NEW " if f.status == "new" else "    "
        where = REACH_LABEL[f.reach] + (f", inside {f.container}" if f.container else "")
        fix = f.first_fix or ("no fix in line" if f.fixes else "no fix")
        out.append(f"  {mark}{f.severity:<8} {f.advisory:<20} {f.package}@{f.version}  [{where}]  fix: {fix}")
    for k in stale:
        out.append(f"  STALE (remove from baseline): {k}")
    return "\n".join(out)


# ---------------------------------------------------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------------------------------------------------


def scan(args) -> int:
    root = Path(args.root).resolve()
    target = Target(root, args.module)
    module_dir = target.module_dir
    if not (module_dir / "build.sbt").is_file():
        raise ScanError(f"{module_dir} has no build.sbt")
    out_dir = Path(args.out or target.out).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    db = Path(args.db or out_dir / "osv-db").resolve()

    if args.dump and args.meta_dump:
        main_dump, meta_dump = Path(args.dump), Path(args.meta_dump)
    else:
        main_dump, meta_dump = run_sbt_dump(target, args.sbt)
    comps = merge_components(parse_dump(main_dump.read_text()), parse_dump(meta_dump.read_text(), meta=True))
    components = open_source(comps)
    if not components:
        raise ScanError("sbt resolved no open-source components: nothing would be scanned")
    listed, listed_problems = unmanaged_jars(comps, root, module_dir)
    set_engine(args.engine or module_engine(root, target.module))
    bundled_provided = mark_bundled(comps, Path(args.shipped_jar)) if args.shipped_jar else []

    problems = list(listed_problems)
    # 1. the canary, which also downloads the database
    canary_bom = out_dir / "canary.cdx.json"
    g, a, v, _ = CANARY
    canary_bom.write_text(json.dumps(cyclonedx([Component(g, a, v)])))
    problems += check_canary(osv_scan(args.osv_scanner, db, ["-L", str(canary_bom)], download=not args.no_download))

    # 2. the resolved components
    bom = out_dir / "bom.cdx.json"
    bom.write_text(json.dumps(cyclonedx(components), indent=1))
    resolved_osv = osv_scan(args.osv_scanner, db, ["-L", str(bom)], download=False)
    problems += check_sbom_coverage(components, resolved_osv)
    by_coord = {(c.name, c.version): c for c in components}

    def resolved_owner(_source, name, version):
        c = by_coord.get((name, version))
        return (c, None) if c else None

    findings = findings_from_osv(resolved_osv, resolved_owner, comps)

    # 3. inside every jar
    owners = link_jars(components, out_dir / "jars")
    # --no-ignore: the jars are under target/, which .gitignore leaves out, and the scanner honours .gitignore
    jars_osv = osv_scan(args.osv_scanner, db, ["--x-no-default-plugins", "--x-plugins", "java/archive", "--no-ignore",
                                               "-r", str(out_dir / "jars")], download=False)
    seen_jars = {str(Path(r["source"]["path"]).resolve()) for r in jars_osv.get("results", [])}
    unread = [p for p in owners if p not in seen_jars]
    if unread:
        problems.append(f"the scanner did not open {len(unread)} of the {len(owners)} jars: " +
                        ", ".join(Path(p).name for p in unread[:10]))
    bundled = set()

    def jar_owner(source, name, version):
        owner = owners.get(str(Path(source).resolve()))
        if owner is None or is_jar_itself(name, version, owner):
            return None
        return owner, owner.coord

    for r in jars_osv.get("results", []):
        owner = owners.get(str(Path(r["source"]["path"]).resolve()))
        for p in r.get("packages", []):
            if owner is not None and not is_jar_itself(p["package"]["name"], p["package"]["version"], owner):
                bundled.add((owner.coord, p["package"]["name"], p["package"]["version"]))
    findings += findings_from_osv(jars_osv, jar_owner, comps)

    # a jar sbt resolved under several classifiers yields the same finding once per jar
    unique = {}
    for f in findings:
        unique.setdefault(f.key, f)
    findings = sorted(unique.values(), key=sort_key)

    # 4. the shipped jar
    shipped_line = None
    if args.shipped_jar:
        shipped = [c for c in comps.values() if c.reach == SHIPPED and c.group != UNMANAGED_GROUP]
        jar_problems, classes = check_shipped_jar(Path(args.shipped_jar), shipped + listed)
        problems += jar_problems
        if not jar_problems:
            shipped_line = (f"Shipped jar `{Path(args.shipped_jar).name}`: all {classes} classes are the project's own or "
                            f"come from a scanned component.")
            if listed:
                shipped_line += (f" It includes {plural(len(listed), 'jar', 'jars')} built in this repository "
                                 f"({', '.join(c.artifact for c in listed)}), scanned as {'its' if len(listed) == 1 else 'their'} own module.")
            if bundled_provided:
                shipped_line += (f" It bundles {plural(len(bundled_provided), 'component', 'components')} the library jar "
                                 f"leaves to the job's own {ENGINE} (`provided`), so those count as shipped.")

    # fix advice
    files = build_files(module_dir)
    for f in findings:
        group, artifact = f.package.split(":", 1)
        decls = [] if f.container else find_declarations(files, group, artifact)
        top = None
        if len(f.path) > 2 or f.container:
            tg, _, ta = (f.path[1] if len(f.path) > 1 else "").partition(":")
            top = next(iter(find_declarations(files, tg, ta)), None) if ta else None
        f.advice = advise(f, decls, target.module, top)

    # baseline and gate
    baseline_path = target.baseline
    baseline = parse_baseline(baseline_path.read_text()) if baseline_path.is_file() else {}
    if args.update_baseline:
        baseline_path.write_text(render_baseline(args.module, findings, baseline))
        baseline = parse_baseline(baseline_path.read_text())
        print(f"Wrote {baseline_path.relative_to(root)} ({len(baseline)} entries).")
    stale = apply_baseline(findings, baseline)
    enforced = True
    if args.pr_base:
        changed = dependency_files_changed(root, args.pr_base, modules_built_from(root, target.module), target.module, target.spark4)
        enforced = bool(changed)
    verdict = decide(findings, stale, enforced, problems)

    by_reach = {}
    for c in components:
        by_reach[c.reach] = by_reach.get(c.reach, 0) + 1
    report = {
        "module": target.name,
        "baseline": str(baseline_path.relative_to(root)),
        "scanned": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "scanner": args.scanner_version,
        "dbDate": db_date(db),
        "passed": verdict.passed,
        "enforced": verdict.enforced,
        "reasons": verdict.reasons,
        "coverage": {
            "components": len(components),
            "byReach": by_reach,
            "jars": len(owners),
            "bundled": len(bundled),
            "shippedJar": shipped_line,
            "canary": "detected Log4Shell in log4j-core 2.14.1" if not check_canary_problem(problems) else "FAILED",
            "problems": problems,
        },
        "fixPlan": [a.to_json() for a in fix_plan(findings)],
        "findings": [f.to_json() for f in findings],
        "stale": stale,
    }
    (out_dir / "report.json").write_text(json.dumps(report, indent=1))
    md = render_markdown(report, findings, stale, verdict)
    (out_dir / "report.md").write_text(md)
    (out_dir / "comment.md").write_text(render_comment(report, findings, stale, verdict, args.run_url))
    print(render_console(report, findings, stale, verdict))
    print(f"Report: {(out_dir / 'report.md').relative_to(root) if out_dir.is_relative_to(root) else out_dir / 'report.md'}")
    write_step_summary(report, findings, stale, verdict, md)
    return 0 if verdict.passed else 1


def write_step_summary(report: dict, findings: list, stale: list, verdict: Verdict, md: str) -> None:
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        limit = 900_000  # GitHub's step summary takes at most 1 MiB
        text = md if len(md) <= limit else render_markdown(report, findings, stale, verdict, detail_chars=200)
        if len(text) > limit:
            text = text[:limit] + "\n\n(cut: the whole report is in the job's artifact)\n"
        with open(summary, "a") as fh:
            fh.write(text + "\n")


def check_canary_problem(problems: list) -> bool:
    return any(p.startswith("the canary") for p in problems)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("module", nargs="?", help=f"the sbt module to scan, a directory of the repository (spark-adapter), or its Spark 4 build (spark-adapter{SPARK4})")
    p.add_argument("--plan", action="store_true",
                   help="print the modules to scan, as a JSON list, and stop (with --pr-base: those a change can affect)")
    p.add_argument("--osv-scanner", help="the OSV-Scanner binary")
    p.add_argument("--scanner-version", default="unknown", help="its version, for the report")
    p.add_argument("--root", default=Path(__file__).resolve().parents[2], help="the repository")
    p.add_argument("--out", help="where the report goes (default <module>/target/foss)")
    p.add_argument("--db", help="where the OSV database is kept (default <out>/osv-db)")
    p.add_argument("--no-download", action="store_true", help="use the database already in --db")
    p.add_argument("--sbt", default="sbt")
    p.add_argument("--dump", help="a dependency dump to read instead of running sbt (with --meta-dump)")
    p.add_argument("--meta-dump", help="the plugin build's dependency dump")
    p.add_argument("--engine", help="what the module's `provided` libraries come from (default: modules.json's, else Spark)")
    p.add_argument("--shipped-jar", help="the module's assembled jar: check every class in it was scanned")
    p.add_argument("--pr-base", help="on a pull request, its base commit: enforce the baseline only if a build file changed")
    p.add_argument("--update-baseline", action="store_true", help="rewrite <module>/foss-baseline.txt from this scan")
    p.add_argument("--run-url", help="(CI) the run's page, which the pull request comment links to for the full report")
    args = p.parse_args(argv)
    if args.plan:
        print(json.dumps(plan_modules(Path(args.root).resolve(), args.pr_base)))
        return 0
    if not args.module or not args.osv_scanner:
        p.error("name the module to scan and give --osv-scanner (or ask for the modules with --plan)")
    try:
        return scan(args)
    except ScanError as e:
        print(f"FOSS scan could not run: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
