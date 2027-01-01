#!/usr/bin/env python3
"""FOSS scan of what is not an sbt module: the npm packages the two documentation sites are built with, and the Python
packages this repository publishes, builds with or tests against, checked against the OSV vulnerability database.

Run as `./dev/foss-scan packages`; CI runs the same (.github/workflows/foss-scan.yml). It is the counterpart of
foss_scan.py, whose report, baseline and gate it uses, for dependency lists sbt knows nothing about (MANIFESTS). A list
added to the repository and not named there fails test_package_scan.py.

What is scanned:

  - npm: every package in package-lock.json, which is exactly what `npm ci` installs. Each must come from the npm registry
    with a checksum: one that does not is a coverage problem, since the advisories describe the registry's packages.
  - Python: what `pip install` picks today for the list (uv says, from the packages' metadata), with everything that brings in. The
    published packages state ranges, not versions, so this is what a user who installs one now gets, with every extra.
  - A canary for each of the two databases (npm, PyPI): a known-vulnerable package must be reported.

The baseline is .github/foss/packages-baseline.txt; its entries end in `from:<list>`. The rules are foss_scan.py's: a new
finding or a stale entry fails, except on a pull request that changes no list (package files) here.

Python standard library only (3.11 or later).
"""

from __future__ import annotations

import argparse
import datetime
import json
import subprocess
import sys
import tomllib
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Optional
from urllib.parse import quote

import foss_scan as fs

NAME = "packages"
BASELINE = ".github/foss/packages-baseline.txt"
#: the Python the lists are resolved for: the one CI runs the PySpark cross-check and the Beam package's tests with
PYTHON = "3.11"
PLATFORM = "x86_64-manylinux_2_28"
#: this repository's own packages, which are not third-party components
OWN = {"invaract", "invaract-lint", "invaract-beam"}


@dataclass(frozen=True)
class Manifest:
    directory: str
    kind: str  # npm | pyproject | requirements
    reach: str  # what reach the packages in it have (a pyproject's `test` extra aside)

    @property
    def files(self) -> list:
        names = {"npm": ["package.json", "package-lock.json"], "pyproject": ["pyproject.toml"], "requirements": ["requirements.txt"]}
        return [f"{self.directory}/{n}" for n in names[self.kind]]


MANIFESTS = [
    Manifest("docs-site", "npm", fs.BUILD),
    Manifest("contributor-docs", "npm", fs.BUILD),
    Manifest("pythonio-adapter/python", "pyproject", fs.SHIPPED),
    Manifest("pythonio-adapter/lint", "pyproject", fs.SHIPPED),
    Manifest("beam-adapter/python", "pyproject", fs.SHIPPED),
    Manifest("lineage-crosscheck/python", "requirements", fs.TEST),
    Manifest("lineage-crosscheck/python/spark-4", "requirements", fs.TEST),
    Manifest(".github/python-build", "requirements", fs.BUILD),
]

TOOLING = ["dev/foss-scan", ".github/scripts/foss_scan.py", ".github/scripts/package_scan.py", ".github/workflows/foss-scan.yml"]

REACH_MEANING = {
    fs.SHIPPED: "installed with a Python package this repository publishes (or with one of its extras)",
    fs.PROVIDED: "does not apply to these packages",
    fs.TEST: "tests only: CI and developers' machines, never users",
    fs.BUILD: "builds the documentation sites or the published Python packages: CI and developers' machines, not users",
}

HEADER = """# FOSS scan baseline for the npm and Python packages (./dev/foss-scan packages; docs/CVE_REMEDIATION.md, section 9).
#
# Every known finding, one per line: <advisory> <package>@<version> from:<the directory of its package list> | <disposition>
#   disposition: `untriaged`, or `accepted: <why the risk is acceptable, and what would end it>`,
#                or `fixing: <the change under way>`
#
# The scan fails on a finding missing here (new) and on an entry it no longer finds (stale: remove it).
# `./dev/foss-scan packages --update-baseline` rewrites this file from a scan, keeping every disposition.
"""


@dataclass
class Package:
    """One package of a list, in the shape findings_from_osv and path_to take a component in."""
    name: str
    version: str
    ecosystem: str  # npm | pypi
    reach: str
    parents: set
    meta: bool = False

    @property
    def coord(self) -> str:
        return f"{self.name}@{self.version}"

    @property
    def purl(self) -> str:
        return f"pkg:{self.ecosystem}/{quote(self.name, safe='/')}@{quote(self.version)}"

    @property
    def callers_by_config(self) -> dict:
        return {}

    def callers(self, _configs=None) -> set:
        return self.parents


# ---- npm --------------------------------------------------------------------------------------------------------------

def npm_packages(lock: dict, root: str, reach: str) -> tuple:
    """package-lock.json (version 2 or 3) -> ({name@version: Package}, problems). `root` names the site in paths."""
    entries = lock.get("packages")
    if not entries:
        raise fs.ScanError(f"{root}/package-lock.json lists no packages")
    names = {}  # path in the lockfile -> package name
    out: dict = {}
    problems = []
    for path, e in entries.items():
        if not path:
            names[path] = root
            continue
        name = names[path] = e.get("name") or path.split("node_modules/")[-1]
        if not e.get("resolved", "").startswith("https://registry.npmjs.org/") or not e.get("integrity"):
            problems.append(f"{root}: {name} does not come from the npm registry with a checksum ({e.get('resolved', 'no address')}), "
                            f"so no advisory database covers it")
        out.setdefault(f"{name}@{e.get('version')}", Package(name, str(e.get("version")), "npm", reach, set()))
    for path, e in entries.items():
        wanted = [*e.get("dependencies", {}), *e.get("optionalDependencies", {}), *e.get("peerDependencies", {})]
        if not path:
            wanted += e.get("devDependencies", {})
        for dep in wanted:
            found = npm_resolve(entries, path, dep)
            if found is not None:
                out[f"{names[found]}@{entries[found].get('version')}"].parents.add(names[path])
    return out, problems


def npm_resolve(entries: dict, path: str, dep: str) -> Optional[str]:
    """Where Node finds `dep` from the package at `path`: its own node_modules, then each one above it."""
    at = path
    while True:
        candidate = f"{at}/node_modules/{dep}" if at else f"node_modules/{dep}"
        if candidate in entries:
            return candidate
        if not at:
            return None
        at = at[: at.rfind("node_modules/")].rstrip("/") if "node_modules/" in at else ""


# ---- Python ----------------------------------------------------------------------------------------------------------

def normalized(name: str) -> str:
    """PyPI's own form of a name (PEP 503)."""
    out = "".join(c if c.isalnum() else "-" for c in name.lower())
    while "--" in out:
        out = out.replace("--", "-")
    return out


def requirement_name(requirement: str) -> str:
    end = next((i for i, c in enumerate(requirement) if not (c.isalnum() or c in "-_.")), len(requirement))
    return normalized(requirement[:end])


def requirement_lines(text: str) -> list:
    """A requirements.txt's requirements, without its comments and hashes."""
    lines = (line.split(" #")[0].strip() for line in text.replace("\\\n", " ").splitlines())
    return [line.split(" --hash=")[0].strip() for line in lines if line and not line.startswith("#")]


def pyproject_requirements(text: str) -> tuple:
    """(what the package needs, with every extra; what only its `test` extra asks for), this repository's own left out."""
    project = tomllib.loads(text)["project"]
    extras = project.get("optional-dependencies", {})
    needs = [*project.get("dependencies", []), *(r for name, rs in extras.items() if name != "test" for r in rs)]
    needs = [r for r in dict.fromkeys(needs) if requirement_name(r) not in OWN]
    named = {requirement_name(r) for r in needs}
    return needs, [r for r in dict.fromkeys(extras.get("test", [])) if requirement_name(r) not in named | OWN]


def resolve(uv: str, requirements: str) -> str:
    """What `pip install` would pick for `requirements` now, as uv's `name==version  # via what asks for it` lines. uv reads
    each package's metadata only, where pip downloads the packages themselves to answer the same question."""
    r = subprocess.run([uv, "pip", "compile", "-", "--quiet", "--no-header", "--annotation-style", "line", "--python-version", PYTHON,
                        "--python-platform", PLATFORM], input=requirements, capture_output=True, text=True)
    if r.returncode != 0:
        raise fs.ScanError(f"uv could not resolve {' '.join(requirements.split())}: {r.stderr.strip()[-1500:]}")
    return r.stdout


def python_packages(resolved: str, root: str, reach: str, needs: list, tests: tuple = ()) -> dict:
    """uv's lines for the requirements `needs` and `tests` -> {name@version: Package}. What only `tests` (a `test` extra's)
    bring in is TEST."""
    needed, asked = set(map(requirement_name, needs)), set(map(requirement_name, [*needs, *tests]))
    parents, callers, versions = {}, {}, {}
    for line in filter(None, map(str.strip, resolved.splitlines())):
        pin, _, via = line.partition("#")
        name, _, version = pin.strip().partition("==")
        if not version:
            raise fs.ScanError(f"not a line of uv's: {line}")
        name = normalized(name)
        versions[name] = version
        asks = {v.strip() for v in via.strip().removeprefix("via ").split(",") if v.strip()}
        # uv doesn't say which ones the list itself asks for when it reads the list from standard input
        parents[name] = {root} if name in asked else {normalized(v) for v in asks}
        callers[name] = {normalized(v) for v in asks}
    used = needed & set(versions)
    queue = deque(used)
    while queue:
        asking = queue.popleft()
        for name, by in callers.items():
            if asking in by and name not in used:
                used.add(name)
                queue.append(name)
    return {f"{n}@{v}": Package(n, v, "pypi", reach if n in used else fs.TEST, parents[n])
            for n, v in versions.items()}


# ---- collecting, and the scan ----------------------------------------------------------------------------------------

def collect(root: Path, m: Manifest, uv: str) -> tuple:
    """({name@version: Package}, coverage problems) of one list."""
    text = (root / m.files[-1]).read_text()
    if m.kind == "npm":
        return npm_packages(json.loads(text), m.directory, m.reach)
    needs, tests = pyproject_requirements(text) if m.kind == "pyproject" else (requirement_lines(text), [])
    if not needs + tests:
        return {}, []
    return python_packages(resolve(uv, "\n".join(needs + tests)), m.directory, m.reach, needs, tuple(tests)), []


#: per database: (package, version, an advisory it must be reported with)
CANARIES = {"npm": ("lodash", "4.17.15", "GHSA-p6mc-m468-83gw"), "pypi": ("pyyaml", "5.3", "GHSA-6757-jp84-gxfx")}


def bom(packages: list) -> dict:
    return {"bomFormat": "CycloneDX", "specVersion": "1.5", "version": 1,
            "components": [{"type": "library", "bom-ref": p.purl, "name": p.name, "version": p.version, "purl": p.purl} for p in packages]}


def scan_ecosystem(args, out_dir: Path, db: Path, eco: str, lists: dict) -> dict:
    name, version, _ = CANARIES[eco]
    packages = {p.coord: p for found, _ in lists.values() for p in found.values() if p.ecosystem == eco}
    packages.setdefault(f"{name}@{version}", Package(name, version, eco, fs.TEST, set()))
    path = out_dir / f"{eco}.cdx.json"
    path.write_text(json.dumps(bom(list(packages.values())), indent=1))
    return fs.osv_scan(args.osv_scanner, db, ["-L", str(path)], download=not args.no_download)


def canary_problems(eco: str, osv: dict) -> list:
    name, version, advisory = CANARIES[eco]
    reported = {i for r in osv.get("results", []) for p in r.get("packages", [])
                if (p["package"]["name"].lower(), p["package"]["version"]) == (name, version)
                for g in p.get("groups", []) for i in g.get("ids", []) + g.get("aliases", [])}
    return [] if advisory in reported else [
        f"the canary ({name}@{version}) did not come back with {advisory}: the scanner or its {eco} database is not working"]


def advise(f: fs.Finding, m: Manifest) -> str:
    direct = len(f.path) <= 2
    via = " → ".join(f.path[1:-1])
    if not f.first_fix:
        return (f"No fixed release of `{f.package}` in this line is published yet" + (f" (fixed: {', '.join(f.fixes[:6])})" if f.fixes else "") +
                ". Drop what brings it in if it isn't needed, or record the risk in the baseline with why it is acceptable.")
    if m.kind == "npm":
        if direct:
            return f"Raise `{f.package}` in `{m.directory}/package.json` to {f.first_fix} or later, and run `npm install` there."
        return (f"In `{m.directory}`: `npm update {f.package}`. If {via or 'what brings it in'} doesn't allow {f.first_fix} yet, add "
                f"`\"{f.package}\": \"^{f.first_fix}\"` to `overrides` in its `package.json`. Then build the site.")
    if direct:
        return f"Raise `{f.package}` in `{m.files[0]}` to {f.first_fix} or later."
    return (f"pip chose {f.version}, so {via or 'what brings it in'} (or another package here) doesn't allow {f.first_fix}: raise that one in "
            f"`{m.files[0]}` to a release that does.")


def changed_files(root: Path, base: str) -> Optional[list]:
    """The lists, the baseline and the scan's own files changed since `base`; None when git cannot tell."""
    paths = [f for m in MANIFESTS for f in m.files] + [BASELINE] + TOOLING
    r = subprocess.run(["git", "diff", "--name-only", base, "HEAD", "--", *paths], cwd=root, capture_output=True, text=True)
    return r.stdout.split() if r.returncode == 0 else None


def planned(root: Path, base: Optional[str]) -> bool:
    """Whether to scan: always without a base commit to compare with, else when something that decides the result changed."""
    if not base or set(base) == {"0"}:
        return True
    changed = changed_files(root, base)
    return changed is None or bool(changed)


def scan(args) -> int:
    root = Path(args.root).resolve()
    out_dir = Path(args.out or root / "target" / "foss-packages").resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    db = Path(args.db or out_dir / "osv-db").resolve()
    fs.REACH_MEANING.update(REACH_MEANING)
    fs.REACH_LABEL[fs.PROVIDED] = "Provided"

    with ThreadPoolExecutor(4) as pool:
        lists = dict(zip(MANIFESTS, pool.map(lambda m: collect(root, m, args.uv), MANIFESTS)))
        # one run per database, which also downloads it, over that ecosystem's packages of every list and its canary
        osvs = dict(zip(CANARIES, pool.map(lambda eco: scan_ecosystem(args, out_dir, db, eco, lists), CANARIES)))
    problems = [p for eco in CANARIES for p in canary_problems(eco, osvs[eco])]
    canary_failed = bool(problems)

    findings, lines, by_reach = [], [], {}
    for m, (packages, found_problems) in lists.items():
        problems += found_problems
        lines.append(f"`{m.directory}`: {fs.plural(len(packages), 'package', 'packages')}")
        for p in packages.values():
            by_reach[p.reach] = by_reach.get(p.reach, 0) + 1
        osv = osvs["npm" if m.kind == "npm" else "pypi"]
        known = {(p.name.lower(), p.version): p for p in packages.values()}
        seen = {(n.lower(), v) for n, v in fs.scanned_packages(osv)}
        missing = [p.coord for k, p in known.items() if k not in seen]
        if missing:
            problems.append(f"the scanner did not read {len(missing)} of {m.directory}'s {len(packages)} packages: {', '.join(missing[:10])}")

        def owner(_source, name, version, known=known):
            p = known.get((name.lower(), version))
            return (p, None) if p else None

        for f in fs.findings_from_osv(osv, owner, packages):
            f.manifest = m.directory
            f.advice = advise(f, m)
            findings.append(f)
    findings.sort(key=lambda f: (*fs.sort_key(f), f.manifest))

    baseline_path = root / BASELINE
    baseline = fs.parse_baseline(baseline_path.read_text()) if baseline_path.is_file() else {}
    if args.update_baseline:
        entries = [f"{k} | {baseline.get(k, 'untriaged')}" for k in sorted({f.key for f in findings})]
        baseline_path.write_text("\n".join([HEADER, *entries]) + ("\n" if entries else ""))
        baseline = fs.parse_baseline(baseline_path.read_text())
        print(f"Wrote {BASELINE} ({len(baseline)} entries).")
    stale = fs.apply_baseline(findings, baseline)
    enforced = not args.pr_base or changed_files(root, args.pr_base) != []
    verdict = fs.decide(findings, stale, enforced, problems)
    report = {
        "module": NAME, "baseline": BASELINE, "declaredIn": "package list",
        "scanned": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "scanner": args.scanner_version, "dbDate": fs.db_date(db),
        "passed": verdict.passed, "enforced": verdict.enforced, "reasons": verdict.reasons,
        "coverage": {"components": sum(by_reach.values()), "byReach": by_reach, "lines": lines, "problems": problems,
                     "canary": "FAILED" if canary_failed else "detected " + " and ".join(f"{a} in {n} {v}" for n, v, a in CANARIES.values())},
        "fixPlan": [a.to_json() for a in fs.fix_plan(findings)], "findings": [f.to_json() for f in findings], "stale": stale,
    }
    (out_dir / "report.json").write_text(json.dumps(report, indent=1))
    md = fs.render_markdown(report, findings, stale, verdict)
    (out_dir / "report.md").write_text(md)
    (out_dir / "comment.md").write_text(fs.render_comment(report, findings, stale, verdict, args.run_url))
    print(fs.render_console(report, findings, stale, verdict))
    print("  Scanned: " + "; ".join(lines))
    print(f"Report: {out_dir / 'report.md'}")
    fs.write_step_summary(report, findings, stale, verdict, md)
    return 0 if verdict.passed else 1


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--plan", action="store_true", help="print whether there is anything to scan (with --pr-base), true or false, and stop")
    p.add_argument("--osv-scanner", help="the OSV-Scanner binary")
    p.add_argument("--scanner-version", default="unknown")
    p.add_argument("--root", default=Path(__file__).resolve().parents[2])
    p.add_argument("--out", help="where the report goes (default target/foss-packages)")
    p.add_argument("--db", help="where the OSV database is kept (default <out>/osv-db)")
    p.add_argument("--no-download", action="store_true", help="use the database already in --db")
    p.add_argument("--uv", default="uv", help="the uv binary, which resolves the Python lists")
    p.add_argument("--pr-base", help="on a pull request, its base commit: enforce the baseline only if a package list changed")
    p.add_argument("--update-baseline", action="store_true", help=f"rewrite {BASELINE} from this scan")
    p.add_argument("--run-url", help="(CI) the run's page")
    args = p.parse_args(argv)
    if args.plan:
        print("true" if planned(Path(args.root).resolve(), args.pr_base) else "false")
        return 0
    if not args.osv_scanner:
        p.error("give --osv-scanner")
    try:
        return scan(args)
    except (fs.ScanError, OSError) as e:
        print(f"FOSS scan could not run: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
