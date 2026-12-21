#!/usr/bin/env python3
"""Fetches the SAST tools (pinned in .github/sast/tools.json, or the newest of each with --latest), then runs sast_scan.py.

    dev/sast-scan [--latest] [--test-rules] [sast_scan.py options]

Everything is installed under ~/.cache/invaract/sast, once per version: Semgrep and zizmor into virtualenvs from PyPI, GitLab's rules
from a shallow fetch of the pinned commit, SpotBugs and Find Security Bugs through sbt (which already reaches Maven Central here).
--latest is what the daily run on main uses: it scans with the newest release of each, so a new rule or detector shows up
as a failure there before it can fail an unrelated pull request, and the report says how far the pins are behind.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sast_scan  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]


class ToolError(Exception):
    pass


def cache_dir() -> Path:
    base = os.environ.get("XDG_CACHE_HOME") or str(Path.home() / ".cache")
    d = Path(base) / "invaract" / "sast"
    d.mkdir(parents=True, exist_ok=True)
    return d


def sh(cmd: list, cwd: Path = None, what: str = "") -> str:
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if r.returncode != 0:
        raise ToolError(f"{what or cmd[0]} failed (exit {r.returncode}): {(r.stderr or r.stdout)[-800:].strip()}")
    return r.stdout


def fetch_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=60) as r:  # noqa: S310 (fixed https URLs)
        return json.loads(r.read())


def maven_release(group: str, artifact: str) -> str:
    url = f"https://repo1.maven.org/maven2/{group.replace('.', '/')}/{artifact}/maven-metadata.xml"
    with urllib.request.urlopen(url, timeout=60) as r:  # noqa: S310
        m = re.search(r"<release>([^<]+)</release>", r.read().decode())
    if not m:
        raise ToolError(f"no release in {url}")
    return m.group(1)


def latest_versions(pins: dict) -> dict:
    head = sh(["git", "ls-remote", pins["gitlabSastRules"]["url"], "HEAD"], what="git ls-remote").split()[0]
    return {
        "semgrep": fetch_json("https://pypi.org/pypi/semgrep/json")["info"]["version"],
        "zizmor": fetch_json("https://pypi.org/pypi/zizmor/json")["info"]["version"],
        "gitlabSastRules": head,
        "spotbugs": maven_release("com.github.spotbugs", "spotbugs"),
        "findsecbugs": maven_release("com.h3xstream.findsecbugs", "findsecbugs-plugin"),
    }


def pinned_versions(pins: dict) -> dict:
    return {"semgrep": pins["semgrep"], "zizmor": pins["zizmor"], "gitlabSastRules": pins["gitlabSastRules"]["commit"],
            "spotbugs": pins["spotbugs"], "findsecbugs": pins["findsecbugs"]}


def behind(pinned: dict, newest: dict) -> list:
    """The tools whose pin is not the newest release, as 'name pinned -> newest'."""
    out = []
    for k, v in pinned.items():
        if v != newest.get(k):
            out.append(f"{k} {v[:8] if k == 'gitlabSastRules' else v} → {newest[k][:8] if k == 'gitlabSastRules' else newest[k]}")
    return out


def ensure_pip_tool(name: str, version: str, cache: Path) -> str:
    """A command-line tool published on PyPI, installed into a virtualenv of its own, once per version."""
    venv = cache / f"{name}-{version}"
    exe = venv / "bin" / name
    if not exe.exists():
        print(f"Installing {name} {version}...", file=sys.stderr)
        sh([sys.executable, "-m", "venv", str(venv)], what="python -m venv")
        sh([str(venv / "bin" / "pip"), "install", "--quiet", f"{name}=={version}"], what=f"pip install {name}")
    return str(exe)


def ensure_semgrep(version: str, cache: Path) -> str:
    return ensure_pip_tool("semgrep", version, cache)


def ensure_zizmor(version: str, cache: Path) -> str:
    return ensure_pip_tool("zizmor", version, cache)


def ensure_rules(url: str, commit: str, cache: Path) -> str:
    d = cache / f"sast-rules-{commit[:12]}"
    if not (d / "scala").is_dir():
        print(f"Fetching GitLab's SAST rules {commit[:12]}...", file=sys.stderr)
        d.mkdir(parents=True, exist_ok=True)
        sh(["git", "init", "--quiet"], cwd=d)
        sh(["git", "remote", "add", "origin", url], cwd=d)
        sh(["git", "fetch", "--quiet", "--depth", "1", "origin", commit], cwd=d, what="git fetch of the rules")
        sh(["git", "checkout", "--quiet", "FETCH_HEAD"], cwd=d)
    return str(d)


def ensure_spotbugs(spotbugs: str, findsecbugs: str, cache: Path, sbt: str) -> tuple:
    """(classpath for SpotBugs, the Find Security Bugs jar).

    The jars are copied into the cache directory, and the classpath names those copies: sbt's own download cache is not part of
    what a CI run restores with this one, so a classpath naming the jars where sbt found them would point at nothing on a
    runner that restored only this directory, and SpotBugs would not start. A cached classpath with a jar missing is
    resolved again (its directory entries are the helper project's own, which has no sources and so no directory)."""
    d = cache / f"spotbugs-{spotbugs}-fsb-{findsecbugs}"
    cp_file = d / "classpath.txt"
    if cp_file.exists() and any(not Path(e).is_file() for e in cp_file.read_text().strip().split(":") if e.endswith(".jar")):
        print("The cached SpotBugs classpath names jars that are not there; resolving it again.", file=sys.stderr)
        cp_file.unlink()
    if not cp_file.exists():
        print(f"Resolving SpotBugs {spotbugs} and Find Security Bugs {findsecbugs}...", file=sys.stderr)
        (d / "project").mkdir(parents=True, exist_ok=True)
        (d / "project" / "build.properties").write_text("sbt.version=1.9.8\n")
        (d / "build.sbt").write_text(
            'scalaVersion := "2.12.18"\n'
            f'libraryDependencies ++= Seq("com.github.spotbugs" % "spotbugs" % "{spotbugs}", '
            f'"com.h3xstream.findsecbugs" % "findsecbugs-plugin" % "{findsecbugs}")\n')
        out = sh([sbt, "-batch", "-error", "export Runtime/fullClasspath"], cwd=d, what="sbt export of SpotBugs' classpath")
        lines = [re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", l).strip() for l in out.splitlines()]
        cps = [l for l in lines if ".jar" in l and "/" in l]
        if not cps:
            raise ToolError("sbt printed no classpath for SpotBugs")
        lib = d / "lib"
        lib.mkdir(exist_ok=True)
        kept = []
        for i, jar in enumerate(e for e in cps[-1].split(":") if e):
            copy = lib / f"{i:03d}-{Path(jar).name}"
            if Path(jar).is_file():
                shutil.copyfile(jar, copy)
                kept.append(str(copy))
            else:
                kept.append(jar)
        cp_file.write_text(":".join(kept))
    classpath = cp_file.read_text().strip()
    plugin = next((e for e in classpath.split(":") if re.search(r"findsecbugs-plugin-[^/]*\.jar$", e)), None)
    if not plugin:
        raise ToolError("the Find Security Bugs plugin is not on the resolved classpath")
    return classpath, plugin


def main(argv: list) -> int:
    latest = "--latest" in argv
    test_rules = "--test-rules" in argv
    rest = [a for a in argv if a not in ("--latest", "--test-rules")]
    pins = json.loads((ROOT / ".github" / "sast" / "tools.json").read_text())
    pinned = pinned_versions(pins)
    try:
        newest = latest_versions(pins) if latest else None
        use = newest if latest else pinned
        cache = cache_dir()
        semgrep = ensure_semgrep(use["semgrep"], cache)
        if test_rules:
            return subprocess.run([semgrep, "--metrics=off", "--disable-version-check", "--test", ".github/sast/semgrep"],
                                  cwd=ROOT).returncode
        rules = ensure_rules(pins["gitlabSastRules"]["url"], use["gitlabSastRules"], cache)
        classpath, plugin = ensure_spotbugs(use["spotbugs"], use["findsecbugs"], cache, "sbt")
        zizmor = ensure_zizmor(use["zizmor"], cache)
    except (ToolError, OSError) as e:
        print(f"SAST scan could not run: {e}", file=sys.stderr)
        return 2
    args = ["--root", str(ROOT), "--semgrep", semgrep, "--gitlab-rules", rules, "--spotbugs-classpath", classpath,
            "--findsecbugs", plugin, "--zizmor", zizmor,
            "--versions", json.dumps({"Semgrep": use["semgrep"], "SpotBugs": use["spotbugs"], "Find Security Bugs": use["findsecbugs"],
                                      "zizmor": use["zizmor"], "GitLab rules": use["gitlabSastRules"][:8]})]
    if latest:
        args += ["--floating", "--behind", json.dumps(behind(pinned, newest))]
    return sast_scan.main(args + rest)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
