#!/usr/bin/env python3
"""Static application security testing of this repository's own code (dev/sast-scan, sast-scan.yml).

Where foss_scan.py asks whether the open-source components the build uses are known to be vulnerable, this asks whether the
code written here has the kind of flaw a scanner can see: path traversal, unsafe deserialization, weak cryptography,
command and SQL injection, XML entity expansion, disabled TLS verification. It runs, on the main Scala sources and their
bytecode:

  1. Semgrep, with GitLab's Scala rules (MIT-licensed) and this repository's own (.github/sast/semgrep/invaract.yml), on the
     source;
  2. SpotBugs with Find Security Bugs, on each module's compiled classes, security patterns only (the rest of what SpotBugs
     finds in Scala bytecode is compiler-generated code, not something to fix).

Both write their results in the form each tool has (Semgrep's JSON, SARIF); everything below reads those into one list of
findings, each with a severity, where it is, the code, what it means and how to fix it.

A scan that finds nothing is only worth something if it could have found something, so the result is not trusted until:

  - each tool detects a known-bad canary file (.github/sast/canaries), so a tool that has silently stopped analysing
    fails the scan instead of looking clean;
  - every tracked main Scala file was parsed by Semgrep, or has a reason in .github/sast/coverage-exceptions.txt (and an
    exception whose file now parses is itself an error, so the list cannot go stale);
  - SpotBugs analysed every module's classes.

The baseline (.github/sast/baseline.txt) lists every finding the project knows of with a disposition. A finding is keyed by
tool, rule, file and a hash of the flagged code, never its line number, so moving code does not make it new and changing
the flagged line does. The scan fails on a new finding at or above --fail-on (High by default); lower ones are reported.
A baseline entry nothing matches any more is reported, not failed.

Exit status: 0 passed, 1 a new finding at the gate or a coverage problem, 2 the scan could not run.
"""

import argparse
import datetime
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
from foss_scan import COMMENT_LIMIT, SEVERITY_ICON, plural  # noqa: E402

SEVERITIES = ["Critical", "High", "Medium", "Low"]
SOURCE_TOOL, BYTECODE_TOOL, ZIZMOR_TOOL, CODEQL_TOOL = "semgrep", "spotbugs", "zizmor", "codeql"
TOOL_NAMES = {SOURCE_TOOL: "Semgrep", BYTECODE_TOOL: "SpotBugs", ZIZMOR_TOOL: "zizmor", CODEQL_TOOL: "CodeQL"}
TOOL_ORDER = [SOURCE_TOOL, BYTECODE_TOOL, ZIZMOR_TOOL, CODEQL_TOOL]
CANARY_DIR = ".github/sast/canaries/"
COMMENT_MARKER = "<!-- invaract-sast-scan -->"

SOURCE_CANARY_EXPECTED = ["scala_crypto_rule-WeakMessageDigest", "invaract-java-deserialization"]
BYTECODE_CANARY_EXPECTED = "PATH_TRAVERSAL_IN"
ZIZMOR_CANARY_EXPECTED = ["template-injection", "unpinned-uses"]
# What CodeQL must report on the canary of each language it is asked to analyse, and the words its results file or category
# carries for that language (the action names the file after the language, javascript-typescript's after javascript).
CODEQL_CANARIES = {"python": "py/path-injection", "javascript-typescript": "js/path-injection"}
CODEQL_NAMES = {"javascript-typescript": ("javascript", "typescript")}
DEFAULT_CODEQL_LANGUAGES = "python,javascript-typescript,actions"

def is_ci_file(p: str) -> bool:
    return p.startswith((".github/workflows/", ".github/actions/")) or p == ".github/dependabot.yml"


# The languages tracked in this repository and which tools scan them: the report says plainly which code no tool has looked at.
# (name, does this tracked path belong to it, the tools that scan it, what to say when none of them ran or none exists); the first
# language that matches a file claims it.
LANGUAGES = [
    ("Scala (main sources)", lambda p: p.endswith(".scala") and "/src/test/" not in p and not p.startswith(".github/sast/"),
     (SOURCE_TOOL, BYTECODE_TOOL), "not scanned"),
    ("Scala (tests)", lambda p: p.endswith(".scala") and "/src/test/" in p, (), "not scanned: test code"),
    ("Python", lambda p: p.endswith(".py"), (CODEQL_TOOL,), "not scanned: CodeQL did not run"),
    ("TypeScript and JavaScript", lambda p: p.endswith((".ts", ".tsx", ".js", ".mjs")) and "node_modules" not in p,
     (CODEQL_TOOL,), "not scanned: CodeQL did not run"),
    ("GitHub Actions workflows", is_ci_file, (ZIZMOR_TOOL, CODEQL_TOOL), "not scanned"),
    ("Shell", lambda p: p.endswith(".sh") or p.startswith("dev/"), (), "not scanned: no shell scanner yet"),
]


class ScanError(Exception):
    """The scan could not run: its result cannot be trusted."""


# ---------------------------------------------------------------------------------------------------------------------
# Findings
# ---------------------------------------------------------------------------------------------------------------------


@dataclass
class Finding:
    tool: str
    rule: str
    title: str
    severity: str
    path: str
    line: int
    end_line: int
    message: str
    cwe: list = field(default_factory=list)
    references: list = field(default_factory=list)
    snippet: list = field(default_factory=list)  # [(line number, text)] around the flagged lines
    code_hash: str = ""
    key: str = ""
    status: str = "new"  # new | known
    disposition: str = ""

    @property
    def rule_ref(self) -> str:
        return f"{self.tool}/{self.rule}"

    @property
    def where(self) -> str:
        return f"{self.path}:{self.line}"

    def to_json(self) -> dict:
        return {
            "key": self.key, "tool": self.tool, "rule": self.rule, "title": self.title, "severity": self.severity,
            "path": self.path, "line": self.line, "endLine": self.end_line, "message": self.message, "cwe": self.cwe,
            "references": self.references, "snippet": [[n, t] for n, t in self.snippet], "status": self.status,
            "disposition": self.disposition,
        }


def severity_rank(severity: str) -> int:
    return SEVERITIES.index(severity) if severity in SEVERITIES else len(SEVERITIES)


def severity_from_level(level: str) -> str:
    """Semgrep's ERROR/WARNING/INFO and SARIF's error/warning/note, when the rule gives no severity of its own."""
    return {"error": "High", "warning": "Medium", "note": "Low", "info": "Low"}.get((level or "").lower(), "Low")


# SpotBugs' own level says how sure it is of the pattern, not how bad the flaw is (a harmless synchronization pattern is an
# "error"), so a SpotBugs finding's severity is chosen here by the kind of flaw: the injection and deserialization classes are
# High, a few noisy patterns that Scala code produces everywhere are Low, and the rest Medium or Low by the tool's level.
SPOTBUGS_HIGH = re.compile(
    r"(^|_)(SQL|COMMAND|LDAP|XPATH|SCRIPT|SPEL|EL|TEMPLATE|XSS|XXE|XML_DECODER)(_|$)|OBJECT_DESERIALIZATION|"
    r"DESERIALIZATION|HARD_CODE_(PASSWORD|KEY)|NULL_CIPHER|SSL_CONTEXT|TRUST_BOUNDARY")
SPOTBUGS_LOW = {"IMPROPER_UNICODE", "CRLF_INJECTION_LOGS", "USO_UNSAFE_METHOD_SYNCHRONIZATION"}


def spotbugs_severity(rule: str, level: str) -> str:
    if rule in SPOTBUGS_LOW:
        return "Low"
    if SPOTBUGS_HIGH.search(rule):
        return "High"
    return "Medium" if (level or "").lower() in ("error", "warning") else "Low"


def normalise_severity(value: str, level: str) -> str:
    v = (value or "").strip().capitalize()
    return v if v in SEVERITIES else severity_from_level(level)


def cwe_list(value) -> list:
    """['CWE-22'] from 'CWE-22', 'CWE-22: Improper limitation ...', or a list of those."""
    items = value if isinstance(value, list) else [value] if value else []
    out = []
    for item in items:
        m = re.search(r"CWE-(\d+)", str(item))
        if m and f"CWE-{m.group(1)}" not in out:
            out.append(f"CWE-{m.group(1)}")
    return out


def squash(text: str) -> str:
    return " ".join(text.split())


def code_hash(lines: list) -> str:
    """A hash of the flagged lines with their whitespace collapsed: what the baseline keys on instead of a line number."""
    return hashlib.sha256("\n".join(squash(l) for l in lines).encode()).hexdigest()[:10]


def read_lines(root: Path, path: str) -> list:
    try:
        return (root / path).read_text(errors="replace").splitlines()
    except OSError:
        return []


def attach_code(f: Finding, root: Path, context: int = 2) -> None:
    lines = read_lines(root, f.path)
    start, end = max(f.line, 1), max(f.end_line, f.line, 1)
    f.code_hash = code_hash(lines[start - 1:end]) if lines else "nocode"
    lo, hi = max(1, start - context), min(len(lines), end + context)
    f.snippet = [(n, lines[n - 1]) for n in range(lo, hi + 1)] if lines else []


def assign_keys(findings: list) -> None:
    """<tool>/<rule> <path> <code hash>, with #2, #3... for a pattern that is flagged twice in a file."""
    seen: dict = {}
    for f in sorted(findings, key=lambda f: (f.path, f.line, f.rule_ref)):
        base = f"{f.rule_ref} {f.path} {f.code_hash}"
        seen[base] = seen.get(base, 0) + 1
        f.key = base if seen[base] == 1 else f"{base}#{seen[base]}"


def sort_key(f: Finding) -> tuple:
    return (severity_rank(f.severity), f.path, f.line, f.rule_ref)


# ---------------------------------------------------------------------------------------------------------------------
# Reading the tools' output
# ---------------------------------------------------------------------------------------------------------------------


def first_sentences(text: str, limit: int = 600) -> str:
    text = squash(text)
    if len(text) <= limit:
        return text
    cut = text[:limit]
    stop = max(cut.rfind(". "), cut.rfind("? "))
    return (cut[: stop + 1] if stop > limit // 2 else cut.rstrip() + "…")


def findings_from_semgrep(data: dict, root: Path) -> list:
    out = []
    for r in data.get("results", []):
        extra = r.get("extra", {})
        meta = extra.get("metadata", {}) or {}
        refs = meta.get("references") or []
        refs = [refs] if isinstance(refs, str) else list(refs)
        rule = r["check_id"].split(".")[-1]
        f = Finding(
            tool=SOURCE_TOOL, rule=rule, title=meta.get("shortDescription") or rule,
            severity=normalise_severity(meta.get("security-severity", ""), extra.get("severity", "")),
            path=r["path"], line=r["start"]["line"], end_line=r["end"]["line"],
            message=first_sentences(extra.get("message", "")), cwe=cwe_list(meta.get("cwe")), references=refs)
        attach_code(f, root)
        out.append(f)
    return out


def sarif_rules(run: dict) -> dict:
    """{rule id: (rule, is a Find Security Bugs rule)} for the driver's rules and the plugins'."""
    rules = {r["id"]: (r, False) for r in run.get("tool", {}).get("driver", {}).get("rules", [])}
    for ext in run.get("tool", {}).get("extensions", []):
        for r in ext.get("rules", []):
            rules[r["id"]] = (r, "findsecbugs" in ext.get("name", "").lower())
    return rules


def is_security_rule(rule: dict, from_plugin: bool) -> bool:
    tags = (rule.get("properties") or {}).get("tags") or []
    return from_plugin or "SECURITY" in [t.upper() for t in tags]


def locate_source(root: Path, module: str, uri: str, tracked: list) -> str:
    """The repository path of the source file a class's debug info names: the module's main Scala sources first."""
    direct = f"{module}/src/main/scala/{uri}"
    if direct in tracked:
        return direct
    tail = "/" + uri.lstrip("/")
    matches = [p for p in tracked if p.startswith(module + "/") and p.endswith(tail)]
    return matches[0] if matches else f"{module}/{uri}"


# What to do about the SpotBugs patterns this code produces, in a sentence or two: the tool's own text is written for Java web
# applications and carries code samples. A rule not listed here falls back to the first sentences of the tool's description.
FIX_HINTS = {
    "PATH_TRAVERSAL_IN": "A file is opened from a name or path the code did not write. Resolve it against a fixed base directory "
                         "and check the result still starts with that base, or reject names with `..` or separators. If the "
                         "path is the operator's own configuration and nothing outside the job can set it, say so in the "
                         "baseline as the reason.",
    "URLCONNECTION_SSRF_FD": "A URL built from a value is opened. Check its scheme and host against an allow-list first, or "
                             "say in the baseline that the URL is the operator's own configuration.",
    "POTENTIAL_XML_INJECTION": "Text is put into an XML document without escaping, so it can add elements. Escape it "
                               "(`scala.xml.Utility.escape`) or build the document with an API that does.",
    "UNSAFE_HASH_EQUALS": "Comparing a hash with `equals` can leak, through timing, how many leading bytes match. Use "
                          "`MessageDigest.isEqual` when the value is a secret or a MAC; if it is a public fingerprint, say so "
                          "in the baseline.",
    "WEAK_MESSAGE_DIGEST_SHA1": "SHA-1 collisions can be made on demand. Use SHA-256 (`MessageDigest.getInstance(\"SHA-256\")`) "
                                "unless the digest is only an identifier that nothing trusts.",
    "UNENCRYPTED_SERVER_SOCKET": "A plain `ServerSocket` sends everything unencrypted. Use an `SSLServerSocket`, or say in the "
                                 "baseline that it only listens on the loopback interface, or in a test.",
    "CRLF_INJECTION_LOGS": "A logged value can contain line breaks and forge log lines. Strip or escape CR and LF in values "
                           "that come from outside the job before logging them.",
    "IMPROPER_UNICODE": "Different characters can count as one letter when case is ignored (`ı` and `i`). That matters where the "
                        "comparison is a check: who may do something, or which file. `toLowerCase` and `toUpperCase` also follow "
                        "the machine's language unless given `Locale.ROOT`; `equalsIgnoreCase` never does. For a column or type "
                        "name, say in the baseline that it guards nothing.",
    "USO_UNSAFE_METHOD_SYNCHRONIZATION": "A method synchronizes on an object other code can also lock, which can deadlock the job. "
                                         "Synchronize on a private lock object.",
}


FIX_HINTS.update({
    "unpinned-uses": "Pin the action to a full commit SHA and keep the tag as a comment (`uses: owner/repo@<40-hex SHA> # v1.2.3`): "
                     "a tag can be moved to different code, a SHA cannot. Dependabot keeps SHA pins up to date.",
    "template-injection": "A `${{ }}` expression is pasted into a script before it runs, so a value an outsider controls (an issue "
                          "title, a branch name) can become shell commands. Pass it through `env:` and read it as `\"$VAR\"` in the "
                          "script; if the value is one the workflow computed itself, say so in the baseline.",
    "github-env": "A step writes to `GITHUB_ENV` or `GITHUB_PATH`, which every later step trusts: if what it writes can come from outside "
                  "the job (a pull request, an artifact), it can set variables or extend the PATH to run code. Write only values the "
                  "workflow computed itself.",
    "artipacked": "`actions/checkout` leaves the job's token in `.git/config`, where an uploaded artifact can carry it out. Set "
                  "`persist-credentials: false` on the checkout unless a later step pushes.",
    "dangerous-triggers": "`workflow_run` and `pull_request_target` run with secrets and write access in the base repository, and are "
                          "dangerous when they check out or run code from a pull request. Make sure this one only handles trusted "
                          "refs (for `workflow_run`, check `github.event.workflow_run.head_branch`), and say so in the baseline.",
    "dependabot-cooldown": "Add a `cooldown` of at least 7 days to this Dependabot update, so a release published minutes ago (and "
                           "possibly malicious) is not proposed the moment it appears.",
    "self-repository": "zizmor's style rule about how an action in this same repository is referenced; little security effect, so "
                       "accepting it with that reason is reasonable (see the rule's documentation).",
    "superfluous-actions": "The runner already does this (zizmor suggests `gh release` in a script step): drop the third-party action, "
                           "which is one less thing to pin and trust.",
    "excessive-permissions": "Give the workflow or job the narrowest `permissions:` it needs (start from `contents: read`).",
})


def spotbugs_advice(rule: dict, rule_id: str = "") -> str:
    if rule_id in FIX_HINTS:
        return FIX_HINTS[rule_id]
    text = (rule.get("fullDescription") or {}).get("text") or (rule.get("shortDescription") or {}).get("text", "")
    return first_sentences(text.split("Vulnerable Code:")[0].strip() or text, 400)


def findings_from_spotbugs(sarif: dict, module: str, root: Path, tracked: list) -> tuple:
    """(security findings, how many other patterns it reported and were left out)."""
    out, skipped, seen = [], 0, set()
    for run in sarif.get("runs", []):
        rules = sarif_rules(run)
        for r in run.get("results", []):
            rule, plugin = rules.get(r["ruleId"], ({}, False))
            if not is_security_rule(rule, plugin):
                skipped += 1
                continue
            loc = (r.get("locations") or [{}])[0].get("physicalLocation", {})
            uri = loc.get("artifactLocation", {}).get("uri", "")
            line = loc.get("region", {}).get("startLine", 1)
            if (r["ruleId"], uri, line) in seen:  # the same pattern reported twice for one line (a line can compile to two sites)
                continue
            seen.add((r["ruleId"], uri, line))
            text = (rule.get("fullDescription") or {}).get("text", "")
            refs = [rule["helpUri"]] if rule.get("helpUri") else []
            if plugin:
                refs.append(f"https://find-sec-bugs.github.io/bugs.htm#{r['ruleId']}")
            f = Finding(
                tool=BYTECODE_TOOL, rule=r["ruleId"], title=(rule.get("shortDescription") or {}).get("text", r["ruleId"]),
                severity=spotbugs_severity(r["ruleId"], r.get("level", "")), path=locate_source(root, module, uri, tracked),
                line=line, end_line=line, message=spotbugs_advice(rule, r["ruleId"]), cwe=cwe_list(text), references=refs)
            attach_code(f, root)
            out.append(f)
    return out, skipped


MD_LINK = re.compile(r"\[([^\]]*)\]\([^)]*\)")


def codeql_severity(rule: dict, level: str) -> str:
    """CodeQL's own impact score (`security-severity`, CVSS-like) when the query has one; a query without it is a quality or
    best-practice check, which is Medium at most."""
    try:
        score = float((rule.get("properties") or {}).get("security-severity"))
    except (TypeError, ValueError):
        return "Medium" if (level or "").lower() == "error" else "Low"
    return "Critical" if score >= 9 else "High" if score >= 7 else "Medium" if score >= 4 else "Low"


def sarif_tool(run: dict) -> str:
    name = (run.get("tool", {}).get("driver", {}).get("name") or "").lower()
    for tool in (ZIZMOR_TOOL, CODEQL_TOOL):
        if tool in name:
            return tool
    raise ScanError(f"a SARIF run from a tool this scan does not read: {name!r}")


def findings_from_sarif(sarif: dict, root: Path) -> tuple:
    """(findings, {tool: rule ids it reported inside the canaries directory}) from zizmor's or CodeQL's SARIF. A result in the
    canaries is not a finding: it is the proof that the tool analysed them."""
    out, canaries = [], {}
    for run in sarif.get("runs", []):
        tool = sarif_tool(run)
        rules = sarif_rules(run)
        for r in run.get("results", []):
            rule, _ = rules.get(r.get("ruleId", ""), ({}, False))
            loc = (r.get("locations") or [{}])[0].get("physicalLocation", {})
            path = loc.get("artifactLocation", {}).get("uri", "").removeprefix("file://")
            path = re.sub(r"^(\./)+", "", path) or "unknown"
            region = loc.get("region", {})
            line = region.get("startLine", 1)
            rid = r.get("ruleId", "unknown")
            name = rid.removeprefix("zizmor/") if tool == ZIZMOR_TOOL else rid
            if path.startswith(CANARY_DIR):
                canaries.setdefault(tool, set()).add(name)
                continue
            text = MD_LINK.sub(r"\1", (r.get("message") or {}).get("text", ""))
            if tool == ZIZMOR_TOOL:
                title = ((rule.get("help") or {}).get("text") or name).capitalize()
                severity = severity_from_level(r.get("level", ""))
                message = first_sentences(f"{text}. {FIX_HINTS[name]}" if name in FIX_HINTS else text, 700)
                cwes = []
            else:
                title = (rule.get("shortDescription") or {}).get("text") or rule.get("name") or name
                severity = codeql_severity(rule, r.get("level", ""))
                description = (rule.get("fullDescription") or {}).get("text", "")
                message = first_sentences(f"{text} {description}", 600)
                cwes = cwe_list(["CWE-" + str(int(m)) for m in re.findall(r"external/cwe/cwe-0*(\d+)", " ".join((rule.get("properties") or {}).get("tags") or []))])
            f = Finding(tool=tool, rule=name, title=title, severity=severity, path=path, line=line,
                        end_line=region.get("endLine", line), message=message, cwe=cwes,
                        references=[rule["helpUri"]] if rule.get("helpUri") else [])
            attach_code(f, root)
            out.append(f)
    return out, canaries


def read_sarif_dir(directory: Path, root: Path) -> tuple:
    """(findings, canaries, names) from every *.sarif in a directory, `names` being what identifies each file's language: its stem
    and its runs' category (automationDetails.id), lower-cased."""
    findings, canaries, names = [], {}, []
    files = sorted(directory.glob("*.sarif")) if directory.is_dir() else []
    for path in files:
        try:
            sarif = json.loads(path.read_text())
        except (OSError, json.JSONDecodeError) as e:
            raise ScanError(f"{path.name} is not readable SARIF: {e}")
        found, can = findings_from_sarif(sarif, root)
        findings += found
        for tool, rules in can.items():
            canaries.setdefault(tool, set()).update(rules)
        names.append(path.stem.lower() + " " + " ".join((run.get("automationDetails") or {}).get("id", "").lower()
                                                         for run in sarif.get("runs", [])))
    return findings, canaries, names


def check_codeql(languages: list, names: list, canaries: set) -> list:
    """Every language CodeQL was asked to analyse produced results, and (where there is one) found its canary."""
    problems = []
    for lang in languages:
        words = CODEQL_NAMES.get(lang, (lang,))
        if not any(any(w in n for w in words) for n in names):
            problems.append(f"CodeQL produced no results for {lang}: its analysis did not run or its SARIF is missing")
        elif lang in CODEQL_CANARIES and CODEQL_CANARIES[lang] not in canaries:
            problems.append(f"the CodeQL canary for {lang} was not detected ({CODEQL_CANARIES[lang]} not reported on "
                            f".github/sast/canaries): the scan cannot be trusted to find anything in {lang}")
    return problems


def zizmor_expected(tracked: list) -> list:
    """The tracked files zizmor must audit: workflows, composite actions' action.yml and Dependabot's configuration."""
    out = []
    for p in tracked:
        name = p.rsplit("/", 1)[-1]
        if p.startswith(".github/workflows/") and p.endswith((".yml", ".yaml")):
            out.append(p)
        elif p.startswith(".github/actions/") and name in ("action.yml", "action.yaml"):
            out.append(p)
        elif p == ".github/dependabot.yml":
            out.append(p)
    return sorted(out)


def check_zizmor_coverage(audited: set, tracked: list) -> list:
    missing = [p for p in zizmor_expected(tracked) if p not in audited]
    return [f"zizmor did not audit {len(missing)} tracked workflow files ({', '.join(missing[:5])}"
            f"{', ...' if len(missing) > 5 else ''})"] if missing else []


def zizmor_scan(zizmor: str, targets: list, root: Path) -> tuple:
    """(SARIF, the files zizmor reports it audited). Offline, so a run here and one in CI give the same findings (the online
    audits, such as known-vulnerable actions, need the GitHub API); --strict-collection makes a file it cannot parse an error."""
    cmd = [zizmor, "--offline", "--no-exit-codes", "--strict-collection", "--no-progress", "--color", "never", "--format", "sarif"]
    r = subprocess.run(cmd + targets, cwd=root, capture_output=True, text=True)
    if r.returncode != 0:
        raise ScanError(f"zizmor failed (exit {r.returncode}): {(r.stderr or r.stdout)[-1500:].strip()}")
    try:
        sarif = json.loads(r.stdout)
    except json.JSONDecodeError as e:
        raise ScanError(f"zizmor's output is not JSON: {e}")
    return sarif, set(re.findall(r"completed (\S+)", r.stderr))


# ---------------------------------------------------------------------------------------------------------------------
# Baseline
# ---------------------------------------------------------------------------------------------------------------------

BASELINE_HEADER = """# SAST scan baseline (dev/sast-scan; docs/SAST_SCAN.md).
#
# Every known finding, one per line: <tool>/<rule> <file> <hash of the flagged code> | <disposition>
#   disposition: `untriaged`, or `accepted: <why the risk is acceptable, and what would end it>`,
#                or `false-positive: <why the tool is wrong here>`, or `fixing: <the change under way>`
#
# The key is the flagged code's hash, not its line number: moving code does not change it, editing the flagged line does
# (the finding then needs a decision again). The scan fails on a new finding at or above the gate (High); the rest are
# reported. `dev/sast-scan --update-baseline` rewrites this file from a scan, keeping every disposition.
"""


def parse_baseline(text: str) -> dict:
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, _, disposition = line.partition("|")
        key = " ".join(key.split())
        if len(key.split(" ")) != 3:
            raise ScanError(f"baseline line is not '<tool>/<rule> <file> <hash> | <disposition>': {line}")
        out[key] = disposition.strip() or "untriaged"
    return out


def render_baseline(findings: list, old: dict) -> str:
    lines = [BASELINE_HEADER]
    lines += [f"{k} | {old.get(k, 'untriaged')}" for k in sorted({f.key for f in findings})]
    return "\n".join(lines) + "\n"


def apply_baseline(findings: list, baseline: dict) -> list:
    """Marks each finding new or known; returns the baseline keys nothing matches (stale)."""
    found = set()
    for f in findings:
        if f.key in baseline:
            f.status, f.disposition = "known", baseline[f.key]
            found.add(f.key)
        else:
            f.status, f.disposition = "new", ""
    return sorted(set(baseline) - found)


def parse_exceptions(text: str) -> dict:
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        path, _, reason = line.partition("|")
        if not reason.strip():
            raise ScanError(f"coverage exception without a reason: {line}")
        out[path.strip()] = reason.strip()
    return out


@dataclass
class Verdict:
    passed: bool
    gating: list  # new findings at or above the gate
    reasons: list


def decide(findings: list, fail_on: str, problems: list) -> Verdict:
    gate = severity_rank(fail_on)
    gating = [f for f in findings if f.status == "new" and severity_rank(f.severity) <= gate]
    reasons = list(problems)
    if gating:
        reasons.append(f"{plural(len(gating), 'new finding', 'new findings')} at {fail_on} or above, not in the baseline")
    return Verdict(not reasons, gating, reasons)


# ---------------------------------------------------------------------------------------------------------------------
# Coverage
# ---------------------------------------------------------------------------------------------------------------------


def tracked_files(root: Path) -> list:
    r = subprocess.run(["git", "ls-files"], cwd=root, capture_output=True, text=True)
    if r.returncode != 0:
        raise ScanError(f"git ls-files failed: {r.stderr.strip()}")
    return [p for p in r.stdout.splitlines() if p]


def language_table(tracked: list, ran=None) -> list:
    """[(language, files, how it is covered)], each tracked file counted for the first language that claims it. `ran` is the set of
    tools that ran (all of them when not given); a language none of whose tools ran says so."""
    counts = [0] * len(LANGUAGES)
    for p in tracked:
        if p.startswith(CANARY_DIR):
            continue
        for i, (_, matches, _, _) in enumerate(LANGUAGES):
            if matches(p):
                counts[i] += 1
                break
    out = []
    for i, (name, _, tools, fallback) in enumerate(LANGUAGES):
        if not counts[i]:
            continue
        used = [TOOL_NAMES[t] for t in tools if ran is None or t in ran]
        out.append((name, counts[i], ", ".join(used) if used else fallback))
    return out


def main_scala(tracked: list) -> list:
    matches = LANGUAGES[0][1]
    return sorted(p for p in tracked if matches(p))


def check_source_coverage(semgrep: dict, tracked: list, exceptions: dict) -> list:
    """Every tracked main Scala file was parsed, or has an exception; an exception for a file that parsed is stale."""
    wanted = main_scala(tracked)
    scanned = set(semgrep.get("paths", {}).get("scanned", []))
    failed = {e.get("path") for e in semgrep.get("errors", []) if e.get("path")}
    problems = []
    unparsed = [p for p in wanted if p in failed or p not in scanned]
    for p in unparsed:
        if p not in exceptions:
            why = next((e.get("message", "").strip().splitlines()[0] for e in semgrep.get("errors", [])
                        if e.get("path") == p), "not scanned")
            problems.append(f"Semgrep did not analyse {p} ({why[:100]}): fix the file, or give it a reason in "
                            f".github/sast/coverage-exceptions.txt")
    for p in sorted(exceptions):
        if p not in unparsed:
            problems.append(f"coverage exception for {p} is stale: the file is {'parsed now' if p in wanted else 'not a main Scala source'}"
                            f", remove it from .github/sast/coverage-exceptions.txt")
    return problems


def check_canary(found_rules: set, expected: list, tool: str) -> list:
    missing = [e for e in expected if e not in found_rules]
    return [f"the {tool} canary was not detected ({', '.join(missing)} not reported on .github/sast/canaries): the scan "
            f"cannot be trusted to find anything"] if missing else []


# ---------------------------------------------------------------------------------------------------------------------
# Running the tools
# ---------------------------------------------------------------------------------------------------------------------


def run(cmd: list, cwd: Path, what: str, ok=(0,), capture: bool = True) -> subprocess.CompletedProcess:
    r = subprocess.run(cmd, cwd=cwd, capture_output=capture, text=True)
    if r.returncode not in ok:
        tail = (r.stderr or r.stdout or "")[-1500:]
        raise ScanError(f"{what} failed (exit {r.returncode}): {tail.strip()}")
    return r


def semgrep_scan(semgrep: str, configs: list, targets: list, root: Path, excludes: list) -> dict:
    cmd = [semgrep, "scan", "--metrics=off", "--disable-version-check", "--json", "--quiet"]
    for c in configs:
        cmd += ["--config", str(c)]
    for e in excludes:
        cmd += ["--exclude", e]
    cmd += ["--include", "*.scala"] + targets
    r = run(cmd, root, "semgrep", ok=(0, 1))
    try:
        return json.loads(r.stdout)
    except json.JSONDecodeError as e:
        raise ScanError(f"semgrep's output is not JSON: {e}")


# what this repository's own methods do to the text passed through them, for Find Security Bugs (see the file)
TAINT_CONFIG = Path(__file__).resolve().parents[1] / "sast" / "spotbugs-taint.txt"


def spotbugs_scan(java: str, classpath: str, plugin: str, classes: Path, aux: str, out: Path) -> dict:
    cmd = [java, "-Xmx3g", f"-Dfindsecbugs.taint.customconfigfile={TAINT_CONFIG}", "-cp", classpath,
           "edu.umd.cs.findbugs.FindBugs2", "-pluginList", plugin, "-effort:default", "-low", "-sarif", "-output", str(out)]
    if aux:
        cmd += ["-auxclasspath", aux]
    cmd.append(str(classes))
    r = run(cmd, classes.parent, "spotbugs", ok=(0, 1, 2, 4, 6))
    try:
        return json.loads(out.read_text())
    except (OSError, json.JSONDecodeError) as e:
        # a JVM that cannot start (a missing jar, a missing class) also exits 1, which is an accepted status: say what it printed
        tail = (r.stderr or r.stdout or "").strip()[-600:]
        raise ScanError(f"spotbugs wrote no readable SARIF for {classes}: {e}" + (f"; it printed: {tail}" if tail else ""))


def sbt_classpath(sbt: str, module_dir: Path, build: bool) -> str:
    """The module's dependency classpath (what SpotBugs needs to resolve the classes the code calls), compiling first."""
    cmd = [sbt, "-batch", "-error"] + (["compile"] if build else []) + ["export Compile/dependencyClasspath"]
    r = run(cmd, module_dir, f"sbt compile in {module_dir.name}")
    lines = [re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", l).strip() for l in r.stdout.splitlines()]
    cps = [l for l in lines if l and not l.startswith("[") and ("/" in l or ".jar" in l)]
    return cps[-1] if cps else ""


def bytecode_modules(root: Path) -> list:
    data = json.loads((root / "modules.json").read_text())
    return [m["name"] for m in data["modules"] if m.get("sastBytecode", True)]


def classes_dir(module_dir: Path) -> Optional[Path]:
    for d in sorted((module_dir / "target").glob("scala-*/classes")):
        if any(d.rglob("*.class")):
            return d
    return None


# ---------------------------------------------------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------------------------------------------------


def fence(f: Finding) -> list:
    if not f.snippet:
        return []
    width = len(str(f.snippet[-1][0]))
    body = []
    for n, text in f.snippet:
        mark = ">" if f.line <= n <= f.end_line else " "
        body.append(f"{mark}{str(n).rjust(width)} {text.rstrip()}")
    return ["```", *body, "```"]


BLOB_BASE = ""  # https://github.com/<owner>/<repo>/blob/<sha>, so a finding's file:line opens the code on a phone


def where_link(f: Finding) -> str:
    return f"[{f.where}]({BLOB_BASE}/{f.path}#L{f.line})" if BLOB_BASE else f"`{f.where}`"


def cwe_links(f: Finding) -> str:
    return ", ".join(f"[{c}](https://cwe.mitre.org/data/definitions/{c.split('-')[1]}.html)" for c in f.cwe)


def finding_details(f: Finding, open_: bool = False) -> list:
    tail = f" · {f.status}" if f.status == "new" else ""
    lines = ["<details open>" if open_ else "<details>",
             f"<summary>{SEVERITY_ICON[f.severity]} <b>{f.title}</b> · <code>{f.where}</code>{tail}</summary>", ""]
    if BLOB_BASE:
        lines += [f"Open it: {where_link(f)}", ""]
    lines.append(f"**{f.severity}** · {TOOL_NAMES[f.tool]} `{f.rule}`" + (f" · {cwe_links(f)}" if f.cwe else ""))
    lines.append("")
    lines += fence(f)
    if f.snippet:
        lines.append("")
    lines.append(f"**What it means and how to fix it:** {f.message}")
    if f.references:
        lines.append("")
        lines += [f"- {r}" for r in f.references[:3]]
    if f.status == "known":
        lines.append("")
        lines.append(f"**Baseline:** {f.disposition}")
    lines += ["", "</details>"]
    return lines


GROUP_LIMIT = 40


def group_details(group: list) -> list:
    """One kind of finding, collapsed: what it means and how to fix it once, then every place it is."""
    lead = group[0]
    summary = f"{SEVERITY_ICON[lead.severity]} <b>{lead.title}</b> · {plural(len(group), 'place', 'places')} · {TOOL_NAMES[lead.tool]}"
    lines = ["<details>", f"<summary>{summary}</summary>", "",
             f"**{lead.severity}** · `{lead.rule}`" + (f" · {cwe_links(lead)}" if lead.cwe else ""), "",
             f"**What it means and how to fix it:** {lead.message}", ""]
    for f in group[:GROUP_LIMIT]:
        lines.append(f"- {where_link(f)}" + ("" if not f.disposition or f.disposition.startswith("untriaged")
                                              else f" · {f.disposition.split(':')[0]}"))
    if len(group) > GROUP_LIMIT:
        lines.append(f"- … and {len(group) - GROUP_LIMIT} more in the full report")
    return lines + ["", "</details>"]


def grouped(findings: list) -> list:
    """[[findings of one rule]], the most severe rule first, then the one with most places."""
    by_rule: dict = {}
    for f in findings:
        by_rule.setdefault(f.rule_ref, []).append(f)
    groups = [sorted(g, key=sort_key) for g in by_rule.values()]
    return sorted(groups, key=lambda g: (severity_rank(g[0].severity), -len(g), g[0].rule_ref))


def severity_line(findings: list) -> str:
    return " · ".join(f"{SEVERITY_ICON[s]} {n} {s.lower()}" for s in SEVERITIES if (n := sum(f.severity == s for f in findings)))


def tool_line(findings: list) -> str:
    return " · ".join(f"{n} from {TOOL_NAMES[t]}" for t in TOOL_ORDER if (n := sum(f.tool == t for f in findings)))


def coverage_lines(report: dict) -> list:
    cov = report["coverage"]
    out = ["| Code | Files | Scanned by |", "|---|---:|---|"]
    out += [f"| {n} | {c} | {how} |" for n, c, how in cov["languages"]]
    return out


def render_markdown(report: dict, findings: list, stale: list, verdict: Verdict) -> str:
    cov = report["coverage"]
    title = "PASSED" if verdict.passed else "FAILED"
    out = [f"# SAST scan: {title}", ""]
    if verdict.reasons:
        out += ["**Fails because:** " + "; ".join(verdict.reasons) + ".", ""]
    tools = ", ".join(f"{k} {v}" for k, v in report["tools"].items())
    out.append(f"Scanned {report['scanned']} with {tools}{' (the newest of each, not the pinned releases)' if report['floating'] else ''}. "
               f"{plural(len(findings), 'finding', 'findings')}: {sum(f.status == 'new' for f in findings)} new, "
               f"{sum(f.status == 'known' for f in findings)} in the baseline "
               f"({sum(f.disposition.startswith('untriaged') for f in findings)} untriaged).")
    out.append("")
    if report.get("behind"):
        out += ["**Pinned tools behind the newest:** " + ", ".join(report["behind"]) + " (`.github/sast/tools.json`).", ""]
    if findings:
        out += [severity_line(findings), "", tool_line(findings), ""]
    out += ["## What was scanned", ""] + coverage_lines(report) + [""]
    out += ["## Coverage checks", ""]
    for line in cov["checks"]:
        out.append(f"- {line}")
    out += [f"- **Problem:** {p}" for p in cov["problems"]]
    out.append("")
    for heading, group in (("New", [f for f in findings if f.status == "new"]), ("Known", [f for f in findings if f.status == "known"])):
        if group:
            out += [f"## {heading} ({len(group)})", ""]
            for f in group:
                out += finding_details(f, open_=heading == "New") + [""]
    if stale:
        out += [f"## Baseline entries nothing matches ({len(stale)})", "",
                "The code was fixed, moved or changed. Remove them with `./dev/sast-scan --update-baseline`:", ""]
        out += [f"- `{k}`" for k in stale] + [""]
    return "\n".join(out)


def render_comment(report: dict, findings: list, stale: list, verdict: Verdict, run_url: Optional[str] = None) -> str:
    cov = report["coverage"]
    new = [f for f in findings if f.status == "new"]
    out = [COMMENT_MARKER]
    if cov["problems"]:
        out += ["## ❌ SAST scan", "", "**The scan's coverage checks failed, so its result can't be trusted:**"]
        out += [f"- {p}" for p in cov["problems"]]
    elif not verdict.passed:
        out += ["## ❌ SAST scan", "",
                f"**{plural(len(verdict.gating), 'new finding', 'new findings')}** at {report['failOn']} or above, not in the "
                "baseline. Fix them, or record them: `./dev/sast-scan --update-baseline`, then give each new line in "
                "`.github/sast/baseline.txt` a reason."]
    else:
        out += ["## ✅ SAST scan", "", f"No new finding at {report['failOn']} or above."]
    out.append("")
    shown_new = sorted(new, key=sort_key)
    if shown_new:
        out += [f"### New ({len(shown_new)})", ""]
        budget, used = COMMENT_LIMIT // 2, 0  # the worst first, as many as fit in half the comment
        for i, f in enumerate(shown_new):
            block = finding_details(f, open_=f in verdict.gating) + [""]
            used += sum(len(l) + 1 for l in block)
            if used > budget and i:
                out += [f"_{plural(len(shown_new) - i, 'more new finding', 'more new findings')} in the full report._", ""]
                break
            out += block
    if stale:
        out += [f"### Baseline entries nothing matches ({len(stale)})", "",
                "Fixed or changed. `./dev/sast-scan --update-baseline` removes them.", ""]
    known = [f for f in findings if f.status == "known"]
    out += [f"### Known findings: {len(known)}", ""]
    groups = []
    if known:
        out += [severity_line(known), "", tool_line(known), ""]
        untriaged = sum(f.disposition.startswith("untriaged") for f in known)
        if untriaged:
            out += [f"{untriaged} still untriaged in the baseline.", ""]
        out += ["Tap a kind to see what it means, how to fix it, and every place it is.", ""]
        groups = ["\n".join(group_details(g)) + "\n" for g in grouped(known)]
    # what ends the comment must survive its size limit: only the per-kind groups are trimmed to make room for it
    tail = []
    languages = "; ".join(f"{n} {c}: {how}" for n, c, how in cov["languages"] if how.startswith("not"))
    if languages:
        tail += [f"**Not scanned yet:** {languages}.", ""]
    if run_url:
        tail += [f"📄 **[Full report: every finding and how to fix it]({run_url})**", ""]
    tools = " · ".join(f"{k} {v}" for k, v in report["tools"].items())
    tail.append(f"<sub>{cov['summary']} · {tools}</sub>")
    head_text, tail_text = "\n".join(out) + "\n", "\n".join(tail) + "\n"
    room = COMMENT_LIMIT - len(head_text) - len(tail_text) - 300
    kept, used = [], 0
    for g in groups:
        if used + len(g) + 1 > room:
            break
        kept.append(g)
        used += len(g) + 1
    omitted = len(groups) - len(kept)
    middle = "\n".join(kept) + ("\n" if kept else "")
    if omitted:
        middle += f"_{plural(omitted, 'more kind', 'more kinds')} of finding in the full report._\n\n"
    return head_text + middle + tail_text


def render_console(report: dict, findings: list, stale: list, verdict: Verdict) -> str:
    out = [f"SAST scan: {'PASSED' if verdict.passed else 'FAILED'}"]
    if verdict.reasons:
        out.append("  fails because: " + "; ".join(verdict.reasons))
    out.append(f"  {plural(len(findings), 'finding', 'findings')}: " + (severity_line(findings).replace("🔴", "").replace("🟠", "")
               .replace("🟡", "").replace("⚪", "") or "none") + f"  ({sum(f.status == 'new' for f in findings)} new)")
    for f in sorted(findings, key=sort_key):
        mark = "NEW " if f.status == "new" else "    "
        out.append(f"  {mark}{f.severity:<8} {f.rule_ref:<55} {f.where}")
    for k in stale:
        out.append(f"  STALE (remove from baseline): {k}")
    return "\n".join(out)


# ---------------------------------------------------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------------------------------------------------


def scan(args) -> int:
    root = Path(args.root).resolve()
    out_dir = Path(args.out or root / "target" / "sast").resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    sast_dir = root / ".github" / "sast"
    tracked = tracked_files(root)
    global BLOB_BASE
    env = os.environ
    BLOB_BASE = args.blob_base or (f"{env['GITHUB_SERVER_URL']}/{env['GITHUB_REPOSITORY']}/blob/{env['GITHUB_SHA']}"
                                   if all(k in env for k in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_SHA")) else "")
    versions = json.loads(args.versions) if args.versions else {}
    checks, problems = [], []

    # 1. the source scan
    configs = [Path(args.gitlab_rules) / "scala", Path(args.custom_rules or sast_dir / "semgrep" / "invaract.yml")]
    excludes = ["target", "node_modules", ".github/sast"]
    semgrep = semgrep_scan(args.semgrep, configs, ["."], root, excludes)
    findings = findings_from_semgrep(semgrep, root)
    scanned = [p for p in semgrep.get("paths", {}).get("scanned", []) if p.endswith(".scala")]
    checks.append(f"Semgrep parsed {len(scanned)} Scala files with {len(configs)} rule sets "
                  f"({len(list(Path(args.gitlab_rules, 'scala').rglob('rule-*.yml')))} GitLab rules and this repository's own).")

    # 2. the bytecode scan, a module at a time
    skipped_total, modules_done = 0, []
    if args.spotbugs_classpath:
        for module in (args.module or bytecode_modules(root)):
            module_dir = root / module
            aux = sbt_classpath(args.sbt, module_dir, build=not args.no_build) if args.sbt else ""
            classes = classes_dir(module_dir)
            if classes is None:
                problems.append(f"{module} has no compiled classes for SpotBugs to analyse")
                continue
            sarif = spotbugs_scan(args.java, args.spotbugs_classpath, args.findsecbugs, classes, aux, out_dir / f"spotbugs-{module}.sarif")
            found, skipped = findings_from_spotbugs(sarif, module, root, tracked)
            findings += found
            skipped_total += skipped
            modules_done.append(module)
        checks.append(f"SpotBugs with Find Security Bugs analysed the classes of {len(modules_done)} modules "
                      f"({', '.join(modules_done)}); {skipped_total} other patterns it reported (compiler-generated code, naming) "
                      f"are not security findings and are left out.")

    # 3. the workflows, and what CodeQL found (it runs in its own CI job, which hands its SARIF over)
    ran = {SOURCE_TOOL} | ({BYTECODE_TOOL} if args.spotbugs_classpath else set())
    workflow_files = zizmor_expected(tracked)
    zizmor_canaries, codeql_canaries, codeql_names = set(), set(), []
    codeql_languages = [l for l in (args.codeql_languages or DEFAULT_CODEQL_LANGUAGES).split(",") if l]
    if args.zizmor:
        ran.add(ZIZMOR_TOOL)
        targets = [t for t in (".github/workflows", ".github/actions", ".github/dependabot.yml") if (root / t).exists()]
        sarif, audited = zizmor_scan(args.zizmor, targets, root)
        found, _ = findings_from_sarif(sarif, root)
        findings += found
        problems += check_zizmor_coverage(audited, tracked)
        checks.append(f"zizmor audited {len([p for p in workflow_files if p in audited])} of the {len(workflow_files)} workflow, action and "
                      f"Dependabot files (offline: its online audits, such as known-vulnerable actions, are not run).")
    if args.codeql_sarif:
        ran.add(CODEQL_TOOL)
        found, can, codeql_names = read_sarif_dir(Path(args.codeql_sarif), root)
        findings += found
        codeql_canaries = can.get(CODEQL_TOOL, set())
        problems += check_codeql(codeql_languages, codeql_names, codeql_canaries)
        checks.append(f"CodeQL analysed {', '.join(codeql_languages)} (the default query suite); each language's canary was reported.")

    # 4. the canaries
    if not args.no_canary:
        canary_dir = sast_dir / "canaries"
        sem = semgrep_scan(args.semgrep, configs, [str(canary_dir.relative_to(root))], root, [])
        found_rules = {r["check_id"].split(".")[-1] for r in sem.get("results", [])}
        problems += check_canary(found_rules, SOURCE_CANARY_EXPECTED, "Semgrep")
        if args.spotbugs_classpath:
            with tempfile.TemporaryDirectory() as tmp:
                tmp = Path(tmp)
                (tmp / "classes").mkdir()
                run([args.javac, "-d", str(tmp / "classes"), str(canary_dir / "Canary.java")], root, "javac on the canary")
                sarif = spotbugs_scan(args.java, args.spotbugs_classpath, args.findsecbugs, tmp / "classes", "", tmp / "canary.sarif")
                hits = {r["ruleId"] for run_ in sarif.get("runs", []) for r in run_.get("results", [])}
            problems += check_canary(hits, [BYTECODE_CANARY_EXPECTED], "SpotBugs")
        if args.zizmor:
            sarif, _ = zizmor_scan(args.zizmor, [str((canary_dir / "canary-workflow.yml").relative_to(root))], root)
            _, can = findings_from_sarif(sarif, root)
            problems += check_canary(can.get(ZIZMOR_TOOL, set()), ZIZMOR_CANARY_EXPECTED, "zizmor")
        said = ["Semgrep reported the known-bad file it is given (a weak digest and a Java deserialization)"]
        if args.spotbugs_classpath:
            said.append("SpotBugs its own (a path traversal)")
        if args.zizmor:
            said.append("zizmor its own (an unpinned action and a template injection)")
        checks.append("Canaries: " + "; ".join(said) + ".")

    # 5. what no tool read
    exceptions_path = Path(args.exceptions or sast_dir / "coverage-exceptions.txt")
    exceptions = parse_exceptions(exceptions_path.read_text()) if exceptions_path.is_file() else {}
    problems += check_source_coverage(semgrep, tracked, exceptions)
    if exceptions:
        checks.append(f"{plural(len(exceptions), 'file', 'files')} Semgrep cannot parse, each with a recorded reason: " +
                      ", ".join(f"`{p}`" for p in sorted(exceptions)) + " (SpotBugs still analyses their classes).")

    # 6. baseline and gate
    assign_keys(findings)
    baseline_path = Path(args.baseline or sast_dir / "baseline.txt")
    baseline = parse_baseline(baseline_path.read_text()) if baseline_path.is_file() else {}
    if args.update_baseline:
        baseline_path.write_text(render_baseline(findings, baseline))
        baseline = parse_baseline(baseline_path.read_text())
        print(f"Wrote {baseline_path.relative_to(root) if baseline_path.is_relative_to(root) else baseline_path} "
              f"({len(baseline)} entries).")
    stale = apply_baseline(findings, baseline)
    findings.sort(key=sort_key)
    verdict = decide(findings, args.fail_on, problems)

    table = language_table(tracked, ran)
    report = {
        "scanned": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "tools": versions, "floating": bool(args.floating), "behind": json.loads(args.behind) if args.behind else [],
        "failOn": args.fail_on, "passed": verdict.passed, "reasons": verdict.reasons,
        "coverage": {"languages": table, "checks": checks, "problems": problems,
                     "summary": " · ".join(
                         [f"{len(scanned)} Scala files", f"{len(modules_done)} modules' bytecode"] +
                         ([f"{len(workflow_files)} workflow files"] if args.zizmor else []) +
                         ([f"CodeQL: {', '.join(codeql_languages)}"] if args.codeql_sarif else []) +
                         ["canaries " + ("✓" if not any("canary" in p for p in problems) and not args.no_canary else "✗")])},
        "findings": [f.to_json() for f in findings], "stale": stale,
    }
    (out_dir / "report.json").write_text(json.dumps(report, indent=1))
    md = render_markdown(report, findings, stale, verdict)
    (out_dir / "report.md").write_text(md)
    (out_dir / "comment.md").write_text(render_comment(report, findings, stale, verdict, args.run_url))
    print(render_console(report, findings, stale, verdict))
    print(f"Report: {out_dir / 'report.md'}")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        limit = 900_000
        with open(summary, "a") as fh:
            fh.write((md if len(md) <= limit else md[:limit] + "\n\n(cut: the whole report is in the job's artifact)\n") + "\n")
    return 0 if verdict.passed else 1


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--root", default=Path(__file__).resolve().parents[2], help="the repository")
    p.add_argument("--out", help="where to write the report (default: target/sast)")
    p.add_argument("--semgrep", required=True, help="the semgrep executable")
    p.add_argument("--gitlab-rules", required=True, help="a checkout of GitLab's sast-rules")
    p.add_argument("--custom-rules", help="this repository's Semgrep rules (default: .github/sast/semgrep/invaract.yml)")
    p.add_argument("--spotbugs-classpath", help="the classpath SpotBugs runs with (omit to skip the bytecode scan)")
    p.add_argument("--findsecbugs", help="the Find Security Bugs plugin jar")
    p.add_argument("--zizmor", help="the zizmor executable (omit to skip the workflow audit)")
    p.add_argument("--codeql-sarif", help="a directory of the SARIF files CodeQL's analysis wrote (omit to skip CodeQL's results)")
    p.add_argument("--codeql-languages", help=f"the languages CodeQL was asked to analyse, comma-separated (default: {DEFAULT_CODEQL_LANGUAGES})")
    p.add_argument("--java", default="java")
    p.add_argument("--javac", default="javac")
    p.add_argument("--sbt", default="sbt", help="sbt, to compile each module and read its classpath")
    p.add_argument("--no-build", action="store_true", help="the modules' classes are already compiled")
    p.add_argument("--module", action="append", help="scan only this module's bytecode (repeatable)")
    p.add_argument("--no-canary", action="store_true")
    p.add_argument("--baseline")
    p.add_argument("--exceptions")
    p.add_argument("--fail-on", default="High", choices=SEVERITIES, help="fail on a new finding at this severity or above")
    p.add_argument("--update-baseline", action="store_true")
    p.add_argument("--versions", help="JSON of the tool versions used, for the report")
    p.add_argument("--floating", action="store_true", help="the tools are the newest releases, not the pinned ones")
    p.add_argument("--behind", help="JSON list of the pinned tools that are behind the newest")
    p.add_argument("--blob-base", help="https://github.com/<owner>/<repo>/blob/<sha>, for links to the code (CI sets it)")
    p.add_argument("--run-url", help="(CI) the run's page, which the pull request comment links to")
    args = p.parse_args(argv)
    if args.spotbugs_classpath and not args.findsecbugs:
        p.error("--spotbugs-classpath needs --findsecbugs")
    try:
        return scan(args)
    except ScanError as e:
        print(f"SAST scan could not run: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
