#!/usr/bin/env python3
"""One pull request comment for all the security scans, and only when they found something new.

  scan_comment.py REPORTS_DIR     (test.yml's `scan-comment` job, once both scans have finished)

REPORTS_DIR holds the scans' downloaded artifacts, `foss-report-<module>` and `sast-report`, each with the report.json and
comment.md the scan wrote. What is new is a finding not in a baseline, a baseline entry no longer found, or a
scan that failed, could not be trusted or could not run. Each such scan's own comment goes in, up to its list of already known
findings, which the run page has. When nothing is new no comment is posted; one posted earlier on this pull request is changed to
say so, so that a solved problem does not stay on the page.

Environment: FOSS_RESULT and SAST_RESULT (how each scan's jobs ended), RUN_URL, and to post: GH_TOKEN, GITHUB_REPOSITORY and PR.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

MARKER = "<!-- invaract-scans -->"
LIMIT = 60_000  # GitHub takes 65,536 characters
KNOWN = re.compile(r"^### (?:All known|Known) findings", re.M)


def is_new(report):
    return bool(report["coverage"]["problems"] or report["reasons"] or any(f["status"] == "new" for f in report["findings"]))


def section(comment):
    """A scan's own comment without its marker, up to its list of known findings."""
    return KNOWN.split(re.sub(r"\A<!--.*?-->\n", "", comment), maxsplit=1)[0].strip()


def cut(text, room):
    if len(text) <= room:
        return text
    kept = text[:room - 60]
    if "</details>" in kept:
        kept = kept[: kept.rindex("</details>") + len("</details>")]
    return kept + "\n\n(Cut to fit a comment: the full report has the rest.)"


def read_reports(folder):
    """[(name, kind, report, comment)] of each scan that wrote a report."""
    found = []
    for path in sorted(Path(folder).rglob("report.json")):  # a lone artifact is downloaded without a folder of its own
        report = json.loads(path.read_text(encoding="utf-8"))
        kind, label = ("foss", f"FOSS scan: {report['module']}") if "module" in report else ("sast", "SAST scan")
        comment = path.parent / "comment.md"
        found.append((label, kind, report, comment.read_text(encoding="utf-8") if comment.is_file() else f"## {label}"))
    return found


def compose(reports, results, run_url):
    """The comment, or None when there is nothing new to say. `results` is how each kind of scan's jobs ended."""
    sections = [section(comment) for _, _, report, comment in reports if is_new(report)]
    for kind, name in (("foss", "FOSS scan"), ("sast", "SAST scan")):
        explained = any(k == kind and not report["passed"] for _, k, report, _ in reports)
        if results[kind] in ("failure", "cancelled") and not explained:
            sections.append(f"## ❌ {name}\n\nA scan could not run, or did not finish: the run says why.")
    if not sections:
        return None
    clean = [label for label, _, report, _ in reports if not is_new(report)]
    tail = f"📄 **[Full report: every finding and how to fix it]({run_url})**\n"
    if clean:
        tail = f"Nothing new: {', '.join(clean)}.\n\n{tail}"
    room = (LIMIT - len(tail) - 100) // len(sections) - 10
    return "\n\n".join([MARKER + "\n" + cut(sections[0], room), *(cut(s, room) for s in sections[1:]), tail])


def resolved(run_url):
    return f"{MARKER}\n## ✅ Security scans\n\nWhat was reported here is resolved: nothing new. [The run]({run_url})\n"


def gh(*args):
    return subprocess.run(["gh", "api", *args], check=True, capture_output=True, text=True).stdout


def post(body, run_url):
    issue = f"repos/{os.environ['GITHUB_REPOSITORY']}/issues"
    ids = gh("--paginate", f"{issue}/{os.environ['PR']}/comments?per_page=100",
             "--jq", f'.[] | select(.user.type == "Bot" and (.body | startswith("{MARKER}"))) | .id').split()
    if body is None and not ids:
        return "Nothing new: no comment."
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "body.md"
        path.write_text(body or resolved(run_url), encoding="utf-8")
        if ids:
            gh("-X", "PATCH", f"{issue}/comments/{ids[0]}", "-F", f"body=@{path}")
            return "Updated the pull request's scan comment."
        gh("-X", "POST", f"{issue}/{os.environ['PR']}/comments", "-F", f"body=@{path}")
        return "Commented on the pull request."


def main(argv):
    run_url = os.environ["RUN_URL"]
    results = {"foss": os.environ["FOSS_RESULT"], "sast": os.environ["SAST_RESULT"]}
    print(post(compose(read_reports(argv[1]), results, run_url), run_url))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
