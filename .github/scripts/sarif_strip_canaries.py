#!/usr/bin/env python3
"""Copies SARIF files, leaving out the results in .github/sast/canaries.

    sarif_strip_canaries.py SOURCE_DIR TARGET_DIR

The SAST scan keeps CodeQL's canary results (they prove CodeQL analysed each language: sast_scan.py), but they are deliberately
vulnerable files, so uploading them to GitHub's code scanning would put real alerts in the Security tab and on every pull request.
sast-scan.yml uploads what this writes instead.
"""

import json
import re
import sys
from pathlib import Path

CANARY_DIR = ".github/sast/canaries/"


def uri_of(result: dict) -> str:
    locations = result.get("locations") or [{}]
    return locations[0].get("physicalLocation", {}).get("artifactLocation", {}).get("uri", "")


def strip(sarif: dict) -> tuple:
    """(the same SARIF without results inside the canaries, how many were left out). Nothing else in it changes."""
    left_out = 0
    for run in sarif.get("runs", []):
        kept = [r for r in run.get("results", []) if not re.sub(r"^(\./)+", "", uri_of(r)).startswith(CANARY_DIR)]
        left_out += len(run.get("results", [])) - len(kept)
        if "results" in run:
            run["results"] = kept
    return sarif, left_out


def main(argv: list) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    source, target = Path(argv[0]), Path(argv[1])
    target.mkdir(parents=True, exist_ok=True)
    total = 0
    for path in sorted(source.glob("*.sarif")):
        sarif, left_out = strip(json.loads(path.read_text()))
        (target / path.name).write_text(json.dumps(sarif))
        total += left_out
        print(f"{path.name}: {left_out} canary results left out")
    print(f"{total} canary results left out of the upload.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
