#!/usr/bin/env python3
"""Pins every `uses: owner/repo@tag` in the workflows and composite actions to the commit the tag points at.

    dev/pin-actions [--check] [--dry-run] [PATH ...]

`uses: actions/checkout@v7` becomes `uses: actions/checkout@<40-hex commit> # v7`. A tag can be moved to different code after the
fact (the way a compromised action reaches every repository that references it), a commit cannot; the comment keeps the version
readable, and Dependabot's github-actions updater reads both and bumps them together. The SAST scan's workflow audit (zizmor)
fails a pull request that adds an action by tag, and this is the fix.

The commit is resolved with `git ls-remote` against the action's public repository (a tag's peeled commit when it is annotated,
else what the tag or branch names): nothing is guessed, and nothing is pinned to a ref that does not resolve. Local actions
(`./path`), Docker images (`docker://`) and references that are already a commit are left alone.

    --check     print what would change and exit 1 if anything would (changes nothing)
    --dry-run   print what would change (changes nothing, exits 0)
"""

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
USES = re.compile(r"^(?P<head>\s*(?:-\s+)?uses:\s*)(?P<q>['\"]?)(?P<action>[\w.-]+/[\w.-]+(?:/[\w./-]+)?)@(?P<ref>[\w./-]+)(?P=q)(?P<tail>\s*(?:#.*)?)$")
SHA = re.compile(r"^[0-9a-f]{40}$")


class PinError(Exception):
    pass


def repo_of(action: str) -> str:
    """owner/repo from owner/repo/sub/path (an action inside a repository, like github/codeql-action/init)."""
    return "/".join(action.split("/")[:2])


def resolve(repo: str, ref: str) -> str:
    """The commit `ref` (a tag, or else a branch) of github.com/<repo> names, through git ls-remote."""
    url = f"https://github.com/{repo}.git"
    r = subprocess.run(["git", "ls-remote", url, f"refs/tags/{ref}", f"refs/tags/{ref}^{{}}", f"refs/heads/{ref}"],
                       capture_output=True, text=True, timeout=120)
    if r.returncode != 0:
        raise PinError(f"git ls-remote {url} failed: {(r.stderr or r.stdout).strip()[-300:]}")
    refs = {}
    for line in r.stdout.splitlines():
        sha, _, name = line.partition("\t")
        refs[name.strip()] = sha.strip()
    for name in (f"refs/tags/{ref}^{{}}", f"refs/tags/{ref}", f"refs/heads/{ref}"):  # the peeled commit of an annotated tag first
        if name in refs and SHA.match(refs[name]):
            return refs[name]
    raise PinError(f"{repo} has no tag or branch '{ref}'")


def workflow_files(root: Path, paths: list) -> list:
    if paths:
        return [Path(p) for p in paths]
    files = sorted((root / ".github" / "workflows").glob("*.y*ml"))
    files += sorted((root / ".github" / "actions").glob("**/action.y*ml"))
    return files


def pin_text(text: str, resolver) -> tuple:
    """(the text with every action pinned, [(line number, action, ref, sha)]); a `# comment` already on the line is kept after the
    version comment."""
    changes, out = [], []
    for n, line in enumerate(text.split("\n"), 1):
        m = USES.match(line)
        if not m or SHA.match(m["ref"]) or m["action"].startswith(("./", "docker:")):
            out.append(line)
            continue
        sha = resolver(repo_of(m["action"]), m["ref"])
        existing = m["tail"].strip().lstrip("#").strip()
        comment = m["ref"] + (f" ({existing})" if existing else "")
        out.append(f"{m['head']}{m['q']}{m['action']}@{sha}{m['q']} # {comment}")
        changes.append((n, m["action"], m["ref"], sha))
    return "\n".join(out), changes


def main(argv: list, resolver=resolve, root: Path = ROOT) -> int:
    check, dry = "--check" in argv, "--dry-run" in argv
    paths = [a for a in argv if not a.startswith("--")]
    total = 0
    cache: dict = {}

    def cached(repo, ref):
        if (repo, ref) not in cache:
            cache[(repo, ref)] = resolver(repo, ref)
        return cache[(repo, ref)]

    try:
        for path in workflow_files(root, paths):
            text = Path(path).read_text()
            new, changes = pin_text(text, cached)
            for n, action, ref, sha in changes:
                print(f"{path}:{n}: {action}@{ref} -> {sha[:12]}")
            total += len(changes)
            if changes and not (check or dry):
                Path(path).write_text(new)
    except PinError as e:
        print(f"pin-actions: {e}", file=sys.stderr)
        return 2
    print(f"{total} action reference(s) {'to pin' if check or dry else 'pinned'}.")
    return 1 if (check and total) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
