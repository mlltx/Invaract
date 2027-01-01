#!/usr/bin/env python3
"""Decides what a change needs CI to run, and whether the full mutation tests cover a commit about to be released.

  ci_scope.py code [--base SHA]          `true` unless every file changed since SHA is documentation no test reads
  ci_scope.py mutation --pr-base SHA     the modules whose main Scala source a pull request changes
  ci_scope.py mutation --base SHA        the modules whose code, tests or build changed since SHA, or in a module they are built from
  ci_scope.py mutation-passed            exit 0 when a nightly mutation run passed on this code: since its commit nothing
                                         changed that mutation testing would score differently. Otherwise exit 1, naming the modules
  ci_scope.py passed WORKFLOW            the commits on main that WORKFLOW's last runs passed on, newest first

A run that skips work compares with the last commit on main whose run *passed*, never with the previous push: a failed run, or
one replaced by a newer push before it started, leaves the comparison where it was, so its changes are still tested by the next.
Without a base, or with one this checkout does not have, everything runs: a run too many is cheaper than a change missed.
"""
import argparse
import json
import os
import re
import subprocess
import sys

# Documentation: what no test, build or published package reads. A path under NOT_DOCS is read by one: the pages and schemas that
# tests compare with the code (test_ci_scope.py finds them in the test sources and fails when one is missing here), and the Spark
# release notes, which are published with the jar.
DOCS = ("docs/", "docs-site/", "contributor-docs/")
NOT_DOCS = (
    "docs/releases/",
    "docs-site/public/schemas/",
    "docs-site/src/content/docs/guides/data-quality-rule-examples.mdx",
    "docs-site/src/content/docs/guides/verifying-static-data-quality.mdx",
    "docs-site/src/content/docs/reference/driver-memory.md",
    "docs-site/src/content/docs/reference/engine-capabilities.md",
    "docs-site/src/content/docs/reference/pyspark-column-lineage.md",
    "docs-site/src/content/docs/reference/spark-column-lineage.md",
    "docs-site/src/content/docs/reference/violation-types.md",
    "docs-site/src/content/docs/reference/what-each-engine-checks.md",
)
# What decides how the mutation tests are run, whichever module they are of
MUTATION_WORKFLOW = ".github/workflows/mutation.yml"


def is_docs(path):
    if "/" not in path:
        return path.endswith(".md")
    return path.startswith(DOCS) and not path.startswith(NOT_DOCS)


def changed_since(root, base):
    """The files changed between `base` and HEAD (a renamed one under both names), or None when `base` cannot be compared with."""
    if not base or set(base) == {"0"}:
        return None
    run = subprocess.run(["git", "diff", "--name-only", "--no-renames", "-z", base, "HEAD", "--"], cwd=root, capture_output=True, text=True)
    return [p for p in run.stdout.split("\0") if p] if run.returncode == 0 else None


def code_changed(files):
    return files is None or any(not is_docs(f) for f in files)


def mutated_modules(root):
    with open(os.path.join(root, "modules.json"), encoding="utf-8") as f:
        return [m["name"] for m in json.load(f)["modules"] if m["mutation"]]


def built_from(root, module):
    """The module and every module of this repository its build.sbt depends on, directly or through another."""
    found, todo = set(), [module]
    while todo:
        name = todo.pop()
        path = os.path.join(root, name, "build.sbt")
        if name in found or not os.path.isfile(path):
            continue
        found.add(name)
        with open(path, encoding="utf-8") as f:
            todo += re.findall(r'^[^/\n]*"com\.invaract" *%% *"invaract-([a-z-]+)"', f.read(), re.M)
    return found


def affects_mutation(path, modules):
    module, _, rest = path.partition("/")
    return module in modules and rest != "foss-baseline.txt" and not rest.endswith(".md")


def mutation_modules(root, files):
    """The mutation-tested modules whose score `files` can change; all of them when it is not known what changed."""
    everything = mutated_modules(root)
    if files is None or MUTATION_WORKFLOW in files:
        return everything
    chosen = []
    for module in everything:
        sources = built_from(root, module)
        if any(affects_mutation(f, sources) for f in files):
            chosen.append(module)
    return chosen


def mutation_modules_of_pull_request(root, files):
    """The mutation-tested modules with a changed main Scala file: a pull request is scored on exactly the files it changes."""
    return [m for m in mutated_modules(root)
            if files is None or any(f.startswith(f"{m}/src/main/scala/") and f.endswith(".scala") for f in files)]


def not_covered(root, passed):
    """The modules no commit in `passed` covers: [] as soon as one of them differs from HEAD in nothing that matters."""
    fewest = mutated_modules(root)
    for sha in passed:
        modules = mutation_modules(root, changed_since(root, sha))
        if len(modules) < len(fewest):
            fewest = modules
        if not fewest:
            break
    return fewest


def passed_runs(payload):
    """The commits of a workflow's successful runs on main, newest first, from GitHub's list of runs."""
    return [r["head_sha"] for r in payload["workflow_runs"]
            if r["conclusion"] == "success" and r["head_branch"] == "main" and r["event"] in ("push", "schedule", "workflow_dispatch")]


def fetch_passed(repo, workflow):
    out = subprocess.run(["gh", "api", f"repos/{repo}/actions/workflows/{workflow}/runs?branch=main&status=success&per_page=30"],
                         check=True, capture_output=True, text=True).stdout
    return passed_runs(json.loads(out))


def main(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=".")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("code").add_argument("--base")
    mutation = commands.add_parser("mutation")
    mutation.add_argument("--base")
    mutation.add_argument("--pr-base")
    commands.add_parser("mutation-passed")
    commands.add_parser("passed").add_argument("workflow")
    args = parser.parse_args(argv)

    if args.command == "code":
        print("true" if code_changed(changed_since(args.root, args.base)) else "false")
    elif args.command == "mutation":
        if args.pr_base:
            print(json.dumps(mutation_modules_of_pull_request(args.root, changed_since(args.root, args.pr_base))))
        else:
            print(json.dumps(mutation_modules(args.root, changed_since(args.root, args.base))))
    elif args.command == "mutation-passed":
        modules = not_covered(args.root, fetch_passed(os.environ["GITHUB_REPOSITORY"], os.path.basename(MUTATION_WORKFLOW)))
        if modules:
            print(f"Not mutation-tested as they are now: {', '.join(modules)}. Run the 'Mutation testing' workflow on main "
                  "(Actions, Run workflow), or wait for tonight's run, and release again once it has passed.")
            return 1
        print("A passed mutation run covers this code.")
    else:
        print("\n".join(fetch_passed(os.environ["GITHUB_REPOSITORY"], args.workflow)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
