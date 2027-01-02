---
title: Dev Commands
description: Every command for building, testing, and demonstrating Invaract from a clone of the repository.
sidebar:
  order: 4
---

These scripts, under `dev/`, are how you build, exercise, and demonstrate Invaract from
a cloned repository (see [Build from Source](/getting-started/installation/)).

| Command | Purpose |
|---|---|
| `./dev/test` | Build every module, run the demo job on a real Spark session, generate and validate a report. The primary "does everything still work" command. |
| `./dev/build` | Build every module's jar, in dependency order, without running the demo job. |
| `./dev/dry-run` | Run the demo job with no contract at all, and print one inferred from its actual inputs/outputs. See [Infer a Starting Contract with Dry-Run Mode](/guides/dry-run-mode/). |
| `./dev/location-provider-demo` | Run the demo job against a contract whose input location is a `ref://` reference, resolved at startup from a location map. See [Resolve Dataset Locations at Runtime](/guides/resolving-dataset-locations/). |
| `./dev/catalog-registration-demo` | A narrated walkthrough of catalog registration: three real Spark sessions against an embedded Hive metastore, one per scenario, printing every event published. See [Require Catalog Registration](/guides/requiring-catalog-registration/). |
| `./dev/registry-demo` | Start a real invaract-registry server, register a contract into it, and run the demo job against a `registry://<id>@<version>` reference resolved from that server. See [Use a Contract Registry](/guides/using-a-contract-registry/). |
| `./dev/regression` | Contract regression pack — proves, with real Spark jobs and the jar you install, that a satisfied contract executes and a violated one is aborted before any output is written. Needs Python 3. See [Prove Enforcement with the Regression Pack](/guides/running-the-regression-pack/). |
| `./dev/regression-docker` | Same regression pack, in a self-contained Docker image — no local JDK/sbt/Spark needed. |
| `./dev/report [FILE]` | Print a demo run's report as a short summary: the verdict, any violations with their fixes, and the rows and columns read and written. `./dev/test` ends with it. `FILE` is another report, such as a regression case (default `demo/output/report.json`). `--plan` adds the translated plan and where each column comes from. Exits `0` when the report could be read, whatever its verdict, and `2` when it could not. Needs Python 3. See [View Verification Results](/guides/viewing-results/). |
| `./dev/fingerprint-diff BEFORE AFTER` | Compare two runs of a job from the events they published, and print what changed: columns, rows, functions, settings, datasets. Options: `--fail-on LEVEL` (exit `1` on a change that serious), `--select TEXT`, `--json`, `--title NAME`, `--literals POLICY` (show no more values than `hidden`, `numeric` or `all` would; use `hidden` in a CI log), `--help`. `--verify KEY` (compare only runs whose fingerprints are signed by the private key matching the public key in `KEY`). Exits `2` without comparing when the two runs' hashes were made with different keys, or when `--verify` finds a run unsigned or changed. Exits `0` otherwise, and `2` when it can't compare: a file can't be read or carries no fingerprint, or an option is wrong. Needs only Java; `JAVA_OPTS` reaches it (`JAVA_OPTS=-Xmx4g` for a very wide job's events). See [Find Out What Changed Between Two Runs](/guides/finding-what-changed/). |
| `./dev/collect-drafts EVENTS...` | Make one contract for each job from the events its dry runs published, and say which jobs are ready to enforce. Options: `--out DIR` (write the contracts there), `--overwrite`, `--json`, `--help`. Exits `0` when every job is ready or wrote nothing, `1` when one isn't, `2` when nothing was collected. Needs only Java. See [Get one contract for each job](/guides/dry-run-mode/#get-one-contract-for-each-job). |
| `./dev/foss-scan MODULE` | Check every open-source component an sbt module (any directory with a `build.sbt` that `modules.json` lists, such as `spark-adapter` or `contract`) uses, including copies bundled inside other jars and the build's own sbt plugins, for known vulnerabilities (the [OSV](https://osv.dev) database), and compare the result with the module's `foss-baseline.txt`. Writes `MODULE/target/foss/report.md`: findings by severity, each with where the component ends up (in the published jar, in the engine it runs on, tests only, build tools), how it gets in, the release that fixes it and how to apply that fix. Options: `--update-baseline` (rewrite the baseline, keeping each entry's disposition), `--shipped-jar JAR` (also check that every class in the module's assembled jar was scanned). Exits `0` when nothing is missing from the baseline and nothing in it is stale, `1` otherwise, `2` when it can't run. Needs sbt, Java, Python 3 and Go. |
| `./dev/sast-scan` | Check this repository's own code for security flaws (path traversal, unsafe deserialization, weak cryptography, injection, disabled TLS verification): Semgrep on the source, SpotBugs with Find Security Bugs on the compiled classes and zizmor on the GitHub workflows (CodeQL's results for Python and TypeScript are added in CI), held to `.github/sast/baseline.txt`. Writes `target/sast/report.md`: findings by severity, each with the code, what it means and how to fix it. Options: `--update-baseline` (rewrite the baseline, keeping each entry's disposition), `--latest` (scan with the newest tools instead of the pinned ones), `--no-build`, `--module NAME`, `--test-rules` (test the repository's own Semgrep rules). Exits `0` when no new finding is High or above and every coverage check holds, `1` otherwise, `2` when it can't run. Needs sbt, the JDK, Git and Python 3. |
| `./dev/pin-actions` | Pin every `uses: owner/repo@tag` in `.github/workflows` and `.github/actions` to the commit the tag points at (`@<commit> # tag`), resolved with `git ls-remote`. The SAST scan fails a pull request that adds an action by tag; this is the fix. Options: `--dry-run` (print what would change), `--check` (also exit `1` if anything would). Needs Python 3 and Git. |

## Per-module commands

Each module is its own sbt build; there is no build at the repository root. Run these from
inside a module's directory (`contract`, `ir`, `fingerprint`, `verification-core`,
`spark-adapter`, `beam-adapter`, `plugin`, ...):

| Command | Purpose |
|---|---|
| `sbt test` | Run that module's test suite in isolation. |
| `sbt assembly` | Build the module's jar. In `beam-adapter`, this builds the checker for Beam Python pipelines as a Java program, `target/scala-2.12/invaract-beam-checker-0.1.0.jar`; the jar Java pipelines need comes from `sbt package`. Both need the modules they depend on published locally first: see [Build Invaract yourself](/getting-started/run-on-beam/#build-invaract-yourself). |

## Contract command-line tools

These check contracts without running any job, which makes them useful in a contracts
repository's own CI. They are in the released Spark jar, so you don't need a clone of this
repository. Put this before each command below:

```bash
java -cp "invaract-spark-adapter-0.15.0.jar:$SPARK_HOME/jars/*" \
  com.invaract.contract.cli.<command>
```

| Command | Purpose | Guide |
|---|---|---|
| `MergeDraftsCli --id <id> --version <version> <drafts-dir>` | Merge the dry-run drafts of a job with several writes into one contract. | [Dry-run mode](/guides/dry-run-mode/#how-several-writes-become-one-contract) |
| `OrgPolicyLintCli <org-policy.yaml> <contracts-dir>` | Check every contract in a directory against an organizational policy. | [Enforce an organizational policy](/guides/enforcing-organizational-policy/) |
| `CrossContractLintCli <contracts-dir>` | Check that contracts which feed each other agree on the dataset types between them. | [Declare input and output types](/guides/declaring-input-and-output-types/) |

In a clone, `sbt` runs them from source instead (paths are relative to `contract/`). For example,
from a real run against the demo's own contracts:

```text
$ cd contract && sbt "runMain com.invaract.contract.cli.CrossContractLintCli ../demo/contracts/"
[ OK ] 10 contract(s) checked, no cross-contract issues found
```

## Direct `spark-submit` invocation

`./dev/test` and `./dev/regression` wrap this; running it directly is useful for trying a
contract against the demo job without the full harness (as in
[Demo: Block a Bad Write](/getting-started/first-contract/)):

```bash
spark-submit \
  --class com.invaract.runner.DemoJobHarness \
  --master local[*] \
  --jars plugin/target/scala-2.12/invaract-spark-plugin-0.2.0.jar \
  runner/target/scala-2.12/invaract-spark-runner.jar \
  <input-path> <output-path> <report-path> <contract-path> <notify-config-path>
```

All five positional arguments are optional and default to the demo's own paths (the
notification config defaults to none — see
[Configure a Notification Sink](/guides/notification-sinks/)) — you can override only the
ones you need, e.g. just the contract path to try a different contract against the same
demo data, or just the fifth to turn on notification without changing anything else
(pass the demo's own defaults for the earlier positional arguments to reach it). Add
`--dry-run` anywhere in the argument list (before or after the positional ones) to run
with no contract at all — see
[Infer a Starting Contract with Dry-Run Mode](/guides/dry-run-mode/). Add
`--conf spark.invaract.locationMap=<path>` (a Spark configuration flag, positioned before
the jar like `--jars` above — not an argument to `DemoJobHarness` itself) to resolve any
`ref://` locations the contract declares from that `.properties` file before verification
runs — see [Resolve Dataset Locations at Runtime](/guides/resolving-dataset-locations/).

## Exit codes

Every script here follows the same convention: exit code `0` means success — for
`./dev/test`, that the engine actually verified a real Spark write, not just that code
compiled. A non-zero exit means something failed; check the script's console output and
`demo/output/report.json` first (see
[Troubleshooting](/troubleshooting/common-problems/)).
