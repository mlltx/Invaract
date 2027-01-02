# Invaract — Development Guide

This repository builds a framework for verifying data transformations
against machine-readable data contracts, with a mobile-first Codespace
development environment for exercising it against a real Spark job.

## What's the product, and what's the test harness

**The product is the verification engine: `contract/`, `ir/`,
`spark-adapter/`, `fingerprint/`, and `verification-core/`.** Together they parse a data
contract, translate a real Spark job's Catalyst logical plan into an
engine-independent IR, verify it against the contract, and — via a
`SparkSessionExtensions` check rule installed in the `SparkSession` —
abort the write if it fails. `fingerprint/` is the newest of the four
(docs/SEMANTIC_LINEAGE_FINGERPRINTING.md): a pure, engine-independent
canonicalisation/hashing layer over `ir.Plan`/`ir.Expr`/`ir.Lineage`,
surfaced (opt-in, via `VerificationOptions.computeFingerprint`) through
`spark-adapter`'s existing validation message and notification-publishing
channels. It now has its own MiMa/`api-compatibility` check and its own
whole-module + PR-scoped incremental mutation-testing CI jobs, the same
guarantees `contract`/`ir`/`spark-adapter` have, and `release.yml` publishes it to
Maven Central with the others (so do `verification-core` and `adapter-testkit`; see
docs/RELEASING.md). This is what a real user of Invaract would depend on.

**`plugin/`, `runner/`, and `demo/` are an example integration and
test harness, not the product.** `plugin/` is a small illustrative Spark
transformation (`InvaractPlugin`) standing in for "some real job's
logic." `runner/` is `DemoJobHarness` — an example Spark job that installs
the verification engine and drives `InvaractPlugin` through it, exactly
the way a real user's job would install it, then captures the outcome as
`demo/output/report.json`, which `./dev/report` prints as a short
summary. None of `InvaractPlugin`, `DemoJobHarness`, or `report.json` is
something a real Invaract user imports or depends on — they exist so
`./dev/test` can prove the engine works against a real Spark execution,
not just unit tests.

Full architecture, component breakdown, and data flow:
[ARCHITECTURE.md](ARCHITECTURE.md). Phase-by-phase status:
[ROADMAP.md](ROADMAP.md). Module-level design docs:
[docs/CONTRACT_MODEL.md](docs/CONTRACT_MODEL.md),
[docs/TRANSFORMATION_IR.md](docs/TRANSFORMATION_IR.md),
[docs/SPARK_ADAPTER.md](docs/SPARK_ADAPTER.md),
[docs/SEMANTIC_LINEAGE_FINGERPRINTING.md](docs/SEMANTIC_LINEAGE_FINGERPRINTING.md).
Adding support for a new
Spark data connector (Iceberg, ClickHouse, Avro, ...) has its own
reusable process — full read/write investigation, fail-closed
classification, verification — documented in
[docs/ADDING_A_SPARK_CONNECTOR.md](docs/ADDING_A_SPARK_CONNECTOR.md) and
runnable as the `add-spark-connector` Claude Code skill
(`.claude/skills/add-spark-connector/`); use it rather than adding a
one-off `translatePlan` case, since skipping the survey it requires is
exactly how the Delta Lake gaps happened.

Keep this distinction in mind before proposing a testing or tooling
addition: something that protects the engine's real behavior (fuzzing,
mutation testing, a compatibility matrix) belongs against `contract`/`ir`/
`spark-adapter`/`fingerprint`. Something that only formalizes the *demo harness's own
output shape* (e.g. a schema for `report.json`) is protecting a
CI-internal artifact, not a public API — right-size it accordingly, and
don't present it as something external consumers would bind to.

### Quick Summary

- **Verification engine**: `contract` (parser/validator/compatibility),
  `ir` (engine-independent transformation IR + lineage), `spark-adapter`
  (Spark → IR translation, contract enforcement), `fingerprint`
  (canonicalisation + hashing of `ir.Plan`/`ir.Expr` — see
  docs/SEMANTIC_LINEAGE_FINGERPRINTING.md; its Merkle manifest and the change report
  `dev/fingerprint-diff` prints from two runs' events are docs/FINGERPRINT_CHANGE_REPORTS.md),
  `verification-core`
  (the engine-neutral verification code `spark-adapter` reuses — structural
  checkers, rule/data-quality/role verifiers, the result model, notification
  sinks, location resolution; no Spark dependency, so a second engine's
  adapter depends on this, not on `spark-adapter` — see
  docs/MULTI_ENGINE_ADAPTERS.md; it also publishes OpenLineage run events, through the neutral
  `openLineageUrl`/`openLineageConfig`/`openLineageNamespace` settings, off the job's thread — see
  docs/OPENLINEAGE.md), `adapter-testkit` (the engine-neutral conformance
  scenarios every adapter's tests run — test-scope infrastructure, not part of any
  runtime jar), `beam-adapter` (the Apache Beam adapter: checks a pipeline before it is
  submitted through a wrapper runner named by `--runner`, the second adapter after
  `spark-adapter` — see docs/BEAM_ADAPTER.md; it also checks pipelines written with Beam's Python SDK, through the
  `invaract_beam` Python package in `beam-adapter/python` and the checker it runs, a GraalVM native program in its platform
  wheels and a jar elsewhere; `beam-adapter/native/compare.py` and CI's `beam-native-checker` job hold the native one to the jar — see docs/BEAM_PYTHON_ADAPTER.md),
  `pythonio-adapter` (in progress: the checker for plain Python jobs that read and write through the `invaract`
  package in `pythonio-adapter/python`, built as a GraalVM native program so no Java is needed where jobs run, and
  `invaract-lint` in `pythonio-adapter/lint`, the guard against reads and writes made around the package — see
  docs/PYTHON_IO_ADAPTER_DESIGN.md and docs/PYTHONIO_ADAPTER.md; adding a library or an edge case to the lint or to the
  package's strict mode (`INVARACT_STRICT`) follows docs/PYTHONIO_LINT_AND_STRICT.md; CI's `pythonio-native-checker` job holds the native build to the JVM's replies and runs the conformance scenarios as real
  Python jobs, `pythonio-python` runs the package's tests against the native build, and `pythonio-lint` tests the lint)
- **Example harness**: `plugin` (demo transformation), `runner` (demo job
  — `DemoJobHarness`), `demo` (fixtures + generated output)
- **Lineage cross-check**: `lineage-crosscheck` (not published, built by its own CI job on every pull request and push)
  runs a corpus of real Spark jobs with Invaract, `openlineage-spark`, Spline's agent and DataHub's agent
  (`io.acryl:acryl-spark-lineage`, compared in DataHub's model, Invaract's events put through DataHub's own converter;
  `DataHub.scala`) all capturing each, and holds Invaract's column lineage to them: every difference is fixed or explained in its `Corpus.scala` (as an Invaract gap,
  the other tool's limit, or a convention), Invaract's complete lineage of every job and the exact differences are
  checked in (`crosscheck-baseline.txt`), and docs-site's "Spark Column Lineage Coverage" page (each job's code, its
  lineage, and why the tools differ) is generated from the run. A PySpark corpus (`python/corpus.py`,
  `PySparkCrossCheckSpec`, CI's `lineage-crosscheck-pyspark` job) does the same for real PySpark jobs, into
  `crosscheck-baseline-pyspark.txt` and the "PySpark Column Lineage Coverage" page; locally it needs
  `INVARACT_CROSSCHECK_PYTHON` (a Python with `python/requirements.txt`) and `INVARACT_CROSSCHECK_JAVA_HOME` (Java 17). A change to how Spark plans are translated or traced shows up there:
  explain it, then `CROSSCHECK_UPDATE=true sbt test` (docs/OPENLINEAGE.md, section 11). `DriverMemorySpec` (same module)
  measures the driver's memory with each tool attached, in a JVM of its own per run: CI holds Invaract's live heap and the
  heap a 300-step `withColumn` job needs to the driver with no lineage tool's (a CI job of its own), and `CROSSCHECK_UPDATE=true` regenerates
  docs-site's "Driver Memory" page from a full run (docs/OPENLINEAGE.md, section 5). `LongRunSpec` holds what is kept of each of thousands of
  writes to that driver's, and `BenchmarkQueriesSpec` takes every TPC-DS and TPC-H query through dry run, enforcement and refusal, on both Sparks. The run also pins every job's
  fingerprints (`fingerprint-baseline*.txt`), on every tested Spark version (CI's `fingerprint-spark-matrix`): one that moves
  needs `FingerprintHasher.CurrentVersion` bumped
- **Optional extension**: `notification-kafka` (a `NotificationSink`
  publishing to Kafka — see "Notification sinks" in
  docs/SPARK_ADAPTER.md; not part of the engine's own dependency
  footprint, not built by `./dev/build`, opt-in like `plugin`/`runner`)
- **Spark Version**: 3.5.9 (`spark.primary` in `spark-adapter/src/main/resources/supported-versions.properties`,
  the one source for the versions built and tested against)
- **Scala Version**: 2.12.18. The modules `modules.json` marks `scala213` (`spark-adapter` and what it is built from) also build on
  2.13 for Spark 4: `sbt "++2.13.x" test` (docs/SPARK_4_STUDY.md). `INVARACT_TEST_SPARK_VERSION=4.1.4` builds `spark-adapter` for
  Spark 4.1, on 2.13; what differs per Spark major version is in `src/main/scala-spark-3` and `scala-spark-4`
  (`SparkClasses`, `EagerStatements`, `SqlVariables`, ...), and the same under `src/test`. The same variable makes `plugin`, `runner`, `lineage-crosscheck`,
  `./dev/build` and `./dev/regression` use Spark 4.1. Its jar, `invaract-spark-adapter-4.1_2.13`, is released with the 3.5 one, as a beta; a job with the
  jar for another Spark stops (`SparkRelease`)
- **Java Version**: 21 (sbt 1.9.8 for `contract`/`plugin`/`runner`/
  `notification-kafka`; sbt 1.11.7 for `ir`/`spark-adapter`/`fingerprint`,
  required by Stryker4s — see "Mutation Testing Requirement")
- **Build System**: sbt, one independent build per module — no aggregating
  root `build.sbt`. `modules.json` is the list of modules (and which of them
  `./dev/build` builds, which are published, which are mutation-tested);
  `dev/build`'s comments give the cross-module dependency graph. The opt-in
  modules (`notification-kafka`, `registry-client`) are not built by `./dev/build`.
- **Test Execution**: Local Spark master (`local[*]`)
- **Results summary**: `./dev/report` (`./dev/test` ends with it)

## Critical Requirement

**NEVER** consider a change to the verification engine — or to the demo
harness — complete solely because compilation or unit tests succeed.

You MUST:

1. Run `./dev/test`
2. Verify the exit code is `0`
3. Read the summary it ends with (`./dev/report` prints it again from `demo/output/report.json`)
4. Confirm the job's verdict is **PASS** and the contract's is **PASSED**
5. Check the input/output rows and columns are what the change should produce

Real Spark execution is the source of truth. Unit tests passing ≠ the
engine actually verifying anything inside a real Spark job. If your change
is meant to affect *enforcement* specifically (does a bad write actually
get blocked, not just reported), also run `./dev/regression` — it's the
only thing that proves `ContractEnforcementRule` rejects a violation, as
opposed to a harness run merely completing.

## Mutation Testing Requirement

Every module `modules.json` marks `mutation: true` (`ir`, `fingerprint`, `verification-core`,
`adapter-testkit`, `spark-adapter`, and each future adapter) is mutation-tested with Stryker4s (see
docs/TRANSFORMATION_IR.md and docs/SPARK_ADAPTER.md's "Mutation testing"
sections). `.github/workflows/mutation.yml` runs it: nightly on `main`, whole modules (those whose
code, tests or build changed since the last nightly run that passed) are held to their
`break` threshold (see `strykerThresholdsBreak` in each module's
`build.sbt` — currently 50% for `ir`, 70% for `spark-adapter`, the latter
after `strykerExcludedMutations` was set to disclose-and-exclude the
`StringLiteral` mutator category there; see docs/SPARK_ADAPTER.md), and a release needs that run to have
passed on its code (`.github/scripts/ci_scope.py mutation-passed`). But
that only catches an aggregate regression. It does not prove new code is
well-tested — a large, well-tested module can absorb a weakly-tested new
file and still clear its module's break threshold.

`fingerprint` (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md) carries the same
Stryker4s settings in its own `build.sbt` (`strykerThresholdsBreak := 50`,
matching `ir`'s), and its code is held to the same developer-responsibility
bar this section describes below. It now has the same automatic backing
`ir`/`spark-adapter` do: `.github/workflows/mutation.yml`'s
`mutation-testing-fingerprint` job runs both a whole-module Stryker4s pass
and its own PR-scoped incremental check, and `api-compatibility` covers it
too. Nothing is left open for this module: mutation testing, API compatibility and
Maven Central publishing are all in place.

So: when a feature adds or changes code in the `src/main/scala/...` of any of those modules
(`ir`, `fingerprint`, `verification-core`, `adapter-testkit`, `spark-adapter`, an adapter),
passing tests are **not** enough to call it done. Before considering such
a feature complete, you MUST:

1. From inside the module directory, run mutation testing scoped to just
   the file(s) you touched, e.g. `sbt stryker --mutate "src/main/scala/com/invaract/ir/YourFile.scala"`.
2. Confirm the score for those file(s) is at least **70%**.
3. For every real Survived/NoCoverage mutant in the code you added or
   changed, either strengthen an assertion to kill it, add a test that
   reaches it, or note explicitly why it's being left (e.g. a genuinely
   equivalent mutant, or a `StringLiteral` mutant on human-readable
   message text — see docs/SPARK_ADAPTER.md's "Mutation testing" section
   for what's already been judged not worth chasing).

**Write mutation-resistant tests the first time — don't use repeated
Stryker runs as your discovery process.** A full `spark-adapter` run
against real Delta/Iceberg/Hive/etc. sessions takes tens of minutes; a
scoped run against a handful of files still takes several minutes to
tens of minutes, since Stryker reruns the real suite per mutant. Treating
that loop ("run it, see what survived, patch a test, run it again") as
the normal way to reach 70% burns that wall-clock repeatedly for
something a careful first pass avoids. Before writing a test, look at the
logic you just wrote and ask what Stryker will actually try — every
comparison flipped (`<` ↔ `<=`, `==` ↔ `!=`), every boolean negated or
forced to a constant, every boundary shifted by one, every `&&`/`||`
swapped, every `exists`/`forall`/`isEmpty` inverted — and write assertions
that would fail under each mutation, not just assertions that exercise
the happy path. Concretely: for an `if (x > 0)`, assert behavior on both
sides *and* at the boundary (`x == 0`); for a filter/exists over a
collection, assert on an empty collection and a collection where no/all
elements match, not just a typical one; for a conjunction, assert a case
where only one side is true. Run the scoped Stryker check once near the
end to confirm the bar is met and to catch anything genuinely
non-obvious — not as the first draft of your test suite. Only iterate
further if that single run turns up a real survivor.

This is a manual, PR-scoped check — Stryker4s has no incremental/diff
mode, so CI cannot enforce "the new code specifically" on its own. (It
*is* automated for PRs: each module's `mutation-testing-<name>` job diffs
the PR against its base commit and reruns `sbt stryker` scoped to just the
changed files; for `spark-adapter` that happens inside the same shards as
the whole-module run, each shard mutating only its changed files, so a PR
touching many files is spread over 8 runners instead of outrunning one
runner's 6-hour limit — see docs/SPARK_ADAPTER.md's "Incremental checking
in CI.")

**Adding a new file under `spark-adapter/src/main/scala` (or `scala-spark-4`, for the `spark-4` shard) also means updating
`.github/workflows/mutation.yml`.** `spark-adapter`'s whole-module mutation run is
sharded across a matrix job (`mutation-testing-spark-adapter`), and each
shard's file list is hand-written (`strategy.matrix.include`, one
comma-separated `files:` string per shard) — see docs/SPARK_ADAPTER.md's
"Sharding `spark-adapter`'s whole-module run." A new source file isn't
automatically picked up by any shard, and a separate `mutation-shard-drift-check`
job (`test.yml`) fails the build specifically to catch that: it parses the workflow file's
own shard lists and fails if any real file under `spark-adapter/src/main/scala`
isn't claimed by exactly one shard. So when adding a new file there, add it to
one shard's `files:` list in the same PR — pick whichever shard is currently
smallest — or CI's `mutation-shard-drift-check` job will fail on a change
that otherwise looks unrelated to it.

This bar — and every other regression-testing guardrail in this repo
(property-based fuzzing, mutation testing, API-compatibility checking, the
Spark/Delta/Iceberg version compatibility matrix, and coverage gating) — applies to the
engine modules: `contract`, `ir`, `fingerprint`, `verification-core`, `adapter-testkit` and
every adapter (`spark-adapter` and `beam-adapter` today). `modules.json` is the authority: a module that is
`published` is in the API-compatibility and coverage loops, and one with `mutation: true` has
a `mutation-testing-<name>` job. The bar does not apply to `plugin`/`runner`, which are
example/test code, not the engine.

## Test temporary files

A module whose tests fork (`Test / fork := true`) sends the test JVM's temporary files to its own `target/test-tmp`
(`java.io.tmpdir`, and `TMPDIR` for the Python and other processes tests start), emptied before and after each test run:
copy the `testTmpDir` block from `adapter-scaffold/build.sbt.tmpl` into a new forked module's `build.sbt`, which
`.github/scripts/check_modules.py` (CI's "Workflow script tests") fails without. A test that starts another JVM passes it
`-Djava.io.tmpdir=${System.getProperty("java.io.tmpdir")}` (or the test JVM's own flags, which carry it). A module whose
tests run in sbt's own JVM (`contract`) deletes what it makes itself (`TempDirs` in its tests). Without this the suites
filled the machine's temp directory: a mutation run reruns the suite once per mutant, and each run left dozens of
directories behind. `spark-adapter` runs its suites in several JVMs at once (`Test / testGrouping`, one per core and at most
four): each has a directory of its own there, and it is emptied
before the first starts and when the last ends. So two suites may run at the same time, and a suite must not use a fixed
port or a fixed path outside its temporary directory.

## Coverage Gating Requirement

`contract`, `ir`, `spark-adapter`, and `fingerprint` are checked for
line/branch coverage with [sbt-scoverage](https://github.com/scoverage/sbt-scoverage)
(CI's `coverage-gating` job, `.github/workflows/test.yml`). It answers a
different question than mutation testing: not "does this code have tests
that would catch a change" (mutation testing's job), but "does this code
have tests exercising it at all" — a module could clear every mutation
threshold in this file on the strength of a few files' thorough tests while
another file sits completely untested, and mutation testing alone would
never catch that, since Stryker4s only ever mutates lines a test already
reaches.

Each module's own `build.sbt` sets `coverageMinimumStmtTotal`/
`coverageMinimumBranchTotal` (with `coverageFailOnMinimum := true`, so
`sbt coverage test coverageReport` fails outright below either), pinned a
few points below a real measured run — the same "measure first, then pin"
discipline `strykerThresholdsBreak` already follows above, not a guessed
round number. `coverageScalacPluginVersion` pins the exact
`scalac-scoverage-plugin` runtime release confirmed reachable from this
environment (Maven Central's CDN has been observed serving a persistent
429 on a specific, otherwise-real artifact path while neighboring versions
resolve fine — not a real incompatibility with this project's Scala
version); if that pinned version ever stops resolving, pick another
version genuinely published for `scalac-scoverage-plugin_2.12.18` (check
`https://repo1.maven.org/maven2/org/scoverage/scalac-scoverage-plugin_2.12.18/maven-metadata.xml`)
rather than assuming the pinned one is special.

When a feature adds or changes code in one of the coverage-gated modules (every
`published` module in `modules.json`) and lowers that module's own real coverage below its pinned threshold, you MUST
either add tests bringing coverage back above it, or — only if the
uncovered code is genuinely unreachable in tests for a documented reason
(e.g. a defensive branch no realistic input can trigger) — lower the
threshold in the same PR with a comment explaining why, the same honest
"deliberate, disclosed" pattern the API Compatibility Requirement above
uses for a deliberate MiMa break. Never disable `coverageFailOnMinimum` or
delete the threshold to make a failure go away.

## API Compatibility Requirement

`contract`, `ir`, and `spark-adapter` are checked for binary compatibility
with [MiMa](https://github.com/lightbend/mima) (`sbt-mima-plugin`) — the
same tool Apache Spark and Akka use to gate their own public API
compatibility release-to-release. It answers a different question than
mutation testing or fuzzing: not "does my code work," but "does this
change silently break everyone who already depends on the previous
version's compiled jar" — a real risk for `contract`/`ir`/`spark-adapter`
specifically, since those are what a real Invaract user would depend on,
and Scala case classes (`Contract`, `Dataset`, `Field`, `Plan`, `Expr`,
...) make this easy to break by accident (adding a field, reordering a
constructor parameter) without it ever showing up as a compile error in
this repository itself.

There is no Maven Central release yet to compare against, so each
module's `mimaPreviousArtifacts` (in its `build.sbt`) points at its own
`com.invaract %% <module> % <previous version>` coordinate, and CI's
`api-compatibility` job (`.github/workflows/test.yml`) publishes the PR's
base branch into its own isolated Ivy home (`-Dsbt.ivy.home`), separate from
the PR head's, then runs `sbt mimaReportBinaryIssues` against the PR's head
with `mimaPreviousClassfiles` pointing at the base ref's jar — "did
this PR, as a whole, break compatibility with what existed before it." The
two builds never share a coordinate, so a version bump is needed only when
the version should change, not to keep CI's two publishes apart.
The base is the PR's actual base commit
(`github.event.pull_request.base.sha`), a fixed anchor for the PR's
lifetime, deliberately **not** the previous push's HEAD — a sliding
baseline like that can never durably catch a regression that's
introduced and then never fixed (push N breaks something and fails
correctly; push N+1, even one that touches nothing relevant, diffs
against N, where the break already looks like the status quo, so it
passes clean without anything having been fixed). A module that doesn't
exist yet at the base commit is skipped gracefully — normal for this
repo's own PR #1, whose base predates `contract`/`ir`/`spark-adapter`
entirely (introducing them *is* what that PR does) — rather than
special-cased by changing which commit counts as the base. This job is
part of the `summary` gate like every other CI job here, so a real binary
break fails the PR's overall status — the same "mandatory, automatic"
enforcement every other guardrail in this repo gets, not a separate
opt-in check.

When it fails, you have two honest options, not a third one where you
just silence it:

1. **The break was accidental** — restore the old signature, or find a
   binary-compatible way to make the same change (e.g. a new overload
   instead of changing an existing method's signature; a default
   parameter added at the end of a case class, not the middle).
2. **The break is deliberate** — add the exact `ProblemFilters.exclude[...]`
   line MiMa's own failure output suggests to that module's
   `mimaBinaryIssueFilters` setting, with a comment explaining why, and
   treat it as a MAJOR version change per `ContractCompatibility`'s own
   versioning semantics (docs/CONTRACT_MODEL.md's "Version Compatibility"
   section) once this project starts tagging real releases.

Never react to a MiMa failure by loosening `mimaPreviousArtifacts` or
disabling the check — that defeats the entire point of running it.

The `com.invaract` → `com.invaract` groupId/package rebrand is a worked example of option 2
above: `contract`/`ir`/`spark-adapter`'s `build.sbt` each keep `mimaPreviousArtifacts`
pointing at the old `com.invaract` coordinate for the one PR that makes the move (so CI's
publish of the PR's base-ref, still on `com.invaract`, resolves correctly), add a
`mimaBinaryIssueFilters` entry excluding the whole old package path as a deliberate break,
and leave a comment marking a required follow-up: once that PR lands on the base branch, a
later PR flips `mimaPreviousArtifacts` to the new `com.invaract` coordinate and removes the
transitional filter, so future comparisons run against the new namespace's own baseline
instead of the pre-rename one forever.

## Security Findings Requirement

Both scans, SAST (the repository's own code) and FOSS (its open-source components), report what a pull request adds in one comment on
it (CI's `scan-comment` job). **Every new finding is resolved in the pull request that brings it in, whatever its severity, Low
included.** The SAST gate fails only at High, so a green check does not mean there is nothing to do: read the comment (each finding
expands to show where it is, what it means and how to fix it) each time it is posted or updated. Left for later, findings pile up
until nobody reads them.

For each new finding:

1. **Find out whether it can really go wrong here**, by reading the code it points at, or how the component is used. The scan's advice
   is general and can be wrong: correct it when it is (`FIX_HINTS` in `.github/scripts/sast_scan.py`).
2. **If it can, fix it**, with a test that would have caught it, or by upgrading the component (docs/CVE_REMEDIATION.md).
3. **If it cannot, or there is no fix yet, record the decision** on its line of the baseline (`.github/sast/baseline.txt`,
   `<module>/foss-baseline.txt`, `.github/foss/packages-baseline.txt`): `false-positive: <why the tool is wrong here>`,
   `accepted: <why the risk is acceptable, and what would end it>` or `fixing: <the change under way>`. The reason is about this code,
   not copied from the line above. Never leave `untriaged`, and never rewrite code only to hide a pattern from the tool.
4. **Remove the entries the comment says nothing matches any more.**

Then run the scan again (`./dev/sast-scan`, `./dev/foss-scan <module>`) and check that it lists nothing new, and that the comment says
so once CI has run. `--update-baseline` writes the keys for you, but only from a scan of everything: with `--module`, `./dev/sast-scan`
removes the other modules' entries, and it does not see CodeQL's findings, which only CI has.

A finding the change did not cause (an advisory published since, in a pull request that touches no build file) is not that pull
request's to fix: say so, and resolve it in one of its own.

## External Attachability Requirement

Any new opt-in engine capability — a new verification knob, a new resolution
mechanism, anything a job can turn on or configure — **MUST** be attachable
by something that isn't the job's own source code, not only by an explicit
Scala API call a developer writes into their job.

Concretely: a platform team, an orchestration framework, or a CI pipeline
has to be able to turn the capability on — or point it at a real value, a
path, a mapping, an endpoint — purely through `spark-submit`'s own
configuration surface (`--conf key=value`), against a job whose source code
they don't own and won't be changing. A feature that only works via a Scala
method call a developer must add to their own `main` fails this requirement,
even if it's well-designed and well-tested: it's real, but it isn't
something anyone but the job's own author can turn on, and a real deployment
is exactly the case where the platform operating a job and the team that
wrote it are different people.

**Worked example:** `ContractEnforcementRule.forContract`'s `ref://`
location resolution (docs/SPARK_ADAPTER.md's "Location resolution"
section). It reads a `spark.invaract.locationMap` key off the real
`SparkSession` its own outer closure already receives, at the one moment —
session construction, before any plan is checked — that's both correct and
available; see that method's own doc, and ADR-008 in ARCHITECTURE.md for why
that moment exists at all. A platform attaches this with
`spark-submit --conf spark.invaract.locationMap=<path>` against *any* job
that already installs `forContract`, with no change to that job's source.
An explicit `ContractLocationResolution.resolve(...)` call in code remains
available too, for a resolver the conf key can't express (a mapping built at
runtime, a service `HttpLocationResolver`'s protocol does not fit) — the two compose
freely, and neither substitutes for the other: a feature needs the
conf-driven path to satisfy this requirement at all; the code path is a
bonus for cases the conf key can't reach, not an alternative way to meet it.

**Second worked example, same shape:** `spark.invaract.contract` itself
can now name a `registry://<id>@<version>` reference instead of only a
file path (docs/SPARK_ADAPTER.md's "Contract resolution: `registry://`"
section, docs/CONTRACT_REGISTRY.md's full design) — a platform team
attaches this with `spark-submit --conf
spark.invaract.contract=registry://customer_orders@2.1.0 --conf
spark.invaract.registryUrl=<url>` against any job that already installs
`InvaractSparkSessionExtension`/`forContract`, no job-source change
needed. The contract registry server itself lives in a separate,
optional repo (`mlltx/invaract-registry`) — this capability is opt-in the
same way `notification-kafka` is: `spark-adapter` has no compile-time
dependency on the client that talks to it, so a job that never sets
`spark.invaract.registryUrl` is entirely unaffected.

**The baseline installation itself is covered too, not just capabilities
layered on it.** `InvaractSparkSessionExtension`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/InvaractSparkSessionExtension.scala`)
installs Invaract with no code at all in the job it's attached to — named
via `--conf spark.sql.extensions=com.invaract.sparkadapter.InvaractSparkSessionExtension`,
the same mechanism Delta Lake's own
`spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension` uses, reading
`spark.invaract.contract=<path>` (or `spark.invaract.dryRun=true`, with no
contract at all) to build the real check rule. See ADR-008 (as amended) in
ARCHITECTURE.md for how a no-arg-constructor extension class reads
per-session configuration it isn't handed directly — via the check-rule
*builder* function it registers, the exact same `SparkSession =>
LogicalPlan => Unit` shape `forContract` itself already returns, invoked by
Spark once the real session exists. Every `spark.invaract.*` key documented
elsewhere in this file composes with it for free, since it calls the same
`forContract`. The recommended form is `--conf spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin`
(`InvaractSparkPlugin`; a platform uses `spark.plugins.defaultList`, which a job's own `spark.plugins` does not
replace), which fails the job when Invaract cannot be loaded and keeps the extension installed when the job's
own code sets `spark.sql.extensions`; a platform gives Invaract its settings in the file the driver's
`INVARACT_PINNED_CONF` environment variable names, which is then the only place they are read from
(`PinnedSettings`, ADR-008's amendment). `ContractEnforcementRule.forContract`/`.dryRun`, called
directly in code, remain available for anything the conf-driven path can't
express — a contract loaded from somewhere `spark.invaract.contract` can't
name, a resolver `spark.invaract.locationMap` can't express, a custom
dry-run callback.

**For an engine adapter other than Spark, "`spark-submit --conf`" reads as "that
engine's own configuration surface"** (pipeline options, environment, job labels —
whatever a platform can set without touching the job's source). The engine-neutral
settings are read through `ConfigSource` in `verification-core`, keyed by the neutral
names in `InvaractConf` (`locationMap`, `orgPolicy`, `rejectUndeclaredFields`, ...);
an adapter satisfies this requirement by supplying a `ConfigSource` that spells those
names its own way (Spark's is `SparkConfigSource`: `spark.invaract.<name>`) and calling
`VerificationSetup`, which gives it location resolution, option overlay and
organizational policy for free; `AttachSetup.select` (also `verification-core`) decides dry-run or
enforcement, resolves the contract (a path or a `registry://` reference, `ContractReference`) and builds the
notification sink, so an adapter only installs the plan it gets back. A new neutral setting goes in
`InvaractConf` and `VerificationSetup`/`AttachSetup`, not in an adapter. See docs/MULTI_ENGINE_ADAPTERS.md, Stage 2b.

**Every adapter declares what it can and cannot verify**, in
`invaract-capabilities-<adapter>.yaml` (a status for every `Capability` in
`verification-core`; an undeclared capability is a parse error). A new engine-neutral
check, rule or analysis means a new `Capability`, which forces every adapter to take a
position; regenerate the docs-site matrix and the user page "What Each Engine Checks" with `./dev/capabilities` (a drift test in
`adapter-testkit` fails otherwise; the kit generates it because the page also says how the
conformance scenarios check each capability). See docs/MULTI_ENGINE_ADAPTERS.md, Stage 3.

**Surveying a new engine comes before adding it:** the `survey-engine-adapter` skill (`.claude/skills/survey-engine-adapter/`) writes `docs/<ENGINE>_ADAPTER_SURVEY.md`, a plain-language feasibility document (key design decisions, how the adapter gets hold of a job, how it attaches without touching the job, a forecast of every conformance scenario), using `./dev/adapter-survey` for the scenario table; it never starts the adapter. **Adding an adapter for a new engine** follows `docs/ADDING_AN_ENGINE_ADAPTER.md` (investigate the engine, then
`dev/new-adapter <engine>`, then walk the kit's scenarios one capability at a time). `modules.json` is the one
list of the repository's sbt modules; `.github/scripts/check_modules.py` (CI's "Workflow script tests" job) fails
when any file that lists modules - the CI loops, the release steps, `dev/build`, the warm-up list, the dependency
graph, the mutation jobs - disagrees with it, naming the file and line. A new module is added there first.

**Every adapter ends its runs.** When an adapter knows a job's run is over (Spark: the application ends; Beam: the
pipeline is refused or handed to its runner; Python: the run finishes) it calls `NotificationSink.endRun(job)` on its
sink, so a sink that keeps state per run (OpenLineage, docs/OPENLINEAGE.md) publishes the run's end then, not when the
process exits. A sink that wraps another passes it on. The kit's `openlineage-*` scenarios fail an adapter whose run never
ends (`reporting.openLineage`).

**Every adapter is checked against its own declaration** by the conformance kit
(`adapter-testkit`): `AdapterConformanceSpec` runs the engine-neutral scenarios as real jobs
and each must come out as the adapter's declaration promises (a capability declared
unsupported must fail closed with `UNSUPPORTED_CONTRACT_FEATURE`; one declared not-applicable
is canceled with its note). A new engine-neutral check means a new scenario in
`Scenarios.scala`, with a `userStory` (the same scenario in plain words, from the point of view of the team whose job it is; the survey and `ScenarioCatalogue` show it) (or an entry in `Scenarios.attested` / `Scenarios.gaps` saying why not, the first for what no job
could check by its nature, the second for what the kit cannot check yet; there are no gaps today) — the kit's own
tests fail if a capability is in neither, and `BrokenAdapterSpec` fails if a new scenario is the catch for no
deliberately broken adapter (add the mistake it exists to catch, or exempt it with a pointer the suite checks: the scenario it is a control for, the `verification-core` test that holds it, or a kit test). An attested capability
an adapter claims names the test that demonstrates it (`AttestedClaimsSpec`). Seven scenarios attach the job through configuration alone (a contract from a registry, `ref://` locations from a location map and a location service): the kit serves the registry and service, hands `ConformanceAdapter.attached` nothing but the neutral settings, which the adapter sets through its engine's own configuration, and an adapter carries the default registry client unless it sets `bundlesRegistryClient = false` and its user guide says how users add one; `configSource` must also show every `InvaractConf` setting reaching the adapter (`inapplicableSettings` names, with why, any that cannot apply). Each adapter also checks in `conformance-baseline-<adapter>.txt` among its test resources (the scenarios it conforms to), and `AdapterConformanceSpec` fails when one stops conforming (a capability flipped to `unsupported` to silence a failure would otherwise be a green cancel) or when a new one conforms and is not yet listed; `dev/new-adapter` writes an empty one. The kit is itself gated by MiMa, coverage and mutation testing in CI (its `Scenarios.scala` catalogue alone is excluded from mutation). See docs/MULTI_ENGINE_ADAPTERS.md, Stage 4.

When designing a new feature: could a platform team enable or configure it
against a job whose source they don't control, using only
`spark-submit --conf`? If the honest answer is no, the feature isn't done —
add the `SparkConf`-reading path the same way `resolveContractLocations`
does (docs/SPARK_ADAPTER.md's "Location resolution" section), not only the
programmatic one.

## Documentation Policy

**Documentation is a first-class part of the product, not an afterthought bolted on
later.** User-facing documentation lives in `docs-site/` — an Astro Starlight site built
from `docs-site/src/content/docs/`. It documents Invaract from the perspective of
someone *using* the verification engine (writing contracts, installing the enforcement
rule, running the demo harness) — never Invaract's own internals. See
`docs-site/DOCUMENTATION.md` for the full writing playbook (information architecture,
style, when to use MDX/Starlight components, what belongs here vs. in `docs/`/
`ARCHITECTURE.md`/`ROADMAP.md`) before writing or editing a page there.

**Contributor-facing project docs (`ROADMAP.md`, `ARCHITECTURE.md`, `docs/**`) stay
plain Markdown at those paths — they are the source of truth, and `docs-site/` MUST
NOT mirror them** (see `docs-site/DOCUMENTATION.md`'s "What belongs in user
documentation vs. elsewhere"). `contributor-docs/` is a separate, second Astro
Starlight site — same reading experience, different audience and different content —
that gives contributors a browsable/searchable rendering of exactly those files
without blurring that line: every page under `contributor-docs/src/content/docs/`
except `index.mdx` is generated by `contributor-docs/scripts/sync-docs.mjs` straight
from `ROADMAP.md`/`ARCHITECTURE.md`/`docs/**`, so there is still only one place each
piece of contributor content is actually written. Never hand-edit a generated
`contributor-docs/` page or add net-new prose there — edit the real source file, then
run `npm run sync` (or just `npm run dev`/`build`, which do it automatically). See
`contributor-docs/README.md`.

Whenever a change adds or changes **user-facing** behavior — anything in
`contract`/`ir`/`spark-adapter`'s public surface, the contract format, a `dev/` script, or
how a user installs/configures/runs the engine — you MUST determine whether
`docs-site/` needs updating, as part of the same task, not a follow-up. A change scoped
entirely to `plugin`/`runner`/`demo` internals with no effect on how a real
Invaract user would install, configure, or use the engine does not require a docs-site
update — but check that assumption before skipping it, since a change to the example
harness sometimes does change what a guide demonstrates (e.g. the actual console output
quoted in a guide).

### When adding a user-facing feature

1. Identify the user-visible behavior introduced — what can a user now do, configure, or
   observe that they couldn't before?
2. Find the appropriate existing documentation page (`docs-site/src/content/docs/`) —
   check Guides, Concepts, and Reference for the closest fit before assuming none exists.
3. Update it if the feature extends something already documented (e.g. a new connector
   joins the table in `reference/connector-support.md`; a new violation type joins
   `reference/violation-types.md`).
4. Create a new guide (under `guides/`) if the feature introduces a genuinely new
   workflow a user would follow — not a page per source file, a page per user goal.
5. Update `getting-started/` if the feature affects the initial install/quick-start
   experience.
6. Update `reference/` if it changes commands, contract-format fields, or other public,
   stable behavior.
7. Add or update examples — real ones, derived from an actual test, fixture, or a real
   run's output, never invented. See `docs-site/DOCUMENTATION.md`'s "How to write an
   example." **The main example shows a real job launched with Invaract attached from outside**:
   `spark-submit` (another engine's own launch command, for another adapter) with the jar in `--jars`,
   `spark.plugins`, and the settings in `--conf` or a properties file, against a job whose code never mentions
   Invaract (`com.invaract.plugin.PlainSparkJob` in this repository). A command-line check
   (`java -cp ...`) or a Scala call can follow it, never stand in for it.
8. Check existing pages for contradictions the change introduces (a guide describing the
   old behavior, a reference table now missing a row, a "not yet supported" note that's
   now stale).

### When changing existing behavior

- Find the documentation describing the old behavior and update it — don't leave it
  describing something no longer true.
- Check related guides, concept pages, and reference tables that assumed the old
  behavior.
- Check every example that exercises the changed behavior; re-verify its output against
  a real run rather than editing it by eyeball.
- Remove obsolete instructions rather than leaving them alongside the new ones with a
  caveat — stale-but-present docs are worse than a clean cut.

### When fixing a user-facing bug

Determine whether:

- The documentation was itself incorrect (described behavior that never actually
  existed) — fix it.
- The correct behavior was under-explained and contributed to the bug being filed —
  clarify it.
- A [Troubleshooting](docs-site/src/content/docs/troubleshooting/) entry would help the
  next person hit the same thing — add one, but only for a problem that's actually real
  and reproducible, never a hypothetical.

### Definition of done

A user-facing feature or fix is not complete until:

- [ ] Implementation complete
- [ ] Tests complete (per this file's other requirements — mutation testing, API
      compatibility, `./dev/test`/`./dev/regression` where applicable)
- [ ] User documentation updated (`docs-site/`), per the checklist above
- [ ] Examples updated where the change affects one
- [ ] Existing documentation checked for accuracy against the change
- [ ] `cd docs-site && npm run build` succeeds
- [ ] Every new finding of the SAST and FOSS scans resolved, Low included (the "Security Findings Requirement")

CI enforces the documentation build automatically (`.github/workflows/deploy-docs.yml` builds
`docs-site/` on every push touching it); the rest is a manual check, the same way the
Mutation Testing Requirement above is manual-but-mandatory. A merged PR that changes user-
facing behavior without a corresponding `docs-site/` update should be treated as
incomplete, the same way a PR that changes `ir`/`spark-adapter` without mutation testing
would be.

## Repository Structure

```
.
├── .devcontainer/
│   ├── devcontainer.json        # Dev Container configuration
│   └── post-create.sh           # Setup script (JDK, sbt, Spark)
│
├── contract/                     # Verification engine: contract model
│   ├── src/main/scala/com/invaract/contract/
│   │   ├── ContractModel.scala
│   │   ├── LogicalType.scala          # engine-neutral column types + LogicalSchema + type parser
│   │   ├── ContractParser.scala       # YAML → object model
│   │   ├── ContractValidator.scala    # structural validation
│   │   └── ContractCompatibility.scala # version-diff classification
│   └── src/test/scala/com/invaract/contract/
│
├── ir/                            # Verification engine: transformation IR
│   ├── src/main/scala/com/invaract/ir/
│   │   ├── Expr.scala, Plan.scala, Identifiers.scala  # engine-independent algebra
│   │   ├── Lineage.scala              # column-level provenance tracing
│   │   └── PlanPrinter.scala          # human-readable rendering
│   └── src/test/scala/com/invaract/ir/
│
├── verification-core/             # Verification engine: engine-neutral checkers, result
│   │                               # model, notification sinks, location resolution (no Spark).
│   │                               # Packages are `com.invaract.verification` (`.notification`,
│   │                               # `.location`) — see docs/MULTI_ENGINE_ADAPTERS.md. Files
│   │                               # listed under spark-adapter/ below that are engine-neutral
│   │                               # live here (the tree below predates the split).
│   └── src/main/scala/com/invaract/verification/
│
├── adapter-testkit/               # Conformance kit: engine-neutral scenarios + the ScalaTest
│   │                               # trait an adapter's tests mix in (spark-adapter's are the
│   │                               # first); test-scope only, never bundled
│   └── src/main/scala/com/invaract/testkit/
│       ├── Scenario.scala, Scenarios.scala    # the neutral job description + the catalogue
│       ├── Conformance.scala                  # judges an adapter against its own declaration
│       ├── ReferenceAdapter.scala             # a complete adapter on the SPI, no engine
│       └── AdapterConformanceSpec.scala       # one test per scenario
│
├── spark-adapter/                 # Verification engine: Spark integration
│   ├── src/main/scala/com/invaract/sparkadapter/
│   │   ├── SparkPlanAdapter.scala     # Catalyst LogicalPlan → ir.Plan
│   │   ├── StructuralVerifier.scala   # IR vs. contract verification
│   │   ├── VerificationModel.scala    # Violation/ViolationType, VerificationOptions/Result, verdict types
│   │   ├── Violations.scala           # one constructor per kind of violation (consistent field usage)
│   │   ├── InputChecker.scala         # input half of verify: missing/undeclared reads, input schema + catalog
│   │   ├── OutputChecker.scala        # output half of verify: location, format, save mode, catalog, schema
│   │   ├── CatalogChecker.scala       # declared vs. actual catalog registration (inputs and outputs)
│   │   ├── SchemaChecker.scala        # declared vs. actual schema (nested types, spark.sql.caseSensitive)
│   │   ├── SparkSchemas.scala         # Spark StructType/DataType → contract.LogicalSchema/LogicalType
│   │   ├── LocationMatching.scala     # declared-vs-actual location rule + LocationIndex (bulk lookups)
│   │   ├── PlanFacts.scala            # one traversal of an ir.Plan shared by every verifier
│   │   ├── ContractEnforcementRule.scala # SparkSessionExtensions check rule (gates writes)
│   │   ├── ContractInference.scala    # dry-run mode: infers a Contract from a real write
│   │   ├── DryRunReporter.scala       # dry-run mode: per-write inference events + job summary, to a sink
│   │   ├── DryRunLog.scala            # dry-run mode with no sink: the same, in the driver's log
│   │   ├── SparkAdapterListener.scala # QueryExecutionListener (observes writes)
│   │   ├── location/                  # Resolves a contract's ref://<id> locations
│   │   │   ├── LocationRef.scala            # recognizes the ref://<id> shape
│   │   │   ├── LocationResolver.scala       # trait + NoOpLocationResolver
│   │   │   ├── StaticMapLocationResolver.scala # .properties/args-backed resolver
│   │   │   └── ContractLocationResolution.scala # Contract => Contract, pre-SparkSession
│   │   └── notification/              # Notification sinks (opt-in event publishing)
│   │       ├── NotificationEvent.scala      # ContractValidationEvent / WriteEvent
│   │       ├── NotificationSink.scala       # trait + Logging/File/Http/HadoopFs built-ins
│   │       ├── NotificationConfig.scala     # .properties-based sink configuration
│   │       └── NotificationSinkFactory.scala # reflective sink loading
│   └── src/test/scala/com/invaract/sparkadapter/
│
├── fingerprint/                   # Verification engine: semantic lineage fingerprinting
│   ├── src/main/scala/com/invaract/fingerprint/
│   │   ├── CanonicalNode.scala         # CTag/CLeaf + Encoding (tagged, length-prefixed bytes)
│   │   ├── LiteralEncoding.scala       # ir.Literal → canonical form, per runtime type
│   │   ├── NonDeterminism.scala        # tri-state, metadata-only non-determinism classification
│   │   ├── Canonicalizer.scala         # ir.Plan/ir.Expr/ir.Lineage → CanonicalNode
│   │   ├── Fingerprint.scala           # Fingerprint + FingerprintHasher (SHA-256)
│   │   └── TransformationFingerprint.scala # the full hierarchy + TransformationFingerprinter
│   └── src/test/scala/com/invaract/fingerprint/
│
├── plugin/                       # Example harness: demo transformation
│   ├── src/
│   │   ├── main/scala/com/invaract/plugin/
│   │   │   └── InvaractPlugin.scala
│   │   └── test/scala/com/invaract/plugin/
│   │       └── InvaractPluginTest.scala
│   ├── build.sbt
│   └── project/assembly.sbt
│
├── demo/                          # Example harness: fixtures + output
│   ├── input/sample.csv         # Deterministic test data
│   ├── contracts/               # Example contracts (incl. a deliberately-broken one)
│   └── output/                  # Generated results (not in git)
│       ├── report.json
│       └── result.parquet
│
├── runner/                       # Example harness: demo job
│   ├── src/main/scala/com/invaract/runner/
│   │   └── DemoJobHarness.scala # Runs InvaractPlugin through the engine, generates report
│   ├── build.sbt
│   └── project/assembly.sbt
│
├── notification-kafka/           # Optional extension: Kafka NotificationSink
│   ├── src/main/scala/com/invaract/verification/notification/kafka/
│   │   └── KafkaNotificationSink.scala # real, unscoped kafka-clients dependency —
│   │                                    # of this module only, not spark-adapter's
│   ├── src/test/scala/com/invaract/verification/notification/kafka/
│   └── build.sbt                # unmanagedJars against spark-adapter's assembly jar
│
├── lineage-crosscheck/           # Invaract's Spark lineage vs openlineage-spark, Spline and DataHub, on real jobs (test-only)
│   └── src/test/scala/com/invaract/crosscheck/
│       ├── Corpus.scala                       # the jobs, and why each differs where it does
│       ├── Harness.scala, Captured.scala      # run a job under all four; read each tool's output
│       ├── DataHub.scala                      # DataHub's agent, and Invaract's events as DataHub ingests them
│       └── Comparison.scala, Report.scala     # the differences, the baseline, the docs-site page
│
├── modules.json                  # The one list of the repository's sbt modules (checked by check_modules.py)
├── adapter-scaffold/             # Templates dev/new-adapter turns into a new engine adapter module
├── dev/                          # Development scripts
│   ├── build                    # Builds every `built` module in modules.json, in dependency order
│   ├── test                     # End-to-end harness run (7-step verification)
│   ├── regression                # Docker-based pass/fail enforcement proof
│   ├── report                   # Print a run's report as a short summary (plain Python)
│   ├── fingerprint-diff         # What changed between two runs, from their events (plain Java)
│   ├── collect-drafts           # One contract for each job, and whether it is ready to enforce, from its dry runs' events (plain Java)
│   ├── foss-scan                # Known vulnerabilities in a module's open-source components, against its baseline
│   ├── sast-scan                # Security flaws in the repository's own code (Semgrep, SpotBugs, zizmor, CodeQL), against its baseline
│   └── pin-actions              # Pins every workflow action to the commit its tag points at (what the SAST gate asks of a new `uses:`)
│
├── docs/                         # Module-level design docs (developer-facing)
│   ├── CONTRACT_MODEL.md
│   ├── TRANSFORMATION_IR.md
│   └── SPARK_ADAPTER.md
│
├── docs-site/                     # User documentation: Astro Starlight site
│   ├── src/content/docs/
│   │   ├── index.mdx
│   │   ├── introduction/
│   │   ├── getting-started/
│   │   ├── guides/
│   │   ├── concepts/
│   │   ├── reference/
│   │   └── troubleshooting/
│   ├── public/images/            # Screenshots/diagrams (empty until real ones exist)
│   ├── DOCUMENTATION.md          # Documentation playbook — read before editing pages
│   └── astro.config.mjs
│
├── contributor-docs/              # Contributor documentation: a SEPARATE Astro Starlight
│   │                               # site, deployed to /contributor/ on the same GitHub Pages
│   │                               # deployment. Same reading experience as docs-site/, but for
│   │                               # people working on Invaract's own codebase — never shown to
│   │                               # or aimed at a user of the verification engine. Every page
│   │                               # under src/content/docs/ except index.mdx is GENERATED
│   │                               # (gitignored) by scripts/sync-docs.mjs, straight from
│   │                               # ROADMAP.md/ARCHITECTURE.md/docs/** — there is no content to
│   │                               # hand-edit here; see contributor-docs/README.md.
│   ├── scripts/sync-docs.mjs     # Source of truth for what's mirrored and how links rewrite
│   ├── src/content/docs/index.mdx # The one hand-authored page (landing page)
│   └── astro.config.mjs
│
├── .github/workflows/
│   ├── test.yml                 # CI: OS/JDK test matrix, docker-regression,
│   │                             # mutation-testing, summary gate
│   ├── mutation.yml             # Mutation testing: a PR's changed files (called by test.yml),
│   │                             # whole modules nightly on main
│   ├── deploy-docs.yml          # Builds and deploys docs-site/ to GitHub Pages
│   └── deploy-contributor-docs.yml # Builds and deploys contributor-docs/ to the same
│                                    # deployment's /contributor/ subfolder
│
├── ARCHITECTURE.md               # Full architecture, ADRs, data flow
├── ROADMAP.md                    # Phase-by-phase plan and status
├── CLAUDE.md                     # This file
└── README.md
```

## Development Workflow

### Working on the verification engine (`contract`/`ir`/`spark-adapter`)

1. Edit source under the relevant module's `src/main/scala/...`
2. Add/update tests under that module's `src/test/scala/...` (for
   `spark-adapter`, prefer a real `local[*]` `SparkSession` over mocking —
   see ARCHITECTURE.md's ADR-005)
3. `cd <module> && sbt test`
4. If you touched `ir` or `spark-adapter`: run mutation testing per the
   "Mutation Testing Requirement" above before calling it done
5. Run `./dev/test` (and `./dev/regression` if the change affects
   enforcement) to prove it against a real Spark job — per "Critical
   Requirement," this is not optional

### Working on the example harness (`plugin`/`runner`/`demo`)

Useful for demonstrating new engine behavior or adding fixtures — not for engine logic itself.

#### 1. Initial Setup

When opening the repository in GitHub Codespaces:

```bash
# Dev Container auto-runs post-create.sh, which installs:
# - JDK 21
# - sbt
# - Scala 2.12.18
# - Apache Spark 3.5.9
# - Node.js 22

# After container is ready, nothing else is needed
```

#### 2. Make Harness Changes

Edit files under `plugin/src/main/scala/com/invaract/plugin/` (the demo
transformation) or `runner/src/main/scala/com/invaract/runner/` (the demo
job / `DemoJobHarness`).

#### 3. Test the Harness

Run the comprehensive test harness:

```bash
./dev/test
```

This single command:

1. ✓ Builds every module `modules.json` marks built via `./dev/build`: each as soon as the
   modules it depends on are published locally, while their tests still run (one at a time on Windows)
2. ✓ Verifies the plugin JAR
3. ✓ Verifies the Spark environment
4. ✓ Prepares the demo output directory
5. ✓ Runs the demo job (`DemoJobHarness`) via real `spark-submit`,
   installing the verification engine and driving `InvaractPlugin`
   through it
6. ✓ Captures results to `demo/output/result.parquet`
7. ✓ Generates `demo/output/report.json`
8. ✓ Validates report status
9. ✓ Returns exit code `0` on success, non-zero on failure

**Example output:**

```
======================================
Invaract Test Suite
======================================

Step 6/7: Executing Spark integration test...
  Input: demo/input/sample.csv
  Output: demo/output/result.parquet
  Report: demo/output/report.json
  [Spark job runs here...]

Step 7/7: Validating execution report...
  Status: PASS
  Plugin Version: 0.1.0
  Duration: 2345ms

[the summary: verdicts, violations, rows and columns]

✓ All validation passed
✓ Execution report: demo/output/report.json

To see this summary again, with the translated plan and where each column comes from:
  ./dev/report --plan
```

#### 4. View Results

`./dev/test` ends with a summary of the run: the job's verdict and the contract's, any violations with their fixes, and
the rows and columns read and written. It fits a phone's screen, so a Codespaces terminal is enough. To print it again, for
this or another report:

```bash
./dev/report                                             # the last run
./dev/report --plan                                      # with the translated plan and column lineage
./dev/report demo/output/regression_fail_report.json     # a regression case
```

#### 5. Iterate

If `./dev/test` fails:

1. Examine the error output
2. Check `demo/output/report.json` for diagnostics
3. Read the contract verdict and violations in the summary (`./dev/report`)
4. Fix the code (engine or harness, depending on where the failure is)
5. Run `./dev/test` again
6. Repeat until exit code is `0`

## Build Artifacts and Outputs

### Engine and plugin JARs

- `plugin/target/scala-2.12/invaract-spark-plugin-0.2.0.jar`
- `contract/target/scala-2.12/invaract-contract-0.13.0.jar`
- `ir/target/scala-2.12/invaract-ir-0.6.0.jar`
- `fingerprint/target/scala-2.12/invaract-fingerprint-0.4.0.jar`
- `verification-core/target/scala-2.12/invaract-verification-core-0.4.0.jar` —
  the engine-neutral verification code; `spark-adapter`'s fat jar bundles it
  (same `sbt-assembly` dependency bundling as `fingerprint`), so a consumer
  installing only the spark-adapter jar needs nothing extra
- `spark-adapter/target/scala-2.12/invaract-spark-adapter-0.15.0.jar` — via
  `sbt-assembly`'s ordinary dependency-bundling (not `unmanagedJars`, the
  same as `contract`/`ir`), this fat jar already contains
  `com.invaract.fingerprint`'s compiled classes too (confirmed directly:
  `unzip -l` on a real build shows `com/invaract/fingerprint/*.class`
  alongside `com/invaract/ir/*.class`) — a consumer installing only this
  one jar gets fingerprinting for free, with no separate `--jars` entry
  needed for `invaract-fingerprint` itself.
- `runner/target/scala-2.12/invaract-spark-runner.jar` — the demo job,
  bundling `DemoJobHarness` plus the engine jars via `unmanagedJars`

All created by `sbt assembly` (via `./dev/build`); used by Spark through
`spark-submit --jars <plugin jar> <runner jar>`.

The `contract`/`ir`/`spark-adapter` jars specifically are also republished as GitHub
Release assets on the rolling `jars-latest` tag by
`.github/workflows/publish-spark-jars.yml`, triggered once a push to `main` passes the
full `Test and Build` suite (a new version's own `spark-v` release also waits for a nightly mutation run to have passed on its
code). This exists for a Spark job built with a non-sbt toolchain
(Maven, Gradle, ...) to install the engine without a Maven Central release — see the
"Use the Jar from Maven or Gradle" docs-site guide. It is a distribution convenience, not a
new build artifact: the jars are the same `sbt assembly` output described above, just
handed to CI to publish instead of a person copying them by hand. `fingerprint` does have
its own `compile test assembly publishLocal` step in that workflow now (`spark-adapter`'s
own compile step needs it resolvable, same as `contract`/`ir`), and its standalone jar is
published as a release asset alongside `contract`/`ir`/`spark-adapter`'s — but per the
bundling note above, a consumer who only installs `invaract-spark-adapter-*.jar` already
gets `fingerprint`'s classes for free too. The same release carries the Beam jars: `invaract-beam-adapter` (`sbt package`,
thin: a Java pipeline puts `invaract-verification-core` beside it) and `invaract-beam-checker` (`sbt assembly`, what a Python
pipeline runs where there is no native checker); `.github/scripts/check_beam_jars.py` proves both usable before they are published, and in CI's `beam-python` job.

- `notification-kafka/target/scala-2.12/invaract-notification-kafka-0.2.0.jar`
  — not built by `./dev/build` (opt-in, like `plugin`/`runner`): a user who
  wants `KafkaNotificationSink` runs `cd notification-kafka && sbt assembly`
  themselves and adds the resulting jar to their own `--jars` list. See
  docs/SPARK_ADAPTER.md's "Notification sinks" section.

### Execution Report (harness artifact, not an engine API)

- **Location**: `demo/output/report.json`
- **Format**: Structured JSON — full shape in ARCHITECTURE.md's "API
  Contracts" section
- **Generated by**: `DemoJobHarness.reportToJson` (`runner/`) — a
  hand-rolled serializer, no JSON library dependency
- This format is internal to the demo harness. It is not published or
  versioned as something external tooling binds to — if you need a
  machine-readable output *from the engine itself*, that's
  `VerificationResult`/`Diagnostic` (see `spark-adapter`), not this file.

### Demo Output Data

- **Location**: `demo/output/result.parquet`
- **Format**: Apache Parquet
- **Content**: Output of `InvaractPlugin` processing `demo/input/sample.csv`
- **Lifecycle**: Regenerated on each `./dev/test`

## Execution Model

### Local Spark Master

The demo job always uses a **local Spark master**:

```scala
spark.builder()
  .master("local[*]")  // Uses all available cores
  .getOrCreate()
```

This provides:

- ✓ Fast execution (milliseconds to seconds)
- ✓ Deterministic results
- ✓ No remote infrastructure
- ✓ Full diagnostic access

### JAR Submission

The demo job runs **via real Spark submission**, not unit test mocking
(see ARCHITECTURE.md's ADR-005):

```bash
spark-submit \
  --class com.invaract.runner.DemoJobHarness \
  --master local[*] \
  --jars plugin/target/scala-2.12/invaract-spark-plugin-0.2.0.jar \
  runner/target/scala-2.12/invaract-spark-runner.jar \
  demo/input/sample.csv \
  demo/output/result.parquet \
  demo/output/report.json
```

This ensures:

- ✓ Real classloading behavior
- ✓ Real `SparkSessionExtensions`/`QueryExecutionListener` registration
  (the actual mechanisms the verification engine hooks into)
- ✓ Accurate performance characteristics
- ✓ True integration testing of the engine, not a mock of it

## Test Data

**Input File**: `demo/input/sample.csv`

```csv
id,value
1,10
2,20
...
10,100
```

- **Size**: 10 rows
- **Format**: CSV
- **Deterministic**: Yes (committed to Git)
- **Purpose**: Exercise the demo transformation and the engine translating it
- **Processing Time**: <1 second

## Example Plugin (demo transformation, not the engine)

`InvaractPlugin.scala` illustrates:

1. **Schema Validation**: Checks for required columns
2. **Transformation**: Adds two computed columns — `value_squared`
   (arithmetic) and `value_tier` (a comparison feeding a `CASE WHEN`),
   so the demo's own translated IR exercises more than one expression
   category — see docs/TRANSFORMATION_IR.md
3. **Event Logging**: Records execution steps
4. **Error Handling**: Validates input before processing

To modify it:

1. Edit `plugin/src/main/scala/com/invaract/plugin/InvaractPlugin.scala`
2. Add or update tests in `plugin/src/test/scala/com/invaract/plugin/InvaractPluginTest.scala`
3. Run `./dev/test`
4. Verify the report

## Versions and Compatibility

| Component | Version | Reason |
|-----------|---------|--------|
| JDK       | 21      | Latest LTS, Spark 3.5 compatible |
| Scala     | 2.12.18 | Spark 3.5 standard binary |
| Spark     | 3.5.9   | `spark.primary` in `spark-adapter/src/main/resources/supported-versions.properties`; CI also tests 3.5.6, 3.5.7 and 3.5.10 |
| sbt       | 1.9.8 (`contract`/`plugin`/`runner`), 1.11.7 (`ir`/`spark-adapter`) | Stryker4s 1.1.1 needs sbt ≥ 1.11.2; the other three modules stayed on the older, more broadly-tested version |
| Node.js   | 22      | LTS, for the documentation sites (Astro needs 22.12 or later) |

### Java Compatibility

- All modules target JVM 1.8 bytecode (via `-target:jvm-1.8` scalacOption)
- Runtime JDK 21 fully supports 1.8 bytecode
- Forward compatible to future JDK versions

## CI/CD Pipeline

GitHub Actions workflow (`.github/workflows/test.yml`) runs on every push/PR. On `main` one run goes at a time and only the
newest commit waits, so a commit pushed in between is tested with the next one:

- **`test`**: OS × Java matrix (ubuntu/windows × 11/17/21, with
  exclusions; macOS is paused while GitHub's hosted macOS runners are not being acquired, see the matrix in
  `test.yml`) — builds every built module and runs `./dev/regression` (not
  `./dev/test`, which stays a local/interactive script no CI job invokes —
  see `dev/lib.sh`'s own doc)
- **`docker-regression`**: runs `./dev/regression` a second time, inside
  the Docker image `docker/Dockerfile` builds, proving
  `ContractEnforcementRule` actually blocks a bad write, not just that a
  harness run completes
- **`mutation-testing`**: on a PR, calls `.github/workflows/mutation.yml` for the incremental
  changed-files check (70% bar; for `spark-adapter`, each shard on its own changed
  files, skipping a shard the PR does not touch) — see "Mutation Testing
  Requirement" above. Whole modules run in that workflow's own nightly run on `main`, not on
  pushes, so a whole-module regression is caught the night after a merge, and before a release
- **`changes`**: `code` is false when only documentation no test reads changed (`.github/scripts/ci_scope.py`), and then every
  job that builds or tests the engine is skipped; on `main` it compares with the last commit whose run passed, so nothing a
  failed or replaced run left untested is skipped. A test that starts reading a page under `docs-site/` or `docs/` needs that page
  in `NOT_DOCS` there (`test_ci_scope.py` fails until it is). It also decides whether the Spark/Delta/Iceberg version-matrix jobs
  run on a PR — only when an engine module (`contract/`, `ir/`, `fingerprint/`,
  `verification-core/`, `adapter-testkit/`, `spark-adapter/`), `.github/workflows/test.yml`
  or a `.github/actions/` composite changed; a push of code always runs them. A matrix leaves out the primary version, which the
  `test` job covers. It also gates the Beam matrix,
  `pythonio-native-checker`, `pythonio-python` and `pythonio-lint` on a change to their own module or what they are built from
- **`scala-213`**: builds and tests the `scala213` modules of `modules.json` on Scala 2.13, for Spark 4 (when an engine module changed).
  `check_modules.py` holds the modules' `crossScalaVersions` to the registry.
- **`spark-4`, `spark-4-jobs`, `spark-4-yarn`**: Spark 4.1 held to what 3.5 is: `spark-adapter`'s tests with coverage, and on Windows; then real jobs
  (`./dev/regression`, `check_wrong_spark.py`, `check_spark_connect.py` against real Spark Connect servers, and `check_spark_cluster.py` on a
  standalone cluster and, in `spark-4-yarn`, on YARN with HDFS, in client and cluster mode, on Java 17). The cross-check jobs and `mutation.yml` have Spark 4 legs too
- **`sbom`**: generates the CycloneDX SBOMs on pushes only; a PR has no use for the artifact and
  the job rebuilds every module
- **`foss-scan`** (`.github/workflows/foss-scan.yml`, also daily on `main`): `./dev/foss-scan <module>` checks every
  open-source component a module uses (every configuration, the copies bundled inside jars, the sbt plugins) for
  known vulnerabilities and holds the result to `<module>/foss-baseline.txt` (`spark-adapter@spark4` is its Spark 4 build, with a baseline of its own). It covers every sbt module in `modules.json`
  (a `plan` job picks the ones a change can affect; `check_modules.py` fails a module with no baseline); the report (by severity, with how to
  fix each finding) is the job's summary. A dependency change that adds a finding fails it until the finding is fixed or
  given a disposition in the baseline (`--update-baseline`, then edit the line); docs/CVE_REMEDIATION.md, section 9.
  `./dev/foss-scan packages` does the same for what is not an sbt module, the documentation sites' npm packages and the Python
  packages (`package_scan.py`'s `MANIFESTS`, held to `.github/foss/packages-baseline.txt`); a new package list is added there first
- **`sast-scan`** (`.github/workflows/sast-scan.yml`, also daily on `main` with the newest tools): `./dev/sast-scan` scans the main
  Scala sources with Semgrep (GitLab's rules and `.github/sast/semgrep/invaract.yml`), every module's compiled classes with
  SpotBugs and Find Security Bugs, and the workflows with zizmor; CodeQL (its own job, for Python, TypeScript and the workflows)
  feeds the same report and uploads to code scanning. The result is held to `.github/sast/baseline.txt`; it fails on a new finding at High or above or
  on a coverage problem (a canary not detected, a main Scala file no tool analysed); the report is the job's summary.
  A `uses:` by tag fails it (zizmor): `./dev/pin-actions` pins it to a commit. docs/SAST_SCAN.md
- **`scan-comment`**: on a pull request, one comment for both scans, laid out for a phone and updated in place, only when a scan
  found something new (`.github/scripts/scan_comment.py`); each finding in it is resolved in that pull request ("Security Findings Requirement")
- **`release-dry-run.yml`** (separate workflow, on changes to publishing files): signs and bundles all six
  modules with a throwaway key; see docs/RELEASING.md
- **`release-python.yml`** (separate workflow): builds the `invaract` wheels (one per platform carrying its native
  checker, built there, plus a pure-Python one carrying the checker jar) and `invaract-lint`, installs each and runs the
  example job with it (`.github/scripts/python_wheel.py`), on changes to how they are built; on a `python-v<version>`
  tag it also publishes them to PyPI and to a GitHub release (docs/RELEASING.md, "The Python packages")
- **`beam-python-wheels.yml`** (separate workflow): the same for `invaract-beam` (`python_wheel.py --package invaract-beam`), on
  changes to how it is built; `test.yml` calls it for a tested commit on `main`, which attaches the wheels to `jars-latest`
- **Shared steps**: `.github/actions/setup-jdk-sbt` (JDK + sbt, its dependency cache, and `sbt` as
  `.github/scripts/sbt-retry`, which runs sbt again when Maven Central rate-limits a download; it downloads from Google's mirror of Maven Central
  first, except in the release workflows and on Windows) and
  `.github/actions/publish-engine-modules`
  (the local publish of the engine modules, cached) are used by the jobs above instead of copying the steps
- **Downloads**: every archive a script, CI job or the Docker image downloads goes through `.github/scripts/fetch`, which keeps it only
  if it has the checksum `.github/downloads.txt` lists for its URL (a version bump needs its new checksum there;
  `test_fetch.py` fails on a `curl`/`wget` download made around it). What builds the published Python packages is pinned
  with hashes in `.github/python-build/requirements.txt`
- **`summary`**: gates on all of the above

Exit code determines PR check status: ✓ for pass, ✗ for fail.

## Inspecting Failures

If `./dev/test` fails, debug in order:

### 1. Check exit code and output

```bash
./dev/test
echo $?  # Non-zero indicates failure
```

### 2. Review the report

```bash
cat demo/output/report.json | jq .
```

Look for:
- `"status"` field (should be `"PASS"`)
- `"contractVerification"` (status, violations — is this an engine
  rejection, or something else?)
- `"error"` field (contains error message)
- `"plugin.events"` array (execution timeline)

### 3. Read the summary

```bash
./dev/report --plan
```

### 4. Check Spark logs

If the report indicates Spark execution failed:

```bash
# Look for Spark logs in the demo job's output
# Check that input CSV is readable
file demo/input/sample.csv
head -5 demo/input/sample.csv
```

### 5. Narrow down where the problem is

- Engine translation/verification issue → check `spark-adapter`'s own
  unit tests (`cd spark-adapter && sbt test`) before assuming it's the
  demo harness
- Demo transformation issue → check
  `plugin/src/main/scala/com/invaract/plugin/InvaractPlugin.scala` for
  null pointer exceptions, schema assumptions, case sensitivity, type
  mismatches
- Report/harness wiring issue → check `runner/src/main/scala/com/invaract/runner/DemoJobHarness.scala`

### 6. Run unit tests in isolation

```bash
cd spark-adapter   # or contract, ir, plugin
sbt test
cd ..
```

This helps isolate whether the problem is in the engine itself, the demo
transformation, test data, or report generation.

## Future Extensibility

See [ROADMAP.md](ROADMAP.md) for the maintained, authoritative plan. A few
harness-specific notes:

### Adding a Real Spark Cluster

The harness uses `local[*]` Spark master (see ARCHITECTURE.md's ADR-007).
To use a real cluster later:

1. Modify `runner/src/main/scala/com/invaract/runner/DemoJobHarness.scala`
2. Change `.master("local[*]")` to `.master("spark://cluster:7077")` or YARN/Kubernetes
3. Update `.github/workflows/test.yml` to provision the cluster
4. Report format remains unchanged

### Extending the Report Format

`demo/output/report.json` is extensible (it's a harness artifact, not a
versioned API — see "Build Artifacts and Outputs" above). To add fields:

1. Update `ExecutionReport` case class in `DemoJobHarness.scala`
2. Add corresponding fields to `reportToJson` serialization
3. Print it in `dev/report` if a person reading the run needs it (`.github/scripts/test_dev_report.py`)

### Supporting Multiple Spark Versions

Built against Spark 3.5.9 (`spark.primary` in
`spark-adapter/src/main/resources/supported-versions.properties`, the one source every other
copy derives from). CI's `spark-version-matrix` job runs `spark-adapter`'s suite against each
version that file lists as verified (3.5.6, 3.5.7, 3.5.9, 3.5.10), catching Catalyst plan-shape drift
the adapter would otherwise silently mistranslate.

## Common Development Tasks

### Add a new column transformation (demo harness)

```scala
// In InvaractPlugin.scala
def addNewColumn(df: DataFrame): DataFrame = {
  logEvent("Adding new_column")
  df.withColumn("new_column", col("value") + 100)
}
```

Then add test:

```scala
// In InvaractPluginTest.scala
test("addNewColumn should add column") {
  val df = spark.createDataFrame(...)
  val result = InvaractPlugin.addNewColumn(df)
  assert(result.columns.contains("new_column"))
}
```

Run `./dev/test` to verify.

### Change demo data

Edit `demo/input/sample.csv` and run `./dev/test`.

### Update plugin version

1. Edit version in `plugin/build.sbt` (e.g., `version := "0.2.0"`)
2. Update JAR name in `plugin/build.sbt` assembly config
3. Update the harness's `pluginVersion` in `DemoJobHarness.scala`
4. Run `./dev/test`

### Troubleshoot Spark locally

```bash
# Start Spark shell with the engine + plugin JARs
spark-shell --jars plugin/target/scala-2.12/invaract-spark-plugin-0.2.0.jar,spark-adapter/target/scala-2.12/invaract-spark-adapter-0.15.0.jar

# Then in shell:
// scala> val df = spark.read.csv("demo/input/sample.csv", header=true, inferSchema=true)
// scala> val result = com.invaract.plugin.InvaractPlugin.process(df)
// scala> result.show()
```

## Typical Development Session

```bash
# 1. Clone and open in Codespaces (Dev Container auto-provisions)
git clone https://github.com/mlltx/Invaract.git
# Wait for post-create.sh to finish (~5 min first time)

# 2. Make a change — engine (contract/ir/spark-adapter) or harness (plugin/runner)
edit spark-adapter/src/main/scala/com/invaract/sparkadapter/SparkPlanAdapter.scala

# 3. Test
./dev/test
# Wait for result (~30-60s)

# 4. Read the summary it ends with; for the plan and lineage too:
./dev/report --plan

# 5. Iterate
# Make more changes, run ./dev/test, check results
# If you touched ir/ or spark-adapter/, also run mutation testing (see above)

# 6. When satisfied
git add .
git commit -m "Add feature X"
git push
# CI runs the same checks: test matrix, docker-regression, mutation-testing
```

## Support and Debugging

For issues:

1. Check that `./dev/test` produces non-zero exit code
2. Review `demo/output/report.json` for error details
3. Examine each module's `src/test/scala/...` tests
4. Check the contract verdict and violations in the summary (`./dev/report`)
5. Verify Spark is running: `spark-submit --version`

## Performance Expectations

See ARCHITECTURE.md's "Performance Characteristics" for the full
per-module build breakdown. Headline numbers:

- First build (cold sbt cache): ~2 minutes
- Subsequent builds: ~15-30s per module (incremental)
- **Total `./dev/test`**: ~30-60s (after first build)
- Mutation testing (`ir`/`spark-adapter`, CI-only, not part of `./dev/test`): ~1-5 min

## References

- [ARCHITECTURE.md](ARCHITECTURE.md) — full architecture, ADRs, data flow
- [ROADMAP.md](ROADMAP.md) — phase-by-phase plan and status
- [docs/ADDING_A_SPARK_CONNECTOR.md](docs/ADDING_A_SPARK_CONNECTOR.md) —
  reusable process for adding a new Spark connector to `spark-adapter`
- [docs/CVE_REMEDIATION.md](docs/CVE_REMEDIATION.md) — process for
  triaging and fixing Dependabot/CVE alerts without regressing the
  guardrails above
- [Apache Spark](https://spark.apache.org/)
- [Scala 2.12](https://docs.scala-lang.org/2.12/)
- [sbt](https://www.scala-sbt.org/)
- [GitHub Codespaces](https://github.com/features/codespaces)
- [ODCS Specification](https://github.com/bitol-io/open-data-contract-standard)

---

**Last Updated**: 2026-08-23
**Status**: Phase 1 (verification engine) complete; example harness
stable. See ROADMAP.md for what's next.
