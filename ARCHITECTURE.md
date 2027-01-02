# Invaract Architecture

## Overview

Invaract verifies what a data job does against a machine-readable contract, and on
supported engines refuses what doesn't match before it takes effect. This document
describes what is built, how the pieces interact, and the decisions behind them.

**The product is the verification engine and its adapters** — `contract`, `ir`,
`fingerprint`, `verification-core`, `spark-adapter`, `beam-adapter`,
`pythonio-adapter` and `adapter-testkit`. `plugin`, `runner` and `demo` are an
example integration and test harness. [modules.json](modules.json) is the list of
modules and says which are built, published and mutation-tested.

The same material for users, with examples from real runs, is the
[Concepts section of the documentation site](https://invaract.com/concepts/how-invaract-works/).

## System Architecture

### Layers

```
 Contract       contract/            YAML → Contract; validation; compatibility; org policy
    │
 Adapter        spark-adapter/       Catalyst plan → IR; check rule, listener
                beam-adapter/        pipeline graph → IR; wrapper runner (Java and Python)
                pythonio-adapter/    JSON requests from the `invaract` package → IR
    │
 IR             ir/                  Plan / Expr algebra; lineage; property analysis
    │
 Verification   verification-core/   VerificationPipeline and every checker (no engine dependency)
                fingerprint/         canonical form and hashes of the IR (never a verdict)
    │
 Enforcement    in each adapter      abort the write / don't submit / don't publish
```

### The adapter boundary

An adapter owns everything engine-specific: recognising an operation, translating it,
mapping schemas to `contract.LogicalSchema`, classifying row-level changes, reading
settings (`ConfigSource`) and enforcing. It hands `verification-core` a
`CheckedWrite` (translated plan, input schemas, output schema, case sensitivity,
partitioning, formats, the lineage-boundary node types) and calls:

| Entry point (`VerificationPipeline`) | For |
|---|---|
| `verifyWrite` | A recognised write |
| `verifyStateChange` | A committed schema change with no query (Spark: Iceberg `CALL`) |
| `rejectUnverifiableWrite` | Something that may write and can't be described |
| `requireSupported` | A contract needing a capability the adapter declares unsupported |
| `requireOutputsWritten` | Declared outputs never written |

`AttachSetup.select` (dry run or enforce, which contract, which sink) and
`VerificationSetup` (locations, options, organizational policy) are shared too. Each
adapter declares what it can check in `invaract-capabilities-<adapter>.yaml`, and
`adapter-testkit` holds it to that declaration with real jobs. See
[docs/MULTI_ENGINE_ADAPTERS.md](docs/MULTI_ENGINE_ADAPTERS.md).

### The order of a check (`verifyWrite`)

1. Validate the contract (before the adapter is asked to build the `CheckedWrite`).
2. `CapabilityCheck`: what the contract or options ask that this adapter can't do.
3. `StructuralVerifier`: `InputChecker` then `OutputChecker` (existence, location,
   format, save mode, catalog, schema).
4. `RuleVerifier` (row-level changes) and `PlanRuleVerifier` (plan shape).
5. Static data quality, role consistency, run-time data checks, as configured.
6. Partitioning, CSV options, input formats.
7. Fingerprint, if asked for.
8. Publish the `ContractValidationEvent` (delivery required only if
   `requireEventDelivery`).
9. Throw `ContractViolationException` if there is any violation.

### Where each adapter calls it

**Spark.** `InvaractSparkPlugin` adds `InvaractSparkSessionExtension`, which installs
`ContractEnforcementRule` as a check rule. It runs on every analyzed plan:

```
analyzed plan
  → CheckpointRegistry resolves .checkpoint() boundaries
  → SparkPlanAdapter.translate
      ir.Write                → refusals (hidden RDD source, partitioning) → verifyWrite
      Iceberg state CALL      → verifyStateChange
      DROP/TRUNCATE           → DestructiveDdlSupport
      ALTER TABLE             → SchemaDdlSupport
      unrecognised command    → rejectUnverifiableWrite   (unless FailClosedCommands lists it)
      anything else           → nothing (not a write)
```

`TableReplacements` rehearses the check before Spark 3's `saveAsTable` drops a table.
`DeclaredOutputs` reports declared outputs never written when the application ends.
`SparkAdapterListener` publishes `WriteEvent`s after execution and cannot block.

**Beam.** `InvaractRunner.run` → `BeamCheck.verify` → `BeamTranslator.translate` (whole
pipeline) → `requireSupported`, unverifiable steps, `requireOutputsWritten`, then
`verifyWrite` per write, then the delegate runner. The Python SDK's wrapper runner
sends the portable pipeline to the same checker (`PortableCheck`).

**Python.** The `invaract` package starts `PythonIoCheck` once per run and talks JSON
lines ([docs/PYTHONIO_PROTOCOL.md](docs/PYTHONIO_PROTOCOL.md)): `open`, `read`,
`write` (checked before staging), `written` (checked again with empty values),
`finish`, `published`. The plan is `Write(UnknownPlan(reads))`: the job's code is
never translated. The package stages outputs and publishes all or none, putting back
published ones where storage allows if a later publish fails.

### Failure behaviour

Translation does not throw: unknown plan nodes become `ir.UnknownPlan`, unknown
built-ins `ir.Function`. Whether unknown refuses is decided by the adapter and the
checks (ADR-003 and docs-site's
[Guarantees](https://invaract.com/concepts/guarantees/)). One case passes: a declared
input that may be behind an unresolved lineage boundary is reported in
`unverifiableInputs`, not as a violation.

## Two halves of this repository

### The verification engine (the product)

| Module | Package | Purpose |
|---|---|---|
| `contract/` | `com.invaract.contract` | Contract and organizational-policy model, parsing, validation, version compatibility, `LogicalType`. No Spark dependency. |
| `ir/` | `com.invaract.ir` | The `Plan`/`Expr` algebra, `Lineage`, property analysis, `PlanPrinter`. No dependencies. |
| `fingerprint/` | `com.invaract.fingerprint` | Deterministic, versioned hashes of the IR. Depends on `ir`. |
| `verification-core/` | `com.invaract.verification` | The pipeline, checkers, result model, notification sinks and OpenLineage, location resolution. No engine dependency. |
| `spark-adapter/` | `com.invaract.sparkadapter` | Spark 3.5 (and 4.1, beta). |
| `beam-adapter/` | `com.invaract.beamadapter` | Apache Beam, Java and (through `python/invaract_beam`) Python. |
| `pythonio-adapter/` | `com.invaract.pythonioadapter` | The checker behind the `invaract` Python package in `python/`; `lint/` is `invaract-lint`. |
| `adapter-testkit/` | `com.invaract.testkit` | Conformance scenarios every adapter runs. Test scope. |

The guardrails (mutation testing, MiMa, coverage, version matrices) are described in
CLAUDE.md and scoped to the engine, not to `plugin`/`runner`.

### The example integration & test harness

| Module | Package | Purpose |
|---|---|---|
| `plugin/` | `com.invaract.plugin` | `InvaractPlugin`: a small, illustrative Spark transformation (validate a schema, add a computed column) standing in for "some real job's transformation logic." Not part of the engine — it's what the engine is demonstrated against. |
| `runner/` | `com.invaract.runner` | `DemoJobHarness`: an example Spark job, run as a test harness. It builds a real `SparkSession` with the verification engine installed exactly the way a real user's job would, drives `InvaractPlugin`'s transformation through it, and captures the outcome as `demo/output/report.json`. Despite the historical directory name `runner/`, this is not "the thing that runs the engine" — it's one example caller of it. |
| `demo/` | — | Deterministic fixtures (`demo/input/sample.csv`), example contracts (`demo/contracts/*.yaml`, including a deliberately-broken one used to prove rejection works), and generated, gitignored output (`demo/output/`). |

`./dev/test` running this harness end-to-end via real `spark-submit` (not
mocked Spark) is the project's actual source of truth that the engine
works — see CLAUDE.md's "Critical Requirement." A change to `spark-adapter`
is not done until this harness proves it against a real Spark execution,
even though the harness itself is not the thing being changed.

## Data Flow

### Execution flow (`./dev/test`)

```
1. Build contract, ir, plugin (independent — built concurrently)
   └─> each module's target/scala-2.12/*.jar

2. Build fingerprint (needs ir published locally — not contract/plugin)
   └─> fingerprint/target/scala-2.12/invaract-fingerprint-0.4.0.jar

3. Build spark-adapter (needs contract, ir, fingerprint published locally)
   └─> spark-adapter/target/scala-2.12/invaract-spark-adapter-0.15.0.jar
       (already bundles fingerprint's compiled classes via sbt-assembly —
       a consumer installing only this jar gets fingerprinting for free)

4. Build runner (needs contract, ir, plugin, spark-adapter)
   └─> runner/target/scala-2.12/invaract-spark-runner.jar

5. Verify Spark environment
   └─> spark-submit --version (must succeed)

6. Run the demo job (DemoJobHarness, via spark-submit)
   ├─> ContractParser loads demo/contracts/invaract_output.yaml
   ├─> SparkSession built with ContractEnforcementRule installed
   │   (from the same contract) and SparkAdapterListener registered
   ├─> Load demo/input/sample.csv into a DataFrame
   ├─> InvaractPlugin.process(inputDf) — the example transformation
   ├─> outputDf.write(...) — ContractEnforcementRule verifies the
   │   real Catalyst plan here, before any bytes are written; a
   │   violation raises ContractViolationException and no output
   │   file is created
   ├─> SparkAdapterListener's translation is rendered (PlanPrinter)
   │   and traced (Lineage) for the report
   └─> Capture schema, sample rows, duration, contract verification
       outcome, and Transformation IR into an ExecutionReport

7. Validate the report
   ├─> Check report.json exists
   ├─> Parse JSON, verify status == "PASS"
   └─> Return exit code 0 (success) or 1 (failure)
```

`./dev/regression` runs the same harness twice more against
`demo/contracts/` — once against a passing contract, once against
`invaract_output_broken_example.yaml` — asserting the write *succeeds* in
the first case and is *aborted* in the second. That pass/fail pair, not
just a single green run, is what actually demonstrates
`ContractEnforcementRule` enforces anything. Its other cases submit
`PlainSparkJob` (`plugin/`), a job with no Invaract code, with the shipped
`spark-adapter` jar attached by configuration alone, as a user installs it.
See "Contract regression pack" in [docs/SPARK_ADAPTER.md](docs/SPARK_ADAPTER.md).

### Report generation flow

```
ExecutionReport (Scala case class, runner/DemoJobHarness.scala)
    │
    ├─> status, timestamp, versions, durationMs
    ├─> input / output: {rowCount, schema, sample}
    ├─> plugin: {events, diagnostics}
    ├─> transformationIR: {renderedPlan, lineage, diagnostics}
    │       (from spark-adapter's translation + ir's PlanPrinter/Lineage)
    └─> contractVerification: {status, contract, violations}
            │
            ▼
        reportToJson() — hand-rolled serializer, no JSON library dep
            │
            ▼
        demo/output/report.json
            │
            ▼
        ./dev/report prints it as a short summary (./dev/test ends with it)
```

## Architectural Decisions

### ADR-001: The verification engine is Spark-specific by adapter, not by design

**Decision:** `contract` and `ir` have zero Spark dependency; only
`spark-adapter` does.

**Rationale:**
- `ir`'s `Plan`/`Expr` algebra deliberately does not mirror Catalyst's
  expression class hierarchy one-for-one: it distinguishes node kinds
  (`Arithmetic`, `Comparison`, `BooleanExpr`, `Cast`, `Conditional`,
  `UDF`, ...) only where the distinction is semantically load-bearing,
  collapsing everything else into one `Function` catch-all — see
  docs/TRANSFORMATION_IR.md's "Critical principle: semantics, not
  syntax."
- This is what makes Phase 2 (a SQL or dbt adapter, per ROADMAP.md)
  additive rather than a rewrite: `contract` and `ir` don't change, only a
  new adapter module translating into the same IR.

**Status of this claim:** done. The engine-neutral code is in `verification-core`, and
Beam and Python adapters are built on it
([docs/MULTI_ENGINE_ADAPTERS.md](docs/MULTI_ENGINE_ADAPTERS.md)).

**Alternative considered:** Build the IR as a thin Catalyst wrapper.
**Rejected:** Ties lineage/verification logic to one engine's optimizer
internals, defeating the point of having an IR at all.

### ADR-002: Enforcement via `SparkSessionExtensions` check rule, observation via `QueryExecutionListener`

**Decision:** `spark-adapter` uses two different Spark extension points for
two different jobs, not one mechanism for both.

**Rationale:**
- A `QueryExecutionListener` callback fires only *after* Spark has already
  executed a query — sufficient to observe and report a plan, useless to
  stop a bad write.
- A `SparkSessionExtensions` check rule runs on the analyzed plan *before*
  execution and can throw to abort it — the only mechanism of the two
  capable of actually gating a write.
- Both are genuinely needed: `DemoJobHarness` registers a listener purely
  for reporting (`SparkAdapterListener`) and installs the check rule
  purely for enforcement (`ContractEnforcementRule`) — see
  docs/SPARK_ADAPTER.md's "Integration point" for the empirical comparison
  of all three mechanisms Spark exposes, including why `.analyzed` rather
  than `.optimizedPlan` was chosen as the plan to translate.

### ADR-003: Never throw — degrade to `UnknownPlan`/`Diagnostic`

**Decision:** `SparkPlanAdapter.translate` always returns a `Plan`, never
an exception, even for a Catalyst construct it doesn't recognize.

**Rationale:** A verification engine that crashes on an unrecognized plan
node is less useful than one that verifies what it can and flags what it
can't. Every degradation carries a `Diagnostic`; property-based fuzzing
(`SparkPlanAdapterFuzzSpec`) exists specifically to keep this promise
honest across combinations the hand-written suite doesn't reach. See
docs/SPARK_ADAPTER.md's "Never throws" section.

### ADR-004: Separation of the example plugin and the example harness

**Decision:** Keep `plugin` and `runner` as separate modules/JARs.

**Rationale:**
- `plugin` stands in for "a user's real transformation"; `runner` stands
  in for "the job wiring that installs Invaract and drives that
  transformation." Keeping them separate keeps the harness honest — a real
  user's job looks like `runner`'s shape wrapped around their own
  transformation, not like `plugin` plus something engine-specific baked
  in.
- Lets the demo pipeline exercise the *installation* pattern (build a
  `SparkSession` with `ContractEnforcementRule` injected, register
  `SparkAdapterListener`) independently of the transformation itself.

**Alternative considered:** A single combined demo JAR.
**Rejected:** Would blur exactly the "user code vs. engine installation"
boundary a real integration needs to get right.

### ADR-005: Real Spark execution vs. unit test mocking

**Decision:** The harness (`./dev/test`) runs a real `spark-submit` against
a local master, not mocked Spark, and this is treated as the actual source
of truth — see CLAUDE.md's "Critical Requirement."

**Rationale:**
- Verifies real classloading, serialization, and `SparkSessionExtensions`/
  `QueryExecutionListener` registration behavior — none of which a mock
  reproduces faithfully.
- `contract`/`ir` are pure Scala and unit-tested directly; `spark-adapter`
  has its own real-Spark unit suite (`SparkPlanAdapterSpec`, a real H2
  JDBC read, etc.) *and* is proven against `local[*]` end-to-end through
  the harness — passing unit tests alone were explicitly judged
  insufficient for either.

### ADR-006: JSON for the harness's execution report

**Decision:** `demo/output/report.json` is plain JSON, hand-serialized
(no library dependency).

**Rationale:** Human-readable for local debugging, trivial for a script
to summarise, clean in Git-tracked golden fixtures if/when golden-file
regression testing is added (ROADMAP.md, future scope). This format is
specific to the demo harness — it is not a public API of the verification
engine, and nothing outside this repository is expected to parse it.

### ADR-007: Local Spark master for determinism

**Decision:** `DemoJobHarness` always uses `spark.master("local[*]")`.

**Rationale:** Deterministic, fast, no external infrastructure, adequate
for proving the engine's behavior against known input. Swapping to a real
cluster later needs only a `.master(...)` change — see ROADMAP.md's
"Future Extensibility" notes.

### ADR-008: Optional capabilities read Spark configuration, not only constructor arguments

**Decision:** An opt-in capability layered onto `ContractEnforcementRule.forContract`
— location resolution's `spark.invaract.locationMap` is the first instance —
reads its configuration from the real `SparkSession`'s own `conf` inside
`forContract`'s outer closure, in addition to (never instead of) accepting
it as an explicit constructor/method argument in code. See CLAUDE.md's
"External Attachability Requirement" for the rule this codifies, and
docs/SPARK_ADAPTER.md's "Location resolution" section for the worked
example.

**Rationale:**
- ADR-002's check rule already receives the live `SparkSession` once, in its
  own outer `SparkSession => LogicalPlan => Unit` closure, before any plan
  is checked (`VersionCompatibilityGuard.check(session)` already runs
  there, for the same reason) — that is both the correct moment (Spark
  configuration is fully assembled from `spark-submit --conf` by then) and
  an already-available one, needing no new extension point.
- The alternative — a capability configurable only via an explicit Scala
  argument a developer writes into their own job — means only that job's
  author can turn it on. A platform team, an orchestration framework, or a
  CI pipeline operating a job whose source they don't control can't attach
  it at all, which defeats the point of a job-external mechanism (a
  location registry, a governance policy, a rollout flag) in the first
  place. Real deployments are exactly the case where the team operating a
  job and the team that wrote it are different people.
- This mirrors how established Spark plugins (Delta Lake's own
  `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`,
  configured entirely through `--conf`) already expect to be attached —
  not a novel pattern invented for this engine.

**What this ADR alone does not cover:** installing `ContractEnforcementRule.forContract`
itself was, at the time this ADR was written, still one line of code every
job wrote — there was no `spark.sql.extensions`-based, fully code-free way
to install the check rule the way Delta's own extension is installed. **This
is now resolved, by ADR-009 below** (`InvaractSparkSessionExtension`) — a
materially larger change than any single optional capability, which is why
it's its own ADR rather than folded into this one, but everything this ADR
describes (optional capabilities reading `SparkConf`) composes with it for
free, since ADR-009's extension class calls the very same `forContract`.

**Alternative considered:** Configuration only via explicit method
arguments (`ContractLocationResolution.resolve(contract, resolver)`,
called in the job's own code), as `com.invaract.verification.location`
first shipped with. **Rejected as the only mechanism**, not removed: it
remains available for a resolver `SparkConf` can't express (a mapping
built at runtime, a service `HttpLocationResolver`'s protocol does not fit), and
composes freely with the conf-driven path — a location already resolved
to a literal is simply left alone by the conf-driven pass. But it cannot
be the *only* mechanism a capability offers, per this ADR.

### ADR-009: A `spark.sql.extensions`-based, fully code-free install path

**Decision:** `InvaractSparkSessionExtension`
(`spark-adapter/src/main/scala/com/invaract/sparkadapter/InvaractSparkSessionExtension.scala`)
installs Invaract with no code at all in the job it's attached to — named
via `--conf spark.sql.extensions=com.invaract.sparkadapter.InvaractSparkSessionExtension`,
the exact mechanism Delta Lake's own
`spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension` uses.
`ContractEnforcementRule.forContract`/`.dryRun`, called directly in code,
remain available for anything the conf-driven path can't express. See
CLAUDE.md's "External Attachability Requirement" for the rule this
codifies at the baseline-installation level, closing the one gap ADR-008
above left open when it was written.

**Rationale:**
- Spark's `spark.sql.extensions` loader (`SparkSession$.applyExtensions`)
  instantiates each named class via `getConstructor().newInstance()` — a
  **public no-arg constructor**, never one taking `SparkSession`. That
  means `InvaractSparkSessionExtension.apply(extensions: SparkSessionExtensions)`
  itself never has a `SparkSession` to read `spark.invaract.contract` (or
  any other conf key) from directly, confirmed against Spark's own source
  before assuming otherwise.
- `SparkSessionExtensions.injectCheckRule` is the escape hatch, not a new
  mechanism: it registers a `SparkSession => LogicalPlan => Unit` builder
  that Spark itself invokes once a real session using these extensions is
  being built — the exact same shape, and the exact same "session
  materializes here" moment, `ContractEnforcementRule.forContract` already
  returns and relies on (ADR-002, ADR-008). `apply` just calls
  `extensions.injectCheckRule(InvaractSparkSessionExtension.checkRuleFor)`;
  `checkRuleFor` is where `spark.invaract.contract`/`.dryRun`/
  `.notifyConfig` are actually read, receiving the real session Spark hands
  it, needing no mechanism beyond what ADR-002 already established.
- Auto-wiring a notification sink needed one further step beyond what
  ADR-008's conf keys do: `SparkAdapterListener` (for `WriteEvent`s) is
  registered via `session.listenerManager.register(...)`, a call
  independent of `injectCheckRule` entirely. Since `checkRuleFor` already
  has the real `session` in hand at the same moment, it registers the
  listener itself when `spark.invaract.notifyConfig` names a sink that
  builds successfully — no second Spark extension point (e.g. Spark's own
  `spark.sql.queryExecutionListeners` conf key, a plausible alternative)
  needed for this.
- Dry-run mode's `onInferred: Contract => Unit` callback has no code to
  call in the conf-driven path — `spark.invaract.dryRun=true` logs the
  inferred contract at `WARN` instead of invoking a caller-supplied
  callback, a real (if less rich) default rather than declaring dry-run
  mode conf-inexpressible. The callback-based `ContractEnforcementRule.dryRun`
  stays available in code for anything wanting to do more than log.

**Alternative considered:** A `SparkSession`-arg constructor (e.g.
`class InvaractSparkSessionExtension(session: SparkSession)`), reading conf
directly in `apply`. **Rejected**: not merely a style choice — Spark's
loader only ever calls `getConstructor()` (no-arg), so a class requiring a
`SparkSession` argument fails to instantiate via `spark.sql.extensions` at
all, throwing at session-construction time. Confirmed against Spark's own
`applyExtensions` source, not assumed from the constructor signature Delta
happens to use.

**Amendment (a driver plugin, and pinned settings):** attached through
`spark.sql.extensions` alone, Invaract could be missing without a sound: Spark only logs a
warning for a class it cannot load, and a job whose own code sets `spark.sql.extensions` (as
the Delta and Iceberg quick-starts say to) replaces the list `spark-submit` gave. And every
`spark.invaract.*` setting could be changed by the job's own configuration, `dryRun`
included. `InvaractSparkPlugin` (`spark.plugins`) fixes the first: Spark fails an
application whose plugin it cannot load, and a `DriverPlugin`'s `init` runs before any
`SparkSession` exists, with the live `SparkConf`, so it adds the extension to whatever list
the application ends up with; the session built afterwards honours it, from Scala and from
PySpark (confirmed with a prototype, then `InvaractSparkPluginJobSpec`). The extension
injects its rule once per `SparkSessionExtensions`, so being listed twice is harmless.
`LaunchSettings` narrows the
second without any setup: an application launched with a contract reads Invaract's settings
from its `SparkContext`'s conf, which a running job cannot change.
`PinnedSettings` closes it: the environment variable `INVARACT_PINNED_CONF` names a
file whose settings `SparkConfigSource` reads instead of the session's: while it is named, it
is the only source, so a setting the platform did not pin cannot be set by the job either. An
environment variable, because it is the one input a job's Spark calls cannot overwrite and
every scheduler can set for the driver; not a JVM system property, which job code can set. A
job's own code can replace `spark.plugins` as well, taking the plugin with it: a platform
attaches it through `spark.plugins.defaultList`, which Spark adds to whatever `spark.plugins`
the application ends up with.

**Alternative considered:** registering the extension through Spark's
`META-INF/services` loading of `SparkSessionExtensionsProvider`, which needs no setting at
all. **Rejected:** a session created from PySpark does not use it (tried: the provider was on
the classpath and never called).

### ADR-010: Which `verification-core` members are an adapter SPI (`private[invaract]`)

**Decision:** `verification-core` marks the members an adapter needs from it, but a
job's author must not call, `private[invaract]`. An audit (a script matching every
`private[invaract]` name in `verification-core` against `spark-adapter/src/main/scala`) found 53
such members, of which 18 are referenced by `spark-adapter`: the checkers
(`StructuralVerifier`, `InputChecker`, `OutputChecker`, `SchemaChecker`, `RuleVerifier`), the
`Violations` constructors, `ContractInference`/`InferredWrite`, the `VerificationSetup` helpers
(`applyMinVerificationOptions`, `requireKnownMinVerificationOptionKeys`,
`resolveOrgPolicyLayers`, `splitCommaSeparated`), `VerificationPipeline.explain` and a few
plan-fact helpers (`collectReads`, `collectUnknownPlans`, `locationsMatch`,
`verifyStateChange`, `writeLocation`). Those 18 are the de-facto adapter SPI; the other 35 are
internal to the core. They stay `private[invaract]` for now.

**Rationale:**
- Adapters that live in this repository (`com.invaract.<engine>adapter`) can use them
  unchanged, so BigQuery and Beam adapters in-tree are not blocked.
- Which of the 18 a *second* adapter really needs is unknown until one exists. Promoting them to
  public now would freeze signatures chosen for Spark's needs, and the first non-Spark adapter is
  the cheapest moment to learn what is wrong with them (nothing external depends on the core yet,
  so the change is free today and is not once an outside adapter exists).
- The 35 unreferenced members are not worth any stability promise.

**Consequence:** an adapter outside the `com.invaract` package tree cannot compile against the
checkers yet. That is a known, accepted limit, not an oversight. When the first in-tree non-Spark
adapter lands, review which of the 18 it used, make exactly those public (documented, MiMa-bound),
and keep the rest private.

**Alternative considered:** make all 18 public now. **Rejected** for the reason above: the set
would be Spark's guess at what any adapter needs.

## Module Dependencies

```
contract/        no internal deps; org.scalatest (test)
ir/               no internal deps; org.scalatest (test)
fingerprint/      depends on: ir
                  org.scalatestplus:scalacheck (test, property-based fuzzing)
                  no Spark dependency — usable by any future front end that
                  produces ir.Plan, not just spark-adapter
verification-core/ depends on: contract, ir, fingerprint
                  org.slf4j / hadoop-client-api (provided — supplied by the
                  host engine); no Spark dependency
spark-adapter/    depends on: contract, ir, fingerprint, verification-core
                  org.apache.spark:spark-sql (provided)
                  org.scalatestplus:scalacheck (test, property-based fuzzing)
plugin/           org.apache.spark:spark-sql (provided)
runner/           depends on: contract, ir, plugin, spark-adapter
                  org.apache.spark:spark-sql/spark-core (provided; dev/lib.sh
                  adds them where there is no spark-submit)
```

Cross-module references go through real `libraryDependencies` against each
module's own coordinate, resolved from the local Ivy cache via
`publishLocal` (`contract`, `ir`, `fingerprint`, `verification-core`, `adapter-testkit` and
`spark-adapter` are the six modules also published to Maven Central, see "API Contracts" below
and docs/RELEASING.md),
except `plugin` (harness-only, never published), which stays on
`unmanagedJars` pointing at its assembled jar directly. Either way, there is still no aggregating root `build.sbt` —
each module remains an independent sbt project — so `dev/build`'s build
order —
`contract`/`ir`/`plugin`, `fingerprint`, `verification-core`, `adapter-testkit`,
`spark-adapter`/`beam-adapter`, `runner`, each started once the ones it depends on
have been `publishLocal`ed, while their tests still run — is load-bearing, not incidental. See `dev/build`'s own comments
for the exact dependency graph.

## API Contracts

### CLI arguments (`DemoJobHarness`)

```bash
spark-submit \
  --class com.invaract.runner.DemoJobHarness \
  --master local[*] \
  --jars plugin.jar \
  runner.jar \
  [--dry-run] [input_path] [output_path] [report_path] [contract_path]
```

- `--dry-run` (optional flag, recognized anywhere in the argument list): run with no
  contract at all — `contract_path` is ignored entirely — and infer/print one from this
  run's actual inputs/outputs instead of enforcing one. See
  `ContractEnforcementRule.dryRun` (`spark-adapter`) and docs-site's "Dry-run mode" guide.
- `input_path` (optional): input CSV — default `demo/input/sample.csv`
- `output_path` (optional): output Parquet — default `demo/output/result.parquet`
- `report_path` (optional): output JSON report — default `demo/output/report.json`
- `contract_path` (optional): contract YAML to enforce — default
  `demo/contracts/invaract_output.yaml`; unused in `--dry-run` mode

### `ExecutionReport` shape (harness report, not an engine API)

```json
{
  "status": "PASS" | "FAIL",
  "timestamp": "2026-08-22T16:00:00Z",
  "pluginVersion": "0.1.0",
  "sparkVersion": "3.5.1",
  "scalaVersion": "2.12.18",
  "javaVersion": "21.0.10",
  "durationMs": 7879,
  "buildInfo": { "pluginName": "invaract-spark-plugin", "pluginVersion": "0.1.0" },
  "tests": { "unit": {"passed": 4, "failed": 0}, "integration": {"passed": 1, "failed": 0} },
  "input": { "rowCount": 10, "schema": [{"name": "id", "type": "integer"}, ...], "sample": [...] },
  "output": { "rowCount": 10, "schema": [...], "sample": [...] },
  "plugin": { "events": ["...", ...], "diagnostics": [...] },
  "transformationIR": { "captured": true, "renderedPlan": "...", "lineage": [...], "diagnostics": [...] },
  "contractVerification": { "status": "PASSED", "contract": "invaract_demo_output@1.0.0", "violations": [] },
  "error": null
}
```

In `--dry-run` mode, `contractVerification` instead looks like:

```json
{ "status": "DRY_RUN", "inferredContractYaml": "id: inferred_contract\nversion: \"0.1.0\"\n..." }
```

(`status` stays `"PASS"`/`"FAIL"` at the report's top level either way — it reflects
whether the job itself ran successfully, not whether a contract was enforced.)

### Web API endpoint

```
GET /api/report          200 OK  { ExecutionReport JSON }
                          404 Not Found  { "error": "Report not found" }
```

## Testing Strategy

Full detail lives in each module's own docs
([docs/CONTRACT_MODEL.md](docs/CONTRACT_MODEL.md),
[docs/TRANSFORMATION_IR.md](docs/TRANSFORMATION_IR.md),
[docs/SPARK_ADAPTER.md](docs/SPARK_ADAPTER.md)) and CLAUDE.md's "Mutation
Testing Requirement." Summary:

- **`contract`/`ir`**: pure Scala unit tests (`sbt test` in each module),
  plus mutation testing (Stryker4s): the files a pull request changes block
  it, and whole modules are run nightly, which a release needs to have passed.
- **`spark-adapter`**: unit tests against real Spark (`local[*]`,
  including a real H2 JDBC read — no Spark behavior is mocked), a
  property-based fuzz suite (`SparkPlanAdapterFuzzSpec`, random chains of
  operations asserting the adapter never throws), and whole-module
  mutation testing.
- **The harness (`plugin`/`runner`) via real end-to-end `spark-submit`**,
  exercising the whole engine as installed, per ADR-005 —
  `./dev/regression`'s own cases (below) are what CI actually runs for
  this; `./dev/test` is the equivalent single-pass proof a contributor runs
  locally/interactively (dev/lib.sh's own doc), not something any CI job
  invokes.
- **`./dev/regression`**: the pass/fail pair proving `ContractEnforcementRule`
  actually enforces something, not just that a harness run completes, and
  that the jar users install does so attached the way the docs say. Cases
  1/2 are the pair above, installed in the job's own code; Cases 3 to 17
  attach the shipped jar with `--jars` and `spark.plugins` to a job with no
  Invaract code: static data quality (3/4,
  docs/STATIC_DATA_QUALITY_VERIFICATION.md), role consistency (5/6), a
  checkpoint between reading and writing (7/8), `derivedFrom` (9/10), a
  refused overwrite keeping the previous output (11), a dry run's draft
  enforced (12/13), a job that swallows the refusal (14), executors in a
  process of their own (15, Linux), and where a job may run (`dataLocationPolicy`,
  16/17, with the settings pinned). Which violations are found is not its
  business: the conformance scenarios hold those.
  Runs twice in CI: directly, once per OS/Java combination in the `test`
  job's matrix, and again via Docker in the separate `docker-regression` job
  (`docker/Dockerfile`).
- **A multi-Spark/Delta/Iceberg-version compatibility matrix** (CI's
  `spark-version-matrix`/`delta-version-matrix`/`iceberg-version-matrix`
  jobs) and **API-compatibility checking** (CI's `api-compatibility` job,
  MiMa — see CLAUDE.md's "API Compatibility Requirement").
- **Line/branch coverage gating** (CI's `coverage-gating` job, sbt-scoverage)
  across `contract`/`ir`/`spark-adapter`/`fingerprint` — a different,
  complementary question from mutation testing's own "does this code have
  tests that would catch a change": "does this code have tests at all." Each
  module's own `coverageMinimumStmtTotal`/`coverageMinimumBranchTotal`
  (`build.sbt`) is measured against its real suite and pinned a few points
  below, the same "measure first, then pin" discipline
  `strykerThresholdsBreak` already follows — see CLAUDE.md's "Coverage
  Gating Requirement."

No guardrails remain outstanding from this file's own prior list — the last
one, coverage gating, is covered above.

## Performance Characteristics

| Step | Timing | Notes |
|---|---|---|
| `contract`/`ir`/`plugin` build | ~15-30s | Concurrent, incremental after first build |
| `spark-adapter` build | ~10-20s | Depends on contract+ir jars existing |
| `runner` build | ~10-15s | Depends on all four other modules |
| Demo job execution | ~5-10s | Local master, 10-row demo data |
| Report generation | <100ms | JSON serialization |
| **Total `./dev/test`** | **~30-60s** | After first (cold-cache) build |
| Mutation testing `ir` (CI) | ~1-2 min | Separate parallel CI job, not part of `./dev/test`; no Spark dependency |
| Mutation testing `spark-adapter` (CI) | ~2 h | 12 parallel jobs, nightly on `main` when the module changed (`.github/workflows/mutation.yml`), not part of `./dev/test`; a pull request runs only the files it changes. Runs the whole-module suite once per generated mutant against Delta+Iceberg-backed Spark sessions; see docs/SPARK_ADAPTER.md's mutation-testing-speed investigation for what was and wasn't a real lever here |

## Future Architecture Directions

See [ROADMAP.md](ROADMAP.md) for the authoritative, maintained plan —
Phase 1 (this document's "verification engine" above) is done; the
sections below are Phase 2+ at a glance.

### Further engines

Spark, Apache Beam and plain Python jobs have adapters. Others (dbt, SQL warehouses,
Flink) are not built; see [docs/ADDING_AN_ENGINE_ADAPTER.md](docs/ADDING_AN_ENGINE_ADAPTER.md).

### Phase 3: Contract registry & governance

Version contracts as Git/registry artifacts (`contract`'s
`ContractCompatibility` already classifies MAJOR/MINOR/PATCH changes
between two contract *versions* — the registry is what would host and
diff them at scale).

### Phase 4: AI & platform integration

Expose the engine's machine-readable output (`VerificationResult`, IR
lineage) for programmatic / agent use — e.g. "find every implementation of
this contract," "assess the blast radius of a contract change,"
"recommend a compatible schema migration."

## References

- [ROADMAP.md](ROADMAP.md) — authoritative phase-by-phase plan and status
- [docs/CONTRACT_MODEL.md](docs/CONTRACT_MODEL.md)
- [docs/TRANSFORMATION_IR.md](docs/TRANSFORMATION_IR.md)
- [docs/SPARK_ADAPTER.md](docs/SPARK_ADAPTER.md)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Scala Language Documentation](https://docs.scala-lang.org/2.12/)
- [sbt Documentation](https://www.scala-sbt.org/)
- [ODCS Specification](https://github.com/bitol-io/open-data-contract-standard)
- [OpenLineage Specification](https://openlineage.io/docs/)

---

**Last Updated:** 2027-01-02
