# Invaract Roadmap

## Phase 0 — Establish the Project Foundations

### Objective

Create a credible open-source project before implementing substantial functionality.

The goal of Phase 0 is to establish the organizational, legal, and technical infrastructure required to accept external contributions without requiring architectural restructuring later.

---

### Work Items

#### 1. Repository Organization

- [x] **Repository name and organization**
  - Name: `Invaract`
  - Organization: `mlltx`
  - URL: `https://github.com/mlltx/Invaract`
  - Description: Open framework for verifying data transformations against contracts

- [ ] **Repository visibility**
  - Ensure repository is public
  - Enable discussions
  - Enable issues
  - Enable pull requests
  - Set up branch protection rules

#### 2. Licensing

- [x] **Choose permissive licence** — done: Apache 2.0 `LICENSE` at the
  repository root; `SPDX-License-Identifier` headers confirmed present on
  every main-source and test Scala file in the repo.
  - Recommended: Apache 2.0 (aligns with Spark ecosystem)
  - Alternative: MIT (simpler, still permissive)
  - Document: LICENSE file at repository root
  - Include: SPDX header in source files

- [ ] **Copyright and attribution** — still open: no `NOTICE` file and no
  explicit "Copyright © ... Invaract Contributors" statement exists
  anywhere (`CONTRIBUTING.md`'s only "copyright" mention is inside an
  example commit message, not a stated policy). `CONTRIBUTORS.md` covers
  recognition, not a declared copyright holder or attribution policy.
  - Define copyright holder(s)
  - Establish contributor attribution policy
  - Document in LICENSE and CONTRIBUTING.md

#### 3. Documentation

- [x] **README.md**
  - Project description ✓
  - Quick start guide ✓
  - Key features
  - Use cases
  - Links to documentation
  - Development setup
  - Contributing link

- [x] **MISSION.md**
  - Vision statement ✓
  - Problem definition ✓
  - Core concepts ✓
  - Long-term goals ✓

- [x] **CONTRIBUTING.md** — done, exists at repo root, covers setup, code
  style, testing requirements, PR process, commit conventions, and a full
  worked developer-workflow example.
  - How to set up development environment
  - Code style guidelines
  - Testing requirements
  - Pull request process
  - Commit message conventions
  - Developer workflow

- [x] **CODE_OF_CONDUCT.md** — done, exists at repo root.
  - Community standards
  - Reporting mechanism
  - Enforcement policy
  - Inclusive language guidelines

- [x] **ARCHITECTURE.md** — done, exists at repo root: system design,
  the two-halves (engine vs. harness) breakdown, data flow diagrams, nine
  ADRs (under "Architectural Decisions" — inline in this file rather than
  a separate `docs/adr/` directory, see the Architectural Principles item
  below), and technology-choice rationale.
  - High-level system design
  - Component breakdown
  - Data flow diagrams
  - Decision records (ADRs)
  - Technology choices and rationale

- [x] **SECURITY.md** — done, exists at repo root.
  - Reporting security vulnerabilities
  - Supported versions for security updates
  - Security best practices
  - Dependencies and vulnerability tracking

#### 4. Continuous Integration

- [x] **GitHub Actions workflow** (`.github/workflows/test.yml`) — done for
  every sub-item except lint checks.
  - [x] Test on push to main branches
  - [x] Test on pull requests
  - [x] Run on multiple OS (Linux, macOS, Windows)
  - [x] Run on multiple Java versions (11, 17, 21)
  - [x] Code coverage reporting — not via a line-coverage tool (no
    scoverage/JaCoCo/Codecov wired in anywhere); closed instead by
    Stryker4s mutation testing on `ir`/`spark-adapter`/`fingerprint`
    (CLAUDE.md's "Mutation Testing Requirement"), which is a strictly
    stronger signal for those three modules: a surviving `NoCoverage`
    mutant *is* an uncovered-line report, and a killed mutant additionally
    proves the covering test asserts on actual behavior, not just that the
    line executed. This does not extend to `contract` (no Stryker4s wired
    to it at all) or to `plugin`/`runner` — those have no coverage
    signal, line- or mutation-based, of any kind. Treat as closed for the
    engine's mutation-tested modules, still open for `contract` and the
    harness.
  - [ ] Lint checks — open: no scalafmt/scalafix found for the Scala
    modules.

- [x] **Build configuration** — done.
  - [x] sbt configuration (per-module `build.sbt`, explicit version pins)
  - [x] Dependency resolution (managed deps + the `unmanagedJars`
    cross-module graph `dev/build` documents)
  - [x] Caching strategies (`actions/cache@v4` plus `setup-java`'s
    `cache: 'sbt'`, throughout `.github/workflows/test.yml`)
  - [x] Artifact publishing (`release.yml`, `publish-spark-jars.yml`)
  - [x] CI stability under runner loss — the `spark-adapter` mutation shards
    were being killed by memory exhaustion ("The runner has received a
    shutdown signal"). Fixed by capping the test JVM heap, running 10 shards
    at `--concurrency 2` instead of 5 at 4, streaming memory telemetry into the
    job log (`.github/scripts/memwatch.sh`), and re-running a run whose only
    failures are lost runners (`rerun-on-runner-loss.yml`). Measurements and
    the open follow-up (re-tune shard balance from real per-shard times) are in
    docs/SPARK_ADAPTER.md's "Runner memory and runner loss."

- [ ] **Quality gates** — mostly done; style enforcement is the one real
  gap.
  - [x] Coverage thresholds — see the mutation-testing note above; closed
    for `ir`/`spark-adapter`/`fingerprint`, open for `contract` and the
    harness modules
  - [ ] Style enforcement — open, no formatter/linter configured for Scala
  - [x] Type checking — inherent to `sbt compile` in every CI job; the
    Scala compiler is the type checker here and already blocks the build
  - [x] Documentation build (`deploy-docs.yml`, `deploy-contributor-docs.yml`)

#### 5. Dependency Management

- [x] **Dependency declaration** — done: every module's `build.sbt` pins
  exact versions and separates `libraryDependencies` by `Compile`/`Test`
  scope; rationale for major choices (Spark 3.5.1, sbt split, Stryker4s
  version) is documented in this file and CLAUDE.md rather than inline
  per-dependency, which is a thinner form of the last sub-item than
  originally envisioned but not a gap worth reopening on its own.
  - Define all dependencies with versions
  - Separate compile, test, and provided dependencies
  - Use meaningful version constraints
  - Document rationale for major dependencies

- [x] **Dependency updates** — done: `.github/dependabot.yml` (npm +
  GitHub Actions ecosystems) plus `docs/CVE_REMEDIATION.md`, which
  explicitly covers the gap Dependabot can't close (no sbt/Maven updater,
  so `contract`/`ir`/`spark-adapter`/`plugin`/`runner` CVE alerts are
  triaged manually) — security response timeline, breaking-change
  handling, and the compatibility matrix (`docs/COMPATIBILITY.md`) all
  included.
  - Establish policy for dependency upgrades
  - Security update response timeline
  - Breaking change handling
  - Compatibility matrix

- [x] **Reproducible builds** — done: `build.sbt` version pins serve as
  the lock file (sbt has no separate lock-file mechanism), the dev
  container (`.devcontainer/`) documents the build environment, and a
  dedicated `sbom` CI job (`sbt makeBom` per module, `npm sbom` for `web`)
  publishes real build metadata as a workflow artifact on every run.
  - Lock file for exact versions
  - Document build environment
  - Publish build metadata

#### 6. Release and Versioning

- [ ] **Versioning strategy**
  - Adopt Semantic Versioning (MAJOR.MINOR.PATCH)
  - Define compatibility guarantees
  - Establish deprecation policy
  - Document version lifecycle

- [x] **Release process** — CI publishing infrastructure (see
  docs/RELEASING.md): tag-triggered `.github/workflows/release.yml`
  builds, signs (sbt-pgp), and releases `contract`/`ir`/`spark-adapter` to
  Sonatype's Central Portal, in dependency order.
  - [x] Tag releases in git (a `v*` tag triggers the workflow)
  - [x] Publish to repositories (Maven Central, via Central Portal)
  - [ ] Define release criteria / create a formal release checklist beyond
    docs/RELEASING.md's step list
  - [ ] Automate version bumping

- [ ] **Release notes**
  - Changelog format (CHANGELOG.md)
  - Breaking changes highlighted
  - Migration guides for major versions
  - Security update notification

- [ ] **Artifact distribution** — infrastructure is in place
  (docs/RELEASING.md) but **no release has actually been published yet**:
  blocked on completing Sonatype's namespace verification for
  `com.invaract` (a DNS TXT record proving control of the invaract.com
  domain — see docs/RELEASING.md's one-time setup) and generating/
  registering a real signing key. Once the first release lands, add its
  install instructions to docs-site/ per CLAUDE.md's Documentation Policy.
  - [x] Maven Central or similar registry (Central Portal, pending
    namespace verification)
  - [x] GitHub Releases with binaries — done: `publish-spark-jars.yml`
    republishes `contract`/`ir`/`spark-adapter`/`fingerprint` jars as
    GitHub Release assets on the rolling `jars-latest` tag on every
    push to `main` that passes CI.
  - [ ] Documentation on artifact locations (docs-site/, once a real
    release exists)

#### 7. Compatibility Policy

All four items below are done, all documented in `docs/COMPATIBILITY.md`
and `docs/VERSIONING.md`.

- [x] **Java/JVM compatibility** — `docs/COMPATIBILITY.md` documents the
  supported-JDK matrix (11/17/21) and 1.8 bytecode target.
  - Minimum JDK version policy
  - Support matrix for multiple versions
  - End-of-life policy for old versions

- [x] **Spark compatibility**
  - Supported Spark versions
  - Test matrix for multiple Spark versions — done for the Spark 3.5.x
    line, see Phase 1c's "Spark version compatibility matrix" sub-phase
  - Adapter pattern for different Spark APIs

- [x] **Scala compatibility** — `docs/COMPATIBILITY.md` documents the
  supported Scala 2.12.18 binary and the Scala 2.13 build of
  `spark-adapter` and its shared modules, which Spark 4.x needs.
  - Supported Scala versions
  - Binary compatibility guarantees
  - Cross-compilation strategy

- [x] **Deprecation policy** — `docs/VERSIONING.md`'s "Deprecation Policy"
  section: an announced → deprecated → removed lifecycle, `@deprecated`
  code annotations with a migration path, and release-note/`MIGRATION.md`
  communication (note: `MIGRATION.md` itself doesn't exist yet — nothing
  has been deprecated to migrate away from so far, so this is unexercised
  rather than broken).
  - Timeline for deprecation warnings
  - Removal timeline for deprecated APIs
  - Communication strategy

#### 8. Architectural Principles

- [x] **Document principles** — done via `ARCHITECTURE.md`'s "Two halves
  of this repository" and "System Architecture" sections (technology
  independence via the IR, modularity via the module split, explainability
  via `ContractEnforcementRule.explain`'s four-part answer).
  - Technology independence (not Spark-specific)
  - Open standards preference
  - Modularity and composition
  - Explainability
  - Performance and scalability

- [x] **ADR (Architecture Decision Records)** — done, with one deviation
  from the original plan: nine ADRs live inline in `ARCHITECTURE.md`'s
  "Architectural Decisions" section rather than as separate files under a
  `docs/adr/` directory (which doesn't exist). Substance matches the
  planned examples (Spark-first via adapter, not Scala-vs-Java; contract
  model choices) even though the specific example topics didn't map 1:1.
  - Format: Use ADR template
  - Repository: docs/adr/
  - Examples:
    - Why Scala instead of Java
    - Why Spark as first implementation
    - Contract standard choice (ODCS)
    - Verification algorithm approach

- [x] **Design patterns** — done, documented across `ARCHITECTURE.md`
  (ADR-001's adapter pattern) and `docs/TRANSFORMATION_IR.md`/
  `docs/CONTRACT_MODEL.md`/`docs/SPARK_ADAPTER.md` (IR abstraction,
  contract representation, `VerificationResult` shape respectively).
  - Abstraction for transformation IR
  - Adapter pattern for execution engines
  - Contract representation pattern
  - Verification result format

#### 9. Governance

- [x] **Project governance model** — done: `docs/GOVERNANCE.md` defines a
  4-level decision-making process (patch → minor → major → breaking),
  maintainer roles, and a steering-committee/RFC path for major changes.
  - Decision-making process
  - Maintainer roles
  - Steering committee (if applicable)
  - Conflict resolution

- [x] **Contribution levels** — done: `docs/GOVERNANCE.md`'s
  Contributor/Committer/Maintainer sections match this checklist exactly,
  including concrete requirements to advance a level (e.g. committer:
  ≥3 months, ≥5 merged PRs, maintainer nomination).
  - Contributor
  - Committer
  - Maintainer
  - Requirements for each level

- [x] **Roadmap and planning** — done for the mechanical parts (this file
  is the public, phase-based roadmap); community feedback integration is
  process, not artifact, and stays unverified until real external
  contributions start flowing through it.
  - Public roadmap (this file)
  - Phase-based releases
  - Long-term vision alignment
  - Community feedback integration

#### 10. Community

- [ ] **Discussion channels** — partly evidenced, not fully verifiable
  from inside this repo: `CONTRIBUTING.md` already directs questions to
  "GitHub Discussions" as the documented practice, but whether Discussions
  is actually *enabled* on the repo (a GitHub repo setting, not a file)
  couldn't be confirmed from this session — no repo-settings API was
  available to check. Issues/PRs being enabled is self-evident (this repo
  has both). Leave open pending a maintainer confirming the repo setting.
  - GitHub Discussions for questions
  - Issues for bugs and features
  - Slack workspace (optional)
  - Email list (optional)

- [ ] **First-time contributor experience** — partly done:
  `CONTRIBUTING.md` covers onboarding docs and sets clear expectations
  (review process, testing requirements). Still open: no "good first
  issue" labeling evidence found (a GitHub label/issue-triage practice,
  not a file this repo can encode), and maintainer responsiveness isn't
  something a static check can confirm.
  - Good first issues tagged
  - Comprehensive onboarding docs
  - Responsive maintainers
  - Clear expectations

- [x] **Recognition** — done: `CONTRIBUTORS.md` exists at the repo root.
  - Contributors file (CONTRIBUTORS.md)
  - Changelog acknowledgments
  - Community highlights
  - Release notes credits

---

### Success Criteria

Phase 0 is complete when:

1. **Legal & Licensing**
   - [x] Apache 2.0 license in place
   - [x] SPDX headers in source files
   - [ ] Copyright clearly stated — no NOTICE file or explicit statement (see
     "Copyright and attribution" above)

2. **Documentation**
   - [x] README with quick-start
   - [x] CONTRIBUTING.md with clear process
   - [x] CODE_OF_CONDUCT.md established
   - [x] ARCHITECTURE.md with design decisions
   - [x] SECURITY.md with vulnerability reporting

3. **CI/CD**
   - [x] GitHub Actions workflows running
   - [x] Tests pass on all supported versions
   - [x] Code coverage tracked — via Stryker4s mutation testing on
     `ir`/`spark-adapter`/`fingerprint`, not a line-coverage tool; still
     untracked for `contract`/harness modules (see "Quality gates" above)
   - [ ] Lint checks enforced — no Scala formatter/linter configured

4. **Versioning**
   - [x] Semantic versioning defined (`docs/VERSIONING.md`)
   - [x] Release process documented (`docs/RELEASING.md`)
   - [ ] Changelog maintained — no `CHANGELOG.md` exists yet
   - [x] Compatibility matrix published (`docs/COMPATIBILITY.md`)

5. **Repository Health**
   - [ ] Branch protection rules enforced — unverified (GitHub repo
     setting, not checkable from inside the repo without an API call this
     session couldn't make)
   - [ ] Issues enabled and triaged — issues/PRs are evidently enabled
     (this repo has PR/issue templates), but "triaged" is a process claim
     no static check can confirm
   - [x] Pull request template created (`.github/PULL_REQUEST_TEMPLATE.md`)
   - [ ] Stale issue management configured — no stale-bot workflow found

6. **External Readiness**
   - [ ] Repository is public and discoverable — unverified, same
     repo-setting limitation as branch protection
   - [x] Documentation is complete and accurate — extensive `docs/`,
     `docs-site/`, and `contributor-docs/` coverage, cross-checked against
     actual code in this pass
   - [x] First external contribution can be accepted — CONTRIBUTING.md,
     templates, and CI are all in place mechanically; no actual external PR
     has landed yet, which is a different claim than being *able* to accept
     one
   - [x] No architectural blockers identified

---

### Timeline Estimate

| Activity | Effort | Duration |
|----------|--------|----------|
| Licensing & Legal | 2 hours | 1 day |
| Core Documentation | 8 hours | 2 days |
| CI/CD Setup | 4 hours | 1 day |
| Governance & Process | 4 hours | 1 day |
| Community Infrastructure | 2 hours | 1 day |
| **Total** | **20 hours** | **~1 week** |

---

### Dependencies & Blockers

**External Dependencies:**
- GitHub organization admin access
- License decision (recommend Apache 2.0)

**Internal Dependencies:**
- Complete MISSION.md (in progress)
- Stable API design (Phase 1)

**Potential Blockers:**
- License approval from stakeholders
- Organizational branding decisions
- CI/CD complexity

---

### Deliverables

Upon completion of Phase 0, the repository will include:

```
Invaract/
├── LICENSE                          # Apache 2.0
├── CONTRIBUTING.md                  # Contribution guidelines
├── CODE_OF_CONDUCT.md              # Community standards
├── SECURITY.md                      # Vulnerability reporting
├── ARCHITECTURE.md                  # Design decisions
├── CONTRIBUTORS.md                  # Community credits
├── README.md                        # Project overview
├── MISSION.md                       # Vision & goals
├── ROADMAP.md                       # This file
├── docs/
│   ├── adr/                         # Architecture Decision Records
│   ├── development.md               # Developer setup
│   └── design/                      # Design documents
├── .github/
│   ├── workflows/                   # CI/CD pipelines
│   ├── PULL_REQUEST_TEMPLATE.md
│   └── ISSUE_TEMPLATE/
├── .gitignore
└── [Source code]
```

---

### Next Phase

**Phase 1 — Core Verification Engine** (follow this document)

Once Phase 0 is complete, implementation work can proceed with confidence that the project structure supports external contributions and future evolution.

---

## Phase 1 — Core Verification Engine

### Phase 1a — Contract Model

#### Objective

Represent the minimum contract required to verify a transformation while
remaining compatible with an established open contract standard.

ODCS (Open Data Contract Standard) was evaluated as the base representation.
Invaract avoids redefining concepts ODCS already standardizes (schema,
fields, types) and folds anything else it doesn't yet interpret into
`extensions` rather than rejecting it. See
[docs/CONTRACT_MODEL.md](docs/CONTRACT_MODEL.md) for the full design.

```yaml
id: customer_orders
version: 1.0

inputs:
  - location: raw.orders
    schema:
      ...

outputs:
  - location: gold.customer_orders
    schema:
      ...

rules:
  ...
```

#### Requirements

The model supports:

- [x] Contract identity
- [x] Version
- [x] Input datasets
- [x] Output datasets
- [x] Physical locations
- [x] Schemas
- [x] Field names
- [x] Types
- [x] Nullability
- [x] Required/optional semantics
- [x] Compatibility rules
- [x] Contract extensions

#### Deliverables

- [x] **Contract parser** — `ContractParser` (YAML → object model), fail-fast on structural errors (`contract/src/main/scala/com/invaract/contract/ContractParser.scala`)
- [x] **Contract object model** — `Contract`, `Dataset`, `Schema`, `Field`, `ContractVersion`, `ContractRule` (`contract/src/main/scala/com/invaract/contract/ContractModel.scala`)
- [x] **Contract validation** — `ContractValidator`, structural checks beyond parseability: duplicate names, empty schemas, contradictory flags, unknown types (`contract/src/main/scala/com/invaract/contract/ContractValidator.scala`)
- [x] **Versioning semantics** — `ContractCompatibility`, diffs two contract versions and classifies the required MAJOR/MINOR/PATCH bump (`contract/src/main/scala/com/invaract/contract/ContractCompatibility.scala`)
- [x] **Contract fixtures** — valid, additive, breaking, and invalid example contracts (`contract/src/test/resources/fixtures/`)
- [x] **JSON Schema** — `contract/schema/invaract-contract.schema.json` (Draft 2020-12), the public, language-agnostic contract format spec for authoring/generating contracts outside Scala; validated against the same fixtures via `ContractSchemaSpec` so it can't silently drift from the parser/validator it documents. `demo/contracts/*.yaml` carry a `yaml-language-server` `$schema` hint for live editor validation. See docs/CONTRACT_MODEL.md's "JSON Schema" section for what it does and deliberately does not enforce.
- [x] **Documentation** — [docs/CONTRACT_MODEL.md](docs/CONTRACT_MODEL.md)

38 unit tests across parser, validator, compatibility engine, and the JSON Schema's conformance, run via `cd contract && sbt test`.

#### Dependencies

- Phase 0 completion

---

### Phase 1b — Transformation Intermediate Representation

#### Objective

Create an engine-independent representation of a transformation, precise
enough to establish lineage and verify contracts. This is the most
important architectural component of the verification engine: without it,
lineage and verification logic would have to be written once per execution
engine (Spark, SQL, dbt, ...) instead of once against a shared IR.

Critical principle: the IR represents transformation *semantics*, not one
engine's implementation classes. See
[docs/TRANSFORMATION_IR.md](docs/TRANSFORMATION_IR.md) for the full design
rationale — in particular, why there is one `FunctionCall` node instead of
Spark Catalyst's dozens of expression subclasses, why there is no `Alias`
expression node, and why there is no exprId-based symbol resolution.

```
Write(gold.customer_orders)
  └── Project
       ├── customer_id    <- Read(raw.orders).customer_id
       └── lifetime_value <- SUM(Read(raw.orders).amount)
```

#### Requirements

The IR represents:

- [x] Dataset (`DatasetRef`)
- [x] Column (`ColumnRef`)
- [x] Expression (`Expr`)
- [x] Projection (`Project`)
- [x] Filter (`Filter`)
- [x] Join (`Join`, with `JoinType`)
- [x] Aggregation (`Aggregate`, `AggregateCall`)
- [x] Grouping (`Aggregate.groupBy`)
- [x] Union (`Union`)
- [x] Sort (`Sort`, `SortOrder`)
- [x] Window (`Window`)
- [x] Alias (`NamedExpr` — deliberately not an `Expr`; see design doc)
- [x] Literal (`Literal`)
- [x] Function (`FunctionCall`)
- [x] Write (`Write`)
- [x] Read (`Read`)

#### Deliverables

- [x] **Identifiers** — `DatasetRef`, `ColumnRef` (`ir/src/main/scala/com/invaract/ir/Identifiers.scala`)
- [x] **Expression algebra** — `Expr`, `ColumnReference`, `Literal`, `FunctionCall`, `AggregateCall`, `NamedExpr`, `SortOrder` (`ir/src/main/scala/com/invaract/ir/Expr.scala`)
- [x] **Plan algebra** — `Plan`, `JoinType`, `Read`, `Write`, `Project`, `Filter`, `Join`, `Aggregate`, `Union`, `Sort`, `Window` (`ir/src/main/scala/com/invaract/ir/Plan.scala`)
- [x] **Lineage tracing** — `Lineage.trace`, structural column-level provenance resolution through renames, aggregation, filters, joins, unions, and windows (`ir/src/main/scala/com/invaract/ir/Lineage.scala`)
- [x] **Plan rendering** — `PlanPrinter`, ASCII tree rendering for debugging and demonstration (`ir/src/main/scala/com/invaract/ir/PlanPrinter.scala`)
- [x] **Documentation** — [docs/TRANSFORMATION_IR.md](docs/TRANSFORMATION_IR.md)

21 unit tests covering construction, lineage resolution (including the
worked example above, `GROUP BY`, `Filter`/`Sort` passthrough, unambiguous
and ambiguous `Join` attribution, `Window`, and `Union`), and rendering, run
via `cd ir && sbt test`.

#### Dependencies

- Phase 0 completion

---

### Phase 1c — Verification Engine

#### Objective

Verify that a Spark transformation's actual behavior conforms to a parsed,
validated `Contract`, using the transformation IR as the common
representation between "what a Spark logical plan actually does" and "what
a contract requires."

#### Sub-phase: Spark Adapter (done)

The bridge from `plugin`/`runner`'s real Spark execution into `ir`:
translates Spark's Catalyst logical plan into the transformation IR.
Investigated Spark's plan-inspection extension points (direct
`Dataset.queryExecution` access, `QueryExecutionListener`,
`SparkSessionExtensions`) and used the least invasive one that fits —
see [docs/SPARK_ADAPTER.md](docs/SPARK_ADAPTER.md) for the comparison and
the empirical findings (grounded in real Spark 3.5.1 behavior, not
assumption) that shaped the design.

- [x] **Spark adapter** — `SparkPlanAdapter.translate`, covering Read/Write
      (via `InsertIntoHadoopFsRelationCommand`), relations (`LogicalRelation`
      + `HadoopFsRelation`), projections, expressions, filters, joins,
      aggregations (including `GROUP BY`), aliases (`SubqueryAlias` →
      `Read.alias`, for self-join disambiguation), casts, unions, windows,
      and arbitrarily nested expressions — never throws; an unrecognized
      construct becomes `ir.Unsupported`/`ir.UnsupportedExpr` paired with a
      `Diagnostic` (`spark-adapter/src/main/scala/com/invaract/sparkadapter/SparkPlanAdapter.scala`)
- [x] **Spark integration tests** — 9 tests against real Spark 3.5.1
      DataFrames (no mocks): the worked example, filter+cast, self-join
      alias disambiguation, union, window, a UDF (diagnostic, not a
      failure), an unsupported construct (`explode`, diagnostic +
      `Unsupported` node, not a crash), and a full write captured via
      `SparkAdapterListener`
      (`spark-adapter/src/test/scala/com/invaract/sparkadapter/SparkPlanAdapterSpec.scala`)
- [x] **Plan extraction examples** — see docs/SPARK_ADAPTER.md
- [x] **Unsupported-operation diagnostics** — `Diagnostic`/`TranslationResult`;
      translation always produces a best-effort IR, never an exception
- [x] **Integrated with the test Spark app** — `runner/DemoJobHarness.scala`
      registers `SparkAdapterListener`, captures the real write's
      translated IR and `Lineage.trace` output, prints the rendered plan to
      the console, and adds a `transformationIR` section to
      `demo/output/report.json`. Run via `./dev/test` — real Spark
      execution, not simulated.
- [x] Extended the IR itself: `ir.Unsupported` / `ir.UnsupportedExpr`
      (`ir/src/main/scala/com/invaract/ir/{Plan,Expr}.scala`), a principled,
      engine-agnostic "could not translate this" node any future front-end
      can use, not a Spark-adapter-specific workaround

#### Sub-phase: Structural verification (done)

The first *useful* verifier — checks a `Contract`'s declared inputs and
output against a real Spark job's actual reads, write, and schemas. Covers
the "Structural" checks from
[MISSION.md, §8](MISSION.md#8-contract-verification) completely: inputs
(existence, location, schema), outputs (existence, location, schema), and
schema (required fields, unexpected fields rejectable, type compatibility,
nullability compatibility).

- [x] `StructuralVerifier.verify(contract, plan, inputSchemas, outputSchema, options): VerificationResult`
      (`spark-adapter/src/main/scala/com/invaract/sparkadapter/StructuralVerifier.scala`) —
      existence/location read directly off the `Plan`'s `Read`/`Write`
      nodes (no Spark data needed); schema checks (presence, type,
      nullability) against caller-supplied real `StructType`s, since the
      IR itself carries no schema (see `ir.Read`'s doc in
      TRANSFORMATION_IR.md)
- [x] A structured result matching the spec's exact shape —
      `{"status": "PASSED"|"FAILED", "contract": "id@version", "violations": [...]}` —
      with a 12-member violation-type vocabulary
      (`MISSING_INPUT`/`UNDECLARED_INPUT`/`MISSING_INPUT_FIELD`/`UNDECLARED_INPUT_COLUMN`/
      `INPUT_FIELD_TYPE_MISMATCH`/`INPUT_FIELD_NULLABILITY_MISMATCH` and the
      `OUTPUT_*` equivalents), each violation carrying `type`, `message`,
      and whichever of `column`/`location`/`expected`/`actual` apply
- [x] `VerificationOptions(rejectUndeclaredInputs, rejectUndeclaredFields)` —
      both "unexpected X can be rejected" checks are opt-in, off by
      default, matching how most contract/schema tooling treats an
      unlisted extra column or input
- [x] Location matching bridges a contract's portable relative paths
      (`"demo/input/sample.csv"`) against Spark's absolute `file:` URIs at
      runtime (confirmed empirically — see docs/SPARK_ADAPTER.md) —
      without this, every real run would spuriously fail location checks
      for a reason unrelated to actual contract compliance
- [x] Nullability checked directionally, not by equality: a contract
      requiring non-null violated by an actual nullable column is a real
      violation; the reverse (actual guarantees more than required) isn't
- [x] Wired into `runner/DemoJobHarness.scala`: verifies the real plan's
      actual inputs/output against `demo/contracts/invaract_output.yaml`
      on every `./dev/test` run, adding a `contractVerification` section
      to `demo/output/report.json` and console output. Kept separate from
      `ExecutionReport.status` — "did the Spark job run" and "does its
      output satisfy the contract" are different questions.
- [x] 22 tests, all against real Spark (no mocks) — every violation type
      fires at least once against real or realistically-constructed
      schemas, both `VerificationOptions` toggles exercised on/off, the
      real demo pipeline passing its own contract, and a golden test
      reproducing the spec's own worked example
      (`UNDECLARED_OUTPUT_COLUMN`/`"country"`) exactly
      (`spark-adapter/src/test/scala/com/invaract/sparkadapter/StructuralVerifierSpec.scala`)

Supersedes the earlier, narrower `ContractVerifier` (output schema only,
no inputs, no nullability, no undeclared-column rejection) — removed
rather than kept alongside, to avoid two overlapping verifiers in the
codebase. Deliberately still out of scope: `rules` interpretation
(compatibility mode, quality expectations — the contract model records
these but nothing acts on them yet), and multi-output contracts (one
verification run checks the plan's single `Write` against
`contract.outputs.head`; matching against whichever of several declared
outputs a plan actually produced is unexercised anywhere in this repo).

#### Sub-phase: Contract-aware Spark execution (done)

Moves verification into the Spark execution lifecycle (this sub-phase's
own spec called it "Phase 5"): rather than verifying a write after the
fact (the `SparkAdapterListener`-based flow from the two sub-phases
above), a write is now verified *before* Spark executes it, and aborted —
no data written — if it violates its contract.

```
Spark application → Logical plan → Invaract → PASS → execute
                                             └─→ FAIL → abort
```

- [x] `ContractEnforcementRule`
      (`spark-adapter/src/main/scala/com/invaract/sparkadapter/ContractEnforcementRule.scala`) —
      builds a Spark check rule
      (`SparkSessionExtensions.injectCheckRule`) that verifies a write
      against a contract *before* Spark runs it, throwing
      `ContractViolationException` to reject the query if verification
      fails. Confirmed empirically, not assumed: a probe against a fresh
      `SparkSession` with a check rule that unconditionally throws showed
      the write's target file never created.
  - This is a deliberately different mechanism from `SparkAdapterListener`
    (used for `demo/output/report.json`'s summary): the listener only
    fires *after* successful execution — structurally incapable of
    preventing a write — while a check rule is Spark's purpose-built
    pre-execution validation hook. Both are used, for different moments in
    the same pipeline.
  - Fires on every analyzed plan in the session; only a plan that
    translates to an `ir.Write` is checked, so reads/counts/intermediate
    queries are unaffected.
- [x] **Deterministic, explainable failures** — `ContractEnforcementRule.explain`
      builds a message answering all four required questions from a single,
      fully-populated `VerificationResult`: what the contract expected
      (declared input/output schemas), what the plan contains (the
      rendered IR tree), why it violates the contract (each violation's
      `message`), and how to correct it (each violation's new
      `remediation` field, added to `Violation` in `StructuralVerifier`).
      Proven deterministic by test: the same violation produces a
      byte-identical explanation across repeated runs.
- [x] Wired into `runner/DemoJobHarness.scala`: the contract is loaded and
      the check rule installed *before* the `SparkSession` is built (a
      check rule can't be added to an already-built session); the real
      write is now the verification gate itself, not a separate step
      after it.
- [x] Live-demonstrated against the real pipeline, not just unit tests:
      running `DemoJobHarness` with a deliberately-broken contract
      (`demo/contracts/invaract_output_broken_example.yaml`, requiring a
      `customer_name` column the real plugin never produces) via
      `spark-submit` exits 1, the target parquet path is never created,
      and the console/report show the full four-part explanation.
- [x] 7 tests, all against real Spark (no mocks): PASS executes and
      creates output; FAIL aborts before any data is written; the
      explanation contains all four required sections; the same violation
      produces byte-identical explanations across repeated attempts;
      non-write queries never trigger verification even under a
      contract that would always fail; `VerificationOptions` thread
      through the enforcement path; `forContract`'s public entry point
      works directly
      (`spark-adapter/src/test/scala/com/invaract/sparkadapter/ContractEnforcementRuleSpec.scala`)

#### Sub-phase: Contract regression pack (done)

Turns the PASS/FAIL demonstration above from a transcript a reviewer reads
into a script any contributor (or CI) can re-run, with a real pass/fail
exit code, in an environment that requires nothing pre-installed but
Docker.

- [x] `dev/build` — builds `contract`, `ir`, `plugin`, `spark-adapter`, and
      `runner` in the dependency order their `unmanagedJars`
      cross-references require. Fixes a real bug this work surfaced:
      `./dev/test` and CI previously built only `plugin` and `runner`
      directly, silently relying on the other three modules' jars already
      existing on disk. Verified by deleting `contract/target`,
      `ir/target`, `spark-adapter/target` and confirming `runner`'s
      `sbt compile` then fails — a genuinely fresh clone would have hit
      this.
- [x] `dev/lib.sh` — the spark-submit/`java`-fallback invocation, shared by
      `dev/test` and `dev/regression` instead of duplicated
- [x] `dev/regression` — runs both cases from a real `spark-submit`
      invocation each and asserts on the actual results: exit code, report
      `status`, presence/absence of the output file on disk, and (for the
      FAIL case) that `MISSING_OUTPUT_FIELD` is the reported violation.
      Exits 0 only if both cases behaved as contracted.
- [x] `docker/Dockerfile` + `dev/regression-docker` — a self-contained
      image (JDK 21, sbt, Spark 3.5.1, mirroring
      `.devcontainer/post-create.sh`) that builds every module at
      image-build time and runs the regression pack as its entrypoint.
      `./dev/regression-docker` is the single command referenced by this
      sub-phase's name: build the image, run it, get a real pass/fail —
      no local JDK/sbt/Spark required.
- [x] CI (`.github/workflows/test.yml`) now builds via `dev/build` and runs
      `dev/regression` on every OS/Java matrix leg, so the contract-abort
      path has CI coverage for the first time — previously CI only checked
      the PASS case.
- [x] CI also runs a dedicated `docker-regression` job that builds
      `docker/Dockerfile` and runs it, so the Docker path
      (`dev/regression-docker`) is verified on every push too, not just
      documented — this environment's sandbox couldn't verify it directly
      (its egress policy blocks Docker Hub's image CDN), so CI is this
      path's actual verification.

#### Sub-phase: Output format verification, Distinct/Repartition translation (done)

Three gaps found while extending `SparkPlanAdapterSpec`'s translation
coverage (see git history — a "KNOWN GAP" characterization test in
`StructuralVerifierSpec` documented the format gap before this fix, and is
now replaced by tests proving the real behavior).

- [x] **Output format verification.** `ir.Write` gained a `format:
      Option[String]` field; `SparkPlanAdapter` populates it from the
      write's Spark `FileFormat` via `DataSourceRegister.shortName()` (the
      same clean identifier — `"parquet"`, `"csv"`, `"json"` — Spark uses
      everywhere else, including `df.write.format(...)`). `StructuralVerifier`
      now emits `OUTPUT_FORMAT_MISMATCH` when the contract's declared
      format and the actual write's format are both known and disagree
      (case-insensitively); either side being unknown skips the check
      rather than risking a false rejection. Proven against a real
      `spark-submit`-style write end-to-end, not just a hand-built plan —
      see `SparkPlanAdapterSpec`'s `"end to end: a real write..."` test
      and `dev/regression`'s own rendered plan output, which now shows
      `Write(location, format=parquet)`.
- [x] **`Distinct`/`Deduplicate` translation.** Previously fell through to
      the opaque `Unsupported` placeholder. `.distinct()` doesn't change
      which columns exist or their meaning, only row cardinality, so it's
      now transparent for translation — same treatment as `GlobalLimit`/
      `LocalLimit` already had.
- [x] **`Repartition`/`Coalesce`/`RepartitionByExpression` translation.**
      Same fix, same reasoning: `.repartition(n)`, `.coalesce(n)`, and
      `.repartition(col(...))` only change physical partitioning, not
      column shape — all three are now transparent pass-throughs rather
      than falling to `Unsupported`.

#### Sub-phase: SaveMode capture, JDBC location fidelity (done)

The last two gaps found while extending `SparkPlanAdapterSpec`'s translation
coverage (see the sub-phase above for the first three).

- [x] **SaveMode capture and verification.** `ir.Write` gained a `saveMode:
      Option[String]` field; `SparkPlanAdapter` populates it from
      `InsertIntoHadoopFsRelationCommand.mode` (Spark's own `SaveMode` enum,
      normalized to `"append"`/`"overwrite"`/`"error"`/`"ignore"`). The
      contract model (`Dataset.saveMode`, parsed the same way as `format`)
      and `StructuralVerifier` (`OUTPUT_SAVE_MODE_MISMATCH`, same
      both-sides-known convention as the format check) followed the exact
      pattern the format fix established. Proven end-to-end against a real
      `spark-submit`-style write — `dev/regression`'s own rendered plan
      output now shows `Write(location, format=parquet,
      saveMode=overwrite)`, and the real demo contract
      (`demo/contracts/invaract_output.yaml`) declares `saveMode:
      overwrite` to match `DemoJobHarness.scala`'s actual
      `.write.mode("overwrite")` call.
- [x] **JDBC location fidelity.** `SparkPlanAdapter.locationOf` previously
      sent every non-`HadoopFsRelation` relation — including `JDBCRelation`
      — through the generic `catalogTable`/`.toString` fallback, and flagged
      it with a fallback `Diagnostic`. `JDBCRelation` is `private[sql]` in
      Spark, so it can't be named as a pattern-match type from this module;
      it's now identified by simple class name and its public
      `jdbcOptions()` accessor (returning the fully-public `JDBCOptions`)
      is fetched reflectively, giving a precise `"jdbc:<url>/<table>"`
      location with no fallback diagnostic. Proven with a real H2
      in-memory-database read (`SparkPlanAdapterSpec`'s `"translates a JDBC
      read..."` test), not a mock.

#### Sub-phase: Property-based fuzzing of the Spark adapter (done)

The first of several regression-testing guardrails identified when
assessing what "market leading" regression coverage would need beyond the
example-based suites above: property-based fuzzing, mutation testing,
API-compatibility checking, a multi-Spark-version compatibility matrix,
and coverage gating are all done (this sub-phase, the one below it, "API
compatibility checking" further down, "Spark version compatibility
matrix" further below, and "Coverage gating" at the end of this phase).
(An initial
idea to add golden-file snapshots of `report.json` was reconsidered and
redirected — that file is an internal test-harness artifact with no
external consumers, not a public interface worth pinning; the JSON Schema
for the *contract* format, under Phase 1a above, was the better-scoped
version of the same underlying idea.)

- [x] **`SparkPlanAdapterFuzzSpec`.** `SparkPlanAdapter`'s class doc
      promises it never throws on an unrecognized construct — a promise
      only as trustworthy as what's been thrown at it. The hand-written
      `SparkPlanAdapterSpec` exercises each translated construct once, in
      isolation; it never tests combinations or nesting depth. This spec
      (ScalaCheck via `scalatestplus-scalacheck-1-17`) generates random
      chains (1-6 steps, ~200 cases/run) of the same operations —
      `Filter`, recomputed columns, `Sort`, `Aggregate`, a self-`Join`,
      `Union`, `Distinct`, `Limit`, `Repartition`/`Coalesce`, `CASE WHEN`
      — composed in random order against a real `local[*]` session, and
      asserts `translate`/`PlanPrinter.render`/`Lineage.trace` never throw,
      and that any `Unsupported` node is paired with a `Diagnostic` as
      documented. Every step preserves a fixed canonical schema (including
      through `Aggregate` and the self-`Join`, both of which re-project
      back down to it), so the generator never needs to track a live
      schema — the randomness is in plan *shape*, not in producing
      intentionally-invalid SQL.
    - Validated to actually catch regressions, not just pass by
      construction: a join-type translation was temporarily broken to
      throw, confirmed the fuzz spec failed immediately (1 case, shrunk to
      a single-step `SelfJoinStep` chain, with the full analyzed plan and
      exception in the failure message), then reverted.

#### Sub-phase: Mutation testing, whole-module, blocking CI (done)

The second regression-testing guardrail (see the sub-phase above for the
first). [Stryker4s](https://github.com/stryker-mutator/stryker4s) answers
a question coverage percentage can't: not "does a test execute this line"
but "does a test actually verify this line's *behavior*" — it mutates a
source file (flip `==`/`!=`, `&&`/`||`, `exists`/`forall`, delete a string
literal, ...), reruns the real suite per mutant, and reports which mutants
survived (every test still passed despite the code now being wrong).

- [x] **Wired in and widened to whole-module scope, blocking CI**:
      `ir` and `spark-adapter`, via each module's `build.sbt`
      (`strykerMutate := Seq("src/main/scala/**/*.scala")` and
      `strykerThresholdsBreak` — `stryker4s.conf`'s equivalent
      `mutate`/`thresholds` keys were observed not to take effect with
      this sbt/plugin combination, documented in both `.conf` files).
      Required bumping `sbt.version` from `1.9.8` to `1.11.7` in just
      these two modules' `project/build.properties` (Stryker4s 1.1.1
      requires sbt ≥ 1.11.2); the full test suites for both modules, the
      whole 5-module `./dev/build`, and a real `./dev/test` run were all
      confirmed unaffected by the bump. A new `mutation-testing` job in
      `.github/workflows/test.yml` runs `sbt stryker` for both modules on
      every PR (one Linux/JDK-21 leg — mutation testing measures test
      quality, not OS/JDK compatibility, so it doesn't need the full
      matrix) and uploads each module's HTML report as a build artifact;
      its failure (a module's score dropping below `break`) fails the
      `summary` gate like any other CI job.
    - `ir`: widening from the initial single-file 44.4% pass to whole-
      module scope (pulling in `PlanPrinter.scala`) initially dropped the
      score, but fixing every real (non-`StringLiteral`) survivor across
      both files — `Join`'s ambiguous-aggregation propagation, `Project`'s
      `resolveInScope` column matching, the previously wholly-uncovered
      `Aggregate`/`Window`/`Union` cases of `resolveInScope`, exact
      branch/continuation-prefix rendering, and `PlanPrinter`'s untested
      `DISTINCT`/empty-`GROUP BY`/`Sort`/`Window` branches — brought it to
      **86.36%** (76/100 mutants).
    - `spark-adapter`: widening from the initial single-file 50.0% pass to
      whole-module scope (pulling in `SparkPlanAdapter.scala` and
      `ContractEnforcementRule.scala`) dropped it to 44.79%; fixing the
      `exists`/`forall` swaps, `field.required`, and the
      `contextPrefix == "INPUT"` branch selection in `StructuralVerifier`,
      plus `ContractEnforcementRule.explain`'s violation-count
      pluralization and optional-field marking, brought it to 57.06%
      (93/177 mutants). What remained was almost entirely low-priority
      `StringLiteral` mutants on message text (79 of them), plus the same
      five real mutants in `SparkPlanAdapter.scala` tied to the
      already-documented untested-Hive-relation gap and two near-
      equivalent/unreachable-branch mutants. Rather than write ~79
      brittle exact-message-text tests, `strykerExcludedMutations :=
      Seq("StringLiteral")` now disclose-excludes that category repo-wide
      (the same exception CLAUDE.md's "Mutation Testing Requirement"
      already names as acceptable) — bringing the module to **91.53%**
      (54/59 mutants, 93.1% of covered code), above the same 70% bar
      required for new code. `strykerThresholdsBreak` moved from 50 to
      70 accordingly. See docs/SPARK_ADAPTER.md for the full breakdown.
    - Full details, caveats, and the published HTML reports: see
      docs/SPARK_ADAPTER.md's "Mutation testing" section and
      docs/TRANSFORMATION_IR.md's equivalent.
    - CLAUDE.md's "Mutation Testing Requirement" additionally requires
      70% on the specific file(s) a feature adds or changes. This was
      originally a stronger, PR-author-level bar than the whole-module CI
      gate; now that `spark-adapter`'s own whole-module break threshold is
      also 70% (see above), the two line up for that module, while `ir`'s
      whole-module gate stays at 50% even though its actual score (86.36%)
      clears 70% too. Stryker4s has no incremental/diff-scoped mode of its
      own, but this is automated in CI anyway: a "Mutation test changed
      files" step diffs against the PR's base commit and reruns
      `sbt stryker` scoped (via a brace-expansion `--mutate` glob) to just
      the changed `src/main/scala/**/*.scala` files per module, with
      `--thresholds.break 70` passed on the CLI so it doesn't disturb
      either module's own whole-module setting in `build.sbt`. Runs only
      on `pull_request` events and skips a module with no changed files.
      Verified locally both ways before landing: passes on a real
      historical multi-file `ir` diff (86.21%), and correctly fails on a
      `spark-adapter` file pair that scores below 70% together (52.9%)
      even though the whole module clears 50% (its threshold at the time)
      — see docs/SPARK_ADAPTER.md's "Incremental checking in CI"
      subsection.

#### Sub-phase: API compatibility checking, mandatory PR gate (done)

The third regression-testing guardrail (see the two sub-phases above for
the first two). Answers a different question than either: not "does the
code work" but "does this change silently break everyone who already
depends on the previous version's compiled jar" — a real risk for
`contract`/`ir`/`spark-adapter` specifically, since those are the
verification engine a real user would depend on, and Scala case classes
(`Contract`, `Dataset`, `Field`, `Plan`, `Expr`, ...) make this easy to
break by accident (a reordered constructor parameter, a field added
mid-list) with no compile error anywhere in this repository itself to
catch it.

- [x] **Wired in via [MiMa](https://github.com/lightbend/mima)
      (`sbt-mima-plugin` 1.1.4)** — the same tool Apache Spark and Akka
      use for their own public API compatibility gating. Added to
      `contract`, `ir`, and `spark-adapter` (`project/mima.sbt` in each);
      `plugin`/`runner` excluded, consistent with every other guardrail
      here being scoped to the engine, not the example harness.
    - `mimaPreviousArtifacts` in each module's `build.sbt` points at its
      own `com.invaract %% <module> % 0.1.0` coordinate — there's no Maven
      Central release yet to compare against, so CI's new
      `api-compatibility` job (`.github/workflows/test.yml`) publishes
      the PR's base branch to the runner's local Ivy cache under that
      exact coordinate first (`sbt publishLocal`, after building
      `contract`/`ir`'s assembly jars so `spark-adapter`'s
      `unmanagedJars`-based compile succeeds in both checkouts), then runs
      `sbt mimaReportBinaryIssues` against the PR's head — that base
      branch stands in for "the previous release."
    - **Fixed twice on real CI runs, in opposite directions.** First run:
      diffing against `github.event.pull_request.base.sha` (the PR's base
      branch) failed outright (`base-ref/contract: No such file or
      directory`) — this repo's PR #1 has been open since before
      `contract`/`ir`/`spark-adapter` existed, so its base commit predates
      those modules entirely, the same root cause the incremental
      mutation-testing check's base-diffing bug had. First fix: diff
      against `github.event.before` (the previous push's HEAD) instead,
      matching that check's fix. Second run (after applying it to a real
      source change): recognized that fix was unsound, not just imperfect
      — a sliding baseline can never durably catch a regression that's
      introduced and then never fixed (push N breaks something and fails
      correctly; push N+1, even one that touches nothing relevant, diffs
      against N, where the break already looks like the status quo, so it
      passes clean without anything having been fixed). Second fix:
      revert to the PR's base branch (a fixed anchor for the PR's
      lifetime) as the primary comparison, and instead skip a module
      gracefully when it doesn't exist yet at that base commit — the
      actually-correct fix for the original crash, applied to the right
      variable. Applied the identical reasoning to the incremental
      mutation-testing check's `github.event.before` usage too, reverting
      it to the PR's base branch for the same soundness reason (that
      check's "diff shows nothing changed" failure mode is silent, not a
      crash, but the same underlying bug).
    - Verified the detection actually works, not just that the task runs
      cleanly: temporarily removed a public method
      (`Contract.input`) locally, confirmed
      `mimaReportBinaryIssues` failed with the exact symbol and a
      ready-to-paste `ProblemFilters.exclude[...]` suggestion, then
      reverted and confirmed a clean pass against the unmodified code.
    - **Mandatory, automatic PR check**: the job runs on every
      `pull_request` event (no manual trigger needed) and feeds into the
      `summary` gate exactly like `test`/`docker-regression`/
      `mutation-testing` — a real binary break fails the PR's overall
      status, not just a standalone, ignorable check.
    - CLAUDE.md's new "API Compatibility Requirement" section documents
      the two legitimate responses to a failure (fix an accidental break,
      or add a documented `ProblemFilters.exclude[...]` entry for a
      deliberate one) and explicitly rules out the third (loosening
      `mimaPreviousArtifacts` or disabling the check).
    - Full detail in each module's doc: docs/CONTRACT_MODEL.md,
      docs/TRANSFORMATION_IR.md, and docs/SPARK_ADAPTER.md's "API
      compatibility" sections.

#### Sub-phase: Spark version compatibility matrix (done)

The last of the regression-testing guardrails named above: `SparkPlanAdapter`
translates Catalyst's `LogicalPlan`, an internal Spark API not guaranteed
stable node-by-node release to release (see docs/SPARK_ADAPTER.md's
"Empirical findings" section). Passing tests against the single Spark patch
`build.sbt` happens to be pinned to proved nothing about any other patch.

- [x] **CI job (`spark-version-matrix`, `.github/workflows/test.yml`)**
      runs `spark-adapter`'s full `sbt test` suite — not a "core" subset —
      against every Spark 3.5.x patch this repo claims to support: 3.5.6
      (the floor), 3.5.7 (the pin at the time this job was built; see the
      3.5.9 promotion note below), and 3.5.9 (newest, and the pin as of
      that note). One job per patch, `fail-fast: false` so a failure on
      one patch doesn't hide results for the others. Added to the
      `summary` gate like every other guardrail here.
    - **The floor is 3.5.6, not the originally-planned 3.5.1** — found by
      the matrix itself, not assumed: the first real CI run of this job
      failed its 3.5.1 leg with `ClassNotFoundException` on
      `org.apache.spark.sql.catalyst.plans.logical.SupportsNonDeterministicExpression`
      inside `DeltaSparkSessionExtension`, aborting every spec that builds
      a Delta-extended session. Root cause: `delta-spark` 3.3.3 (this
      module's pinned `deltaVersion`) is only built against Spark 3.5.6+ —
      `spark-adapter/build.sbt`'s own comment already documented that fact
      before the matrix existed to prove it by actually failing. Exactly
      the kind of real, evidence-based correction this repo's own
      dependency-pinning discipline expects, not a guess accepted without
      running it.
    - No Spark binary install needed, unlike `test`/`mutation-testing-
      spark-adapter`/`docker-regression`: `sbt test` resolves Spark as an
      ordinary managed dependency and spins up its own in-process
      `local[*]` `SparkSession` — confirmed via a repo-wide search that no
      spark-adapter source references `SPARK_HOME`.
    - **Mechanism**: `spark-adapter/build.sbt`'s `sparkVersion` val reads
      an `INVARACT_TEST_SPARK_VERSION` environment variable, falling back
      to `supported-versions.properties`' `spark.primary` when unset so a
      plain local `sbt test` is unaffected — only the CI matrix sets it
      per leg.
    - Iceberg/ClickHouse/Hive/Avro's test-scope dependencies
      (`iceberg-spark-runtime-3.5_2.12`, `clickhouse-spark-runtime-3.5`,
      `spark-hive`/`spark-avro`) are published per-Spark-*minor*-line, not
      per-patch, so they stay resolvable and correct across every patch in
      the matrix — Delta is the one exception (see the floor note above),
      and its own lower bound is now the matrix's floor rather than
      something worked around per-leg. Splitting the suite into "core" vs.
      "connector" subsets would only become necessary for a different
      Spark *minor* line.
    - Fixed a real, pre-existing inconsistency found while building this:
      the `test`/`mutation-testing-spark-adapter`/`docker-regression`
      jobs, `docker/Dockerfile`, `.devcontainer/post-create.sh`, and
      `docs-site`'s installation guide all still installed Spark 3.5.1 as
      the real `spark-submit` runtime, while `spark-adapter`'s (and
      `runner`'s/`plugin`'s) own `build.sbt` had already moved to 3.5.7 for
      a CVE fix (docs/CVE_REMEDIATION.md) — the bump never propagated.
      Brought all of them to 3.5.7 to match.
    - **3.5.7 -> 3.5.9 (CVE-2026-32773 / GHSA-9437-39hj-3c93)**: a Spark
      History Server stored-XSS issue (unescaped application names,
      CWE-80) affecting Spark through 3.5.7, patched in 3.5.8 — see
      docs/CVE_REMEDIATION.md's worked example. Promoted straight to
      3.5.9 rather than the bare-minimum 3.5.8, since 3.5.9 was already
      this matrix's newest `spark.verified` entry with its own real,
      passing CI leg — a zero-new-risk promotion of an already-proven
      version. `supported-versions.properties`' `spark.primary` is now
      the single edit that moves every consumer (`spark-adapter/build.sbt`'s
      default, `plugin`/`runner`'s own `sparkVersion` vals, the
      `test`/`mutation-testing-spark-adapter`/`docker-regression` jobs'
      Spark binary download, `docker/Dockerfile`,
      `.devcontainer/post-create.sh`) — the exact propagation-gap class
      the note above once caught is now a single source of truth instead
      of six hand-synced copies.
    - **Beta**: Spark 4.1, with a jar of its own from 0.13.0. What is left before
      it is out of beta is in docs/SPARK_4_STUDY.md's "What it would take".
    - Full detail in docs/SPARK_ADAPTER.md's "Spark version compatibility"
      section and docs-site's "Spark Version Support" reference page.

#### Sub-phase: Delta Lake / Iceberg version compatibility matrix (done)

The connector-library counterpart to the Spark-version matrix above:
`spark-adapter/build.sbt` only ever pins one `deltaVersion`/`icebergVersion`
at a time, with no CI evidence either connector's command recognition still
holds against a different release of the library itself.

- [x] **`delta-version-matrix` CI job** — `deltaVersion` reads
      `INVARACT_TEST_DELTA_VERSION` (falls back to `3.3.3` when unset), and
      the job runs the three specs that actually build a Delta-extended
      session (`ContractEnforcementRuleSpec`, `SparkAdapterListenerSpec`,
      `SparkPlanAdapterSpec` — Delta has no dedicated spec file, unlike
      Iceberg). Ended up a **single-leg matrix against `3.3.3` only**, not
      the originally-planned floor-plus-current pair — a real finding, not
      a design choice:
    - **`3.3.0` was tried as the floor candidate and failed for real**,
      with the identical `TableCapabilityCheck` "does not support truncate
      in batch mode" error that excluded the `3.2.x` line in the first
      place. Root-caused rather than swapped for another guess: checked
      delta-io/delta's own `LATEST_RELEASED_SPARK_VERSION` constant
      directly at each `3.3.x` tag — `3.3.0`/`3.3.1`/`3.3.2` all still
      target Spark `3.5.3`, only `3.3.3` moved to `3.5.6` (this repo's own
      Spark floor). So `3.3.3` isn't just the current pin, it's the
      *only* `delta-spark` release compatible with this repo's supported
      Spark range at all — there's no working floor below it to matrix
      against today.
    - No newer leg exists either: confirmed via `delta-spark_2.12`'s own
      `maven-metadata.xml` that `3.3.3` is already the latest published
      release.
    - `3.2.x` remains excluded for the same reason, now generalized: not
      a Delta-version question this matrix answers, a Spark-compatibility
      floor delta-io itself hasn't cleared yet for any pre-3.3.3 release.
    - Kept as its own CI job anyway, not folded away: it gains a real
      second leg for free the moment delta-io publishes a release that
      also targets Spark 3.5.6+.
- [x] **`iceberg-version-matrix` CI job** — `icebergVersion` reads
      `INVARACT_TEST_ICEBERG_VERSION` (falls back to `1.11.0`), and the job
      runs the two Iceberg-dependent specs (`IcebergConnectorSpec`,
      `SparkAdapterListenerIcebergSpec`) against `1.10.2` and `1.11.0`.
      Same "no newer release exists" finding, confirmed via
      `iceberg-spark-runtime-3.5_2.12`'s own `maven-metadata.xml`.
    - **Deliberately excluded: `1.10.0`.** Its real, already-diagnosed Avro
      API bug (`apache/iceberg#14232`) — internal to that Iceberg release,
      unlike Delta 3.2.0's Spark-side issue — would have made it a
      genuinely useful "known-bad, expected-to-fail" regression-proof leg,
      the same validation the fuzz spec and API-compatibility check
      already got. Traded away deliberately (user's call) for a simpler
      job: every leg in both new matrix jobs is expected to pass, no
      special-case failure handling needed, same shape as every other
      guardrail here.
- [x] Both jobs added to the `summary` gate, same as every other guardrail.
- [x] **Two pre-existing stale comments found and fixed while researching
      this, unrelated to version compatibility itself but directly
      adjacent to the files this work touches:**
    - `docs/connectors/delta.md` claimed in three separate places (a
      "Known limitation" paragraph, the operation-surface ledger's
      "Format-specific DML" row, and the file's closing "Net assessment")
      that Delta's row-level DML has no rule-based semantic verification —
      false since the "Interpreting `rules`" and "Predicate-logic
      `merge_condition`" sub-phases landed (`merge_condition`/
      `forbid_unconditional_delete`/`allowed_update_columns` are genuinely
      checked against live Delta MERGE/UPDATE/DELETE via
      `RowMutationSupport.classifyDelta`/`RuleVerifier`, confirmed by
      reading that code directly, not assumed from the stale prose). All
      three corrected to state the real, narrower remaining gap (row-level
      targeting, DELETE-predicate satisfiability, rule vocabulary beyond
      these three types).
    - `spark-adapter/src/main/scala/com/invaract/sparkadapter/FailClosedCommands.scala`'s
      comment said "the other ten [Iceberg CALL procedures]... stay
      unmodeled and fail closed" — stale relative to the later CALL-
      procedure-classification sub-phases below: 9 of those 10 are now
      genuinely verified via `StateChangingCallSupport.scala`, and the
      10th (`rewrite_table_path`) moved to the safe list. Corrected; no
      functional code changed, the safe-list itself was already accurate.
- [x] Full detail in `docs/connectors/delta.md` and
      `docs/connectors/iceberg.md`'s own "Version compatibility" sections,
      and `docs/COMPATIBILITY.md`'s "Connector Library Compatibility"
      section.

#### Sub-phase: Delta Lake support (done)

Closed a real, previously-unknown correctness gap: a Delta Lake write
(`df.write.format("delta").save(path)`) translated to `ir.Unsupported`
instead of `ir.Write`, so `ContractEnforcementRule` silently let it
through completely unverified. Fixed by recognizing
`SaveIntoDataSourceCommand` (zero added dependency for non-Delta users)
plus two related output-schema bugs in enforcement and reporting, found
via genuinely failing tests. Full investigation and verification detail:
docs/connectors/delta.md.

#### Sub-phase: Fail-closed on unverifiable writes (done)

Resolves the fail-open-vs-closed question the Delta Lake sub-phase above
flagged and CLAUDE.md's "Mutation Testing Requirement" section referenced
as outstanding: should a write Invaract cannot translate/verify be
*rejected* by default, rather than silently passed through the way the
original (pre-fix) Delta gap worked? User decision: yes, fail closed —
"the contract being valid when it's not" is worse than an aborted write,
for any write shape, not just Delta specifically.

- [x] **Real reflective survey before deciding the mechanism, not a
      guess**: every concrete class implementing
      `org.apache.spark.sql.catalyst.plans.logical.Command` in Spark
      3.5.1's `spark-sql`/`spark-catalyst` jars and Delta 3.2.0's
      `delta-spark` jar was enumerated (`JarFile` + `Class.forName` +
      `isAssignableFrom` against the real jars) — 164 classes found.
    - This ruled out the obvious first design ("reject any `Command` we
      don't already translate") as unsafe: `SaveIntoDataSourceCommand`
      (writes data) and `CreateDataSourceTableCommand` (schema-only
      `CREATE TABLE`, no data) implement the *exact same*
      `LeafRunnableCommand` trait — Spark's own `Command` hierarchy has no
      structural marker separating "writes data" from "pure catalog
      metadata." A blanket policy would have rejected ordinary `CREATE
      TABLE`/`ANALYZE TABLE`/`CACHE TABLE`/`SHOW TABLES`/etc. the moment a
      contract was active.
- [x] **`FailClosedCommands`** (new file): an explicit, documented
      allowlist of ~100 classes from the survey, judged by their
      documented SQL semantics not to change a table's committed row
      content (DDL/catalog/session metadata, `SHOW`/`DESCRIBE`/`ANALYZE`/
      `CACHE`, storage maintenance like `VACUUM`/`OPTIMIZE`). Matched by
      fully-qualified class name (`Set[String]`), not `classOf[...]`,
      since roughly a sixth of the list is Delta-specific and this module
      has no compile-time Delta dependency (same reasoning as the Delta
      sub-phase above).
    - `ContractEnforcementRule.verifyOrThrow` now rejects a
      `Command`-shaped, non-`ir.Write` plan unless it's on that list —
      `ContractViolationException` with a new
      `ViolationType.UnverifiableWrite`, reusing the same
      what/what/why/how `explain()` machinery every other violation gets.
    - Deliberately asymmetric: a safe command missing from the list costs
      one loud, cheap-to-fix rejection; a data-mutating command wrongly
      added would silently defeat the whole feature. Every genuinely
      data-mutating command the survey found (`DELETE`/`UPDATE`/`MERGE`,
      `LOAD DATA`, `TRUNCATE`, `DROP TABLE`/`DATABASE`, Delta's
      `RESTORE`/`CLONE`/`CONVERT TO DELTA`/etc.) was deliberately left
      *off* the safe list rather than guessed at.
- [x] **`CreateDataSourceTableAsSelectCommand` added as a real recognized
      write** (`.saveAsTable(...)`/`CREATE TABLE ... AS SELECT` against a
      *new* V1 data source table) — a third distinct write shape found by
      the same survey, previously falling through to `Unsupported` exactly
      like the pre-fix Delta gap. `SparkAdapterListener` updated to
      capture it too (report.json), same as the Delta fix required.
- [x] **Verified end to end**: new PASS/FAIL enforcement pair for
      `.saveAsTable()` and a translation test (mirroring the Delta/Parquet
      pattern), a fail-closed test proving a real, concrete unrecognized
      write (Delta SQL `MERGE INTO`, confirmed via the survey to analyze
      to `org.apache.spark.sql.delta.commands.MergeIntoCommand`) is
      rejected with `UnverifiableWrite` *before* touching the target
      table (asserted via byte-identical rows before/after the aborted
      merge), and a regression test proving `CREATE TABLE`/`ANALYZE
      TABLE`/`SHOW TABLES` are never blocked under an active contract
      that would reject anything it actually checked. Full suite 59/59
      passing; mutation testing (whole-module, since every changed/added
      file was touched) scored 91.67%/93.22%, up from 91.53%/93.1%, with
      every mutant the new code introduced killed — the same 5
      pre-existing, already-documented survivors account for 100% of
      what's undetected; `mimaReportBinaryIssues` clean.
    - Full detail in docs/SPARK_ADAPTER.md's "Fail-closed on unverifiable
      writes" section, including the complete per-category reasoning for
      the safe list and what's deliberately left off it.

#### Sub-phase: Reusable process for adding a Spark connector (done)

Delta Lake support was built twice — once for `.save(...)` writes, again
separately for `.saveAsTable(...)` and the fail-closed policy — because
the first pass didn't survey the connector's full operation surface up
front. Rather than let the next connector (Iceberg, ClickHouse, Avro, ...)
repeat that, the investigation methodology that eventually got Delta
right (probe with `injectCheckRule`, reflectively survey the connector's
`Command` classes, classify every one found, verify rather than assert)
is now written up as a repeatable process, with an interactive Claude
Code skill that runs it.

- [x] **docs/ADDING_A_SPARK_CONNECTOR.md**: the durable design doc — a
      "Definition of done" checklist (every read/write path investigated,
      not assumed; every `Command` class the connector's jar defines
      classified, not guessed at; zero added dependency for non-users
      verified by jar inspection, not asserted; mutation testing/MiMa/
      `./dev/test`/`./dev/regression` all actually run), the exact
      investigation methodology (dependency scoping, dual-extension-point
      probing, reflective survey, classification rules), and a "Known
      limitations" section naming what this pattern doesn't yet solve for
      any connector (row-level DML has no IR representation yet;
      streaming is unexplored; DataSourceV2 catalog writes are a
      recurring gap worth solving once, not per-connector).
- [x] **`add-spark-connector` Claude Code skill**
      (`.claude/skills/add-spark-connector/SKILL.md`): the same process as
      an interactive, ordered workflow — 10 phases from scoping the
      connector through a final Definition-of-Done review, with explicit
      checkpoints (⏸) requiring user sign-off before the fail-closed
      classification is implemented and before the connector is called
      done. Deliberately does not duplicate the doc's prose — points back
      to the relevant section at each phase, per the progressive-
      disclosure pattern Claude Code skills use.
    - Cross-linked from CLAUDE.md's doc index and References section so
      "add support for X" doesn't get a one-off `translatePlan` case
      again instead of the full survey.

#### Sub-phase: Write command recognition, a single registry (done)

Before shipping the process above for a second/third connector, reviewed
the code it would actually walk a contributor through — and found the
process itself was compensating for a real structural problem: "is this
plan a write, and what does it mean" was implemented three separate
times (`SparkPlanAdapter.translatePlan`, `ContractEnforcementRule.verifyOrThrow`'s
output-schema derivation, `SparkAdapterListener.onSuccess`'s capture
check), independently kept in lockstep by hand. Both of this session's
real Delta bugs were exactly a write shape added to one match and missed
in another — not one-off mistakes, a hazard built into the duplication
itself. Fixed the foundation before layering more connectors onto it.

- [x] **New `WriteCommandSupport.scala`**: one
      `PartialFunction[LogicalPlan, WriteCommandInfo]` per recognized
      write shape (the same three as before — `InsertIntoHadoopFsRelationCommand`/
      `SaveIntoDataSourceCommand`/`CreateDataSourceTableAsSelectCommand`),
      combined via `orElse` into `WriteCommandSupport.combined`.
      `WriteCommandInfo` bundles location/query/format/saveMode/
      outputSchema in one value, so a write shape can no longer be added
      with its schema piece missing the way the original Delta bug did —
      the compiler enforces supplying it.
    - `SparkPlanAdapter.Translator.translatePlan`,
      `ContractEnforcementRule.verifyOrThrow`, and
      `SparkAdapterListener.onSuccess` all now consult exactly this
      registry (`.lift`/`.isDefinedAt`) instead of a match of their own.
      Adding a write shape (when one is actually needed — most connectors
      need none, per the Delta finding) now means: implement one
      `PartialFunction` here, chain it in. Nothing else changes.
- [x] **Verified behavior-preserving, not just re-tested**: full 59-test
      suite passed unchanged before and after (identical translation
      output for every existing case); `mimaReportBinaryIssues` stayed
      clean; `./dev/build`/`./dev/test`/`./dev/regression` all still pass
      against real `spark-submit`.
    - Mutation testing surfaced one real, new gap the refactor itself
      introduced: `SparkAdapterListener.onSuccess`'s `isDefinedAt` check
      surviving an "always capture" mutant, because no existing test
      asserted the *negative* case (a non-write action leaving
      `lastWrite` untouched — every prior listener test only checked "a
      write is captured"). Closed with a new test rather than left
      undetected. Final score 91.94%/93.44% (up from 91.53%/93.1% before
      any of this session's spark-adapter changes), same 5 pre-existing
      survivors as always, none in new code.
- [x] **docs/SPARK_ADAPTER.md, docs/ADDING_A_SPARK_CONNECTOR.md, and the
      `add-spark-connector` skill's Phase 6 all updated** to describe the
      one-file-one-list story instead of the old three-file one — the
      skill now explicitly says most connectors need zero
      `WriteCommandSupport` entries at all.

#### Sub-phase: Delta Lake reads (done)

Investigated whether reads shared the write side's "recognition
duplicated across independent sites" bug. They don't: both consumer
sites already match Delta's read shape (`LogicalRelation` wrapping
`HadoopFsRelation`) through the same existing code path, so they can't
disagree by construction — zero production code changed. Full detail:
docs/connectors/delta.md.

#### Sub-phase: Delta Lake operation-surface coverage ledger (done)

Prompted by a user question ("is Delta 100% supported?") that exposed a
real process gap: two prior Delta passes had each declared success on a
narrower scope than "does Delta work end to end." Fixed at the process
level first (docs/ADDING_A_SPARK_CONNECTOR.md's operation-surface
checklist and mandatory coverage ledger), then closed every row for
Delta specifically — V2 write commands confirmed to fail closed
correctly, time-travel and CDC reads translated, and a real gap found:
streaming writes had zero enforcement touchpoint at all (closed in the
sub-phase below). Full ledger: docs/connectors/delta.md.

#### Sub-phase: Streaming writes closed; fail-closed reframed as a
#### stopgap, not a verdict (done)

Two changes. Closed the streaming-write gap for real: `WriteToStream`
became a genuine `WriteCommandSupport` entry (translated and verified,
not merely gated), including a reflective fallback for `DeltaSink`'s
path accessor since its `name()`/`schema()` throw unconditionally.
Separately corrected the skill's own framing: a 🚫 "fails closed" ledger
row had been treated as an acceptable resting state rather than a safety
net for translation work not yet done — `docs/ADDING_A_SPARK_CONNECTOR.md`
and the skill now require every such row to state a concrete next step.
Full detail: docs/connectors/delta.md.

#### Sub-phase: Remaining Delta write-side gaps closed; streaming reads
#### recognized as contract inputs (done)

Closed every remaining 🚫 row the corrected ledger could state a next
step for: `AppendData`/`OverwriteByExpression`/`ReplaceTableAsSelect` all
became real `WriteCommandSupport` entries. Found and fixed a real
correctness trap along the way — atomic CTAS/RTAS issues a second,
nested write against a `StagedTable`, which reported no location,
producing two disagreeing locations for one commit — documented as a
shared pitfall for future connectors. Also recognized streaming reads
(`StreamingRelation`/`StreamingRelationV2`) as contract inputs, closing a
real false-positive `MISSING_INPUT`. Full detail: docs/connectors/delta.md.

#### Sub-phase: Row-level DML — structural verification, the last
#### coverage-ledger row closed (done)

Closed the final 🚫 row in the Delta ledger with a deliberately scoped
subset: `MergeIntoCommand`/`UpdateCommand`/`DeleteCommand` recognized via
reflection into Delta's internal classes, with structural-only
verification (target location/schema) — the merge condition, updated
columns, and delete predicate itself remain unchecked, since neither the
IR nor the contract model has vocabulary for them yet (tracked under
"Scope (Future)" below). Found and fixed a real second correctness trap:
MERGE's `source` wasn't reachable by the existing input-schema walk at
all, since Delta's DML commands don't expose it as a plan child. Full
detail: docs/connectors/delta.md.

#### Sub-phase: Delta feature-by-feature confidence pass (done)

Every write-command *shape* being covered left a separate, previously-
implicit gap: several Delta table *features* (schema evolution, generated
columns, deletion vectors, column mapping, liquid clustering, CHECK
constraints, identity columns) were "expected to work," never actually
exercised. Tested each for real: found and fixed two genuine
false-rejection bugs (schema evolution under `autoMerge`, generated
columns' values never appearing in any DataFrame-facing schema);
confirmed deletion vectors/column mapping/liquid clustering transparent
and CHECK constraints orthogonal; identity columns confirmed untestable
in this Spark version (parser rejects the syntax outright). Full detail:
docs/connectors/delta.md.

#### Sub-phase: Iceberg connector support (done)

Second connector onboarded via the `add-spark-connector` skill's
10-phase process. Found and closed two real, connector-agnostic gaps
that predate Iceberg entirely (batch `DataSourceV2Relation` reads had no
translation case at all; `CreateTableAsSelect`/`OverwritePartitionsDynamic`
had no write-recognition case). Row-level DML closed via Iceberg's
standard `SupportsRowLevelOperations` API — no reflection needed, unlike
Delta's proprietary classes, and connector-agnostic for any future
connector using the same API. `CALL` procedures deliberately left
unmodeled pending per-procedure classification (closed in later
sub-phases below). Full findings, ledgers, and mutation-testing
breakdown: docs/connectors/iceberg.md.

#### Sub-phase: Iceberg's own schema-evolution row closed, generalizing
#### the Delta generated-columns fix (done)

Follow-up on Iceberg's one remaining ❓ feature-surface row. The predicted
bug didn't exist; the real one was the opposite direction — a narrower
append accepted under `write.spark.accept-any-schema` wrongly rejected a
contract-satisfying write. Generalized Delta's Delta-specific reflective
generated-columns fix into a connector-agnostic
`outputSchemaWithTargetOnlyFields`, since both were the same underlying
situation (a target field the query doesn't supply) under two different
mechanisms. Also includes a mutation-testing wall-clock investigation
that tried two real Spark-config levers and found neither was the actual
bottleneck (genuine per-commit table I/O is). Full detail:
docs/connectors/iceberg.md.

#### Sub-phase: Iceberg's last two ❓ feature-surface rows closed —
#### deletion vectors, identity/generated columns (done)

Closed with real probes and permanent tests, zero production code
changes — both were genuine questions with genuine answers. Deletion
vectors (Iceberg's V3 merge-on-read spec) still produce a plain
`ReplaceData` node, already matched. Identity/generated columns have no
Spark-SQL-reachable equivalent in this Iceberg integration at all
(rejected outright by Spark's own analyzer). Both of Iceberg's
feature-surface ledger rows now closed. Full detail:
docs/connectors/iceberg.md.

#### Sub-phase: Iceberg CALL procedure classification — 10 of 20
#### procedures reclassified from wrongly-rejected to correctly-allowed
#### (done)

Closed the one remaining Iceberg operation-surface row
(`🚫 Fails closed, deliberately left unmodeled`). Enumerated all 20 real
procedure classes from the jar directly; 10 reclassified safe
(compaction/GC/stats/read-only, the same category as Delta's `OPTIMIZE`/
`VACUUM`), 10 stay deliberately unmodeled (change what's "current," or
add/reformat row content). Found and closed a real mutation-testing
coverage gap (the reflection fallback had zero coverage) and a real,
pre-existing CI failure unrelated to this pass's own code (Iceberg's jar
can't load under the JDK 11 CI leg — fixed by excluding the dependency
under JDK <17). Full detail: docs/connectors/iceberg.md.

#### Sub-phase: CI mutation-testing wall-clock cut via two real levers (done)

Found while the user watched CI's mutation-testing job run 35-40+
minutes on the CALL-classification PR - a different question from the
earlier *local* `sbt test` speed investigation (session reuse, shuffle
partitions, codegen), which found no real lever there.

- [x] **`--concurrency` works as an explicit CLI flag** (confirmed via
      the "Creating N test-runners" log line changing from 2 to 4), even
      though the equivalent `stryker4s.conf`/`build.sbt` settings don't
      take effect with this plugin version - the same category of quirk
      already documented for `--mutate`/`--thresholds`. Added to every
      `sbt stryker` invocation in CI.
- [x] **Split the single `mutation-testing` CI job into two parallel
      jobs** (`mutation-testing-ir`, `mutation-testing-spark-adapter`):
      independent modules, independent test suites, no reason to
      serialize them on one runner. Cuts wall-clock from
      `ir_time + spark_adapter_time` to roughly
      `max(ir_time, spark_adapter_time)`. `ir` has zero Spark dependency
      (confirmed via `ir/build.sbt`), so its job also drops the entire
      Spark cache/download/configure sequence `spark-adapter`'s job still
      needs. Updated `summary`'s `needs:` list and result-check condition
      to the two new job names.
- [x] **Honestly scoped what these levers don't fix**: `spark-adapter`'s
      whole-module run (~30-40 min) is still the real cost - genuine work
      (the full suite once per mutant against real Delta/Iceberg-backed
      Spark sessions), not overhead. Also corrected a stale
      ARCHITECTURE.md estimate (`~1-5 min`) that never matched the real
      observed time, unrelated to today's split.

#### Sub-phase: Shard `spark-adapter`'s whole-module mutation run (done)

Closed the gap the sub-phase above left open on purpose: `mutation-
testing-spark-adapter`'s own whole-module run, not the `ir`/`spark-
adapter` split, was still the real ~30-40 min bottleneck and the thing
most painful to recover when a transient failure hit partway through.

- [x] **Split `mutation-testing-spark-adapter` into a 4-way matrix job**,
      each leg's `sbt stryker --mutate` scoped to a fixed subset of the
      module's 17 source files, hand-balanced by line count (not file
      count - files range 50 to 1100+ lines) into ~1300-line groups.
      Doesn't reduce the underlying work (Stryker4s still reruns the full
      suite once per mutant) - parallelizes it across four runners
      instead of one, with `fail-fast: false` so one shard's failure
      doesn't cancel the other three.
- [x] **Kept the module-level 70% gate intact without an aggregation
      step**: build.sbt's `strykerThresholdsBreak` already applies
      unmodified to each shard's `--mutate`-scoped run, and because
      Stryker4s's score is a mutant-count-weighted average, every shard
      independently clearing 70% is sufficient for the whole module
      clearing 70% - actually a bit stricter, since it also catches a
      single shard dipping locally even if others would have pulled a
      combined average back up.
- [x] **Pulled the changed-files incremental check into its own parallel
      job** (`mutation-testing-spark-adapter-incremental`): it was never
      the source of the wall-clock cost (already scoped to just what a PR
      touched), so it no longer waits in line behind a shard it happened
      to be bolted onto.
- [x] **Added `mutation-shard-drift-check`**: parses the workflow's own
      `mutation-testing-spark-adapter` matrix (same regex-isolate-the-
      job-block approach as `version-matrix-drift-check`) and fails CI if
      any real `spark-adapter/src/main/scala` file is claimed by zero
      shards (silently unmutated - the actual risk a hand-written
      per-file list introduces) or more than one (duplicated, wasted
      work).

#### Sub-phase: Verify `rollback_to_snapshot` against a contract — pilot,
#### with a mid-course design correction (done)

Piloted real contract verification for one of the 10 state-changing CALL
procedures left fail-closed above. The original design (checking the
rolled-back-to snapshot's own historical schema) was proven wrong by a
real end-to-end test, not just buggy — corroborated against Iceberg's own
open issue tracker (apache/iceberg#15165): rollback moves which
snapshot's data is current but never reverts the schema. Corrected to
check the table's *current* schema plus location as a scoping gate
instead. Full detail: docs/connectors/iceberg.md.

#### Sub-phase: Extend state-changing CALL verification to the 5
#### procedures sharing `rollback_to_snapshot`'s shape (done)

Investigated each procedure's real argument shape via `javap` and a live
probe before generalizing rather than assuming — most share
`rollback_to_snapshot`'s 2-arg shape, `set_current_snapshot` and
`fast_forward` declare 3. Generalized the pilot's single hardcoded
procedure-class check into a `Map[String, String]` rather than branching
per procedure; extraction/verification/wiring stayed unchanged. Full
detail: docs/connectors/iceberg.md.

#### Sub-phase: Verify the remaining 4 harder CALL procedures —
#### `add_files`, `migrate`, `snapshot`, `rewrite_table_path` (done)

Closed the last operation-surface gap in Iceberg's CALL coverage. Real
investigation found the original scoping assumption (all 4 need harder
argument-schema parsing) wrong for 3 of 4: `add_files`/`migrate` fit the
existing mechanism unchanged; `rewrite_table_path` needed no
verification at all and joined the safe list instead. `snapshot` is
genuinely different — it creates a new table from a different source
table — and needed real new catalog-identifier resolution. All 20
Iceberg CALL procedures now have a permanent, evidenced disposition.
Full detail: docs/connectors/iceberg.md.

#### Sub-phase: Parquet connector support (done)

Third connector onboarded — a different shape than Delta/Iceberg, since
Parquet is Spark's own built-in `FileFormat`: nothing added to
`build.sbt`. Found and fixed a real bug affecting every plain-`FileFormat`
streaming sink (Parquet, CSV, JSON, ORC, text): `FileStreamSink.path` is
a private field with no public accessor, so every such streaming write
fell through to an unreachable `toString` location, unconditionally
failing enforcement — caught by a mutation-testing "equivalent mutant"
signal prompting re-investigation of an initially-wrong first fix.
Confirmed several operations (time travel, row-level DML, DSv2-catalog
writes onto an existing table) are rejected by Spark itself for plain
Parquet — the first connector where 🚫 rows are genuinely N/A rather than
future work. Full findings and both ledgers: docs/connectors/parquet.md.

#### Sub-phase: Parquet's last two ❓ feature-surface rows closed —
#### rebase mode, storage optimizations (done)

Same-day follow-up. Both closed with real probes and permanent tests,
zero production code changes: legacy timestamp/date rebase mode never
affects a field's declared type or nullability; writer-side storage
optimizations (bloom filters, dictionary encoding) are resolved entirely
below the `LogicalPlan` level this adapter translates at. Both of
Parquet's coverage ledgers now fully closed. Full detail:
docs/connectors/parquet.md.

#### Sub-phase: CSV connector support (done)

Fourth connector onboarded — same shape as Parquet's (Spark's own
built-in `FileFormat`, nothing added to `build.sbt`). Confirmed CSV's
operation surface routes through the exact same generic mechanisms
Parquet's pass proved out, with zero bugs and zero `src/main/scala`
changes — a pure confirmatory audit. The real substance was the feature
surface: six CSV-specific behaviors (schema-inference default to
`StringType`, header handling, malformed-record modes, the corrupt-record
column, always-nullable read-back, custom date parsing) confirmed with
real probes and codified into permanent tests. Full findings and both
ledgers: docs/connectors/csv.md.

#### Sub-phase: Hive connector support (done)

Fifth connector onboarded, against a real Hive-enabled session (embedded
Derby metastore, no external Hive install). Unlike Parquet/CSV's
confirmatory passes, found the operation surface genuinely under-covered:
`HiveTableRelation` reads had no translation case at all (not just an
imprecise location — never counted as a read), fixed with zero new
dependency. A reflective jar scan found three genuinely new write
commands, one (`InsertIntoHiveDirCommand`) findable only by the scan, not
by exercising the standard operation-surface checklist. Found and fixed
a static-partition `INSERT` false-rejection bug (a third, independent
instance of the "target-only field" pattern). Left one real gap open,
not fixed, with a standing regression test proving it: a path-less new
Hive table's two nested write commands disagree on location. Full
findings and both ledgers: docs/connectors/hive.md.

**Addendum: external tables (done).** A follow-up pass investigated
`EXTERNAL` Hive tables specifically (raw-SQL `CREATE EXTERNAL TABLE ...
LOCATION` and `.saveAsTable()` via `.option("path", ...)`), on top of
Parquet, Delta, and Hive's own SerDe formats — the original pass only
ever exercised managed tables at the default warehouse path. Found no
translation or enforcement gap: every write shape an external table
produces was already a recognized `WriteCommandSupport` case, so
notification publishing is correct for the same reason (confirmed with
real captured `ContractValidationEvent`/`WriteEvent` JSON, not asserted).
Narrowed the existing CTAS/overwrite location-resolution limitation above
(it doesn't apply to a new *external* table via Hive's own
`.saveAsTable()` — only the managed case); separately reconfirmed, under
Hive's own catalog for the first time, the already-known DSv2
`CreateTableAsSelect`/`StagedTable` limitation `docs/connectors/delta.md`
documents (a new table's location is the qualified identifier regardless
of any path option — genuinely unrelated to being external). Also
confirmed a deliberate, accepted false rejection: `DROP TABLE` on an
EXTERNAL table is rejected even though the underlying data survives,
since the fail-closed policy can't distinguish table type from a bare
class name. Ten new tests; `HiveConnectorSpec`: 36 total. Full findings:
docs/connectors/hive.md's "External tables" section.

**Addendum: mandatory catalog registration (done).** A real, org-level
gap surfaced by the external-tables pass above: nothing in the contract
format could *require* a dataset be registered in a catalog at all — a
bare-path write with a perfectly correct schema passed cleanly, with no
way to express "every job's output needs a real catalog entry so
downstream tools can discover it." Closed across all four engine
modules: `contract.CatalogRequirement`/`Dataset.catalog` (opt-in per
dataset, structured technology/catalogName/location/namespace/table
fields, orthogonal to `format`/`saveMode`); `ir.CatalogIdentity` on
`Read`/`Write` (the observed counterpart, folded into `fingerprint`'s
overall hash the same way format/saveMode already are);
`spark-adapter` extraction of real catalog identity for every write/read
shape (closing two found-along-the-way gaps: `ReplaceTableAsSelect`/
`CreateTableAsSelect` and `deleteFromTable` never threaded already-
available catalog info into `WriteCommandInfo`);
`StructuralVerifier`'s `MissingOutputCatalogRegistration`/
`OutputCatalogMismatch` checks (and input-side mirrors); and a real
`catalog` field on the published `WriteEvent`. Proven against a real
Hive metastore, not assumed: a bare `.parquet(path)` write that used to
pass cleanly is now rejected when a contract requires catalog
registration, and a write through the *wrong* Hive metastore is rejected
too (`location` is the metastore's real network address, read from the
active session, not a Spark-local alias). A real bug was found and fixed
along the way: the mismatch check originally compared a declared
`location` unconditionally, which would have made declaring
`catalog.location` against any DSv2 (Delta/Iceberg/JDBC) output
permanently unsatisfiable, since those connectors report no location at
all — caught by a real Delta enforcement test, not inspection; fixed to
treat an unknown actual sub-field as "not comparable," the same
both-sides-known convention `format`/`saveMode` already use. `contract`
and `ir` each took a MiMa-tracked MINOR bump (0.3.0 → 0.4.0) for the new
case class fields; `spark-adapter` took its own (0.3.0 → 0.4.0) for
`WriteEvent`'s new field. Seven new `HiveConnectorSpec` tests (43
total), plus `StructuralVerifierSpec`/`NotificationJsonSpec` unit
coverage. Full findings and the real captured mismatch JSON:
docs/connectors/hive.md's "Catalog registration checks" section; user
guide: docs-site's [Require Catalog
Registration](docs-site/src/content/docs/guides/requiring-catalog-registration.mdx).

**Addendum: closing three pre-existing gaps surfaced by the catalog
registration work above (done).** Three follow-ups, none scoped to
catalog registration itself but all surfaced while working on it:

1. **`ContractCompatibility` now compares `format`/`saveMode`/`catalog`.**
   Previously a documented, unaddressed gap (`docs/CONTRACT_MODEL.md`'s
   own "Known gap, not a deliberate design choice" note): a contract that
   changed only its declared format, save mode, or catalog requirement
   produced zero `CompatibilityChange` entries and was silently invisible
   to `verifyVersionBump`. Closed with the same asymmetric philosophy the
   schema diff already uses: newly declaring a constraint (or changing
   its value) is BREAKING (an existing producer can now fail validation
   it didn't fail before); removing one only loosens what's checked, so
   it's not flagged — the same treatment a field going from required to
   optional already gets. `catalog.required: false` is its own third
   state (informational only, gates nothing per `ContractValidator`'s own
   warning), never counted as a requirement change either way. 11 new
   `ContractCompatibilityTest` cases; `mimaReportBinaryIssues` clean (only
   new `private` methods).
2. **Delta registered via a Hive-backed `spark_catalog` gets the same
   "wrong metastore" protection Hive tables already had.** The DSv2
   `catalog.location` limitation documented above turned out to be
   narrower than first described: confirmed empirically (not assumed)
   that Delta's own `DeltaCatalog`, installed as `spark.sql.catalog.
   spark_catalog` the way essentially every real deployment configures
   it, registers a Delta table as an ordinary `CatalogTable` in whichever
   catalog `spark.sql.catalogImplementation` names — the same mechanism
   Parquet uses, not a separate metadata service the way Iceberg's own
   catalog implementations are. `CatalogIdentitySupport.fromV2` now
   resolves a real Hive metastore `location` for exactly this case (once
   the table already exists — a brand-new `CreateTableAsSelect`/
   `ReplaceTableAsSelect` still can't, the same "physical location
   untrusted before commit" limitation `StagedTable` handling already
   has), while staying `None` for Iceberg (whose "Hive" catalog flavor
   talks to the metastore through its own thrift client, confirmed to
   bypass `spark.sessionState.catalog` entirely — not given the same
   treatment without equivalent proof). Three `HiveConnectorSpec` tests
   replace the old blanket "Delta location is never checked" test:
   first-write-can't-check, PASS against the real metastore location, and
   FAIL against a wrong one — mirroring Hive's own pair exactly.
3. **`.saveAsTable()` and its literal SQL equivalent proven to resolve
   identical catalog identity and validate identically.** A prior
   comparison test in this file explicitly noted it was NOT testing this
   pairing (calling `.saveAsTable()` vs. "write-then-register" "the more
   realistic" one) — leaving the more direct question unanswered. Four
   new `PARITY` tests build twin tables via each path (`.saveAsTable()`
   vs. `CREATE TABLE ... AS SELECT` for a new table; `.saveAsTable()`
   append vs. `INSERT INTO ... SELECT` for an existing one, both for
   Parquet and Delta) and assert directly on the resolved
   `ir.CatalogIdentity` plus a shared "wrong technology" contract
   rejecting both the same way. Confirmed along the way, not assumed: both
   paths emit two nested `WriteEvent`s per call (one before the catalog
   registration lands, one after) — `awaitWriteTo`'s plain location filter
   can race and catch either one, so these tests filter specifically for
   `_.catalog.isDefined`, the same disambiguation technique this file's
   own multi-nested-write tests already use elsewhere.

Also fixed in the same pass: `CLAUDE.md`'s own text describing
`fingerprint` as "not yet wired into CI" was stale — the mutation-testing
and `api-compatibility` wiring documented as `[x]` done in this file's own
fingerprinting sub-phase had already landed; only Maven Central publishing
(the `[ ]` item just above) is still genuinely open. Updated to stop
describing a closed gap as open.

#### Sub-phase: Avro connector support (done)

Sixth connector onboarded. `spark-avro` added as the first real
`% "test"` dependency since Delta/Iceberg/Hive (unlike Parquet/CSV, Avro
isn't bundled into `spark-sql`). A reflective jar scan found zero
`Command`-shaped classes — the whole operation surface routes through
existing generic mechanisms. Found and fixed a real, general
(not Avro-specific) `WriteCommandSupport` bug: path-less new-table
creates computed two disagreeing locations, benefiting every V1-format
connector. Also surfaced a real `contract`/`ir` type-vocabulary gap (no
parametrized decimal type) via Avro's decimal logical type — deliberately
left unfixed as out of scope for a spark-adapter connector pass,
documented with a next step. Full findings and both ledgers:
docs/connectors/avro.md.

#### Sub-phase: ClickHouse connector support (done, with real remaining
#### ❓ rows)

Seventh connector onboarded. Originally scoped as BigQuery; redirected to
ClickHouse at Phase 0 since BigQuery has no local/offline testing mode.
Built a novel test-infrastructure mechanism — a real standalone
`clickhouse` server binary launched as a subprocess, since Docker
couldn't run in the onboarding sandbox — Linux fully verified, macOS
provisioned but not runtime-verified, Windows excluded (no native
server). Fixed a JDK 21/Arrow 12.0.1 incompatibility (general beyond
ClickHouse) via a test-scope dependency override. Added one genuinely
new, connector-agnostic write case (`DeleteFromTable`, via Spark's
`SupportsDelete` mechanism). Found and documented a real read/write
location-format asymmetry as a next step rather than a bug to fix this
pass. Unlike every prior connector, left real ❓ rows honestly recorded
(streaming read, existing-table `.saveAsTable()`, maintenance operations,
richer type system) given ClickHouse's substantially larger surface. Full
findings and both ledgers: docs/connectors/clickhouse.md.

#### Sub-phase: ClickHouse's 4 remaining ❓ operation-surface rows closed (done)

Follow-up pass closing streaming read, existing-table `.saveAsTable()`,
maintenance operations, and the richer type system — zero
`spark-adapter/src/main/scala` changes, every finding a confirmed-
transparent behavior or a confirmed permanent connector limitation.
Streaming read and maintenance operations (`OPTIMIZE`/`ALTER TABLE ...
DELETE`/`VACUUM`) both confirmed genuinely unreachable through Spark SQL
with this connector — the latter fails at Spark's own parser, since the
connector installs no SQL extension for them, unlike Delta's. Existing-
table `.saveAsTable()` confirmed to produce the already-covered
`AppendData` shape. Type system split into three real findings:
`Array`/`Map`/`Struct` fully transparent (round-trip write/read/contract
verification all pass); `LowCardinality` confirmed transparent on read
and confirmed not requestable from Spark on write (verified against the
connector's own decompiled `SchemaUtils` class and the real server's
`system.columns`, not assumed); `Nested` — Spark's `ARRAY<STRUCT<...>>`
produces `Array(Tuple(...))`, a distinct type from ClickHouse's own
`Nested`, a real distinction worth documenting rather than a bug. A
bonus finding, deliberately left unfixed as out of scope for a connector
pass: a contract missing `outputs:` crashes `StructuralVerifier` with an
unguarded `NoSuchElementException` instead of failing cleanly —
root-caused to `ContractEnforcementRule`'s runtime path never calling
the `ContractValidator.validate` check that already exists and would
catch it, pinned with a permanent test in `StructuralVerifierSpec`
rather than left as conversation history. Operation-surface ledger now
fully closed (no ❓ rows remaining); feature surface has three remaining,
honestly-scoped ❓ rows (compression/`PARTITION BY`/replicated engines/
materialized views, TTL-driven expiry, whether reading a genuinely
pre-existing `Nested` column round-trips). `ClickHouseConnectorSpec`: 21
tests (up from 15), full `spark-adapter` suite 234/234 passing,
`mimaReportBinaryIssues` clean, `./dev/build`/`./dev/test` pass against
real `spark-submit`. Full findings and both ledgers:
docs/connectors/clickhouse.md.

#### Sub-phase: fixed the bonus contract-validation finding; closed ClickHouse's last 3 feature-surface ❓ rows (done)

Two follow-ups to the sub-phase above. **Fixed, not left pinned**: a
contract missing `outputs:` now fails cleanly instead of crashing
`StructuralVerifier` with an unguarded `NoSuchElementException` —
`ContractEnforcementRule.verifyOrThrow` now calls
`ContractValidator.validate` before checking a write or state-changing
`CALL`, throwing a clean `ContractViolationException` (new
`ViolationType.InvalidContract`) instead. Scoped to just the two
branches that actually consult the contract, not the top of the method:
`verifyOrThrow` runs for every plan `injectCheckRule` sees, not just
writes, so an unconditional guard broke ordinary reads/transformations
the moment an invalid contract was merely active — caught by a real test
failure before landing, not assumed safe. Mutation-tested scoped to both
changed files: 100% (45/45 non-excluded mutants killed).

**Closed ClickHouse's last 3 ❓ feature-surface rows**, zero further
`src/main/scala` changes: `PARTITION BY` confirmed real via Spark's
native `PARTITIONED BY` clause (not a `TBLPROPERTIES` key), with
`primary_key`/`sample_by` found and confirmed working the same way, both
decompiled directly from `ClickHouseCatalog` rather than guessed.
Replicated engines confirmed genuinely supported by the connector (a
dedicated `ReplicatedMergeTreeEngineSpec` class exists in its jar) but
not verifiable end to end in this single-node standalone-binary test
environment (`NO_ELEMENTS_IN_CONFIG` — no Keeper/shard-macro config) —
marked environment-limited, not forced into a false ✅ or 🚫. Materialized
views confirmed unreachable through Spark SQL, the same pattern as
maintenance operations. Compression clarified: the connector's
`spark.clickhouse.{read,write}.compression.codec` configs (decompiled
from `ClickHouseSQLConf`) control wire-transfer compression only, never
a column's real storage codec. TTL confirmed inert, the same
"accepted-but-not-applied" pattern as `LowCardinality`. Reading a
genuinely pre-existing `Nested` column (created via raw SQL passthrough)
confirmed to surface as two separate top-level dotted-name `ArrayType`
Spark columns (`"items.name"`/`"items.count"`), not a real nested
struct — ClickHouse's own internal Nested representation passing through
unflattened.

Both operation-surface and feature-surface ledgers are now **fully
closed** — no ❓ rows remaining in either, the only connector so far to
reach that state on both axes. `ClickHouseConnectorSpec`: 28 tests (up
from 21), full `spark-adapter` suite 241/241 passing,
`mimaReportBinaryIssues` clean, `./dev/build`/`./dev/test` pass against
real `spark-submit`. Full findings and both ledgers:
docs/connectors/clickhouse.md.

#### Sub-phase: Interpreting `rules` — first slice, DML rule verification
#### (done)

Closed the first item of the two the "Full semantic DML verification"
scope item below used to require together before either could start:
`rules` was recorded since Phase 1a but never interpreted. Rather than
build the full row-level-DML semantic model (merge condition predicate
logic, which specific rows an UPDATE touches) in one pass, this closes a
concrete, narrower slice: three rule types checked against a real Spark
MERGE/UPDATE/DELETE, chosen because the connector work above (Delta's row-
level DML, "structural verification, the last coverage-ledger row closed"
sub-phase) already left exactly this gap open, named and documented, not
discovered fresh.

- [x] **`contract`: typed rule vocabulary.** `RuleType`
      (`merge_condition`/`forbid_unconditional_delete`/
      `allowed_update_columns`) and `InterpretedRule`, plus
      `ContractRule.interpret: Option[InterpretedRule]` — decodes a raw
      `ContractRule`'s `properties` bag into one of the three shapes when
      well-formed, `None` for an unrecognized type or a known type with
      malformed properties (`ContractValidator` reports the latter as an
      `Error`, so an interpretable rule reaching enforcement is guaranteed
      well-formed). `Contract.rules: List[ContractRule]` itself is
      unchanged — additive, not a redesign.
    - Found and fixed a real bug before it ever shipped, not assumed
      correct: the rule vocabulary's own example (`on: [customer_id]`)
      hits YAML's "Norway problem" — SnakeYAML's default (YAML 1.1)
      resolver treats the bare key `on` as the boolean `true`, so
      `properties.get("on")` silently returned `None` for every contract
      authored with an unquoted `on:` key, confirmed by a real failing
      test. Fixed by using `columns` instead (matching
      `allowed_update_columns`'s own key), not by fighting the resolver.
    - Found and fixed a real MiMa binary-compatibility break, not
      pre-empted by guessing: giving `ContractRule` its first hand-written
      companion object (to hold `interpret`) silently dropped the
      compiler-synthesized `extends AbstractFunction2` — and with it,
      `tupled`/`curried` — that a case class with no user-written
      companion gets automatically. `mimaReportBinaryIssues` caught it
      against the 0.1.0 baseline; fixed by declaring that exact
      `extends AbstractFunction2[...]` explicitly, not a
      `ProblemFilters` exclusion.
    - 7 new tests (`ContractParserTest`/`ContractValidatorTest`, 45 total
      up from 38): a well-formed rule of each of the three types decodes
      correctly; a known type with malformed/missing properties decodes to
      `None` and is a `ContractValidator` `Error`; an unrecognized rule
      type is untouched (still recorded, not flagged).
- [x] **`ir`: `RowMutation`/`DeleteScope`, a wholly new standalone type,
      not a field on `Write`.** Captures exactly what the three rules
      need: a MERGE's `ON` condition as a full `Expr` (so a verifier can
      read the columns it references), whether/how an operation deletes
      rows (`DeleteScope`: `NotApplicable`/`Unconditional`/
      `Conditional(condition)` — a sealed trait, not `Option[Expr]`, since
      "no delete" and "deletes unconditionally" are both real states a
      bare `Option` can't distinguish), and a standalone UPDATE's assigned
      column names. Deliberately not a new field on the existing `Write`
      case class — adding one would change its constructor's arity, a
      binary-incompatible change to an already-published signature;
      `RowMutation` has no such history to break. 4 new tests
      (`RowMutationSpec`, `ir` module 42 total up from 38); 0 Stryker
      mutants generated for the file (pure data — no conditionals to
      mutate — not a coverage gap).
- [x] **`spark-adapter`: `RowMutationSupport` + `RuleVerifier`, wired into
      `ContractEnforcementRule`.** `RowMutationSupport` is a separate,
      parallel extractor over the same Delta
      `UpdateCommand`/`DeleteCommand`/`MergeIntoCommand` classes (plus
      DSv2's `DeleteFromTable`) `WriteCommandSupport` already recognizes —
      not a change to it, mirroring `StateChangingCallSupport`'s existing
      relationship to `WriteCommandSupport`, for the identical MiMa
      reason `RowMutation` itself is standalone. `RuleVerifier` checks the
      three rule types against the extraction; violations are appended to
      `StructuralVerifier`'s inside `ContractEnforcementRule.verifyOrThrow`,
      so a rule violation gets the same abort-before-any-data-is-written
      guarantee and four-part `explain()` treatment every other violation
      type gets.
    - `updatedColumns` detection is grounded in Delta 3.2.0's own source
      (`PreprocessTableUpdate.toCommand`/
      `UpdateExpressionsSupport.generateUpdateExpressions`), not assumed:
      confirmed that an untouched column's `updateExpressions` entry is
      literally Delta's own `target.output` attribute passed through
      unchanged, so comparing each pair via `semanticEquals` is exactly
      "did this column's value expression change."
    - `merge_condition`'s check is a documented structural approximation,
      not full predicate-logic verification: it checks that every
      declared column is *referenced* by the MERGE's `ON` condition, not
      that those are its only columns or that each forms a genuine
      `target.col = source.col` equality pair — enough to catch the real
      bug this rule guards against (a MERGE silently missing a match key)
      without false-rejecting a condition with additional legitimate
      predicate terms. **Superseded** — see "Sub-phase: Predicate-logic
      `merge_condition`" below, which replaces "referenced anywhere" with
      genuine equality-pairing detection.
    - Deliberately does **not** cover Iceberg's (or any DSv2
      `SupportsRowLevelOperations` connector's) MERGE/UPDATE/DELETE —
      `ReplaceData`/`WriteDelta` are Spark's own *rewritten* form of the
      operation, not a shape that still carries a clean condition/
      assigned-columns fact the way Delta's own command classes do;
      recovering those is real, unstarted work, not attempted here.
    - 18 new tests: `RuleVerifierSpec` (12, pure Scala, no Spark session —
      every rule type's inapplicable/PASS/FAIL case, plus an unrecognized/
      malformed rule contributing no violations) and 6 new
      `ContractEnforcementRuleSpec` cases (a real PASS and a real FAIL per
      rule type against a live Delta session — every FAIL case asserts
      the target table's rows are byte-identical before and after the
      aborted attempt, the same discipline every other enforcement test
      in this file uses). Full `spark-adapter` suite (all 7 connectors,
      including a real ClickHouse subprocess server): 259/259 passing, up
      from 241, zero regressions.
    - Mutation testing scoped to the 5 changed/added files
      (`RowMutationSupport.scala`, `RuleVerifier.scala`,
      `StructuralVerifier.scala`, `ContractEnforcementRule.scala`,
      `SparkPlanAdapter.scala`): **94.38%** (of total) / **95.45%** (of
      covered code) — 84/89 non-excluded mutants killed. All 5 survivors
      are the same pre-existing, already-documented `SparkPlanAdapter.scala`
      survivors this repo's mutation-testing history already names (JDBC
      near-equivalence, an unreachable branch under this Spark version,
      the no-metastore-available Hive fallback) — none in any new code
      this sub-phase added.
- [x] `mimaReportBinaryIssues` clean for all three modules (after the
      `ContractRule` fix above); `./dev/build`/`./dev/test`/
      `./dev/regression` all pass against real `spark-submit` — the demo
      pipeline's own `PASSED (invaract_demo_output@1.0.0)`, and the
      regression pack's 2/2 cases, both unaffected by this change.

Deliberately still open, not attempted here: the merge condition's actual
predicate logic (only *referenced* columns are checked, not a genuine
equality pairing) — since closed, see "Sub-phase: Predicate-logic
`merge_condition`" below — which specific rows an UPDATE touches, whether a
DELETE's predicate is trivially satisfiable, Iceberg/DSv2
`SupportsRowLevelOperations` connectors — since closed, see "Sub-phase:
Iceberg DML rule support" below — and any rule vocabulary beyond these
three types (governance, compatibility, richer transformation checks) —
all still tracked below, now with one fewer prerequisite blocking them.

#### Sub-phase: Iceberg DML rule support, and failing closed on an
#### unverifiable rule instead of silently skipping it (done)

Two follow-ups to "Interpreting `rules`" above, both prompted directly by
a user question about what the three DML rules could and couldn't cover
yet: Iceberg was a real, named gap (`RowMutationSupport` covered only
Delta's command classes and DSv2's plain `DeleteFromTable`), and the
existing design had a real silent-failure mode — a contract declaring a
DML rule against an operation this module recognized as a write but
couldn't extract DML-specific facts for would execute with no violation
and no protection, indistinguishable from "the rule doesn't apply here."

- [x] **Real investigation before writing extraction code, not
      assumption.** A throwaway probe (since deleted) against a live
      Iceberg 1.11.0 session, capturing real `ReplaceData`/`WriteDelta`
      plans for MERGE/UPDATE/DELETE under both copy-on-write and
      merge-on-read, plus reading Spark 3.5.1's own
      `RewriteDeleteFromTable`/`RewriteUpdateTable`/`RewriteMergeIntoTable`
      source. Found the original "not a form that carries a clean fact to
      extract" judgment was too pessimistic for two of the three rules:
      `RowLevelWrite.condition` (a real, stable, public field — no
      reflection needed, unlike Delta) is exactly the original predicate
      for both DELETE and MERGE, confirmed against real captured plans,
      not assumed from the doc comments. `RowLevelWrite.operation.command()`
      reliably reports MERGE/UPDATE/DELETE, letting classification stay
      accurate even where extraction isn't (see the fail-closed item
      below). UPDATE's assigned columns *are* extractable for
      copy-on-write's `ReplaceData` (every target column is wrapped
      `If(matchCondition, assignedExpr, originalAttr)`, confirmed via the
      same probe — a column changed iff its `If`'s branches aren't
      semantically equal) but genuinely not for merge-on-read's
      `WriteDelta` (an `Expand`-based rewrite with no equivalent
      per-column pairing) — a real, permanent gap, not a shortcut taken
      to save time.
- [x] **`merge_condition`/`forbid_unconditional_delete`: full Iceberg
      support, both write strategies.** `allowed_update_columns`:
      copy-on-write UPDATE supported; merge-on-read UPDATE deliberately
      unextractable — see the fail-closed item below for what happens
      instead of a silent pass.
- [x] **Fail closed on "recognized as DML, but unverifiable" instead of
      silently skipping the rule.** `RowMutationSupport.classify` now
      returns one of three things, not two: `None` (not row-level DML at
      all — a rule is genuinely inapplicable, the common case), `Extracted(kind,
      mutation)` (the existing path), or `Unverifiable(kind)` — genuinely
      `kind`-shaped DML this module couldn't extract facts for. Two real
      cases reach it: Delta's reflection failing on a hypothetical future
      version-renamed method (already existing, only now distinguished
      from "not a rule this module checks" instead of being silently
      swallowed alongside every other reason `combined` used to return
      `None`), and Iceberg's merge-on-read UPDATE, above. A new
      `RULE_UNVERIFIABLE_DML` violation type gets the same
      abort-before-any-data-is-written treatment as every other
      violation — `ContractEnforcementRule.verifyOrThrow` only raises it
      when `RuleVerifier.appliesTo(rule, kind)` says the active contract
      actually declares a rule relevant to `kind`, so an operation kind a
      contract simply doesn't constrain (e.g. a merge-on-read UPDATE under
      a contract that only declares `forbid_unconditional_delete`) is
      never spuriously rejected — proven by a real test, not just argued.
- [x] 11 new tests: 8 real-Iceberg PASS/FAIL pairs in
      `IcebergConnectorSpec` (`merge_condition`, `forbid_unconditional_delete`,
      `allowed_update_columns` against copy-on-write, plus the
      merge-on-read `RULE_UNVERIFIABLE_DML` case and its no-rule-declared
      counterpart proving no over-rejection) and 3 pure-Scala
      `RuleVerifier.appliesTo` truth-table tests in `RuleVerifierSpec`.
      Full `spark-adapter` suite: 270/270 passing (up from 259), zero
      regressions across all 7 connectors including a real ClickHouse
      subprocess server.
- [x] `mimaReportBinaryIssues` clean; `./dev/build`/`./dev/test`/
      `./dev/regression` all pass against real `spark-submit` (270/270
      spark-adapter tests, demo pipeline PASS, regression pack 2/2).
- [~] Mutation testing scoped to the 4 changed files
      (`RowMutationSupport.scala`, `RuleVerifier.scala`,
      `ContractEnforcementRule.scala`, `StructuralVerifier.scala`; 60
      non-excluded mutants) was started, not completed — stopped partway
      (~20/60 tested, zero survivors up to that point) at an explicit
      user decision to stop re-running the full check per change and
      instead write mutation-resistant tests up front (every PASS/FAIL
      pair above already asserts on both sides of each conditional this
      session's code introduces — kind dispatch, extraction success/
      failure, appliesTo's per-rule-type matrix), per CLAUDE.md's updated
      "Mutation Testing Requirement" section. Not run to a final score;
      recorded here rather than silently presented as a completed check.

#### Sub-phase: Predicate-logic `merge_condition` (done)

Closes the first of the three gaps `RuleVerifier`'s own doc comment and
ROADMAP.md's "Scope (Future)" had named since "Interpreting `rules`":
`merge_condition` checked that every declared column was *referenced*
somewhere in the MERGE's `ON` condition, not that it formed a genuine
equality match — a real false-negative gap, not a hypothetical one.
Prompted directly by a user follow-up ("what's up next on the
roadmap?").

- [x] **Three concrete false negatives the old "referenced anywhere"
      check missed, all closed by requiring genuine equality pairing:**
      a range/inequality check on a declared column (`t.customer_id > 0`)
      referenced it without matching on it; a literal comparison
      (`t.customer_id = 'ACME'`) referenced it while pinning to a
      constant, not the source side; and a declared column's only
      equality living inside an `OR` branch (`t.id = s.id OR t.region =
      s.region`) made the match strictly weaker than the contract
      intended, since only one side needs to hold.
- [x] **`RuleVerifier.equalityPairedColumns(expr)`**: recursively
      flattens top-level `&&` conjuncts (confirmed to be Catalyst's own
      `And.symbol`, `"&&"`, via `SparkPlanAdapter.translateExpr`'s
      `BinaryOperator` case — not the SQL keyword `"AND"`, a real mistake
      an early test draft made and a later read of the actual translator
      caught) and collects every column name appearing as a bare operand
      of a top-level `=`/`<=>` — the null-safe operator accepted
      alongside plain equality. Deliberately does not descend into `||`,
      `NOT`, or `CASE WHEN` — full De Morgan-aware predicate logic
      remains future work, not attempted here — and doesn't distinguish
      target- from source-side qualifiers (two target columns compared to
      each other would still count), a real remaining approximation.
      Cross-named pairings (`t.customer_id = s.cust_id`) are accepted
      either from the target's or the source's declared name, since a
      contract could reasonably be authored against either side's naming.
      An extra, non-equality conjunct beyond the declared columns (a
      partition-pruning predicate, say) is still tolerated, not flagged —
      checking more than required was never the failure this rule guards
      against.
- [x] 13 new/rewritten tests: `RuleVerifierSpec` gained 9 pure-Scala
      `merge_condition` cases (equality pairing PASS, null-safe `<=>`,
      missing pairing FAIL, an extra tolerated conjunct, cross-named
      pairing from either side, a range-only FAIL, a literal-only FAIL,
      an OR-only FAIL, and a nested three-way `AND`); `ContractEnforcementRuleSpec`
      gained 2 real-Delta cases (a range-check-only MERGE aborted with
      `RULE_MERGE_CONDITION_VIOLATION`; a cross-named-column MERGE
      executing normally) — both asserting on the target table's rows
      being byte-identical (FAIL) or correctly updated (PASS), the same
      discipline every enforcement test in this file uses. Full
      `spark-adapter` suite: 279/279 passing, zero regressions across all
      connectors (Delta, Iceberg both write strategies, Hive, Avro,
      ClickHouse via a real subprocess server, Parquet/CSV/JDBC).
- [x] Mutation testing scoped to `RuleVerifier.scala` (the only file this
      change touched): **100%** (15/15 non-excluded mutants killed, 39
      generated total) — written up front per CLAUDE.md's "write
      mutation-resistant tests the first time" guidance, run once to
      confirm rather than iteratively.
- [x] `mimaReportBinaryIssues` clean for `spark-adapter` (baseline
      published from this branch's prior HEAD via `git stash`, not a
      destructive checkout); `./dev/build`/`./dev/test`/`./dev/regression`
      all pass against real `spark-submit` — the demo pipeline's own
      `PASSED (invariant_demo_output@1.0.0)`, and the regression pack's
      2/2 cases, both unaffected by this change (neither uses a MERGE).

Deliberately still open, not attempted here: De Morgan-aware handling of
`NOT`/`CASE WHEN`, distinguishing target- from source-side qualifiers in
an equality pair, which specific rows an UPDATE touches, and whether a
DELETE's predicate is trivially satisfiable — all still tracked below.

#### Sub-phase: De Morgan-/`NOT`-aware `merge_condition` (done)

Closes the first of the two "not attempted here" items the sub-phase
above left open: `equalityPairedColumns` only ever descended into
top-level `AND`, so a condition expressed with `NOT` — including the
double-negated form Spark's own parser always produces for `!=` (Catalyst
has no native "not equal" comparison node; `a != b` arrives as
`Not(EqualTo(a, b))`) — was wrongly treated as establishing no pairing at
all, a real false-positive risk: a `merge_condition` rule could reject a
MERGE that genuinely satisfies it, purely because of how its `ON` clause
happened to be phrased.

- [x] **`RuleVerifier.equalityPairedColumns` rewritten around a
      polarity-carrying `requiredEqualities(expr, negated)`.** `NOT(x)`
      flips polarity and recurses — one rule that resolves any depth of
      nested negation (including Spark's own double-negated `!=`
      representation) back to its un-negated reading, with no separate
      double-negation special case. `AND`/`OR` swap which one "wins"
      under negation, per De Morgan's laws: an asserted-false `AND`
      behaves like an asserted-true `OR` (one side failed, not which, so
      nothing is guaranteed — `Set.empty`), and vice versa. A bare
      `Comparison("!=", ...)` is handled as the mirror image of `"="`/
      `"<=>"` (kept for IR built directly rather than translated from
      Spark, consistent with the IR's engine-independence). `CASE WHEN`
      (`ir.Conditional`) still never establishes a pairing under either
      polarity — deliberately unchanged, since the equality it contains
      only holds on some rows, the same "not a required condition"
      problem the existing `OR` case already guarded against.
- [x] 8 new `RuleVerifierSpec` cases: `NOT(!=)` (the double-negation
      form), `NOT(OR(!=, !=))` (De Morgan over `OR`, both columns paired),
      `NOT(AND(!=, !=))` (De Morgan over `AND` — correctly still fails,
      only one side guaranteed), a directly-negated equality (`NOT(=)`,
      correctly still fails), a triple-negated equality (odd negation
      count must not be mistaken for a match), a `CASE WHEN`-only
      equality (regression-locks the deliberately-unchanged `Set.empty`
      behavior), a De Morgan pairing combined with an ordinary `AND`-ed
      equality, and a bare, un-negated `!=` (the `Comparison("!=", ...)`
      case's own positive-polarity path, added after scoped Stryker
      found it genuinely uncovered — see below). 39 total tests in the
      file, all passing (confirmed via a real `sbt test` run — see
      Verification below).
- [x] 1 new real end-to-end `ContractEnforcementRuleSpec` case, using
      genuine `spark.sql` parsing (not a hand-built IR node) to confirm
      Spark itself produces the doubly-negated shape this fix targets: a
      MERGE with `ON NOT (t.id != s.id)` against a real Delta table now
      executes normally under a `merge_condition: [id]` rule, where it
      would previously have been wrongly aborted. Confirmed against a
      real `local[*]` Spark session, not simulated.
- [x] Doc comments in `RuleVerifier.scala` rewritten to describe the new
      capability; docs/SPARK_ADAPTER.md and
      docs-site/guides/enforcing-dml-rules.mdx updated to match — the
      remaining scope limits are now just `CASE WHEN` and target-/
      source-side qualifier distinction, not De Morgan/`NOT` generally.
- [x] **Verification, per CLAUDE.md's Mutation Testing Requirement.**
      Full `spark-adapter` suite: 433/433 passing (432 pre-existing + 1
      new end-to-end case), zero regressions across every connector this
      module covers. Scoped Stryker mutation testing on
      `RuleVerifier.scala` (the only file this change touched): first run
      scored 95.83% (23/24 non-excluded mutants killed) with one real
      survivor — `Comparison("!=", ...)`'s `if (negated) ...` guard
      mutated to an unconditional `true`, undetected because every
      existing `!=`-using test reached that case already under an odd
      number of `NOT`s (`negated = true`), never at the top level
      (`negated = false`) where a bare `t.id != s.id` must correctly
      establish *no* pairing. Closed by adding exactly that case (the
      8th test above); a second scoped run confirmed **100.0%** (24/24).
      `sbt` itself had to be installed in this session's sandbox (not
      preinstalled), and the initial dependency-publish attempts hit a
      sustained Maven Central rate-limit (429s persisting across many
      minutes and every module, `spark-adapter`'s especially given its
      much larger Spark/Hadoop/Hive/Delta/Iceberg/ClickHouse dependency
      graph) before eventually clearing — the same category of
      sandbox-specific access limitation this document's Docker-Hub note
      (under "Contract regression pack") already establishes precedent
      for; unlike that case, here the retry eventually succeeded and
      produced a real, complete local verification rather than deferring
      entirely to CI.

Still open, per the sub-phase above: distinguishing target- from
source-side qualifiers in an equality pair, which specific rows an
`UPDATE` touches, and whether a `DELETE`'s predicate is trivially
satisfiable — all still tracked below.

#### Sub-phase: Target-/source-side qualifier distinction for `merge_condition` (done)

Closes the second of the two "not attempted here" items the sub-phase
above left open (`CASE WHEN` was investigated too — see below — and found
to already be correct as-is, not a gap). Before this, `equalityPairedColumns`
counted a comparison as establishing a pairing purely by column *name*,
regardless of which side each operand came from — a same-side comparison
like `ON t.customer_id = t.customer_id` (a real, severe copy-paste bug:
this always holds, since it matches every row against itself rather than
target against source) was wrongly accepted as satisfying
`merge_condition: [customer_id]`.

- [x] **`RuleVerifier.isCrossSideMatch(a, b)`.** A MERGE's `ON` clause
      only ever involves exactly two relations — target and source — so
      requiring the two operands' `ColumnRef.qualifier`s to be both known
      and *different* is sufficient to prove they're genuinely on
      opposite sides, without separately determining which qualifier is
      target and which is source (no third relation exists for a third
      distinct qualifier to belong to). Deliberately simpler than the
      initially-considered alternative of reflectively extracting each
      MERGE command's own `target`/`source` `LogicalPlan`s (confirmed via
      `javap` that Delta's `MergeIntoCommand` exposes both as public
      `target()`/`source()` methods, and that Spark's `RowLevelWrite`
      trait — Iceberg's mechanism — only cleanly exposes the target side
      via `originalTable()`) — the qualifier-inequality check needs no
      `ir.RowMutation` field changes, no per-connector extraction code,
      and no MiMa exposure, while covering exactly the same real bug.
      When either operand's qualifier is unknown (a real but rare case —
      MERGE syntax practically always requires target/source columns to
      be qualified once resolved, since an unqualified same-named column
      from either side would itself be an ambiguous reference Spark
      rejects at analysis time), the check stays permissive rather than
      introduce a new false negative for a condition this module can't be
      sure about.
- [x] **`CASE WHEN` investigated, found already correct — not a gap.**
      Re-examined whether a `CASE WHEN` could ever legitimately establish
      an unconditional equality (e.g. a tautological branch condition).
      The existing `Set.empty` fallback for `ir.Conditional` under either
      polarity was already the right behavior — the equality it contains
      only holds on some rows, the same "not a required condition"
      problem the `OR` case already guards against — so no code change
      was needed here; a regression test locks in that this stays
      correct as the surrounding logic evolves.
- [x] 6 new `RuleVerifierSpec` cases: a same-side self-comparison
      (`t.customer_id = t.customer_id`), a same-side comparison between
      two *differently*-named target columns (`t.customer_id = t.region`),
      a same-side comparison under `NOT`/De Morgan (proving the check
      applies after polarity resolution, not before), a genuine
      cross-side match with the existing "t"/"s" qualifiers (regression
      guard against overcorrecting), and a comparison with one operand's
      qualifier unknown (confirms the permissive fallback). 41 total tests
      in the file, all passing.
- [x] 1 new real end-to-end `ContractEnforcementRuleSpec` case, using
      genuine `spark.sql` parsing against a real Delta table: `ON t.id =
      t.id` is now correctly aborted with `RULE_MERGE_CONDITION_VIOLATION`
      (target table rows confirmed byte-identical before/after), where it
      previously would have wrongly executed.
- [x] Doc comments in `RuleVerifier.scala` rewritten; docs/SPARK_ADAPTER.md
      and docs-site/guides/enforcing-dml-rules.mdx updated to match — the
      only remaining documented scope limit for `merge_condition` is now
      `CASE WHEN`.
- [x] **Verification, per CLAUDE.md's Mutation Testing Requirement and
      Critical Requirement.** Full `spark-adapter` suite: 439/439 passing
      (433 pre-existing + 6 new), zero regressions. Scoped Stryker
      mutation testing on `RuleVerifier.scala` (the only file this change
      touched): **100.0%** (28/28 non-excluded mutants killed) on the
      first run — no survivors to chase, per CLAUDE.md's "write
      mutation-resistant tests the first time" guidance. `./dev/build`
      and `./dev/test` both passed against real `spark-submit` (Status:
      PASS, contract verification PASSED) — this change doesn't touch the
      demo harness or any `MERGE`, so, consistent with the sub-phase
      above's own precedent, `./dev/regression` wasn't re-run (its two
      cases don't exercise `merge_condition` either).

#### Scope (Future)

- [ ] Dependency checks beyond dataset-level existence — `StructuralVerifier`
      covers `MISSING_INPUT`/`UNDECLARED_INPUT` already; explicit
      "forbidden" inputs (distinct from merely undeclared) and dependency
      version constraints are not modeled
- [ ] Transformation checks beyond structural (join/aggregation/filter
      semantics against contract expectations)
- [ ] Governance checks (restricted field propagation, storage location, purpose); the first two
      are planned in docs/CROSS_BORDER_POLICY_PLAN.md
- [x] Where a Spark job may run: a contract's `dataLocationPolicy`, defined by the
      organizational policy and judged against an environment file the platform pins
      (`policy.dataLocation`; docs/DATA_LOCATION_POLICY_PLAN.md says what the first
      version leaves out)
- [ ] Compatibility checks (classify a contract change against
      downstream consumers) — note `contract`'s `ContractCompatibility`
      already does this for two contract *versions*; this is the
      separate question of whether a *transformation* respects it
- [ ] Extend `VerificationResult`'s violation vocabulary to the check
      categories above as they're implemented — its `{status, contract,
      violations}` shape (matching the Phase 4 spec) is general enough to
      carry them; only the structural violation types exist today
- [x] Interpreting `rules` from the contract model — a first, narrow
      slice (three DML rule types) done; see the "Interpreting `rules`"
      sub-phase above. Everything beyond those three types (compatibility
      mode, quality expectations, and any richer rule vocabulary the
      other `Scope (Future)` items below would need) is still recorded
      only, not interpreted.
- [ ] **Full semantic DML verification** (row-level `MERGE`/`UPDATE`/
      `DELETE`), continued. Structural verification (target location/
      schema, MERGE's source as an input) and a rule-based slice covering
      both Delta and any DSv2 `SupportsRowLevelOperations` connector
      (Iceberg's mechanism) — merge match columns (now checked via
      genuine equality pairing, not just "referenced somewhere"),
      forbidding an unconditional delete, allowed update columns for
      copy-on-write UPDATE, failing closed rather than silently skipping
      the rule when this module recognizes an operation as DML but can't
      extract what a declared rule needs — are all done; see the "Delta
      Lake operation-surface coverage ledger", "Interpreting `rules`",
      "Iceberg DML rule support", "Predicate-logic `merge_condition`",
      "De Morgan-/`NOT`-aware `merge_condition`", and "Target-/source-side
      qualifier distinction for `merge_condition`" sub-phases above. What's
      still unverified, deliberately:
      - `equalityPairedColumns` recognizes `AND`/`OR`/`NOT`, De Morgan
        equivalences, and target-vs-source-side qualifiers (see the two
        `merge_condition` sub-phases above), but a match expressed inside
        a `CASE WHEN` is never recognized — that equality only holds
        conditionally, on some rows, not as a required part of the match
        (investigated directly — see the "Target-/source-side qualifier
        distinction" sub-phase's own `CASE WHEN` bullet — and confirmed
        this is already correct, not a gap).
      - Which specific rows an `UPDATE` touches, and whether a `DELETE`'s
        predicate (when present) is trivially satisfiable.
      - `allowed_update_columns` against an Iceberg merge-on-read
        UPDATE — genuinely unextractable from `WriteDelta`'s rewritten
        `Expand`-based plan (see "Iceberg DML rule support" above); fails
        closed (`RULE_UNVERIFIABLE_DML`) rather than silently passing,
        but isn't verified.
      A richer rule vocabulary (row-level conditions expressed as actual
      boolean logic against contract-declared fields, not just "which
      columns does it touch") would be needed for the `CASE WHEN` piece
      specifically — not started.

#### Sub-phase: Expression-algebra rework — a small, named vocabulary
for semantic lineage, not one `FunctionCall` bucket (done)

The first stage of Invaract's semantic-lineage capability: hardening the
transformation IR/translator so a Spark plan's real structure (which
source columns contribute to an output, whether it's a pure rename or a
derived computation, what a filter/join condition actually says) is
preserved with enough granularity for a future fingerprint/diff to reason
about *what kind* of expression changed, not just *that* one did.
Deliberately scoped to representation only — no Virtual Data Environment,
IO interception, snapshot persistence, fingerprinting, or diffing, and no
contract-format change.

- [x] **`ir.Expr` split into named categories** where the distinction is
      semantically load-bearing: `Cast`, `Arithmetic`, `Comparison`,
      `BooleanExpr` (`AND`/`OR`/`NOT`), `Conditional` (`CASE WHEN`/`IF`),
      and a new expression-level `Alias` for a rename occurring
      mid-expression (e.g. a struct field's name) — previously silently
      discarded by both the IR and the translator. `Function` remains the
      catch-all for everything else (string/date functions, null checks,
      non-aggregate window functions); `AggregateCall` unchanged.
- [x] **`UDF` as its own node**, never conflated with `Function`: carries
      the UDF's declared name (only when the engine exposes a real,
      non-generic identifier — Spark's own generic `"UDF"` placeholder is
      treated as "no name available"), its argument dependencies, and an
      `engineType` diagnostic (`ScalaUDF`/`PythonUDF`/Hive). Confirmed
      empirically against real Spark sessions that (a) a
      `spark.udf.register`-registered UDF's name genuinely round-trips,
      and (b) Spark's analyzer real-rewrites a UDF call in two ways this
      IR must preserve, not assume away: wrapping it in a null-propagation
      `CASE WHEN` when the UDF's parameter is a non-nullable Scala value
      type, and inserting an implicit argument `Cast` when an argument's
      runtime type doesn't match the UDF's declared parameter type.
- [x] **`ir.Plan` gained `Limit`** (`GlobalLimit`+`LocalLimit` collapse to
      one node, not the previous transparent pass-through) — a row cap is
      part of a transformation's observable semantics.
- [x] **`Unsupported`/`UnsupportedExpr` renamed to `UnknownPlan`/
      `UnknownExpression`**, each gaining a `sourceType` field (the
      front-end's own class name, e.g. Catalyst's `getClass.getSimpleName`
      — a plain string, never an engine type) alongside `description` and
      any still-resolvable `children` — never silently dropping structure
      a translator could still identify even when it couldn't interpret
      the construct as a whole.
- [x] **`ColumnRef` gained an optional `id: Option[Long]`**: a
      translator-assigned, opaque per-attribute identity (Spark's
      `exprId.id`, when a front end has one) that strengthens — never
      replaces — the existing qualifier-based disambiguation a self-join
      already relies on. Inert (`None`) for hand-constructed IR.
- [x] **`SparkPlanAdapter`/`RuleVerifier` rewritten** to produce and
      consume the new node types (`BinaryComparison`/`BinaryArithmetic`/
      `And`/`Or`/`Not`/`CaseWhen`/`If` matched directly instead of one
      generic `BinaryOperator` case; `RuleVerifier.equalityPairedColumns`
      now matches `BooleanExpr("AND", ...)`/`Comparison` instead of
      `FunctionCall("&&", ...)`/`FunctionCall("=", ...)`).
- [x] **A deliberate, documented MAJOR-version MiMa break** for `ir`
      (`mimaBinaryIssueFilters` in `ir/build.sbt`, each line the real
      output of `sbt mimaReportBinaryIssues` against a local
      `publishLocal` of the pre-change module) — see CLAUDE.md's "API
      Compatibility Requirement." `spark-adapter`'s own MiMa passed clean
      with no filters needed: none of the changed types are part of its
      own public surface.
- [x] **`ExpressionTranslationSpec`** (new, 17 tests) plus expanded
      `PlanSpec`/`LineageSpec`/`PlanPrinterSpec` (`ir`) and
      `SparkPlanAdapterSpec`/`RuleVerifierSpec` (`spark-adapter`) coverage
      for every new node type, real literal types, nested/chained
      expressions, multi-column and ambiguous joins (qualifier
      disambiguation verified through `Lineage.trace`, not just the raw
      `Project`), duplicate output names, and repeated column references
      — all against real analyzed Spark plans, structural assertions, not
      snapshots. `spark-adapter`'s full suite: 389 tests, all passing.

#### Dependencies

- Phase 1a completion (contract model)
- Phase 1b completion (transformation IR)
- Spark adapter completion (above)
- Structural verification completion (above)
- Contract-aware Spark execution completion (above)

---

#### Sub-phase: Semantic lineage fingerprinting (done)

The transformation IR (Phase 1b) is precise enough to represent business
logic independently of Spark's plan representation; this sub-phase designs
— but does not yet implement — the next step the architecture always
pointed toward: turning that IR into a deterministic fingerprint so a
future revision of the same transformation can be compared against a prior
one, and a business-logic change (e.g. `amount * 1.20` → `amount * 1.25`)
is detected even when the output schema stays identical.

- [x] **Design document**: [docs/SEMANTIC_LINEAGE_FINGERPRINTING.md](docs/SEMANTIC_LINEAGE_FINGERPRINTING.md)
      — canonicalisation strategy (tagged, length-prefixed node encoding,
      never `toString`), a `TransformationFingerprint` hierarchy
      (overall/input/output/expression/operator levels), which IR fields
      are stable vs. must be excluded or normalised (`ColumnRef.id`
      excluded outright; `Read.alias` replaced by a positional
      scope-substitution table so relabelling a self-join's aliases is
      alpha-renaming, not a semantic change; `Set`-valued `Lineage`
      output canonically sorted since Scala `Set` iteration order isn't
      guaranteed stable), explicit field-ordering rules (preserved where
      order is semantically meaningful — `Join` sides, `Arithmetic`/
      `BooleanExpr` operands, `Conditional` branches — canonically sorted
      only where it provably isn't, e.g. `Aggregate.groupBy`/
      `Window.partitionBy`), literal/type normalisation rules, a
      conservative UDF strategy (identity/args/dependencies hashed;
      `engineType` surfaced but excluded from the hash as
      translator-quirk-prone metadata; never claims to detect an
      implementation change the model doesn't represent), an unknown-node
      strategy (`UnknownPlan`/`UnknownExpression` always visible in the
      canonical form; free-text `description` surfaced but excluded from
      the hash, `sourceType` included), a non-deterministic-expression
      strategy (fingerprints the call's static definition, not a runtime
      value; flags known-non-deterministic names as metadata without
      perturbing the hash), SHA-256 hashing with an explicit
      `fingerprint_version`, and a full testing strategy (determinism,
      per-element meaningful-change coverage, locality, incidental-
      difference invariance, unknown-node and UDF handling,
      property-based canonicalisation invariants). Also specifies (§14)
      how a computed fingerprint surfaces through `spark-adapter`'s
      existing channels once implemented: a new opt-in
      `VerificationOptions.computeFingerprint` flag, a `fingerprints`
      field appended to `VerificationResult` and to
      `ContractValidationEvent`, a printed section in
      `ContractEnforcementRule.explain`'s exception message, and
      pass-through publishing via whatever `NotificationSink` is already
      configured — no new persistence, transport, or comparison logic,
      reusing the two output channels the check rule already has.
- [x] **Implementation**: the `fingerprint` module (depends only on `ir`,
      no Spark dependency), providing `Canonicalizer`/`Encoding`/
      `FingerprintHasher`/`TransformationFingerprinter` exactly as
      specified. 128 tests initially (hand-written + ScalaCheck property
      tests); whole-module Stryker4s mutation score **96.52%**, every
      survivor a documented, already-established-precedent exclusion
      (message-text `StringLiteral`s, one structurally-unreachable
      defensive branch) — see the design doc's "Implementation notes"
      section for the full accounting, including the one real
      underspecification found and fixed while implementing (deep
      passthrough resolution for the per-output `expression` fingerprint,
      needed for the `amount * 1.20 → 1.25` example to actually work
      against a realistic nested-Project plan).
- [x] **Wired into `spark-adapter` per the design's §14**:
      `VerificationOptions.computeFingerprint`, `VerificationResult`/
      `ContractValidationEvent.fingerprints`, `ContractEnforcementRule.
      explain`'s printed section, `NotificationJson`'s field. Verified
      against the real toolchain, not just compiled: `spark-adapter`'s
      full suite (413 tests initially, including 2 new fingerprint-specific
      `ContractEnforcementRuleSpec` cases and a `NotificationJsonSpec`
      case) passes; `sbt-assembly`'s bundling confirmed by inspecting the
      built `invaract-spark-adapter-*.jar` directly.
- [x] **Gap-closing pass on the initial implementation**, after an honest
      self-assessment surfaced four real gaps: (1) zero test coverage of
      `resolveRefDeepT`'s `Union`/ambiguous-`Join` resolution branches —
      closed with dedicated `CanonicalizerSpec` cases; (2) no stack-safety
      testing, a real risk confirmed directly (a plain-recursive
      `Canonicalizer` stack-overflowed at ~700-1700 nested nodes, well
      within a realistic chained-`.withColumn()` plan) — closed by
      trampolining every recursive function in `Canonicalizer.scala` via
      `scala.util.control.TailCalls`, rewriting `CanonicalNode.scala`'s
      `Encoding.writeNode` as an explicit-stack iterative walk, and fixing
      the same root cause in `ir.Lineage`'s own `outputsOf`/`resolveExpr`/
      `resolveInScope` (which `TransformationFingerprinter.fingerprint`
      calls into via `Lineage.trace`), regression-tested at 50,000 levels
      of depth in a new `StackSafetySpec`; (3) narrow property-based test
      generators (`genExpr`/`genPlan` covering only a handful of node
      kinds) — expanded to cover every `Expr`/`Plan` kind; (4) `ir.
      RowMutation` (MERGE/UPDATE/DELETE facts) invisible to fingerprinting
      entirely, since `spark-adapter`'s `WriteCommandSupport` extracts a
      MERGE's `ON` condition/DELETE predicate separately from `ir.Plan` —
      closed via `Canonicalizer.canonicalizeRowMutation`, a new optional
      `rowMutation` parameter on `TransformationFingerprinter.fingerprint`
      (byte-identical `overall` when absent), and `ContractEnforcementRule`
      reusing its existing `RowMutationSupport.classify(plan)` call for
      both rule verification and fingerprinting, proven end to end with a
      real Delta `MERGE INTO` whose `ON` condition alone changes the
      published fingerprint. `fingerprint`'s suite grew to 153 tests (whole-
      module Stryker **96.27%**, same accepted survivor categories plus one
      new documented equivalent mutant in the stack-safety fix); `ir`'s 70
      tests and `spark-adapter`'s full suite (414 tests) both still pass.
- [x] **The code level: what a function's body does** (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md
      section 18). `ir.UDF` gained `code`, an identity of the function's code the adapter
      computes when a fingerprint is asked for; `TransformationFingerprint.code` is `logic`
      with each function's identity folded in, and `OutputFingerprint.code` is `combined`
      with the identities of the functions that column calls, so an edit inside a UDF's body
      with nothing else changed - invisible before - moves `code` while every existing
      fingerprint stays (no version bump). spark-adapter identifies Scala/Java/Hive UDFs and
      typed Dataset functions by their bytecode (`CodeIdentity`: debug information and
      compiler-numbered names left out, the application's own calls followed, captured data
      by value, other captured objects by their class) and Python UDFs and pandas functions
      by the structure of cloudpickle's pickle (`PythonPickles`: file paths, line numbers,
      qualified names and tracking ids left out). What cannot be identified is listed
      (`unidentified`) rather than guessed: Python functions pickled by reference or
      broadcast, functions in a MERGE's `ON` condition, an RDD's code, a JDBC query.
- [ ] Code identities for the functions in a row mutation's conditions (`RowMutationSupport`
      translates them standalone, without identities), and for Beam's steps (the reason Beam
      declares `analysis.fingerprint` unsupported is the same blind spot the code level
      closes for Spark).
- [x] **Per-output/per-column fingerprint hierarchy wired into a
      human-readable change report** (docs/FINGERPRINT_CHANGE_REPORTS.md, built):
      `spark.invaract.fingerprintManifest` publishes the fingerprint's Merkle manifest
      on the validation event (literal policy `numeric` by default, `all` or `hidden`),
      and `dev/fingerprint-diff` compares two runs' events: which columns are computed
      differently, which rows, which functions were edited, which settings and datasets
      changed, with the code before and after, a pure rewrite told apart, and changes an
      Invaract upgrade explains listed apart. `--fail-on` makes it a CI step. docs-site:
      "Find Out What Changed Between Two Runs".
- [ ] Persistence of a fingerprint history and choosing "the last good run"
      automatically (belongs with the registry work), and gating a write on a
      change (docs/FINGERPRINT_CHANGE_REPORTS.md, phase 5) — out of scope so far:
      the comparison reads whatever two runs' events it is pointed at.
- [x] **Every existing CI job that builds `spark-adapter` updated to
      publish `fingerprint` locally first**, since `spark-adapter`'s
      `build.sbt` now resolves it as a real `libraryDependency`: the 5
      mutation-testing/version-matrix jobs' shared "publish contract and
      ir locally" step, `api-compatibility` (a standalone publish step,
      needed unconditionally even after `fingerprint` joined that job's
      own MiMa-checked module list too — see below), `notification-kafka`, and `sbom` (added to its
      per-module `makeBom` loop and artifact-upload path, backed by a new
      `fingerprint/project/sbom.sbt` — confirmed with a real
      `sbt makeBom` run). `dependency-graph.yml` and
      `publish-spark-jars.yml` (the latter had no `publishLocal` step for
      *any* module before this change — a real, pre-existing gap found
      while fixing this, not introduced by it) updated the same way, the
      latter also publishing `fingerprint`'s own standalone jar as a
      release asset. `./dev/build`'s own order was updated too (see
      above), and both are now verified end to end: a real `./dev/build`
      + `./dev/test` run passed, and every touched CI job's own shell
      commands were run locally to confirm they resolve correctly (not
      just read for plausibility).
- [x] **Close `fingerprint`'s CI gaps: whole-module mutation testing and
      MiMa (api-compatibility) wiring.** A `mutation-testing-fingerprint`
      job now runs `sbt stryker` (whole-module, plus the PR-scoped
      incremental 70% check) for `fingerprint`, mirroring
      `mutation-testing-ir` exactly (same zero-Spark-dependency reasoning),
      and is added to `summary`'s `needs:`/failure-check. `fingerprint/
      build.sbt` now sets `mimaPreviousArtifacts` (pointing at its own
      current `0.1.0` coordinate) and `versionScheme`, with a new
      `fingerprint/project/mima.sbt`; `fingerprint` joined
      `api-compatibility`'s own `for module in contract ir spark-adapter`
      MiMa-checked list (now `... spark-adapter fingerprint`). This PR is
      the one that first adds `fingerprint/` to the repository, so — the
      same position `contract`/`ir`/`spark-adapter`'s own introducing PR
      was in — CI's api-compatibility job finds no `base-ref/fingerprint`
      to compare against and skips it gracefully this one time; the check
      runs for real starting with the next PR that touches this module.
      `sbt stryker` for `fingerprint` was previously a manual, not
      CI-enforced, step (see CLAUDE.md's Mutation Testing Requirement) —
      it no longer is.
- [x] `fingerprint` joining `contract`/`ir`/`spark-adapter`'s own Maven
      Central publishing (Sonatype/PGP): `fingerprint/build.sbt` carries the
      same sonatype/pgp settings, `modules.json` marks it `published`, and
      `release.yml` publishes it with the other engine modules
      (spark-adapter's POM depends on it; docs/RELEASING.md).
- [x] **`SparkPlanAdapter` translation-layer fix for colliding self-join
      default aliases (confirmed false negative) — closed.** An unaliased
      DataFrame-API self-join of the same catalog table used to get both
      physical `Read` occurrences the identical default `SubqueryAlias`
      from Spark's own analyzer, which `Canonicalizer.buildScopeInfo` then
      collapsed to one positional id — reading the left vs. right side's
      own column after such a join (via `.toDF(colNames*)`, an ordinary,
      always-reachable positional rename — no special Spark config needed)
      fingerprinted identically despite being genuinely different physical
      columns. Fixed by `SparkPlanAdapter.computeAliasDisambiguation`: one
      pass over the whole plan (`TreeNode.collect`) that groups every
      `SubqueryAlias` occurrence by its default name and assigns each
      occurrence sharing a name a distinct, deterministic `"<name>#<index>"`
      suffix, keyed by `exprId` so `Read.alias` and every referencing
      `ColumnRef.qualifier` agree; a no-op for every already-correct case
      (single occurrence, or an explicitly-aliased self-join). Verified
      against a real Spark session (`ContractEnforcementRuleSpec`'s "an
      unaliased self-join of the same catalog table translates the two
      physical occurrences distinctly" test, plus the full 416-test
      `spark-adapter` suite and `./dev/test`, both passing) and by scoped
      Stryker mutation testing on the touched method per CLAUDE.md's
      Mutation Testing Requirement (two apparent survivors on the
      `countByName(name) > 1` boundary check, both verified by hand to be
      false negatives of that single-file-scoped run's coverage
      detection — manually applying each mutation failed real tests in
      `SparkPlanAdapterSpec`/`ContractEnforcementRuleSpec`) — see
      docs/SEMANTIC_LINEAGE_FINGERPRINTING.md's §11 "Positional alias
      substitution" bullet and its "Gap-closing pass" entry for the full
      mechanism, including a second, initially-suspected repro
      (referencing a side via a `left(...)`/`right(...)` handle with
      Spark's ambiguous-self-join guard disabled) that closer empirical
      checking showed was never actually reachable and was retracted
      rather than shipped as a "known limitation."
- [x] **`SparkPlanAdapter` translation-layer fix for a bare relation leaf's
      empty `ColumnRef.qualifier` (confirmed false negative) — closed.** A
      follow-up audit pass investigating a previously-flagged, unconfirmed
      multi-catalog risk (`AttributeReference.qualifier.lastOption`
      truncating a real multi-part qualifier) found that specific mechanism
      wasn't reachable, but found a broader, real one instead: an
      `AttributeReference` from a relation never wrapped in a
      `SubqueryAlias` — reached via the ordinary
      `spark.read.format(...).load(tableIdentifier)` access pattern, not
      `spark.table(...)` — got a completely empty Spark-assigned
      `.qualifier`, and `computeAliasDisambiguation` only ever covered
      `SubqueryAlias` occurrences. Confirmed against a real dual-catalog
      Iceberg session: joining two distinct physical tables via `.load()`
      and selecting one side's column vs. the other's fingerprinted
      byte-identically (`overall` and every per-output fingerprint) despite
      being genuinely different transformations — and the same root cause
      silently reopened the original self-join bug through this different
      Spark API (two `.load()` calls against the identical table, joined
      unaliased, collided the same way). Fixed by extending
      `computeAliasDisambiguation` with a second pass covering every bare
      relation leaf, grouped by its own physical location (the same
      location its `ir.Read` will independently use) with the identical
      `"<location>#<index>"` suffix-on-collision convention the
      `SubqueryAlias` pass already uses — a no-op for every already-unique
      occurrence. Verified against a real Spark session
      (`MultiCatalogQualifierSpec`'s six tests: the refuted-hypothesis
      check, the `SubqueryAlias`-coverage-shadows-it check, the decisive
      cross-catalog fingerprint-inequality check, the same-catalog
      bare-self-join check, and the byte-for-byte-unaffected-when-unique
      check — three of which fail against the pre-fix code, confirmed by
      reverting the change and rerunning), the full 424-test `spark-adapter`
      suite (one pre-existing test updated: it had asserted the old, buggy
      empty-qualifier behavior for an ordinary bare read as if it were
      correct), and scoped Stryker mutation testing on the touched method
      per CLAUDE.md's Mutation Testing Requirement (83.72% of total/85.71%
      of covered code — one apparent survivor in this fix's own new code,
      verified by hand to be a genuine equivalent mutant, not a real gap)
      — see docs/SEMANTIC_LINEAGE_FINGERPRINTING.md's "Implementation
      notes" for the full mechanism and the resolved "Spark version
      upgrade risk" bullet this closes.
- [x] **Connector-specific location-construction audit: two more
      raw-`LogicalPlan.toString`-embeds-exprId fallbacks found and fixed,
      two related sites investigated and left unfixed — closed.** Prompted
      by the three toString-instability bugs already found on this branch
      (`rand()` seed, self-join alias, `deleteFromTable`'s fallback) all
      sharing one root cause, systematically re-checked every `location =
      ...` construction site in `SparkPlanAdapter.scala`/
      `WriteCommandSupport.scala`. Found and fixed two more real instances:
      `WriteCommandSupport.deltaRowLevelDml`'s fallback for a path-based
      (non-catalog-registered) Delta MERGE/UPDATE/DELETE's target (confirmed
      reachable and unstable against a real Delta session — two separate
      path-based tables produced two different raw `target.toString`
      values purely from `exprId` allocation order) and
      `WriteCommandSupport.insertIntoHiveDir`'s fallback for `INSERT ...
      DIRECTORY` with no resolved storage location (reachability
      unconfirmed — Hive's SQL syntax always supplies a path — but fixed
      defensively on the same principle `deleteFromTable`'s own fallback
      was). Both switched to `.canonicalized.toString`, mirroring
      `deleteFromTable`'s precedent exactly. Regression-tested (real Delta/
      Hive sessions, both confirmed to fail against the pre-fix code) and
      verified against the full 424-test `spark-adapter` suite plus scoped
      Stryker mutation testing on `WriteCommandSupport.scala` per CLAUDE.md's
      Mutation Testing Requirement (76.74% — above the 70% bar; all 10
      survivors verified by hand to be either pre-existing untouched code
      or, for the one survivor on a line this fix touched, a message-text-
      only mutant with no effect on the actual computed location). Two
      further sites sharing the same risk
      class (`WriteCommandSupport.v2CreateOrReplaceLocation`'s fallback for
      an unresolved V2 write target name, `SparkPlanAdapter.locationOf`'s
      final generic `BaseRelation.toString` fallback) were investigated and
      left unfixed — no construction was found that reaches either via
      genuine Spark analysis or any of this module's currently-supported
      connectors, so neither was shipped as a speculative, unverified
      change; both are flagged in docs/SEMANTIC_LINEAGE_FINGERPRINTING.md's
      "Gap-closing pass" for the next connector investigation to check
      directly against a real instance, per this branch's own "retract
      rather than force it" discipline for an unconfirmed hypothesis.

#### Sub-phase: Multi-output contract matching (done)

Closes the gap the "Structural verification" sub-phase above left open on
purpose: a `Contract` declaring more than one output (`outputs: List`) used
to have every write checked against `contract.outputs.head` unconditionally,
regardless of which declared output it actually corresponded to — a
single-output assumption baked into `StructuralVerifier`, not a contract-
format limitation (`ContractParser`/the JSON Schema already accepted an
`outputs:` list of any length).

- [x] **`StructuralVerifier.verify`/`verifyStateChange` now match a plan's
      actual write location against every declared output, not just the
      first.** A new private `matchOutput` helper (shared by both methods,
      so they can't drift into two different notions of "which output does
      this location belong to") finds the declared output whose `location`
      matches, via the same `locationsMatch` normalized-suffix rule used
      everywhere else in this module.
    - Exactly one declared output matches → format/saveMode/catalog/schema
      are all checked against *that* output specifically (proven by a
      dedicated test: a two-output contract where the matched output's
      required field is missing fails, and the *other* declared output's
      own schema is never consulted).
    - No declared output matches → `OUTPUT_LOCATION_MISMATCH`, naming every
      declared output location as a candidate (`expected` is their
      comma-joined list) rather than a single wrong "expected" location — a
      single-output contract reduces to exactly the original message shape,
      confirmed by the pre-existing `OUTPUT_LOCATION_MISMATCH` test passing
      unchanged. No schema check runs, since there's no non-ambiguous output
      left to check it against.
    - The plan produces no write at all → `MISSING_OUTPUT` once per
      declared output, generalizing the single-output contract's original
      one-violation behavior.
    - `verifyStateChange` (state-changing CALLs — see the "Verify
      `rollback_to_snapshot`" sub-phase above) picks up the same matching
      for free: a location matching no declared output is still a clean
      pass (not this contract's concern), exactly as it already was for a
      single-output contract; a location matching one of several declared
      outputs is now scoped and schema-checked against that one instead of
      always `outputs.head`.
- [x] **`ContractValidator` warns (not errors) when two declared outputs
      share the same `location`** — a contract-authoring ambiguity the new
      location-based matching makes real for the first time (`verify`
      picks whichever comes first); previously harmless since only
      `outputs.head` was ever consulted.
- [x] 9 new tests: `StructuralVerifierSpec` (a two-output contract matching
      its second declared output correctly, matching its first, a schema
      violation attributed to the matched output only, a format mismatch
      checked against the matched output's own declared format,
      `OUTPUT_LOCATION_MISMATCH` naming every candidate when none match,
      `MISSING_OUTPUT` once per declared output when the plan writes
      nothing, and `verifyStateChange` scoped correctly across matching-
      first/matching-second/matching-neither) and `ContractValidatorTest`
      (the new duplicate-output-location Warning, and a distinct-locations
      multi-output contract producing none). All pre-existing single-output
      tests pass unchanged — this is a strict generalization, not a
      behavior change for the single-output case.
- [x] **Documentation**: `StructuralVerifier`'s own "Multi-output
      contracts" doc rewritten to describe the matching behavior instead of
      disclaiming it as future work; docs-site's
      [Contract Format](/reference/contract-format/) reference gained a
      "Multiple outputs" subsection under "Location matching" plus the new
      validator-check table row; [Violation Types](/reference/violation-types/)'s
      `MISSING_OUTPUT`/`OUTPUT_LOCATION_MISMATCH` rows reworded to describe
      the per-output/any-candidate behavior instead of implying a single
      declared output.
- [x] Verified per CLAUDE.md's Mutation Testing Requirement and Critical
      Requirement: full `contract` suite (281 tests, including two new
      `ContractValidatorTest` cases) and full `spark-adapter` suite (609
      tests, including the 7 new `StructuralVerifierSpec` multi-output
      cases) both pass. Scoped Stryker mutation testing on
      `StructuralVerifier.scala` alone: **92.75%** (64/69 non-excluded
      mutants killed) — well above the 70% bar. The 5 survivors are all one
      thing: the `contract.outputs.size == 1` branch that picks between the
      single-output-worded and multi-output-worded `message`/`remediation`
      text for `OUTPUT_LOCATION_MISMATCH` (lines 383/389) — `violationType`/
      `expected`/`actual` are identical either way, so this is the same
      "mutant only changes human-readable message text" category
      `strykerExcludedMutations := Seq("StringLiteral")` already
      disclose-excludes elsewhere in this module, left as-is rather than
      chased with brittle exact-message-text tests. `./dev/build` and
      `./dev/test` both pass against real `spark-submit`,
      `demo/output/report.json` reporting `Status: PASS` and
      `contractVerification.status: PASSED` — this change is a strict
      generalization of existing single-output behavior, so the real demo
      pipeline (still single-output) is unaffected by construction,
      confirmed rather than assumed.

#### Sub-phase: Transformation shape rules — required_group_by,
#### forbid_cross_join, required_join_columns, required_filter_columns
#### (done)

The first slice of the "Transformation checks beyond structural" future
item this file's own Phase 1c `Scope (Future)` section named
(join/aggregation/filter semantics against contract expectations) — a
second, independent rule family alongside the three row-level-DML types
(`merge_condition`/`forbid_unconditional_delete`/`allowed_update_columns`),
checked against a transformation's whole `ir.Plan` rather than one
extracted `ir.RowMutation`. The premise: baking a quality expectation
into the contract as a structural, pre-execution check — "this output
must be grouped by X," "no join may be a cartesian product" — makes the
class of bug it guards against (a silently dropped `GROUP BY`, a missing
join condition fanning every row out against every other row) impossible
to ship, rather than something a separate post-execution data-quality
job has to keep rediscovering against real data, run after run.

- [x] **`RuleType`/`InterpretedRule` gained four new members**
      (`RuleType.PlanShapeTypes`, `contract/ContractModel.scala`):
      `required_group_by`/`forbid_cross_join`/`required_join_columns`/
      `required_filter_columns`, decoded by `ContractRule.interpret` the
      same way the three DML types already were. `RuleType.All` is now
      `DmlTypes ++ PlanShapeTypes`; `ContractValidator`'s existing
      malformed-properties check (already generic over `RuleType.All`)
      covers the four new types for free, needing only new `ruleHint`
      entries.
- [x] **`PlanRuleVerifier`** (new,
      `spark-adapter/src/main/scala/com/invaract/sparkadapter/PlanRuleVerifier.scala`) —
      the counterpart to `RuleVerifier` for this family. Walks the whole
      plan (not just its root) collecting every `Aggregate`/`Join`/`Filter`
      node; each rule is satisfied if *any* matching node satisfies it:
      `required_group_by` needs an `Aggregate` whose `groupBy` (resolved to
      column names via `Expr.references`) is a superset of the declared
      columns; `forbid_cross_join` rejects any `Join` with `JoinType.Cross`
      or no condition at all (confirmed empirically that Spark reports a
      condition-less `.join(other)` this way too, not only
      `.crossJoin(other)`); `required_join_columns` reuses the exact same
      equality-pairing logic `merge_condition` uses; `required_filter_columns`
      only requires each declared column be *referenced* by some `Filter`'s
      condition, deliberately weaker than the equality-pairing the other
      two require, since "the plan filters on this column somewhere"
      doesn't presume what the filter should assert.
- [x] **`EqualityConditions`** (new,
      `spark-adapter/src/main/scala/com/invaract/sparkadapter/EqualityConditions.scala`) —
      `equalityPairedColumns`/`requiredEqualities`/`isCrossSideMatch`
      extracted out of `RuleVerifier` (unchanged logic, generalized
      wording only) so `merge_condition` and the new `required_join_columns`
      share one implementation instead of two that could drift apart the
      way this module's own history already shows duplicated logic can.
      `RuleVerifier.checkMergeCondition` now calls it instead of a private
      copy; `RuleVerifier`'s own `appliesTo` (a compile-time exhaustiveness
      guard over every `InterpretedRule`) gained explicit `false` cases for
      the four new plan-shape types — they're never the reason an
      `Unverifiable` DML classification should fail closed.
- [x] **Wired into `ContractEnforcementRule.verifyOrThrow`**: a new
      `planRuleViolations = PlanRuleVerifier.verify(contract.rules,
      translated.plan)` runs unconditionally alongside the existing
      structural/DML-rule checks (not gated on `rowMutationClassification`,
      since these rules apply to any write, DML or not) and folds into the
      same `VerificationResult`/abort path every other violation already
      uses.
- [x] **New violation types**: `RULE_REQUIRED_GROUP_BY_VIOLATION`,
      `RULE_CROSS_JOIN_VIOLATION`, `RULE_REQUIRED_JOIN_COLUMNS_VIOLATION`,
      `RULE_REQUIRED_FILTER_COLUMNS_VIOLATION` (`StructuralVerifier.ViolationType`,
      reused rather than duplicated since violations from every verifier
      share one vocabulary/JSON shape).
- [x] **Tests**: `contract`'s `ContractParserTest`/`ContractValidatorTest`
      gained interpret/malformed-properties coverage for all four new
      types (287 → contract module total, all passing); `spark-adapter`
      gained a new pure-Scala `PlanRuleVerifierSpec` (25 tests, no Spark
      session needed — hand-built `ir.Plan`/`ir.Expr`, mirroring
      `RuleVerifierSpec`'s own style) covering every rule's PASS/FAIL shape,
      nested-node discovery, and any-match-among-several semantics; and 8
      new end-to-end `ContractEnforcementRuleSpec` PASS/FAIL cases proving
      the wiring actually aborts a real Spark write (a `groupBy().agg()`,
      a `.crossJoin()`, an unconditioned `.join()`, a join missing a
      declared match column, a write with no filter on a declared column)
      before any data is written, not merely reported as failed.
- [x] **CI**: both new files added to `.github/workflows/test.yml`'s
      `mutation-testing-spark-adapter` shard lists per CLAUDE.md's
      requirement (`EqualityConditions.scala` → shard-2,
      `PlanRuleVerifier.scala` → shard-3, the two shards tied for
      smallest file count before this change).
- [x] **Documentation**: new docs-site guide
      [Enforce Transformation Shape Rules](docs-site/src/content/docs/guides/enforcing-transformation-rules.mdx)
      (mirroring "Enforce Row-Level DML Rules"' structure); that DML-rules
      guide's own stale "no rule vocabulary exists yet" line for
      join/aggregation/filter shape corrected to point at the new one;
      `reference/contract-format.mdx`'s "Interpreted rules" section and
      `reference/violation-types.md` extended with the new family/types;
      `guides/writing-a-contract.mdx` and `introduction/what-is-this.md`
      updated to mention the second rule family exists; docs/CONTRACT_MODEL.md
      gained a "Plan-shape rules" section mirroring its existing DML-rules
      treatment.
- [x] Verified per CLAUDE.md's Mutation Testing Requirement and Critical
      Requirement: full `contract` suite (287 tests) and full
      `spark-adapter` suite (641 tests) both pass; scoped Stryker mutation
      testing on `PlanRuleVerifier.scala`/`EqualityConditions.scala`
      together: **90.7%** (39/43 non-excluded mutants) after one fix. The
      first pass (88.37%, 38/43) surfaced a real gap: an `Option[Expr]
      .exists`/`.forall` confusion in `checkRequiredJoinColumns` that would
      have let a join with no condition at all vacuously satisfy
      `required_join_columns` (`None.forall(p) == true`, wrongly read as
      "satisfied" instead of `None.exists(p) == false`) — closed with one
      added test (a join with `condition = None` must be rejected, not
      silently passed), confirmed to kill it on rerun. The 4 remaining
      survivors, on both passes, are all confined to
      `checkRequiredGroupBy`'s `message`/`actual` text-selection branches
      (`aggregates.isEmpty`/`groupings.isEmpty`), never `violationType` —
      the same accepted "message-text-only" category `spark-adapter`'s
      `strykerExcludedMutations` already disclose-excludes elsewhere, left
      as-is rather than chased with brittle exact-message-text tests.
      `./dev/build`
      and `./dev/test` both pass against real `spark-submit`,
      `demo/output/report.json` reporting `Status: PASS` and
      `contractVerification.status: PASSED` — the real demo pipeline
      declares no plan-shape rules, so it's unaffected by construction,
      confirmed rather than assumed.

#### Scope (Future), continued

- [ ] A custom-rule-type escape hatch for this family (`PlanRuleVerifier`
      has none yet — `CustomRuleVerifier` is shaped around `RowMutation`,
      not `Plan`, so a plan-shape custom rule type needs its own extension
      trait; not started).
- [ ] Which specific aggregation a `required_group_by` rule refers to when
      a plan has several — satisfied today if *any* of them matches, not
      necessarily the "final"/"outermost" one.
- [ ] A `required_join_columns`/`merge_condition` match expressed inside a
      `CASE WHEN` — same limitation as `merge_condition`'s own, for the
      same reason (the equality only holds conditionally).
- [ ] Dependency version constraints on a contract's declared inputs
      (pinning a minimum/required version of whatever upstream contract or
      table produced an input) — deliberately not attempted: every
      self-contained design considered needs either a registry to consult
      or producer-side metadata-stamping infrastructure that doesn't exist
      yet, a larger, separate design decision than this sub-phase's scope.

#### Sub-phase: Static data-quality contract verification (done)

[docs/STATIC_DATA_QUALITY_VERIFICATION.md](docs/STATIC_DATA_QUALITY_VERIFICATION.md)
extends this same "prove it before execution, not after" principle to a new class of
property: not just plan *shape* (this file's own `required_group_by`/
`forbid_cross_join`/... sub-phase above) but per-column *value-domain* facts — `NOT
NULL`, `= <constant>`, `IN (...)`, a numeric range — statically provable (or
refutable) from input-contract axioms propagated through the transformation's
semantics. The objective throughout: prove a guarantee, never merely predict one — a
false claim of a guarantee is worse than declining to prove one at all, so every
verdict that isn't a real proof (`NotGuaranteed`/`NotStaticallyVerifiable`) stays
honestly distinct from both `Guaranteed` and `Violated`.

- [x] **`ir.Property`/`ir.PropertyAnalysis`** (new,
      `ir/src/main/scala/com/invaract/ir/Property.scala`,
      `PredicateFacts.scala`, `PropertyAnalysis.scala`) — a pure,
      engine-independent trace over `ir.Plan`/`ir.Expr`, structurally
      mirroring `Lineage.trace` (same trampolined `TailCalls` traversal, no
      symbol table, the same `Read`/`Project`/`Aggregate`/`Join`/`Union`
      fall-through). `ColumnPropertyState` carries four provable facts
      (not-null, equals-constant, one-of, numeric range); `PredicateFacts`
      extracts what a `Filter`'s condition proves (AND/OR/NOT
      polarity-aware, mirroring `EqualityConditions`'s own De Morgan
      handling); `PropertyAnalysis.analyze` threads axioms seeded at `Read`
      nodes through the whole plan, narrowing on `Filter`/`Conditional`
      branches and demoting per `JoinType` (`LeftOuter`/`RightOuter`/
      `FullOuter` lose the outer side; `LeftSemi`/`LeftAnti` preserve both).
      Knows nothing about `Contract` - `axioms` is supplied by the caller.
- [x] **`spark-adapter.StaticDataQualityVerifier`** (new,
      `spark-adapter/src/main/scala/com/invaract/sparkadapter/StaticDataQualityVerifier.scala`)
      — the contract-aware glue layer, the same division of labor
      `SensitivityLineage` already establishes for `Lineage`. `buildAxioms`
      resolves a real plan `Read`'s reported scope against
      `contract.inputs` via `StructuralVerifier.collectReads`/
      `locationsMatch` (widened to `private[sparkadapter]` for this reuse)
      *before* seeding an axiom map, never the reverse - the contract's
      declared, portable location never matches Spark's actual reported
      scope directly. `checksFor` turns each output field's `nullable:
      false`/`constraints` into a `DataQualityCheckResult`; range
      Guaranteed/Violated reuses `Property.Range.tighten` (already tested)
      rather than fresh interval-comparison code, plus a strict,
      tie-conservative `escapesBelow`/`escapesAbove` pair for Violated (an
      exact boundary match is `NotGuaranteed`, never a false `Violated`).
- [x] **`contract.FieldConstraint`/`FieldConstraintType`/`InterpretedFieldConstraint`**
      (new, `contract/src/main/scala/com/invaract/contract/ContractModel.scala`)
      — `Field` gained a `constraints: List[FieldConstraint]` (seventh
      constructor parameter). Three interpreted kinds (`equals`/`oneOf`/
      `range`), decoded the same total/safe way `ContractRule.interpret`
      already is. `NOT NULL` needs no entry here - `Field.nullable = false`
      already states it. `ContractParser`/`ContractValidator` gained
      matching parse/malformed-properties/type-mismatch support;
      `contract/schema/invaract-contract.schema.json` gained a
      `fieldConstraint` def (and, found and fixed in the same pass: its
      `rule.type` description had never been updated for the four
      plan-shape rule types this file's own prior sub-phase added).
- [x] **New violation type and four-state verdict**:
      `ViolationType.DataQualityViolation` (`StructuralVerifier.scala`,
      alongside every other violation type), `DataQualityVerdict`
      (`Guaranteed`/`NotGuaranteed`/`Violated`/`NotStaticallyVerifiable`),
      `DataQualityCheckResult`. Only `Violated` ever becomes a real
      `Violation` and blocks the write - the other three verdicts populate
      `VerificationResult.dataQuality` (new field) but never affect
      `passed`, the load-bearing "an absence of proof must never look like
      a failure" principle the whole design turns on.
- [x] **New opt-in flag, wired the established way**:
      `VerificationOptions.staticDataQuality` (fourth flag, MiMa-safe
      trailing default) and `spark.invaract.staticDataQuality` conf key
      (`ContractEnforcementRule.StaticDataQualityConfKey`), the identical
      `resolveVerificationOptions` `||`-overlay mechanism
      `spark.invaract.computeFingerprint` already uses, including the
      org-policy `minVerificationOptions` floor
      (`KnownMinVerificationOptionKeys`/`applyMinVerificationOptions`).
      Off by default: no `dataQuality` entries, no possibility of a
      `DataQualityViolation`, until a caller opts in.
- [x] **Tests**: `contract` gained parser/validator/round-trip coverage for
      all three constraint kinds (296 tests total, all passing); `ir`
      gained `PropertyAnalysisSpec`/`PropertySpec`/`PredicateFactsSpec`
      (171 tests total, all passing) covering every worked example in the
      design doc by name (NOT NULL via filter, constant value, `CASE WHEN`
      one-of, numeric clamp, propagation through passthrough, all seven
      `JoinType`s, the negation-produces-`Violated` setup); `spark-adapter`
      gained a new pure-Scala `StaticDataQualityVerifierSpec` (27 tests -
      axiom seeding via real `Read` scopes, output matching, all four
      verdicts for every constraint kind) and 6 new end-to-end
      `ContractEnforcementRuleSpec` cases against a real Spark session
      (default-off no-op, a `Guaranteed` pass, a proven `Violated` abort,
      a `NotGuaranteed` non-blocking case, and the conf-only attachment
      path) - 667 pre-existing spark-adapter tests plus these 33 new ones,
      all passing.
- [x] **CI**: `StaticDataQualityVerifier.scala` added to
      `.github/workflows/test.yml`'s `mutation-testing-spark-adapter`
      shard-2 (the smallest shard at the time).
- [x] **API compatibility**: two real, deliberate MiMa breaks this
      sub-phase's new fields caused - `Field.constraints` (`contract`
      0.7.0 → 0.8.0) and `VerificationOptions.staticDataQuality`/
      `VerificationResult.dataQuality` (`spark-adapter` 0.5.0 → 0.6.0) -
      each the same "case class gained a field, even a defaulted trailing
      one" break this file's own version-history comments already
      document repeatedly, each caught for real by CI's
      `api-compatibility` job (not merely anticipated) and fixed the
      established way: bump, add the exact `ProblemFilters.exclude[...]`
      MiMa's own output suggested, and update every place that pins the
      bumped module's version as a real dependency coordinate or
      references its jar filename (`runner`/`notification-kafka`
      `build.sbt`, `CLAUDE.md`, `ARCHITECTURE.md`, and every affected
      docs-site guide's `spark-submit --jars` example).
- [x] **Documentation**: new docs-site guide [Verify Static Data
      Quality](docs-site/src/content/docs/guides/verifying-static-data-quality.mdx);
      `reference/contract-format.mdx`/`reference/violation-types.md`/
      `introduction/what-is-this.md`/`guides/writing-a-contract.mdx`
      updated to cover `constraints`/`DATA_QUALITY_VIOLATION`;
      `docs/CONTRACT_MODEL.md` gained a "Static data-quality constraints"
      section and two new validator-check table rows;
      `docs/SPARK_ADAPTER.md` gained a "Static data-quality verification"
      section mirroring "Sensitivity propagation"'s structure.
- [x] Verified per CLAUDE.md's Mutation Testing Requirement and Critical
      Requirement: scoped Stryker on `StaticDataQualityVerifier.scala`
      reached **100%** (24/24 non-excluded mutants) after one real fix
      pass - the first clean run's own concurrent-build contamination (a
      parallel `sbt compile`/`mimaReportBinaryIssues`/`assembly` invocation
      racing the same `target/` directory mid-run) produced a spuriously
      low 70.83% with survivors that didn't hold up on a clean rerun,
      confirming the fix pass's tests were sound rather than papering over
      a real gap. `./dev/build` and `./dev/test` both pass against real
      `spark-submit`, `demo/output/report.json` reporting `Status: PASS`
      and `contractVerification.status: PASSED` - the real demo pipeline
      declares no `constraints`/`staticDataQuality`, so it's unaffected by
      construction, confirmed rather than assumed.

#### Sub-phase: Static data-quality — notification channel visibility (done)

A gap left open by the sub-phase above: `VerificationResult.dataQuality` existed but
was never actually reachable by any caller on a *passing* check —
`ContractEnforcementRule.verifyOrThrow` returns `Unit` on success, so only a `FAILED`
check's thrown `ContractViolationException` ever exposed it (`fingerprints` has the
identical gap, unnoticed until this one was investigated). Closed on the one channel
that does reach every check regardless of outcome.

- [x] **`notification.ContractValidationEvent` gained `dataQuality`**
      (`NotificationEvent.scala`), threaded through from
      `ContractEnforcementRule.publishValidation` — a subscriber now sees every
      `DataQualityCheckResult` (`Guaranteed`/`NotGuaranteed`/`NotStaticallyVerifiable`/
      `Violated` alike) on both a PASSED and a FAILED check.
      `DataQualityCheckResult` gained a `toMap` method (mirroring `Violation.toMap`)
      for `NotificationJson` rendering.
- [x] **API compatibility**: `spark-adapter` `0.6.0` → `0.7.0` (a case class gained a
      trailing constructor field, the same shape of break this file's own
      version-history comments already document repeatedly), caught for real by CI's
      `api-compatibility` job and fixed the established way — every place pinning the
      bumped module's version or referencing its jar filename updated
      (`runner`/`notification-kafka` `build.sbt`, `CLAUDE.md`, `ARCHITECTURE.md`, and
      every affected docs-site guide's `spark-submit --jars`/Maven example).
- [x] **`demo/output/report.json`/web UI**: the FAIL path now surfaces
      `dataQuality` directly from `VerificationResult` (same shape `violations`
      already had). The PASS path is honestly marked `"captured": false` with an
      explanation rather than silently omitted or faked as `[]` — the same
      architectural gap (`verifyOrThrow` returns `Unit` on success) prevents it, and
      fixing that properly would mean giving up `DemoJobHarness`'s deliberate
      zero-code, purely conf-driven install branch for the common case, a real
      tradeoff left for a future pass rather than rushed here. Web UI gained a "Data
      Quality" section (verdict-badge list, or the same hint) under Contract
      Verification.
- [x] **Tests**: `NotificationJsonSpec` gained coverage for both the `Nil` (`[]`) and
      populated `dataQuality` rendering shapes.
- [x] Verified per CLAUDE.md's Mutation Testing Requirement and Critical Requirement:
      scoped Stryker on the four touched files (`ContractEnforcementRule.scala`,
      `StructuralVerifier.scala`, `NotificationEvent.scala`, `NotificationJson.scala`)
      reached **96.33%** (105/109 non-excluded mutants); the 4 survivors are all in
      pre-existing code this change didn't touch (two unrelated `nonEmpty` checks at
      `ContractEnforcementRule.scala:346` and `:855`), zero survivors in the actual
      diff. `spark-adapter`'s full suite passed (675/675). `./dev/build`/`./dev/test`
      both pass against real `spark-submit`; `demo/output/report.json` and
      `demo/output/events.jsonl` confirmed by direct inspection to render exactly as
      designed — the real demo pipeline's `events.jsonl` `CONTRACT_VALIDATION` entry
      shows `"dataQuality": []` (the demo contract still declares no
      `constraints`/`staticDataQuality` — the harness-fixture gap this surfaces is
      flagged as its own follow-up below, not fixed here), and `report.json`'s
      `contractVerification.dataQuality` shows the honest `"captured": false` shape.
      Web UI screenshotted against a real `./dev/report` run, confirming the new
      section renders.
- [x] **Known remaining gaps** (flagged here, both since closed: the nested-field gap by
      "Static data-quality — nested struct field recursion" and the end-to-end gap by
      "Static data-quality — real spark-submit proof via ./dev/regression", below): struct/nested
      `Field.properties` constraints are declarable on the contract model but
      `StaticDataQualityVerifier.verify` only walks `output.schema.fields` at the top
      level — a nested field's `constraints` are silently never checked, no
      `DataQualityCheckResult` produced at all, not even an honest
      `NotStaticallyVerifiable`. No `demo/contracts/*.yaml` fixture declares
      `constraints`/`nullable: false` on any field, so `./dev/test`'s real
      `spark-submit` run has never once exercised static data-quality verification
      end-to-end — only in-JVM `ContractEnforcementRuleSpec` tests have (this is
      §11's own still-open question 2 in
      docs/STATIC_DATA_QUALITY_VERIFICATION.md, confirmed still unresolved).
      `./dev/regression`'s pass/fail pair proves schema-level enforcement only, not a
      DQ-specific `Violated` abort via a real Docker regression run.

#### Sub-phase: Static data-quality — nested struct field recursion (done)

The first of the two gaps the sub-phase above surfaced: `contract.Field` already
supports nesting (`properties: List[Field]`, docs/CONTRACT_MODEL.md), but
`StaticDataQualityVerifier.verify` only walked `output.schema.fields` at the top
level — a nested field's declared `nullable`/`constraints` produced no
`DataQualityCheckResult` at all, not even an honest `NotStaticallyVerifiable`,
silently doing nothing for something the contract model already promised a user
could declare.

- [x] **`checksForField` recursion** (`StaticDataQualityVerifier.scala`): recurses
      into `field.properties` at any depth, reporting every nested field's own
      declared obligation as `NotStaticallyVerifiable` — the same verdict an
      unsupported construct (a UDF, a non-allowlisted function) already gets, since
      `ir.PropertyAnalysis` has no `ir.Expr` node for struct member access
      (`GetStructField`) and genuinely cannot trace into one yet. Never
      `NotGuaranteed` (which would wrongly imply analysis was attempted and simply
      inconclusive) and never silence (indistinguishable from "no constraints
      declared"). A struct field's own top-level `nullable`/`constraints` are
      unaffected, still checked through real `PropertyAnalysis` the same as any
      other column. Reported under the full dotted path (`"address.geo.code"`) at
      any nesting depth.
- [x] **No MiMa impact**: `StaticDataQualityVerifier` is `private[sparkadapter]`,
      not part of the checked public API surface — no version bump needed.
- [x] **Tests**: `StaticDataQualityVerifierSpec` gained 6 cases — a nested NOT NULL
      constraint, a nested value constraint (dotted path), two-level-deep recursion,
      a struct field's own top-level check staying real/unaffected, a struct with no
      constrained fields at all contributing nothing, and only-constrained-siblings
      producing entries (unconstrained ones skipped) — 33/33 passing.
- [x] **Documentation**: docs/STATIC_DATA_QUALITY_VERIFICATION.md gained a new §3.8
      ("Struct/nested fields") and updated §8's MVP scope (in-scope: honest
      `NotStaticallyVerifiable` recognition; explicitly-deferred: actually tracing
      into struct member access, a `GetStructField` IR node/transfer function, a
      genuinely separate slice of work per §9's own reasoning). docs-site's
      [Verify Static Data
      Quality](docs-site/src/content/docs/guides/verifying-static-data-quality.mdx)
      guide gained a matching bullet under "What this doesn't check yet."
- [x] Verified per CLAUDE.md's Mutation Testing Requirement and Critical
      Requirement: scoped Stryker on `StaticDataQualityVerifier.scala` reached
      **100%** (25/25 non-excluded mutants, zero survivors). `spark-adapter`'s full
      suite passed (681/681). `./dev/build`/`./dev/test` both pass against real
      `spark-submit`, `Status: PASS` — the real demo pipeline still declares no
      struct fields, so unaffected by construction, confirmed rather than assumed.
- [x] **Resolved by the sub-phase below**: no `demo/contracts/*.yaml` fixture
      exercised static data quality through a real `spark-submit` run at all, and
      `./dev/regression` had no DQ-specific `Violated`-abort case.

#### Sub-phase: Static data-quality — real spark-submit proof via ./dev/regression (done)

The second of the two gaps the sub-phase above surfaced, closed as one fix rather than
two: investigating where to add the harness-fixture proof revealed that CI never
actually runs `./dev/test` at all — only `./dev/build` then `./dev/regression` (grepped
`.github/workflows/test.yml` directly to confirm; `CLAUDE.md`'s own CI/CD Pipeline
section claimed otherwise and was corrected in the same pass). `./dev/test` is a
local/interactive script no CI job invokes. So the real, CI-gated version of "no fixture
exercises this end-to-end" was entirely inside `./dev/regression` having no
data-quality case at all — the harness-fixture gap and the regression-pack gap were the
same gap once traced to what CI actually runs.

- [x] **Two new cases** (`dev/regression`, now 4 total, not 2): Case 3 (a real `oneOf`
      constraint on `value_tier` the existing `InvaractPlugin` transformation provably
      satisfies via its own `CASE WHEN value > 50 THEN 'high' ELSE 'low' END` —
      `Guaranteed`, write executes) and Case 4 (the same field, a narrower required set
      the same transformation provably violates — `DataQualityViolation`, write
      aborted before any data is written) — the identical PASS/FAIL proof Cases 1/2
      already gave schema-level enforcement, now given to static data-quality
      enforcement too, with zero changes to `InvaractPlugin` itself. Both attach
      `spark.invaract.staticDataQuality=true` purely via `SPARK_SUBMIT_EXTRA_CONF`/
      `--conf` (External Attachability Requirement), and assert the published
      `ContractValidationEvent`'s `dataQuality` verdict directly (`Guaranteed`/
      `Violated` for `value_tier`), not just `report.json`'s status.
- [x] **Two new fixture contracts** (`demo/contracts/invaract_output_data_quality_{pass,fail}.yaml`)
      and **two new notify configs** (`demo/regression-notify-dq-{pass,fail}.properties`),
      mirroring the existing Case 1/2 fixtures' own conventions exactly.
- [x] **No Scala code touched** — this sub-phase is entirely `dev/regression`, YAML/
      properties fixtures, and docs, so CLAUDE.md's Mutation Testing Requirement
      (scoped to `ir`/`spark-adapter`/`fingerprint` source) doesn't apply.
- [x] **Documentation**: docs-site's [Prove Enforcement with the Regression
      Pack](docs-site/src/content/docs/guides/running-the-regression-pack.mdx) guide
      updated from "two cases" to all four, plus a corrected note that the pack runs
      twice in CI (the `test` job's OS/Java matrix, and `docker-regression`'s Docker
      image), not only via Docker. `ARCHITECTURE.md`'s and `CLAUDE.md`'s own stale
      claims (a multi-Spark-version compatibility matrix and API-compatibility
      checking "still outstanding" — both already exist in CI; CI running `./dev/test`
      — it doesn't) corrected in the same pass.
- [x] Verified for real: a full local `./dev/regression` run passed all 4/4 cases,
      including Case 3's `Guaranteed` verdict and Case 4's `DATA_QUALITY_VIOLATION`
      abort, both confirmed directly in the script's own output and the published
      notification events — not merely asserted by the script silently passing.
      `docs-site`'s `npm run build` succeeds.

#### Sub-phase: Coverage gating (done)

The last of the regression-testing guardrails the "Property-based fuzzing of the
Spark adapter" sub-phase's own scoping comment had flagged as future scope,
alongside the two `ARCHITECTURE.md`/`CLAUDE.md` claims this PR's own earlier
fix had already corrected (a multi-Spark-version compatibility matrix and
API-compatibility checking — both, it turned out, already existed). Line/branch
coverage answers a genuinely different question than mutation testing: not
"does this code have tests that would catch a change" but "does this code have
tests exercising it at all" — a module could clear every mutation threshold on
a few thoroughly-tested files while another sits completely untested, and
mutation testing alone would never catch that.

- [x] **`sbt-scoverage`** added to `contract`/`ir`/`spark-adapter`/`fingerprint`
      (`project/coverage.sbt`, each module — the same "one small file per
      concern" convention `mima.sbt`/`stryker4s.sbt` already use).
      `coverageScalacPluginVersion` pins the exact `scalac-scoverage-plugin`
      runtime release confirmed reachable from this environment after several
      others (including sbt-scoverage's own auto-selected default) hit a
      persistent, edge-cached 429 on Maven Central for that one specific
      artifact path while neighboring versions resolved fine — not a real
      incompatibility with this project's Scala version, confirmed by direct
      HTTP checks against several published versions before picking one, not
      assumed.
- [x] **Thresholds measured for real**, via `sbt coverage test coverageReport`
      against each module's actual suite, then pinned a few points below - the
      same "measure first, then pin" discipline `strykerThresholdsBreak`
      already follows, not a guessed round number:
      - `contract`: stmt 89.03% → gate 87, branch 81.22% → gate 79
      - `ir`: stmt 86.13% → gate 84, branch 80.90% → gate 78
      - `fingerprint`: stmt 93.30% → gate 91, branch 89.10% → gate 87
      - `spark-adapter`: stmt 94.58% → gate 92, branch 90.88% → gate 88 (its
        full 681-test real-Spark suite, confirming coverage instrumentation
        doesn't break real `SparkSession` execution)
- [x] **The gate genuinely fails, confirmed with a negative control**: a
      temporary, session-only `coverageMinimumStmtTotal := 99` override on
      `ir` produced a real `(coverageReport) Coverage minimum was not reached`
      failure with exit code 1 — the mechanism was proven to actually enforce
      something before being trusted, not just assumed to from
      `coverageFailOnMinimum := true` being set.
- [x] **New CI job `coverage-gating`** (`.github/workflows/test.yml`), added to
      `summary`'s `needs` list — runs all four modules' `sbt coverage test
      coverageReport` in dependency order (mirroring `api-compatibility`'s own
      `publishLocal` ordering: contract, ir, fingerprint, then spark-adapter
      last), each cross-module `publishLocal` a plain, uninstrumented build so
      a downstream module never compiles against scoverage-instrumented
      bytecode or has its own coverage measurement polluted by classes that
      aren't its.
- [x] **Documentation**: CLAUDE.md gained a "Coverage Gating Requirement"
      section (mirroring "Mutation Testing Requirement"'s own structure —
      what to do when a change drops coverage below the pinned gate, the
      deliberate-and-disclosed pattern for lowering a threshold instead of
      silently disabling the check). `ARCHITECTURE.md`'s "Guardrails still
      outstanding" line — already narrowed to just coverage gating by this
      PR's earlier fix — updated to note nothing remains outstanding from
      that list.

#### Sub-phase: Struct member access (`GetStructField`/`CreateNamedStruct`) (done)

The third and last item of the original 3-item static-data-quality follow-up plan,
deferred at the time the nested-struct-field-recursion sub-phase above shipped: struct
member access — `.getField(...)`/dotted access, and `struct(...)` construction — had no
`ir.Expr` representation at all, so both Catalyst nodes silently fell through to the
generic `Function`/`UnknownExpression` translation, losing which field was actually
accessed or constructed (`GetStructField.prettyName`/`CreateNamedStruct.prettyName` are
both generic — `"getstructfield"`/`"named_struct"` — carrying no trace of the real field
name). Closing this is a genuine, independent translation-correctness fix, not only a
data-quality-verification improvement.

- [x] **Two new `ir.Expr` nodes**: `StructField(struct: Expr, fieldName: String)` and
      `StructConstruct(fields: List[(String, Expr)])`, added to `Expr.scala`. Every
      exhaustive match over `Expr` across `ir`/`fingerprint` gained real cases:
      `Lineage.resolveExprT` (a field projection is never `Direct`, the same treatment
      `Cast` already gets; a `StructConstruct` field with a UDF anywhere makes the whole
      construct `Opaque`), `PlanPrinter.renderExpr` (`struct.field` / `STRUCT(name: val,
      ...)`), `fingerprint`'s `Canonicalizer` (two matches: `canonicalizeExprT` and
      `resolveExprDeepT`, field order deliberately preserved, never sorted), and
      `fingerprint`'s `NonDeterminism.classify`. `ir.PredicateFacts` and
      `spark-adapter`'s `EqualityConditions` needed no change (both already have safe
      default fallbacks).
- [x] **Real Catalyst translation** (`SparkPlanAdapter.scala`): `GetStructField` →
      `ir.StructField` (`fieldName` from `.name` when resolvable, else the same
      `childSchema(ordinal).name` fallback Catalyst's own getter uses internally,
      confirmed via a throwaway probe script against a real analyzed plan, not
      assumed), `CreateNamedStruct` → `ir.StructConstruct` (`.names`/`.valExprs` are
      `CreateNamedStructLike`'s own pairing accessors over its flat, alternating
      `children` list — `.names` returns `Seq[Any]`, not `Seq[String]`, a real compile
      error caught and fixed with `.map(String.valueOf)`). Both matched ahead of the
      generic `Function`/`UnknownExpression` fallback.
- [x] **`PropertyAnalysis` transfer function**, deliberately bounded: the "construct a
      struct, then immediately extract one of its own fields, in the same plan" pattern
      — `StructField(StructConstruct(fields), fieldName)` — resolves straight through to
      that field's own value expression, the same mechanism Example 3's `CASE WHEN`
      resolution already uses, now for a struct field instead of a flat column. A
      freshly-built `StructConstruct` is also unconditionally `notNull = Proven`
      (constructing a struct is never itself SQL `NULL`, independent of any field's own
      nullability) — a genuine bonus fact, not something the task explicitly asked for.
      Both are exercised automatically by `StaticDataQualityVerifier.verify`'s existing
      top-level `PropertyAnalysis.analyze` call, with **no `StaticDataQualityVerifier`
      code change needed** for a top-level output field whose own expression takes this
      shape. Any *other* struct-valued expression (a bare reference to an existing
      struct-typed column, a UDF result, a `StructField` reached through one of those)
      stays `Unknown`-with-`unsupported` — this analysis has no axiom representation for
      a struct's own internal fields. `checksForField`'s nested (`Field.properties`)
      recursion remains deliberately unconnected to this new resolution — propagating an
      axiom through an *input* struct column's own nested-field declaration is a
      genuinely different, still-deferred piece (see docs/STATIC_DATA_QUALITY_VERIFICATION.md's
      updated §3.8/§8).
- [x] **Tests**: `ExpressionTranslationSpec` gained 4 real-Spark-session cases (struct
      construction preserves every field name/value; `struct(...).getField(...)` in one
      expression resolves to `StructField` over a real `StructConstruct`, not a generic
      `Function`; a dotted access on a struct materialized by a prior `Project`; a
      nested struct-of-struct access preserving both field names).
      `PropertyAnalysisSpec` gained 8 cases (construct-then-extract resolving a real
      `equalsConstant`/`range` fact; picking the correctly-named field among several, not
      just the first; a missing field name; any non-`StructConstruct` struct expression
      staying `unsupported` even over a Proven-axiom column; a UDF-wrapped struct; a
      freshly-built struct's `NotNull = Proven`, including with an opaque field value and
      with zero fields). `LineageSpec`/`PlanPrinterSpec` gained cases for the two new
      `Expr` nodes' own classification/rendering. `fingerprint`'s `CanonicalizerSpec`
      gained cases for encoding (field order/name/value all participate;
      `StructField`/`Function` don't collide) and `resolveExprDeep` reaching through both
      new nodes; `NonDeterminismSpec` gained cases for the two new `classify` arms;
      `PropertyBasedSpec`'s own generative `genExpr` extended to generate the two new
      node kinds too (previously silently excluded, a real gap in its own "covers every
      `Expr` node kind" claim, fixed in the same pass). `StaticDataQualityVerifierSpec`
      gained 2 cases proving the new resolution flows through this module automatically
      with zero code changes there, while nested `Field.properties` stays unaffected.
- [x] Verified per CLAUDE.md's Mutation Testing Requirement and API Compatibility
      Requirement: scoped Stryker on `ir`'s touched files (`Expr.scala`/`Lineage.scala`/
      `PlanPrinter.scala`/`PropertyAnalysis.scala`) reached **85.57%** overall/**90.22%**
      of covered code (194 mutants, zero survivors on the new struct-related lines — every
      survivor traced back to pre-existing code, confirmed by line number). `fingerprint`'s
      touched files (`Canonicalizer.scala`/`NonDeterminism.scala`) reached **96%** with 3
      survivors, all `StringLiteral` mutants on the `CTag` tag-name constants
      (`"StructField"`/`"StructConstruct"`/`"Field"`) — unlike the message-text survivors
      already accepted elsewhere in this module, these tag strings are load-bearing for
      collision-avoidance between node kinds, so a direct exact-shape assertion test was
      added to kill them (the same pattern `CanonicalizerSpec`'s own pre-existing
      `ColumnRef` test already uses), not merely accepted. `spark-adapter`'s scoped
      Stryker on `SparkPlanAdapter.scala` reached **90.7%** overall/**92.86%** of covered
      code (110 mutants, 4 survivors, all in pre-existing JDBC/Hive relation-location
      detection code far from the new struct-translation lines, confirmed by line number).
      `spark-adapter`'s full suite passed **687/687**. `ir`/`fingerprint`/`spark-adapter`
      MiMa all pass clean (the new sealed-trait case classes are additive and
      binary-safe).
- [x] **Documentation**: `docs/STATIC_DATA_QUALITY_VERIFICATION.md`'s §3.8 rewritten to
      describe what's now actually resolvable (top-level construct-then-extract) versus
      what remains deferred (nested nested-field tracing, any non-`StructConstruct`
      struct expression), §8's MVP scope list updated to match.
      `docs/SPARK_ADAPTER.md`'s translation-coverage table gained rows for
      `GetStructField`/`CreateNamedStruct`. `docs/TRANSFORMATION_IR.md`'s expression-node
      table gained rows for `StructField`/`StructConstruct`. docs-site's [Verify Static
      Data
      Quality](docs-site/src/content/docs/guides/verifying-static-data-quality.mdx) guide's
      "What this doesn't check yet" bullet rewritten to describe the new capability
      precisely instead of the old blanket "can't trace into a struct" claim.

#### Sub-phase: String length constraints (done)

A separately-approved follow-up, the same shape as the existing `range` constraint but
for string length: `exact`/`min`/`max` on a string-typed field.

- [x] **Contract side**: `FieldConstraintType.Length = "length"`,
      `InterpretedFieldConstraint.Length(exact, min, max)`, parsed in
      `FieldConstraint.interpret` via a new `FieldConstraint.nonNegativeInt` helper.
      `ContractValidator` gained a type-compatibility warning for `length` on a
      non-string field, and a `fieldConstraintHint` case.
- [x] **`ir` side**: `Property.Length` (`tighten`/`widen`, mirroring `Property.Range`'s
      `exact`/`min`/`max` shape but without a `gt`/`lt` exclusive variant — length has no
      such thing), added to `ColumnPropertyState` as its last constructor parameter
      (binary-compatible for existing positional call sites). `PropertyAnalysis` gained
      real transfer functions: string literals populate `length` directly; `LENGTH`/
      `CHAR_LENGTH`/`CHARACTER_LENGTH` bridge to a numeric `Range` equal to the
      argument's own `Length` envelope; `UPPER`/`LOWER` preserve `length` verbatim
      (case conversion never changes character count); `TRIM`/`LTRIM`/`RTRIM` narrow to
      an upper bound only (how much whitespace is actually removed is never knowable
      statically). The primary value path needed **no** new transfer function at all —
      `ColumnPropertyState.length` flows generically through every existing combinator
      (`tightenWith`/`unionWith`), so an input contract's own declared length constraint,
      passed through unchanged, is provable for free, the same mechanism `nullable:
      false`/`range` already use for Example 5's shape.
      `ir` bumped 0.4.0 → 0.5.0 — a real, deliberate MiMa break (`ColumnPropertyState`
      gained a field), documented with `mimaBinaryIssueFilters` per this repo's
      established pattern.
- [x] **`spark-adapter` wiring**: `StaticDataQualityVerifier.fieldAxiomState` seeds a
      `length` axiom from an input field's own declared constraint; a new `lengthVerdict`
      check mirrors `rangeVerdict`'s own structure and tie-breaking conventions exactly
      (`Guaranteed` when `state.length`'s envelope is already at least as tight as
      `required`'s; `Violated` only on a provable strict escape on either side;
      `NotGuaranteed`/`NotStaticallyVerifiable` otherwise).
- [x] **Tests**: `ir`'s `PropertySpec`/`PropertyAnalysisSpec`/`LineageSpec`/
      `PlanPrinterSpec` gained struct- and `Length`-related cases (221 `ir` tests total).
      `contract`'s `ContractParserTest`/`ContractValidatorTest` gained 10 cases (305
      `contract` tests total). `spark-adapter`'s `StaticDataQualityVerifierSpec` gained 12
      cases, including a denormalized-representation test (`Property.Length(min=Some(10),
      max=Some(10))`, structurally distinct from but numerically identical to
      `Property.Length(exact=Some(10))`) constructed specifically to isolate
      `lengthEscapesBelow`/`lengthEscapesAbove`'s strict comparison operators from
      `||`-masking.
- [x] Verified per CLAUDE.md's Mutation Testing Requirement, API Compatibility
      Requirement, and Coverage Gating Requirement: scoped Stryker on
      `StaticDataQualityVerifier.scala` reached **95.56%** (of total)/**97.73%** (of
      covered code) — the 2 remaining mutants (`case (_, None) => false` in
      `lengthEscapesBelow`/`lengthEscapesAbove`, when `required` declares no bound on
      that axis) are genuinely equivalent, documented with a code comment explaining why
      (`Length.tighten`'s own bound computation already resolves to `p`'s own value on an
      unconstrained axis, so `p.tighten(required) == p` already succeeds there by
      construction — confirmed by construction, not just asserted). `spark-adapter`
      coverage re-measured after the wiring: **94.63%** stmt/**91.05%** branch, still
      above its 92/88 gate. `ir`/`fingerprint` MiMa clean; `ir`'s one deliberate break
      documented as above. `./dev/test` (`Status: PASS`) and `./dev/regression` (4/4
      cases) both re-confirmed against the final wiring.
- [x] **Documentation**: `docs/STATIC_DATA_QUALITY_VERIFICATION.md` gained §3.9 (full
      section) — the property algebra (§2.2), not `docs/TRANSFORMATION_IR.md`'s
      expression-node table, is where `Property.Length` belongs, the same place
      `Range`/`OneOf`/`EqualsConstant` already live; no new `ir.Expr` node was added for
      this feature, so `docs/SPARK_ADAPTER.md`'s translation tables needed no change
      either. docs-site's [Verify Static Data
      Quality](docs-site/src/content/docs/guides/verifying-static-data-quality.mdx) guide
      gained a worked example and a "What this doesn't check yet" bullet; [Contract
      Format](docs-site/src/content/docs/reference/contract-format.mdx) reference gained
      a `length` constraint row/example.
- [x] **Two real CI-only regressions found and fixed** during this sub-phase (see the
      PR's own description for full detail): `fingerprint`'s branch coverage was, for
      real, below its own gate (relying on `PropertyBasedSpec`'s randomized ScalaCheck
      generation for coverage a struct-generator extension diluted below the gate) —
      fixed with ~20 deterministic tests; and a genuine Ivy-cache coordinate collision in
      the `api-compatibility` CI job (`fingerprint`'s own declared version unchanged
      despite its declared *dependency* on `ir` changing) — fixed by bumping
      `fingerprint` 0.2.0 → 0.3.0, not a MiMa break.

#### Sub-phase: Nested `Field.properties` obligations — real tracing (done)

A further separately-approved follow-up, connecting the nested-struct-field-recursion
sub-phase above (which recognized a nested field's own declared obligation but always
reported it `NotStaticallyVerifiable`, unconditionally) to the real resolution the
struct-member-access sub-phase's `StructField(StructConstruct(...), ...)` transfer
function made possible for a *flat* output column.

- [x] **A real, independent bug fix surfaced along the way**: `resolveExprT`'s
      `StructField` resolution only ever unwrapped *one* level of `StructConstruct` —
      `StructField(StructField(StructConstruct(...), "geo"), "code")` (a struct-of-struct
      access, e.g. `struct(geo = struct(code = "XYZ")).geo.code`) fell through to the
      unsupported catch-all even though every level involved is a real, traceable
      `StructConstruct`. This predates this sub-phase (it was already reachable by a
      *flat* output column whose own expression happened to be doubly nested) — this
      sub-phase's first 2-level-deep test is simply what first exercised it. Fixed with a
      new `reduceToStructConstruct` helper that recursively reduces a `StructField` chain
      to its own `StructConstruct` shape, to any depth, replacing the previous
      single-level pattern match; `resolveExprT`'s `StructField` case now calls it once
      instead of pattern-matching `StructConstruct` directly.
- [x] **Two new small public entry points on `ir.PropertyAnalysis`**:
      `definingExpr(plan, name): Option[(Expr, Plan)]`, the raw `Expr` that defines a
      named column immediately produced by `plan` (walking the same rename-preserving
      pass-through nodes `resolveInScopeT` already does — `Filter`/`Sort`/`Limit`/
      `Write` — and chasing a bare `ColumnReference` rename back to *its own* defining
      `Expr`, the same way `resolveExprT`'s own `ColumnReference` case would), paired
      with the `Plan` any `ColumnReference` inside it should resolve against; and
      `analyzeExpr(expr, input, axioms): ColumnPropertyState`, the same per-`Expr`
      resolution every `analyze` result is already computed from, exposed for a caller
      that already has an `Expr` rather than a whole `Plan`. Deliberately narrow, the
      same scope `resolveExprT`'s own `StructField(StructConstruct(...), ...)` case
      commits to: `None` for an `Aggregate`/`Window`/`Union`/`Join` output (none has one
      single defining `Expr` in the same sense) or a bare `Read` (declares no output list
      of its own).
- [x] **`StaticDataQualityVerifier.checksForField` connected to it**: recovers a
      top-level field's own defining `Expr` via `PropertyAnalysis.definingExpr`; for each
      `field.properties` child, wraps that `Expr` in one more `StructField(_,
      child.name)` access and resolves it via `PropertyAnalysis.analyzeExpr`, carrying
      the wrapped `Expr`/`Plan` pair down through further nesting so recursion reaches
      arbitrary depth (`"address.geo.code"`) the same way the dotted-path recursion
      already did. A nested field declared on the contract but absent from the actual
      struct construction resolves safely to `Unknown`-with-`unsupported`, not a crash.
      Every case `definingExpr` doesn't reach still gets the same honest
      `NotStaticallyVerifiable` the pre-existing unconditional behavior already gave —
      no regression for the cases genuinely out of scope, only new coverage for the case
      now in scope (a struct the transformation's own logic constructs, through any
      number of pass-through renames).
- [x] **Deliberately still deferred, disclosed, not silently dropped**: propagating an
      *input* contract's own nested-field obligation through to an output struct column
      passed through unchanged, with no `StructConstruct` anywhere in the plan — needs
      `buildAxioms` to seed nested `ColumnRef` axioms (not just flat, `Read`-scoped ones)
      and `resolveExprT`'s `StructField(struct, _)` catch-all case to consult them. A
      real, scoped follow-up, not a signal this sub-phase is incomplete for the case it
      targets.
- [x] **Tests**: `ir`'s `PropertyAnalysisSpec` gained 12 cases directly exercising
      `definingExpr`/`analyzeExpr` (direct `Project` definition; single- and
      multi-level `ColumnReference` chasing through an intervening `Filter`; `Sort`/
      `Limit` pass-through; `None` for a name the top `Project` doesn't define, a bare
      `Read` with no intervening `Project`, a `ColumnReference` chain bottoming out at a
      bare `Read`, and each of `Aggregate`/`Window`/`Union`/`Join`).
      `spark-adapter`'s `StaticDataQualityVerifierSpec` gained 7 cases (a nested field's
      own constraint reaching real `Guaranteed`/`Violated`, including via `length`; a
      nested field absent from the actual construction staying `NotStaticallyVerifiable`
      rather than crashing; two-level-deep nested tracing; resolution correctly chasing
      through a `ColumnReference` passthrough rename above the real `StructConstruct`;
      the documented out-of-scope bare-`Read` case confirmed still `NotStaticallyVerifiable`)
      plus one existing test's expectation corrected (a nested field's own `NOT NULL`
      check, previously asserted `NotStaticallyVerifiable`, is now correctly `Guaranteed`
      when built via `StructConstruct` — the intended improvement, not a regression).
- [x] Verified per CLAUDE.md's Mutation Testing Requirement, API Compatibility
      Requirement, and Coverage Gating Requirement, and `./dev/test`/`./dev/regression`
      re-run against the final wiring.
- [x] **Documentation**: `docs/STATIC_DATA_QUALITY_VERIFICATION.md`'s §3.8 rewritten
      again to describe what's now actually resolvable for a nested field (real tracing
      through a same-plan `StructConstruct`) versus what remains deferred (an axiom for a
      nested field on a struct read directly from an input `Read`), §8's MVP scope list
      updated to match. docs-site's [Verify Static Data
      Quality](docs-site/src/content/docs/guides/verifying-static-data-quality.mdx)
      guide's nested-field bullet rewritten to describe the new capability, plus a new
      worked example.

#### Sub-phase: Cross-field/row-level constraints (`fieldRange`) (done)

A user-suggested, common real-world data-quality rule this design's own §8/§9 had
already flagged as a natural "second slice" of cross-field relationships when it was
first written: one field's value compared against *another field on the same row*
(`end_date >= start_date`, `discount_price <= list_price`), not against a literal.

- [x] **`contract` side**: `FieldConstraintType.FieldRange = "fieldRange"`,
      `InterpretedFieldConstraint.FieldRange(gte, gt, lte, lt: Option[String])` —
      exactly `Range`'s own shape, except each bound's value is another field's name
      rather than a numeric literal (a single constraint can combine two bounds against
      two different fields, e.g. `gte: min_price, lte: max_price`).
      `ContractValidator` gained `validateFieldRange`: a `Warning` when the constrained
      field or a referenced field isn't numeric-typed, when a referenced field doesn't
      exist in the same schema, when a constraint references its own field, or when a
      `fieldRange` is declared on a nested field at all (never resolvable — see below) —
      every case degrades safely to `NotStaticallyVerifiable`, never a crash, so none of
      these are `Error`s.
      `contract` bumped 0.8.0 → 0.9.0 — not a MiMa break (purely additive: a new sealed-
      trait case, a new `val`), but needed anyway for the same Ivy-cache coordinate-
      collision reason `fingerprint`'s own 0.2.0 → 0.3.0 bump documents: `spark-adapter`/
      `runner` both declare a real compile-time `invaract-contract` version dependency.
- [x] **`spark-adapter` side — no `ir` changes needed at all**, a genuinely smaller
      addition than `Length` was: `PropertyAnalysis.analyze` already computes every
      top-level output field's own `Property.Range` in one pass, and
      `StaticDataQualityVerifier.verify` already holds that whole `analyzed` map in
      scope — a `fieldRange` bound's proof is a direct comparison between two
      already-analyzed `Range`s, no new fact-propagation machinery required.
      `checksForField`/`checksFor` thread that map down as `siblings`, but *only* for
      the outermost (top-level-field) call — every recursive call into
      `field.properties` passes `Map.empty` instead, so a `fieldRange` constraint on a
      *nested* field always resolves `NotStaticallyVerifiable` rather than risking an
      accidental match against an unrelated top-level field sharing the same bare name.
      New `gteClause`/`gtClause` helpers decide each bound clause's own
      `Holds`/`Violated`/`Unknown` verdict, reusing `rangeVerdict`'s own established
      strict/tie-conservative convention exactly; `lte`/`lt` reuse both functions with
      the two sides swapped (`field <= other` is exactly `other >= field`) rather than
      two more near-duplicate implementations. `fieldRangeVerdict` combines a
      constraint's (up to four) independent bound clauses: `Violated` if any clause is
      provably violated, `Guaranteed` only if every declared clause provably holds,
      `NotStaticallyVerifiable`/`NotGuaranteed` otherwise.
- [x] **Tests**: `contract`'s `ContractParserTest` gained 8 cases (well-formed
      single/multiple bounds, whitespace trimming, no-bound/both-gte-gt/both-lte-lt/
      non-string-bound/blank-bound/unrecognized-key malformed cases).
      `ContractValidatorTest` gained 8 cases (well-formed no-warning case, no-bound
      `Error`, non-numeric-constrained-field warning, self-reference warning,
      missing-reference warning, non-numeric-referenced-field warning, nested-field
      warning, and a single constraint carrying two independent warnings at once).
      `spark-adapter`'s `StaticDataQualityVerifierSpec` gained 16 cases: `gte`/`gt`/
      `lte`/`lt` each Guaranteed and Violated (including the exact-tie boundary cases
      proving `gte`/`lte` are inclusive while `gt`/`lt` are strict — a tie Violates a
      strict bound); `lte`/`lt` specifically proven to reuse `gteClause`/`gtClause`
      with sides swapped, not a coincidentally-similar independent implementation;
      `NotGuaranteed` when only one side's bound is known; `NotStaticallyVerifiable`
      for a UDF-derived constrained field and for a reference to a field absent from
      the output entirely; two-bound combination both-hold-Guaranteed and
      one-side-Violated-wins-over-the-other-holding; and a nested-field fieldRange
      constraint confirmed to stay `NotStaticallyVerifiable` even when the referenced
      name genuinely exists at the top level (proving no accidental leakage into the
      wrong field, not just asserting the documented scope by inspection).
- [x] Verified per CLAUDE.md's Mutation Testing Requirement, API Compatibility
      Requirement, and Coverage Gating Requirement (`contract` MiMa clean, confirmed;
      `spark-adapter` MiMa clean — `StaticDataQualityVerifier` is `private[sparkadapter]`),
      and `./dev/test`/`./dev/regression` re-run against the final wiring.
- [x] **Documentation**: `docs/STATIC_DATA_QUALITY_VERIFICATION.md` gained §3.10 (full
      section — the proof mechanism, the multi-bound-clause combination rule, and both
      scoping decisions: top-level-fields-only, numeric-types-only), §8's MVP scope
      list updated to match (moving this out of the "explicitly outside the MVP" list
      it was pre-emptively flagged in when that section was first written, and
      narrowing that list's remaining "expression-derived relationship" bullet to the
      genuinely-still-unaddressed *formula* case, `total = quantity * price`, distinct
      from the ordering case now covered). docs-site's [Verify Static Data
      Quality](docs-site/src/content/docs/guides/verifying-static-data-quality.mdx)
      guide gained a worked example and a "What this doesn't check yet" update;
      [Contract Format](docs-site/src/content/docs/reference/contract-format.mdx)
      reference gained a `fieldRange` row/example.

#### Sub-phase: Static data-quality — hardening, and rules for patterns, forbidden values, dates and keys (done)

What holds today, and how it is held: docs/STATIC_DATA_QUALITY_VERIFICATION.md, "What holds today".

- [x] First pass (0.13.0): false proofs and false violations removed, each verdict given its reason, and every example of the user
      guide run by a test
- [x] `guaranteedRules` (0.13.0): the rules a job guarantees and its contract does not declare, in events, the driver's log and a dry run's
      draft; in OpenLineage too since 0.14.0
- [x] Second pass (0.15.0): `pattern`, `noneOf`, `range` of dates and `unique`; expressions filtered on and then written; columns bounded
      by one another; the spellings of a function read as one; collated text on Spark 4 never taken as exact text
- [x] Random queries run on Spark 3.5 and 4.1, with every claim held to every row (`ValueClaimsSoundnessSpec`)
- [ ] Rules for some rows only ("when `status` is `SHIPPED`, `shipped_on` is not null"), and formulas between columns
- [ ] What one version of a job guaranteed and the next no longer does

### Input and Output Types (DATA_ASSET / SOURCE / CONTROL)

- [x] **Contract model**: `DatasetType` (`ContractModel.scala`) — a closed
      three-value sealed trait (`DataAsset`/`Source`/`Control`), and
      `Dataset.datasetType: Option[DatasetType]`, appended last (MiMa
      worked example) to stay binary-compatible by construction, defaulting
      to unset. `ContractParser` parses an optional per-dataset `type:` key
      case-insensitively, hard-failing on an unrecognized value (the same
      closed-enum precedent `PolicyScope`/`PolicyMode` already establish,
      not `format`'s open vocabulary). `ContractValidator` warns when an
      *output* declares `type: SOURCE` (contradicts the role's own
      definition by the spec's own wording). `contract/schema/invaract-contract.schema.json`
      updated to match.
- [x] **Mandatory or optional, per organization**: `PolicyType.RequireDatasetType`
      (`require_dataset_type` — optional `types` allow-list, reusing
      `RequireFormat`'s own scalar-or-list coercion) plus its
      `OrgPolicyEvaluator`/`OrgPolicyValidator` wiring — the literal
      mechanism that makes declaring a type mandatory (`Enforce` mode) or
      advisory (`Warn`/absent), per the user's own framing of this request.
      `contract/schema/invaract-org-policy.schema.json` updated to match.
- [x] **Type-aware dry-run generation**: `ContractEnforcementRule.inferOrIgnore`
      now also translates the plan (the same `SparkPlanAdapter.translate`
      real enforcement already runs) and passes it to `ContractInference.infer`,
      which observes — via `ir.Lineage.trace` and the newly-shared
      `PlanRuleVerifier.collectConditionReferences` — whether each inferred
      input contributed to a produced output column or was only referenced
      in a `Filter`/`Join` condition, recording that as a `description`
      note. `datasetType` stays unset on every inferred dataset regardless:
      an *observation* is never promoted to a *declaration* (spec §7/§8).
- [x] **Basic conformance checks**: already covered, type-agnostically, by
      existing `MissingInput`/`MissingOutput` — confirmed, not re-implemented.
- [x] **Role-consistency checks**: new `RoleConsistencyVerifier.scala` +
      `RoleConformanceVerdict`/`RoleConformanceCheckResult`
      (`StructuralVerifier.scala`) — a three-state verdict
      (`Conforms`/`Contradicts`/`CannotDetermine`, the spec's own
      vocabulary) checking exactly one high-confidence shape per the
      spec's own "focus on high-confidence contradictions" instruction: a
      `CONTROL`-declared input whose data reaches a produced output column
      (`Contradicts`, blocking, `ViolationType.RoleConsistencyViolation`).
      The genuinely-ambiguous mirror case (a `DATA_ASSET`/`SOURCE` input
      observed only gating rows) is `CannotDetermine`, never a violation.
      Opt-in via `VerificationOptions.roleConsistency`, attachable purely
      via `spark.invaract.roleConsistency` (External Attachability
      Requirement) and floor-able by org policy
      (`inject.minVerificationOptions.roleConsistency`) alongside
      `require_dataset_type` above. Threaded through to
      `notification.ContractValidationEvent.roleConformance`/`NotificationJson`
      the same way `dataQuality` already is.
- [x] **Cross-contract validation**: new, pure `CrossContractValidator`
      (`contract` module, no Spark) checking the spec's own worked
      example — a `DATA_ASSET` output in one contract vs. the same
      location declared a `SOURCE` input in another — across every pair of
      distinct contracts (by `id`), plus `CrossContractLintCli` for linting
      a directory of contract files. Narrows, but does not close, the
      "Governance policies" gap Phase 3 (Contract Registry) below already
      flagged (a registry-side consumer wiring this validator against a
      live registry listing remains separate, out-of-repo follow-up work —
      see `mlltx/invaract-registry`).
- [x] **Demo harness / regression proof**: two new demo contract fixtures
      (`invaract_output_role_consistency_pass.yaml`/`_fail.yaml`) reusing
      the existing `InvaractPlugin` transformation unchanged — only the
      contract's own declared `type` differs between them. `dev/regression`
      gained Cases 5/6 (renumbered from a 4-case to a 6-case pack) proving,
      with a real `spark-submit` job and `spark.invaract.roleConsistency=true`
      attached purely via `--conf`, both a real `Conforms` pass and a real
      `Contradicts` abort — the same CI-gated proof Cases 3/4 already give
      `staticDataQuality`. `DemoJobHarness.reportToJson`/`web/app/page.tsx`
      gained a `roleConformance`/"Role Conformance" section mirroring
      `dataQuality`'s own.
- [x] **Documentation**: `docs/CONTRACT_MODEL.md` gained a full "Input and
      Output Types" section (model, mandatory-or-optional, dry-run,
      conformance, role-consistency, cross-contract, unknown/unprovable
      cases, explicit "not yet" list) plus `require_dataset_type` in
      "Organizational Policy"; `docs/SPARK_ADAPTER.md` gained a
      "Role-consistency checking" section mirroring "Static data-quality
      verification"'s own structure, and a mutation-testing shard note
      (`RoleConsistencyVerifier.scala` added to shard-4, the shard
      smallest by line count at the time). docs-site gained a new guide,
      [Declare Input and Output Types](docs-site/src/content/docs/guides/declaring-input-and-output-types.mdx),
      plus updates to the [Contract Format](docs-site/src/content/docs/reference/contract-format.mdx),
      [Violation Types](docs-site/src/content/docs/reference/violation-types.md),
      [Org Policy Format](docs-site/src/content/docs/reference/org-policy-format.mdx),
      [Enforce an Organizational Policy](docs-site/src/content/docs/guides/enforcing-organizational-policy.mdx),
      [Write a Contract](docs-site/src/content/docs/guides/writing-a-contract.mdx),
      and [Prove Enforcement with the Regression Pack](docs-site/src/content/docs/guides/running-the-regression-pack.mdx)
      pages.
- [x] **API compatibility**: `contract` (0.9.0 → 0.10.0: `Dataset` gained
      an eighth constructor parameter; 0.10.0 → 0.11.0: `OrgPolicy` gained
      a sixth constructor parameter, `typeGuarantees`, for Phase 6 below;
      0.11.0 → 0.12.0: `Dataset` gained a ninth constructor parameter,
      `derivedFrom`, the optional output-to-input lineage mapping for
      multi-output contracts)
      and `spark-adapter` (0.7.0 → 0.8.0:
      `VerificationOptions`/`VerificationResult`/`notification.ContractValidationEvent`
      each gained a new trailing parameter) bumped with matching
      `mimaBinaryIssueFilters` entries, following this repository's own
      established "deliberate, disclosed break" pattern exactly — every
      dependent `build.sbt`/doc jar-filename reference updated to match in
      the same change.
- [x] **Verified in this environment**: `docs-site && npm run build` (Astro
      Starlight, including the new `declaring-input-and-output-types`
      page) and `web && npx tsc --noEmit`/`npm run build` (Next.js,
      including the new `roleConformance` UI section) both genuinely ran
      and succeeded — real, not assumed.
- [x] **Since run** (2026-11-08: `contract`'s 595 tests pass locally, and CI's test,
      mutation, `api-compatibility`, `coverage-gating` and `docker-regression` jobs run
      every one of the checks below on each change). Originally **not run in this environment**: `sbt compile`/`test`, scoped Stryker
      mutation testing, `mimaReportBinaryIssues`, coverage gating, and
      `./dev/test`/`./dev/regression` could not be executed here — the
      sandbox's network policy blocks the Scala/sbt toolchain outright
      (sbt's own launcher can't reach `repo.scala-sbt.org`/`repo.typesafe.com`,
      and `repo1.maven.org` is rate-limited; confirmed against both the
      sbt-1.9.8 modules and the sbt-1.11.7 ones, and against a completely
      empty local Ivy cache, so this isn't a one-module fluke). Every test
      file above was written carefully by hand, mirroring this
      repository's own existing, passing test patterns line-for-line, but
      none of it has been compiled or run for real — CLAUDE.md's Critical
      Requirement/Mutation Testing Requirement/API Compatibility Requirement/Coverage Gating
      Requirement all remain genuinely unverified until someone (or CI)
      runs them with real network/toolchain access.
- [x] **Phase 6 — stronger semantic and guarantee validation, configurable
      by organizational policy, built as an open registry**: new
      `contract/src/main/scala/com/invaract/contract/TypeGuaranteeValidator.scala`
      (`TypeGuaranteeCheck` trait — `check(contracts: List[Contract]):
      List[TypeGuaranteeResult]` — the extension point; `TypeGuaranteeVerdict`
      reusing role-consistency's own `Conforms`/`Contradicts`/`CannotDetermine`
      vocabulary; two built-in checks) plus
      `TypeGuaranteeCheckFactory.scala` (mirrors
      `CustomPolicyEvaluatorFactory` exactly: a name in config resolves a
      real class reflectively, with the identical eager-resolution-at-
      validation-time treatment). Configured entirely through a new
      `OrgPolicy.typeGuarantees: TypeGuaranteeConfig` field (`enabled:
      List[String]`, `mode: PolicyMode`, `customTypeGuaranteeTypes:
      Map[String, String]`) — the same "mandatory or optional, per
      organization" theme `require_dataset_type` already establishes,
      extended to whether a stronger guarantee check runs at all and
      whether a real contradiction blocks or only warns. Built-in checks:
      `data_asset_schema_consistency` (every `DATA_ASSET` declared at the
      same normalized location across every contract in the run must
      agree on schema — a real field-type/`required` mismatch is
      `Contradicts`) and `data_asset_downstream_consumption` (a
      `DATA_ASSET` output not declared as an input anywhere else is
      `CannotDetermine`, **never** `Contradicts` — Invaract cannot prove a
      consumer contract will never exist, the spec's own "`DATA_ASSET`
      treated as pipeline-only state" case read honestly). Wired into
      `contract/src/main/scala/com/invaract/contract/cli/CrossContractLintCli.scala`
      via a new `--org-policy <path>` flag, which excludes the named
      policy file itself from the contracts it scans (the same fix
      `OrgPolicyLintCli` already needed for the identical reason — a
      policy document commonly lives alongside the contracts it governs)
      and tags each printed result `[FAIL]`/`[ OK ]`/`[WARN]` by whether it
      actually blocks, not by raw verdict alone. `OrgPolicyValidator`
      eagerly validates `typeGuarantees.enabled`/`customTypeGuaranteeTypes`
      the same way it already does for `customPolicyTypes` (empty
      key/class name is an Error; an unresolvable class is an Error; a
      name matching neither a built-in `TypeGuaranteeType` nor a
      registered custom check is a Warning, "will never be evaluated";
      a `customTypeGuaranteeTypes` entry colliding with a built-in type is
      a Warning, "dead"). `contract/schema/invaract-org-policy.schema.json`
      updated with the new `typeGuarantees` block (also fixed a stale
      "seven types" reference to "eight" left over from Phase 1).
      `docs/CONTRACT_MODEL.md` gained a "Type guarantee checks" section and
      its "Unknown/unprovable cases"/"What this does not do yet" sections
      were revised to reflect that these two checks now exist while
      disclosing what's still genuinely out of scope; the docs-site guide
      gained a matching "Type guarantee checks, configured by
      organizational policy" section (including "Adding your own check").
      Test coverage: `TypeGuaranteeValidatorTest.scala`,
      `TypeGuaranteeCheckFixtures.scala` (mirrors
      `CustomPolicyEvaluatorFixtures.scala`), new `OrgPolicyValidatorTest`
      cases mirroring the `customPolicyTypes` block exactly, new
      `OrgPolicyParserTest` cases, and 7 new `CrossContractLintCliTest`
      cases for `--org-policy`. All entirely within the `contract` module
      — no `spark-adapter`/`ir`/`fingerprint` file touched, so no
      mutation-testing-shard update was needed (CLAUDE.md's per-file 70%
      Stryker bar is scoped to those three modules only; `contract` still
      gets ordinary coverage gating and the same MiMa treatment as every
      other module).
- [x] **Phase 6 since run** (2026-11-08: `contract`'s 595 tests, `TypeGuaranteeValidatorTest`
      and `CrossContractValidatorTest` included, pass locally and in CI). Originally **not run in this environment**: same toolchain blocker as
      above — `sbt test`/`mimaReportBinaryIssues`/coverage gating for
      `contract` have not been executed here, so none of Phase 6's new
      code has been compiled or run for real yet.
- [ ] **Still deliberately out of scope, even with Phase 6's two checks in
      place**: whether a `DATA_ASSET` output is genuinely a business data
      product vs. pipeline-only state (`data_asset_downstream_consumption`
      only ever answers "consumed within this run," never "should exist at
      all"); whether a `DATA_ASSET` is produced from inputs whose real
      transformation logic — not just declared schema — is consistent with
      its own declared contract (`ir.Lineage`-aware, not attempted);
      business-guarantee reasoning generally beyond these two mechanical,
      structural checks. A new `TypeGuaranteeCheck` — built in, or via
      `customTypeGuaranteeTypes` with zero change to `contract` itself —
      is the intended path to closing any of these as confidence grows.
- [x] **Follow-up: `datasetType` on `notification.WriteEvent`**: a
      completed write's own event now carries the contract's declared
      `DatasetType` for whichever output its location matches
      (`SparkAdapterListener.datasetTypeFor`, reusing
      `StructuralVerifier.locationsMatch` and its established "whichever
      output is declared first" resolution for two outputs sharing one
      location — never a second, different answer to that same
      ambiguity). Always-on (no `VerificationOptions` flag), since it's a
      plain lookup against the contract's static declarations rather than
      a runtime check — the write-observation counterpart to
      `ContractValidationEvent.roleConformance` above, which instead
      reports what `RoleConsistencyVerifier` proved about a declared
      *input's* usage, opt-in and only at check time. `spark-adapter`
      0.8.0 → 0.9.0 (`notification.WriteEvent` gained a trailing
      parameter; `SparkAdapterListener`, a plain class, gained a trailing
      constructor parameter too) with matching `mimaBinaryIssueFilters`
      entries and jar-filename updates, the same disclosed-break pattern
      as every prior bump above. `docs/SPARK_ADAPTER.md` and the
      docs-site "Notification sinks" guide (whose `ContractValidationEvent`
      JSON example was also missing `roleConformance` — a pre-existing
      gap from Phase 4 above, fixed in the same change since both fields'
      examples live in the same file) updated to match.
- [x] **Follow-up: every input-side verifier audited through resolved
      checkpoints** (`CheckpointRegistry`): checkpointed jobs are now verified
      as if the checkpoint weren't there - input existence/schema/catalog,
      plan-shape rules (in both directions: hidden violations caught, false
      violations gone), role consistency, static data quality, sensitivity
      lineage, dry-run inference and fingerprints - a deliberate behavior
      change (a job that passed only because a checkpoint hid a violation is
      now rejected), pinned per verifier by `CheckpointVerificationAuditSpec`
      and documented in docs/SPARK_ADAPTER.md and docs-site's "Violation Types
      -> Checkpoints". The audit also fixed a defect independent of
      checkpoints: lineage qualifiers (an alias, or `location#n` for a
      repeated read) were compared to declared locations directly, so
      role-consistency, sensitivity tags and inference usage silently missed
      aliased/self-joined inputs (`PlanRuleVerifier.locationResolver`;
      `SensitivityLineage.propagate(plan, contract)` overload). Still
      unresolved, with reasons: ambiguous origins (a join-with-lookup then
      `select` of one side's columns, resolvable by aliasing), unobserved/
      evicted checkpoints, Delta `MERGE` sources.
- [x] **Follow-up: `./dev/regression` cases for checkpoints and `derivedFrom`**
      (6 -> 10 cases, the only check that proves the rule aborts a bad write in
      a real `spark-submit`): Case 7 - read, `.checkpoint()`, write, contract
      satisfied -> PASS (the harness's new `--checkpoint` flag; default
      `./dev/test` output unchanged); Case 8 - the same job with a declared
      input never read -> blocking `MISSING_INPUT`, no output, no
      `UnverifiableInput`; Cases 9/10 - one two-output, three-input
      `derivedFrom` contract run twice under `rejectUndeclaredInputs`: a write
      that reads only its own output's inputs passes, one that reads an input
      outside its `derivedFrom` is aborted with `UNDECLARED_INPUT`.
- [x] **Follow-up: `./dev/regression` installs the shipped jar as users do** (10 -> 15 cases).
      Every case had installed the engine in the job's own code, from the harness's jar, so the
      pack passed 10/10 with `InvaractSparkPlugin` and `InvaractSparkSessionExtension` deleted.
      Cases 3 to 10 now submit `PlainSparkJob` (`plugin/`, no Invaract code) with the
      `spark-adapter` jar in `--jars`, `spark.plugins` and `--conf` alone, and check for exactly
      the expected violations. New: a refused overwrite keeps the previous output (11), a dry run's
      draft enforced on the same job (12/13), a job that swallows the refusal still fails (14),
      executors in a process of their own (15, Linux).
- [x] **Follow-up: merge dry-run drafts (`ContractDraftMerger`/`MergeDraftsCli`)**
      (`contract` module, pure and Spark-free, additive - no MiMa break): the
      per-write drafts dry-run prints (positional `input`, `input_1`, ...) are
      merged into one multi-output contract - inputs unified by normalized
      location and named from it, each output's `derivedFrom` rewritten to the
      merged names, outputs kept distinct by location, conflicting schemas for
      one location reported (`MergeConflict`) rather than guessed at, result
      round-trips through `ContractParser` and passes `ContractValidator`.
- [x] **Follow-up: dry-run reporting to a sink (`DryRunReporter`)** (`spark-adapter`,
      additive): with `spark.invaract.dryRun=true` + `spark.invaract.notifyConfig`, dry-run
      publishes a `ContractInferenceEvent` per write-shaped plan (`INFERRED`/
      `INFERRED_DEGRADED`/`SKIPPED_UNSUPPORTED`/`SKIPPED_UNRECOGNIZED`/`INFERENCE_ERROR`,
      each draft self-checked against its own write) and, at application end, a
      `DryRunSummaryEvent` (counts per status, `NO_WRITES_OBSERVED`, all drafts merged by
      `ContractDraftMerger`). Purpose: roll Invaract out across many jobs - collect the
      drafts, and learn from the skips/self-checks how safe turning enforcement on is.
      Job identity via `spark.invaract.jobId` / `spark.invaract.job.metadata.*`. Delivery:
      `NotificationSink.flush`, `HttpNotificationSink` auth headers/`bearerTokenEnv` and
      in-flight draining, `FanOutNotificationSink` with per-target `statuses` routing.
      Follow-ups in the same PR: a bad `notifyConfig` no longer fails a dry-run job (WARN and
      log-only fallback); `schemaVersion` + deterministic `eventId` (+ `contractDigest`) on every
      event; a published JSON Schema (`docs-site/public/schemas/notification/v1/`) with real
      examples, checked by the whole Scala suite and by Ajv in the docs build; `HttpNotificationSink`
      retry with backoff and a dead letter (`deadLetter.path`, local or any Hadoop FS), configurable
      from the properties file. Docs: status-by-status migration walkthrough, endpoint contract, a
      reference receiver, two troubleshooting entries.
      `spark.invaract.contract.metadata.*` tags every inferred draft's `extensions` (and each
      event's `metadata`), so enforcement's own events later carry the same keys and link back to
      the dry run; run-level facts stay on `spark.invaract.job.metadata.*` / `job.attributes`.
      Corrects an earlier doc claim that dry-run excluded row-level DML (it infers from it,
      weakly). Open: redaction of locations/schemas in events; the receiving contract
      repository (separate repo).
- [x] **Dry run hardened as the migration path: the contract it drafts lets its own job through**
      (`contract`, `verification-core`, every adapter; "From dry run to enforcement" in
      docs/CONTRACT_MODEL.md). Running real jobs through dry run -> save -> enforce found that most
      contracts did not survive it. Fixed: YAML that read back as something else; a location that
      named one day's folder (now a placeholder, `landing/{yyyy-MM-dd}`, matched by shape); a merge
      that picked one write's save mode, format, options or columns, or refused to merge (now the
      weakest contract every write passes, with a note for each thing left out, and `required: false`
      on a dataset or column only some writes use); drafted date rules that held of one day; Python
      drafts that renamed the job's datasets and forbade empty values because none was empty that day.
      The self-check is now enforcement itself, run on the published YAML, and the merged contract is
      proved against every draft before it is called `MERGED`. With no sink the whole job's contract is
      in the log. `dev/collect-drafts` (`CollectDraftsCommand`, in the released jars) makes one contract
      per job from all its runs' events and says which jobs are ready; it replaces the script the
      platform guide had users paste. Found on the way: the Python package published part of a table
      when a contract column was both `required: true` and `nullable: true` and held an empty value.
- [x] **Follow-up: `controlTables` decides in both directions (`require_registered_control_type`)**
      (`contract`): `require_control_registration` refused a `CONTROL` dataset the platform had
      not registered, but nothing refused a registered control table declared anything else, so
      a readiness check's status table could be declared `DATA_ASSET` and be catalogued and
      shared as a data product. The new policy type (no properties) refuses a dataset at an
      active `controlTables` location not declared `CONTROL` (`DATA_ASSET`, `SOURCE`, or no type),
      matching locations and expiry through the same helper as `require_control_registration`.
      A new type, not a property of the old one, so no existing policy changes meaning and
      `InterpretedPolicy.RequireControlRegistration` keeps its binary shape. `OrgPolicyValidator`
      warns when the rule's document has no `controlTables` (each layer is evaluated on its own).
      Python jobs: `pythonio-adapter/python/tests/test_classification.py` runs a readiness check
      (reads a control table, writes a readiness signal) as a real job against the checker, under
      a policy with every classification rule, and the recorded case `org-policy-control-tables`
      holds the JVM and native checkers to the same refusal. Open, from the classification review:
      a readiness kind for outputs (`readinessFor`), publishing a readiness signal only after the
      assets it names, and cross-contract `CONTROL`-vs-`DATA_ASSET` contradictions in the lint.
- [x] **Follow-up: Python jobs scan their own code when they start (`INVARACT_LINT`)** (`pythonio-adapter`,
      `verification-core`, the lint): `report` publishes a `CODE_SCAN` event with every read or write the job's own code
      makes around the package (where it starts and ends, the function it is in, the call and what it resolves to, the
      rule, the path it names, the marker's reason, an id stable across edits); `enforce` also refuses the run before it
      reads anything, one `UNGOVERNED_DATA_ACCESS` per call no `# invaract: allow` explains, and scans modules imported
      while it runs before anything is published. A file it cannot parse, or none at all, leaves an enforced run not
      checked. invaract-lint gained the rich findings, `scan()`/`Scan` and `--format json`. See docs/PYTHONIO_ADAPTER.md,
      "The lint at run time".
- [x] **Follow-up: the lint made hard to get around, and strict mode (`INVARACT_STRICT`)** (`pythonio-adapter`,
      `verification-core`, the lint). Measured against a corpus, the lint missed 52 of 54 ways of writing a read or write
      other than the plain call and flagged 16 of 28 pieces of ordinary code; it now reads the code as Python does
      (`resolver.py`: scopes, aliases, references, values held in memory or in the temporary folder), from a catalogue of
      what reads and writes (`catalogue.py`) and a reader of SQL (`sqltext.py`), and reports what it cannot follow
      (`IVR005` another program, `IVR006` code built at run time) instead of passing it. Strict mode watches the run:
      Python's audit events for every file opened to write, moved or deleted, every SQLite database, connection and
      program, and wrappers around pyarrow's, Polars', DuckDB's and deltalake's compiled writers, taken from the same
      catalogue. `report` publishes a `CODE_SCAN` event of phase `RUNTIME`; `enforce` refuses the write before it happens
      (`UNGOVERNED_DATA_ACCESS`). `python/tests/strict_matrix.py` holds 152 ways of writing around the package, each run
      as a real job and held to what each layer says of it; five are seen only by the scan, four only by strict mode,
      none by neither. See docs/PYTHONIO_ADAPTER.md, "The lint, made hard to get around, and strict mode".
- [x] **Follow-up: closing what Python lets be closed** (`pythonio-adapter`: the package and the lint). Strict mode now
      also watches reads through the libraries' readers; h5py, netCDF4, PyTables, pyreadstat and `dbm`; every database
      driver's `connect`; pyarrow's filesystems; native code the job calls itself (`ctypes`, `cffi`) and its own
      compiled modules; sub-interpreters; what the job does between importing the package and opening its run; and
      the Python processes it starts. A reference to a compiled writer taken before the package was imported is given
      its wrapper when the run opens. A wrapper no longer leads to what it wraps, a run whose watch was taken off says
      so and, enforced, is not checked, and the scan reports code that reaches under the checks (`tampering`). A
      secret given by name is masked in findings. Strict mode is a package of small modules driven by the lint's
      catalogue, the lint's checker is split and tabled, and docs/PYTHONIO_LINT_AND_STRICT.md is the recipe for adding
      a library or an edge case. `strict_matrix.py` holds 226 techniques, run as real jobs on the oldest and newest
      supported Python: six seen only by the scan, seven only by strict mode, none by neither. See
      docs/PYTHONIO_ADAPTER.md, "Closing what Python lets be closed". Open: an operating-system guard (a user that can
      write only where the contract says) for what cannot be closed from inside Python: another program once started,
      and the job's own compiled code.
- [x] **Follow-up: attaching to Python jobs without the annotation** (`pythonio-adapter`; design
      docs/PYTHONIO_ATTACH_DESIGN.md). The wheel installs a start-up hook (`00_invaract_attach.pth`, on by default,
      `INVARACT_ATTACH=import` to switch it off) that attaches before a job's first line when a setting asks for Invaract,
      and `python -m invaract` launches a job with Invaract attached. `INVARACT_REQUIRE_RUN` reports, or ends not
      checked, a job that touched data and opened no run, and publishes what it touched (`observe` open, `invaract.run=none`);
      `INVARACT_AUTO_RUN` opens the run itself, so a job needs no annotation, publishing only if the job completed.
      `INVARACT_ATTACH_INCLUDE`/`EXCLUDE` say which programs are jobs. See docs/PYTHONIO_ADAPTER.md, "Attaching without
      the annotation". Open: a per-job contract map (one environment, many jobs), for platforms that cannot set
      `INVARACT_CONTRACT` per job.

---

## Phase 2 — Multi-Engine Support

### Objective

Extend verification engine to support multiple execution engines.

### Scope

- [x] Transformation IR abstraction: `ir` (engine-independent plan, expressions, lineage), used by every adapter
- [x] Engine-agnostic verification — staged in docs/MULTI_ENGINE_ADAPTERS.md
  - [x] Stage 1: engine-neutral logical type model (`contract.LogicalType`/
        `LogicalSchema`); the schema/input/output checkers and `ContractInference` no
        longer import Spark types; Spark mapping isolated in `SparkSchemas`, pinned to
        Spark's own output by `SparkSchemasSpec`. No verdict or message changed.
  - [x] Stage 2a: `verification-core` module extracted from `spark-adapter` (package
        names unchanged at that stage); seams for lineage-boundary
        types, `MutationKind`, `InferredWrite`
  - [x] Stage 2b: adapter SPI — `VerificationPipeline` (`verifyWrite` /
        `verifyStateChange` / `rejectUnverifiableWrite` / `requireOutputsWritten`) and
        `VerificationSetup` + `AttachSetup` + `ConfigSource` (neutral `InvaractConf` names;
        Spark spells them `spark.invaract.*`, Beam `--invaract<Name>`)
  - [x] Stage 2c: neutral package names (`com.invaract.verification`), no forwarding layer
  - [x] Stage 3: per-adapter capability declaration (`invaract-capabilities-<adapter>.yaml`),
        generated docs-site matrix with a drift test, `UNSUPPORTED_CONTRACT_FEATURE` fail-closed
  - [x] Stage 4: `adapter-testkit` — engine-neutral conformance scenarios (55 today) judged
        against each adapter's own declaration, as real jobs that may make several writes; a
        reference adapter on the SPI; deliberately broken adapters every scenario must catch;
        per-adapter conformance baselines; scenarios that attach the job through configuration alone
        (a contract from a kit-served registry, `ref://` locations from a location map and a location
        service, and the stops when either lacks what is asked), so `config.contractRegistry` and
        `config.locationRefs` are verified on every engine rather than attested, and a check that every
        neutral setting reaches each adapter through its engine's own configuration (2026-11-08)
  - [x] Stage 5: function canonicalisation — `ir.FunctionCatalog` + per-adapter `FunctionAliases`;
        non-determinism and seed handling read the catalog; Spark's table swept against Spark's own registry
- [x] Adapter pattern documentation: docs/ADDING_AN_ENGINE_ADAPTER.md (the process), docs/MULTI_ENGINE_ADAPTERS.md
      (the design), `dev/new-adapter` and `adapter-scaffold/` (a new module wired into the build, CI and
      release), and the `survey-engine-adapter` skill, which writes a feasibility survey before any code
- [x] Apache Beam adapter (`beam-adapter`, docs/BEAM_ADAPTER.md): checks a pipeline before it is submitted,
      through a wrapper runner named with `--runner`; files, BigQuery, Kafka, JDBC and Pub/Sub, batch and
      streaming; transformation-shape rules from Beam's schema transforms; conforms to 44 scenarios, the
      kit skipping the rest with the declaration's reason (no row-level DML, no checkpoints, analyses it
      does not offer); tested on Beam 2.60 to 2.77 in CI's version matrix, with a hand-over
      to Flink proven; a check-only mode (`--invaractCheckOnly=true`) checks an unmodified job in CI without running
      it or building its runner
- [x] Beam Python pipelines (docs/BEAM_PYTHON_ADAPTER.md): the `invaract_beam` package's wrapper runner writes the
      pipeline's portable form and runs a checker on it, which translates it with the Beam adapter's own
      translator; conforms to 44 scenarios (13 by refusing safely: transformation-shape rules and analyses are
      unsupported), real Python pipelines in CI's `beam-python` job, a matrix over Python SDK releases from 2.68
      that records the test pipelines afresh with each. A refusal's advice is the adapter's own
      (`UnverifiableOperation`), with the flag spelled for the SDK. The package's wheels for Linux and macOS carry the
      checker as a native program, so no Java is needed and a check takes about 0.02 s; they are attached to the rolling
      `jars-latest` release. Publishing them to PyPI is still to do
- [x] Every declared output must be written (`check.outputsWritten`): Beam refuses the pipeline before it
      runs; Spark reports at application end, with an opt-in failing exit status
- [ ] Python I/O adapter (docs/PYTHON_IO_ADAPTER_DESIGN.md, decisions settled 2026-11-01): Python jobs read and
      write through the `invaract` package (`@invaract.job`, `invaract.read`, `invaract.write`); outputs checked and
      staged, published together only when the run passed; no Java where jobs run (a native-image checker). First
      version: Parquet and CSV on local and mounted file systems
  - [x] Milestone 0: the checker as a GraalVM native image, passing the design's criteria (gating). `pythonio-adapter`'s
        `PythonIoCheck`, built by CI's `pythonio-native-checker` job: the same replies as the JVM on 27 recorded protocol
        cases, contracts, organisational policy, `ref://` locations and every built-in sink included; 6 to 15 ms a run;
        41 MB, 14 MB compressed (docs/PYTHONIO_ADAPTER.md)
  - [x] Milestone 1, the checker protocol: `open`, `read`, `write` and `written` (the empty values of a staged write,
        decision 3), `finish`, over Arrow's type names (`ArrowSchemas`, moved into verification-core); unverifiable
        writes refused; dry-run mode with merged drafts. 40 recorded cases, identical natively
  - [x] Milestone 2, the `invaract` package (`pythonio-adapter/python`): `job`, `run`, `read`, `write`, `reads`,
        `writes`; staging beside each location and publishing by rename, per save mode; the `INVARACT_*` settings; the
        dry-run migration path with `location=` (checked by the checker once a contract is in force). 91 pytest tests
        against the jar and the native program, the oldest supported libraries and the newest (CI's `pythonio-python`);
        the sink records survey's probe 14 kept as `examples/orders_job`
  - [x] Milestone 3, conformance: all 42 conforming scenarios also run as real Python jobs through the package
        (`PythonIoPackageConformanceSpec`, strict in CI's `pythonio-native-checker`), against the same baseline as the
        in-process run; the new `staged-publish` enforcement point (verification-core), so the user pages no longer say
        a refused Python run's earlier writes "have already happened"
  - [x] Milestone 4, `invaract-lint` (`pythonio-adapter/lint`): flags reads, writes, connections and file SQL made outside
        the package, by the names calls resolve to through imports; `# invaract: allow` exceptions; CI and pre-commit use;
        71 tests, mutmut 87.9% (CI's `pythonio-lint`, 80% floor)
  - [x] Milestone 5, the user guide and the release tooling: the docs-site guide "Use Invaract with Python Jobs" (with
        the Python column of the configuration reference and a troubleshooting entry); `release-python.yml`, which
        builds a native checker and a wheel on each of Linux x86_64 and aarch64 and macOS arm64 and x86_64, a pure-Python
        wheel carrying the checker jar (run with Java elsewhere) and `invaract-lint`, installs each and runs the example
        job with it, and publishes to PyPI by trusted publishing on a `python-v<version>` tag (docs/RELEASING.md)
  - [ ] The first release on PyPI: the one-time PyPI setup in docs/RELEASING.md, then the `python-v0.1.0` tag
  - [x] **Follow-fast (milestone 6):** Delta Lake and Iceberg outputs and inputs, each output committed in one transaction
        when the run passes, the table created if missing (`invaract[delta]`, `invaract[iceberg]`); plain-file outputs on
        HDFS (staged and renamed) and on object storage (copied, `_SUCCESS` last, Spark-style; decided 2026-11-03); reads
        from both. Tested locally, on S3 (moto) and on HDFS through a stand-in file system, oldest and newest library
        releases (CI's `pythonio-python`)
  - [x] Catalog registration (`check.catalogRegistration`, partial): an Iceberg table reports the catalog, namespace and
        table it is registered in, checked against a contract's `catalog:` requirement on reads and writes; files and
        Delta tables, named by their path, are unregistered. The catalog URI is not sent (it can hold credentials)
  - [x] Runtime data quality (`check.runtimeDataQuality`, a new engine-neutral capability every adapter declares; opt-in
        `runtimeDataQuality`): every row a job writes is held to its outputs' declared constraints before anything is
        published, evaluated by the package with Arrow compute. Partial: top-level fields. Spark and Beam declare it
        unsupported (they check before rows exist) and refuse constrained outputs when it is on
  - [x] Partitioned outputs (`check.partitioning`, a new engine-neutral capability; the contract's keys are ODCS's
        `partitioned`/`partitionKeyPosition`, with `partitionOverwriteMode` static or dynamic): written Hive-style for Parquet
        and CSV (local, HDFS, object storage), as partition columns for Delta and identity partitions for Iceberg, static and
        dynamic overwrites; partitioned inputs read with their keys typed as declared. Spark and Beam declare it unsupported
  - [x] Spark: hand a write's partition columns and overwrite mode to `check.partitioning` (`PartitioningSupport`, `partial`):
        file-source writes and inserts (Spark's own dynamic-overwrite rule; a converted Hive insert is dynamic), new data source
        tables, Delta `.save(path)` given `.partitionBy`, and V2 writes into tables partitioned by plain columns
        (`overwritePartitions` dynamic); any other write onto an output that declares partition keys is refused as
        `UNVERIFIABLE_WRITE` rather than passed unchecked. The kit's three partitioning scenarios now run on Spark.
        Then Delta and streams: a Delta `.save(path)` with no `.partitionBy` is held to the table's own partition columns,
        read from its log (none for a new table, or an overwrite with `overwriteSchema`, which Delta leaves unpartitioned),
        and a stream into a file, Delta or V2 sink to its partitioning; `foreachBatch`, console and Kafka streams state none
  - [x] Beam Java: `check.partitioning` (`partial`, docs/BEAM_ADAPTER.md D23): a write to one folder is unpartitioned,
        `FileIO.writeDynamic()` by `HivePartitions` (a helper the adapter ships, Spark's folder layout) is partitioned by its
        keys, a BigQuery write by its time-partitioning column; any other partitioned write is refused, and so is a declared
        `partitionOverwriteMode` on a write with no save mode (the kit accepts that refusal from a partial adapter,
        `Scenarios.partialRefusals`). Beam Python still declares it unsupported
  - [x] PostgreSQL outputs and inputs, through ADBC (`invaract[postgres]`, adbc 1.2 or later): location
        `postgresql://host/<database>/<schema>.<table>`, format `jdbc`, registered in the `jdbc` catalog; an output is staged
        in a session-temporary table and published in one transaction (created, `TRUNCATE`d for overwrite, inserted,
        committed), a refused run rolled back. Tested against a real server in CI, on the oldest and newest driver
  - [ ] Further databases (MySQL, SQL Server, Snowflake, ...) through their ADBC drivers, the same staging
  - [x] pandas frames written as declared where pandas cannot hold the declared type and no value changes (integers with
        missing values, dates, decimals, empty columns; never across kinds or time zones); `groupby` keys in the index written
        as columns; refusals noted in pandas' terms; `invaract.read(..., dtype_backend=)`. Other frame libraries unchanged
  - [x] pandas, second pass: dry runs write named index levels as `to_parquet` does and give `Decimal` columns precision 38;
        `invaract.check(frame, name)` (check-only, no run, no events); `invaract.read(..., chunksize=)` for every input kind;
        nested declared types as conversion targets; sparse columns; clear errors for duplicate and `MultiIndex` column names;
        notes for missing values in required columns, `period` and `timedelta`
  - [x] CSV options in the contract (`csv:` on a dataset, Spark's option names; capability `check.csvOptions`): the Python
        package reads and writes with them and reports what it used; refusals `INPUT_CSV_OPTIONS_MISMATCH`,
        `OUTPUT_CSV_OPTIONS_MISMATCH`; dry runs draft them. Spark checks it (below); so does Beam Java (below)
  - [x] Spark: hand a CSV read's and write's options to `check.csvOptions` (`CsvOptionsSupport`; Spark's defaults stand
        for options a job leaves unset; a streaming CSV sink's options are not reported, so the capability is `partial`)
  - [x] Beam Java: hand a `CsvIO` write's and parse's options to `check.csvOptions` (`partial`): the Commons CSV format each
        holds (delimiter, quote, escape, null text; a write's header unless it skips the header record, a read's when its
        `TextIO.read()` skips a first line); a declared option no step states (a plain TextIO file, a date or timestamp
        pattern) refuses the write as unverifiable. The kit's three CSV scenarios run for real on Beam Java
  - [x] Beam Python: `check.csvOptions` (`partial`, docs/BEAM_PYTHON_ADAPTER.md D12) for pandas CSV reads and writes
        (`ReadFromCsv`, `WriteToCsv`), now located: their path and pandas options, which the portable form leaves pickled,
        are stated on the step by the wrapper runner (`invaract_beam.pandas_csv`); the kit's three CSV scenarios run as
        real Python jobs
  - [x] JSON lines (`json`), ORC, Avro (`invaract[avro]`), Feather and Excel (`invaract[excel]`) inputs and outputs, laid out
        as Spark lays them out and partitioned Hive-style like Parquet; `excel` and `feather` added to the canonical formats;
        a location's extension names its format when nothing else does
  - [x] SQLite inputs and outputs through ADBC (`invaract[sqlite]`, adbc 1.2 or later): location
        `sqlite:///<path>/<table>`, format `jdbc`; staged in a private database file and published in one transaction
        on the target, which a refused run never touches; dates, timestamps and decimals stored as text and read back typed
  - [x] Input formats (capability `check.inputFormat`, `INPUT_FORMAT_MISMATCH`): an input's declared `format` checked against
        the format each read uses, on every adapter (Spark: a read named as a write to the same dataset is; Beam: the IO, or
        the parser a text read goes to, a text read satisfying csv, json or text; Python: the package's own read, a
        disagreeing `format=` refused before anything is read); dry runs draft each input's format
  - [x] Google Cloud Storage, Azure and a real HDFS cluster verified end to end in CI (`pythonio-storage`: fake-gcs-server,
        Azurite, a single-node HDFS): files, partitions, Delta and Iceberg. Found and fixed: `az://` never worked (pyarrow
        knows no `az://`), a Delta table on HDFS was staged as a local path, and GCS emulators named by
        `STORAGE_EMULATOR_HOST` were not used. A Delta table on GCS stays unverified: no emulator serves both pyarrow and
        delta-rs
  - [x] The protocol as a published contract: a JSON Schema for every request and reply
        (`schemas/pythonio/v1/protocol.schema.json`) that the recorded cases, the package's every request and reply in its
        tests, and the docs build (Ajv) are all held to; a protocol version on `open` and its reply, so a package and a
        checker from different releases stop the run instead of misreading each other; every request built in one module
        (`_protocol`); the reference docs/PYTHONIO_PROTOCOL.md, the contributor guide docs/PYTHONIO_PACKAGE.md, a typed
        public interface (`py.typed`) and the user reference "Python Package API"
  - [x] A Python job's events: a `WRITE` event for each output it publishes (rows, files, bytes, the Delta version or
        Iceberg snapshot its commit made) and a `JOB_SUMMARY` for every run, through a new `published` request; a publish
        that fails part way puts back the outputs a rename published, and an output whose commit cannot be undone keeps its
        `WRITE` event; documented in the notification sinks guide, "Events from a Python job"
- [x] A job's identity on every engine: the neutral settings `jobId` and `jobAttributes` (`key=value,...`), read by
      `VerificationSetup.identify` and spelled by each adapter (`spark.invaract.jobId`/`jobAttributes`, `--invaractJobId`,
      `--invaract_job_id`, `INVARACT_JOB_ID`, ...), so a sink groups any job's runs by `job.jobId` and the platform's
      `job.attributes`, which were Spark's alone
- [x] A dry run's contract metadata on every engine: the neutral setting `contractMetadata` (`key=value,...`, read by
      `VerificationSetup.contractMetadata`) goes into every draft's `extensions` and every dry-run event's `metadata`, spelled
      by each adapter (`spark.invaract.contractMetadata`, `--invaractContractMetadata`, `--invaract_contract_metadata`,
      `INVARACT_CONTRACT_METADATA`), which was Spark's alone (`spark.invaract.contract.metadata.<key>`, still read, and winning
      for a key set both ways)
- [x] `ref://` locations from a location service on every engine: `HttpLocationResolver` in verification-core
      (`GET <url>/locations/<id>` answering `{"location": ...}`, an optional bearer token read from the environment
      variable `locationTokenEnv` names, fail-closed), built by `VerificationSetup.resolveContractLocations` from the
      neutral `locationUrl` after the location map, and spelled by each adapter (`spark.invaract.locationUrl`,
      `--invaractLocationUrl`, `--invaract_location_url`, `INVARACT_LOCATION_URL`); tested through a real local service
      on Spark, Beam Java, Beam Python and Python jobs
- [ ] SQL adapter (a warehouse engine, e.g. BigQuery SQL or Trino): survey first with `survey-engine-adapter`
- [ ] dbt adapter: survey first with `survey-engine-adapter`

### Dependencies

- Phase 1 completion
- Engine-specific transformation plan specifications

---

## Phase 3 — Contract Registry & Governance

### Objective

Establish contract as a versioned, governed artifact.

### Scope

- [x] Contract registry design — docs/CONTRACT_REGISTRY.md, implemented
      as a separate repo (`mlltx/invaract-registry`) per its own
      "Two-repo split" reasoning, plus `registry-client` (this repo) and
      `spark-adapter`'s reflective `registry://<id>@<version>` resolution
      (`ContractSource.scala`) — proven end to end against a real Spark
      job by `./dev/registry-demo`, per CLAUDE.md's Critical Requirement
- [x] Version management — `invaract-registry`'s `RegistryStore`
      (atomic compare-and-swap registration) and `GET /contracts/{id}/versions`
- [x] Compatibility checking — every registration reuses `contract`'s own
      `ContractCompatibility.diff`/`.verifyVersionBump`, rejecting a
      declared version bump that doesn't match the actual scope of
      change unless overridden (see docs/CONTRACT_REGISTRY.md §5)
- [ ] Impact analysis — no UI/report beyond the `GET /contracts` listing
      the registry already exposes; explicitly out of scope for the
      current design (docs/CONTRACT_REGISTRY.md §9)
- [ ] Governance policies — the registry enforces *per-contract* version
      governance (above), but the *cross-contract* policies
      docs/CONTRACT_MODEL.md names ("every input must be some other
      contract's declared output," "no two contracts may target the same
      physical location") have no consumer of the registry evaluating
      them yet. The validation logic itself now exists, engine-independent
      — `com.invaract.contract.CrossContractValidator`/`CrossContractLintCli`
      (see Phase 1c's "Input and Output Types" work item), checking the
      `DATA_ASSET`-output-vs-`SOURCE`-input shape of this same gap against
      any `List[Contract]` a caller supplies. What's still missing is
      specifically a *registry-side* consumer feeding it a real registry
      listing — that integration lives in `mlltx/invaract-registry`, a
      separate repo, and remains unbuilt

### Dependencies

- Phase 1 completion
- Contract standard finalization

---

## Phase 4 — AI & Platform Integration

### Objective

Enable AI-ready verified metadata and platform integrations.

### Scope (Future)

- [ ] Verified lineage API
- [x] Machine-readable verification results: every event a check publishes (validation, write,
      inference, summaries) is JSON held to a published, versioned JSON Schema
      (`schemas/notification/v1/event.schema.json`, served by the docs site), which the engine's
      tests and the docs build validate every event against; `VerificationResult` in code
- [x] OpenLineage integration: every adapter publishes OpenLineage run events through its own configuration alone
      (`openLineageUrl`, `openLineageConfig`, `openLineageNamespace`): one run per job, its datasets named by the
      OpenLineage conventions with their schemas, column lineage where the adapter traces it, and the contract's verdict
      on each write (`invaract_contract`, `dataQualityAssertions`), a refused write ending the run `FAIL`. Delivery is off
      the job's thread, bounded, retried and circuit-broken; the conformance kit holds every adapter to it
      (`reporting.openLineage`). See docs/OPENLINEAGE.md
- [ ] AI agent interfaces
- [ ] Platform connectors (catalogues, lineage systems)

### Dependencies

- Phase 1, 2, 3 completion
- OpenLineage specification alignment

---

## Long-Term Roadmap

### Year 1 Goals
- Complete Phase 0-2
- Establish community
- Release v0.1.0

### Year 2 Goals
- Complete Phase 3-4
- Multi-engine support
- Platform integrations
- Release v1.0.0

### Year 3+ Goals
- Ecosystem maturity
- Industry standard adoption
- Contract registry ecosystem
- Enterprise integrations

---

## How to Contribute to This Roadmap

1. Open an issue for feature requests or concerns
2. Discuss in GitHub Discussions
3. Submit PRs to update this roadmap
4. Provide feedback on priorities

This roadmap is a living document and will evolve based on community feedback and project needs.
