# CVE / Dependency Vulnerability Remediation

This document is the developer-facing process for triaging and fixing the
security alerts GitHub reports against this repository's dependencies (as of
this writing, 238 open Dependabot alerts, accumulated with **no automated
remediation path**, since no `.github/dependabot.yml` existed until this
change). It complements — and is subordinate to — the correctness gates
already required by [CLAUDE.md](../CLAUDE.md): a dependency bump is a code
change like any other, and every gate that applies to a feature PR touching
`contract`/`ir`/`spark-adapter` applies to a CVE-fix PR touching the same
code.

## 1. How alerts get captured

GitHub's Dependabot alerts come from two independent pipelines in this repo,
and they support very different remediation paths:

| Ecosystem | How GitHub sees it | Automated fix PRs? |
|---|---|---|
| Scala/Java deps (`contract`, `ir`, `spark-adapter`, `plugin`, `runner`) | Submitted as `maven`-ecosystem entries by [`dependency-graph.yml`](../.github/workflows/dependency-graph.yml) (`scalacenter/sbt-dependency-submission`), each time `Test and Build` finishes on `main` (so after every push to `main`, once its test run has saved sbt's dependency cache for it to restore). Without this workflow the graph would be empty and Dependabot would see zero Scala dependencies. | **No.** Dependabot has no `build.sbt` updater — it can *see* vulnerable coordinates via the submitted graph, but cannot open a version-bump PR for them. These alerts are manual-only. |
| `docs-site/` npm deps | `docs-site/package-lock.json`, parsed natively. | Yes, once `dependabot.yml` is configured (see §4). |
| `contributor-docs/` npm deps | `contributor-docs/package-lock.json`, parsed natively. | Yes, same — but only since §7l: it was missing from `dependabot.yml` until then. |
| GitHub Actions pins (`.github/workflows/*.yml`) | Parsed natively. | Yes, same. |

This asymmetry is almost certainly why the count is 238: Spark's own
dependency tree (Hadoop client, Jackson, Netty, Guava, Avro, Arrow, Jetty,
commons-*, etc.) is large, `spark-adapter` alone pulls in Delta, Iceberg,
Hive, and ClickHouse connector runtimes for testing, and none of it had any
outlet before now. Treat the raw 238 as a starting inventory, not a
prioritized list — most of it needs bucketing before it needs fixing (§2).

## 2. Triage: would a downstream user actually inherit this?

The single most important question for any alert against `contract`, `ir`,
or `spark-adapter` — the three modules actually published as Maven
artifacts (`com.invaract %% invaract-contract/invaract-ir/invaract-spark-adapter`,
per each module's `mimaPreviousArtifacts`; see CLAUDE.md's "What's the
product" section) — is **not** severity, and not even "is it shipped
somewhere." It's: *if a real user adds one of these three coordinates as a
dependency in their own build, does Maven/Ivy's own resolution actually
pull the vulnerable jar onto their classpath?* That's determined entirely
by which Ivy/Maven **scope** the dependency was declared with, and only
one scope answers yes:

- **`compile` (the default — unscoped in `libraryDependencies`)**
  propagates transitively to every downstream consumer. This is the
  *only* bucket where "our users would inherit the CVE" is literally
  true, and it should outrank every other prioritization signal,
  including CVSS severity: a Moderate alert here matters more than a
  Critical one in the buckets below.
- **`% "provided"`** appears in the published POM (confirmed empirically —
  `contract`'s generated POM correctly emits `<scope>test</scope>` for
  its test deps, so the sbt→POM scope mapping is real and trustworthy)
  but Maven's own resolution rules make `provided` **non-transitive by
  definition** — a consumer does not inherit it through us. In practice
  it's supplied by whatever Spark cluster the user already deploys to,
  which is a real vulnerability surface, but it's *theirs*, sourced from
  their own Spark install, not delivered by our artifact. Track it (it
  constrains which Spark versions we can honestly claim to support), but
  don't rank it as "our users inherit our CVE."
- **`% "test"`** is excluded from the published POM entirely — not
  merely non-transitive, genuinely absent from the dependency list a
  consumer ever sees. Zero inheritance risk, by construction. This is
  pure CI/dev-machine attack surface (see bucket 3 below).

**How to check, concretely**: look at the scope in that module's
`build.sbt` (`libraryDependencies`, unscoped = compile), or run
`sbt publishLocal` and read the generated `.pom`'s `<scope>` tags
directly — don't infer from the advisory or from "is it declared in this
file," since `provided`/`test` both *are* declared and both still fail
to reach a consumer.

**What this means concretely for this repo today**: walking
`contract`/`ir`/`spark-adapter`'s own `build.sbt` files, the *entire*
externally-facing (compile-scope) dependency surface across all three
published artifacts is a single coordinate — `org.yaml:snakeyaml:2.2` in
`contract`. `ir` declares no external compile dependency at all.
`spark-adapter` declares zero compile-scope dependencies of its own —
`spark-core`/`spark-sql` are `% "provided"` there, and everything else
(Delta/Iceberg/Hive/Avro/ClickHouse/H2) is `% "test"`. So the practical
triage rule for this repo: **check `snakeyaml` first, every time**, before
touching anything else in the Scala/Maven bucket — it's the one place a
CVE would genuinely travel into a real user's build.

One more distinction worth being explicit about, since it's easy to
conflate: `plugin` and `runner` are never consumed as a Maven dependency
by anyone (see CLAUDE.md's "What's the product" section — they're the
demo transformation and the demo job harness, not libraries). It doesn't
matter what scope *they* declare something at — nobody's `build.sbt`
ever writes `"com.invaract" %% "invaract-spark-runner" % "..."`. A CVE in
`runner`'s compile-scope Spark tree (it's the one module that pulls Spark
in unscoped, since it actually runs `spark-submit`) matters only for
whoever runs *that specific assembled jar* — this repo's own `./dev/test`
demo, or a real regression per `./dev/regression` — not for "a real
Invaract user" in the library-consumer sense. Keep those two audiences
separate; §7 shows a worked case where this distinction changed the
actual priority.

### Everything else: bucket by blast radius on our own CI/dev machine

Once the externally-facing check above clears an alert (or confirms it's
`compile`-scope and genuinely urgent), the rest is about limiting how much
time gets spent on lower-stakes alerts — CVSS severity still isn't the
whole story, since most of this remaining surface is deliberately not
shipped to anyone:

1. **`spark-adapter`'s `snakeyaml`-equivalent**: n/a today (see above —
   this bucket is empty for `spark-adapter`/`ir` right now, and 1
   coordinate for `contract`). Kept as its own numbered bucket so a
   future *new* compile-scope dependency lands here automatically.
2. **`provided`-scope in `contract`/`ir`/`spark-adapter`/`plugin`**
   (`spark-core`/`spark-sql`) — real, but non-transitive per the
   mechanism above; track for "which Spark versions can we honestly
   support," not as user-facing urgency.
3. **`test`-scope in `contract`/`ir`/`spark-adapter`** (`scalatest`,
   `json-schema-validator`, Delta/Iceberg/Hive/Avro/ClickHouse connector
   runtimes, H2, the Arrow `dependencyOverrides`) — CI/dev-machine attack
   surface only. Real, but lowest urgency of the Scala tier: fix on a normal
   cadence, don't treat as an incident.
4. **`docs-site/` and `contributor-docs/` npm deps** — these build the two
   documentation sites, not the verification engine (see CLAUDE.md's "What's
   the product" section). Prioritize normally, but a CVE here never blocks
   an engine release.
5. **GitHub Actions pins** — CI supply-chain risk (a compromised action
   version could exfiltrate secrets or tamper with a build). Treat like
   bucket 1 despite being "just tooling" — this is the one category where
   underestimating harness/CI status is a real mistake.

Record both which bucket an alert falls into *and* whether it clears the
"would a downstream user inherit this" check above — together they're
most of the prioritization decision.

## 3. Reporting

- **System of record**: the repo's Security tab (Dependabot alerts) stays
  authoritative — don't fork the list into a spreadsheet that will drift.
  Use labels/milestones on the PRs that close each alert (Dependabot does
  this automatically for npm/Actions PRs it opens).
- **Cadence**: triage new alerts weekly (Dependabot's own PRs surface on
  their configured schedule — see §4). For the manual Scala bucket, do a
  standing review pass at least monthly, since nothing else will prompt it.
- **Accepted-risk exceptions**: some alerts will have no available fix (a
  connector runtime pinned to the only version compatible with this Spark
  build, an unfixed transitive CVE with no patched release yet). Don't let
  these sit as silent unaddressed alerts — document them explicitly, the
  same way `mimaBinaryIssueFilters` requires a documented reason for every
  accepted MiMa break (see `spark-adapter/build.sbt`'s comment style). A
  short comment at the point of the pin (why, what CVE, what's blocking the
  fix, when to re-check) is enough; it's what already happens for every
  other "pinned for a reason" dependency in this repo's `build.sbt` files.
- **Escalation**: a critical/high alert in bucket 1 or 5 (§2) that has an
  available fix should not wait for the weekly/monthly cadence — fix it as
  soon as it's triaged.

## 4. Remediation workflow, by ecosystem

### npm (`docs-site/`, `contributor-docs/`) and GitHub Actions — now automated

`.github/dependabot.yml` (added alongside this document) configures weekly
version-update PRs for these ecosystems, grouped by minor/patch so
routine bumps land as one PR instead of dozens, while majors (an Astro
major, especially) still arrive as their own PR for manual review —
those can carry real breaking changes and shouldn't be batch-merged blind.
Security-relevant updates Dependabot opens outside that schedule (its normal
behavior for alerts with a known severity) are not blocked by the grouping.

These PRs go through the exact same `pull_request`-triggered CI as any other
PR (`test.yml`'s full matrix, plus `docker-regression`) — nothing extra to
configure, since `docs-site` changes don't touch the mutation-testing
or MiMa jobs (those only run for `ir`/`spark-adapter`). `docs-site` changes
specifically must still pass `cd docs-site && npm run build`
(`deploy-docs.yml`) per CLAUDE.md's Documentation Policy — a Dependabot bump
that breaks the Starlight build is exactly what that gate exists to catch.

### Scala/Maven (`contract`, `ir`, `spark-adapter`, `plugin`, `runner`) — manual

No tool opens these PRs for you; work the alert list in the Security tab by
hand, one coordinate at a time:

1. **Identify whether the vulnerable jar is a direct or transitive
   dependency.** `sbt evicted` / `sbt dependencyTree` from inside the
   module shows the path.
2. **Direct dependency** (e.g. `contract`'s `snakeyaml`,
   `json-schema-validator`) → bump the version in that module's
   `libraryDependencies` directly.
3. **Transitive-only dependency** (most of `spark-adapter`'s alerts will be
   this — Jackson/Netty/Guava/etc. pulled in by Spark or a connector
   runtime, not declared by this repo) → prefer a `dependencyOverrides`
   entry over bumping the thing that pulls it in. `spark-adapter/build.sbt`
   already does exactly this for Arrow (bumped to 14.0.1 to fix a real JDK
   21 incompatibility in Spark's bundled 12.0.1) — same pattern, same file,
   for a CVE-motivated override. Document the CVE and the constraint the
   same way that comment documents the JDK issue.
4. **Do not bump Spark itself (3.5.1) to chase a transitive CVE.** It's
   pinned deliberately (see CLAUDE.md's Versions table and
   `docs/SPARK_ADAPTER.md`) and a Spark version bump is a project-level
   decision with its own compatibility survey, not a dependency patch — see
   `docs/ADDING_A_SPARK_CONNECTOR.md`'s Phase 0 process for the kind of
   investigation a version change of this size actually requires. Use
   `dependencyOverrides` for the transitive jar instead, as in step 3.
5. **Test-scope connector runtimes** (Delta/Iceberg/Hive/Avro/ClickHouse/H2)
   → same direct-vs-transitive logic, but confirm a newer version is still
   compatible with Spark 3.5.1/Scala 2.12 before bumping — every one of
   these versions in `spark-adapter/build.sbt` was pinned after checking the
   connector's own issue tracker for exactly this combination (see that
   file's extensive comments). A CVE fix that reintroduces one of those
   already-solved compatibility bugs is not a fix.

## 5. Guardrails: remediating without introducing new issues

This is the part of the ask that matters most, and the repo already has the
machinery for it — the same machinery CLAUDE.md requires for any change to
`contract`/`ir`/`spark-adapter`:

- **Batch by module and ecosystem, not by "the CVE backlog."** One
  coordinate bump (or one `dependencyOverrides` addition) per commit/PR.
  A single PR that bumps ten unrelated jars across three modules makes it
  impossible to tell which bump caused a downstream test failure or a MiMa
  break — and with 238 alerts, some bumps *will* cause exactly that.
- **`ir`/`spark-adapter` bumps go through the same bar as any code change.**
  Even though a dependency-version edit isn't hand-written logic, it can
  change runtime behavior your existing tests exercise. Run `sbt test` in
  the module; if the bump is anything beyond a trivial patch version, treat
  it as touching that module for the purposes of CLAUDE.md's Mutation
  Testing Requirement and run a scoped Stryker pass, since a transitive
  library behavior change can flip what your existing tests actually
  exercise even though you didn't touch a `.scala` file yourself.
- **Run `sbt mimaReportBinaryIssues` before pushing any `contract`/`ir`/
  `spark-adapter` bump.** A transitive version bump is exactly the kind of
  change CLAUDE.md's API Compatibility Requirement exists to catch when it
  isn't obviously safe — e.g. a `snakeyaml` bump that changes a type
  `ContractParser`'s public signatures expose, or a Spark minor-version jar
  swap that changes an inferred return type at a public boundary.
- **`./dev/test` is mandatory for anything touching `contract`/`ir`/
  `spark-adapter`/`plugin`/`runner`**, per CLAUDE.md's Critical Requirement
  — unit tests passing is not evidence the engine still verifies anything
  inside a real Spark job. Run it after every such bump, not just at the
  end of a batch.
- **`./dev/regression` for anything that could plausibly affect
  enforcement** — a Jackson/Netty/etc. override that changes serialization
  or reflection behavior is exactly the kind of "looks unrelated, isn't"
  change that could silently defang `ContractEnforcementRule` without
  breaking a single unit test.
- **CI's `summary` gate already covers all of this for every PR**,
  Dependabot's included, since Dependabot PRs are ordinary
  `pull_request`-triggered PRs — `test.yml`'s matrix, `docker-regression`,
  `mutation-testing`, and `api-compatibility` all run. Don't bypass or
  auto-merge Dependabot PRs against `contract`/`ir`/`spark-adapter`-adjacent
  ecosystems (there are none configured yet — see §4 — but if `maven`/sbt
  support is ever added here, this matters); auto-merge is reasonable for
  the npm/Actions minor/patch groups once `summary` is green, manual review
  otherwise.

## 6. What Dependabot alerts won't catch

Dependency version alerts only find *known-vulnerable versions* — they
don't find *unsafe usage* of an otherwise-fine version, so it's worth
checking dependency call sites for this pattern independent of the alert
backlog. One example investigated while writing this doc, not from a
Dependabot alert: `ContractParser.scala` parsed contract YAML via
`new Yaml().load(...)` — SnakeYAML's default `Constructor` rather than
`SafeConstructor`.

**Important correction, found by actually testing it rather than assuming
from the class name**: this is *not* a live exploitable gap in the version
pinned here. SnakeYAML 2.2's `Yaml.load` rejects `!!`-tag-directed class
resolution during composing by default (a `TagInspector` check added
library-wide as the real fix for CVE-2022-1471) — confirmed empirically:
both the default `Constructor` and `SafeConstructor` throw the identical
`ComposerException: Global tag is not allowed: ...` for a
`!!java.net.URL`-tagged document, because the check happens in the shared
Composer stage, before either constructor's own class-resolution logic
runs at all. No input distinguishes the two loaders for this vector on
2.2. `ContractParser` was switched to `SafeConstructor` anyway (see its
`newSafeYaml` comment) as defense-in-depth — a positive allowlist that
doesn't depend on that `TagInspector` default staying in force — not
because the prior code was actively exploitable. Verified via the
`contract` module's full test suite (48/48, unchanged) and
`sbt mimaReportBinaryIssues` (clean; the change is a private method) run
directly in-session; `./dev/test`'s real-Spark run was not — this
environment has no Spark distribution installed, and pulling one down
solely to validate a private-method change scoped entirely to `contract`
was judged disproportionate. CI's own `test.yml` matrix runs it on push.

## 7. Worked example: the 8 critical alerts

GitHub's 8 critical Dependabot alerts, worked end-to-end per §4/§5's
process, produced three real lessons worth keeping alongside the process
itself — found by actually running the tests and actually checking Maven
scope, not by reading the advisory and assuming a version bump is safe
or that "critical" means "our users are exposed":

| Artifact | Module(s) | Scope | Downstream-inherited? (§2) | Before | After | CVE |
|---|---|---|---|---|---|---|
| `org.apache.avro:avro` | `plugin`, `runner`, `spark-adapter` | `provided` (`plugin`/`spark-adapter`), compile (`runner`) | **No** via `plugin`/`spark-adapter` (non-transitive); n/a via `runner` (never a dependency) | 1.11.2 | 1.11.4 | CVE-2024-47561 |
| `org.apache.zookeeper:zookeeper` | `plugin`, `runner`, `spark-adapter` | same as above | same as above | 3.6.3 | 3.9.2 | CVE-2023-44981 |
| `org.codehaus.jackson:jackson-mapper-asl` | `spark-adapter` | `test` (via `spark-hive`) | **No** — excluded from the published POM entirely | 1.9.13 | excluded (no fix exists) | CVE-2019-10202 |
| `org.apache.derby:derby` | `spark-adapter` | `test` (via `spark-hive`) | **No** — same as above | 10.14.2.0 | **not changed** — accepted risk (see §7k: later fixed on JDK 21+, this row's "no compatible version" finding was wrong) | CVE-2022-46337 |

**None of the 8 critical alerts were in the externally-facing (compile-scope,
`contract`/`ir`/`spark-adapter`) bucket §2 says to check first** — every one
was `provided` or `test`, confirmed empirically, not assumed: `unzip -l` on
`plugin`'s and `spark-adapter`'s own assembled jars shows zero `avro`/
`zookeeper`/`spark` classes bundled (`provided` genuinely isn't in the
jar, let alone propagated to a consumer), while `runner`'s assembled jar
has 13,230 such classes — but `runner` is never a Maven dependency of
anyone's. So a real user who depends on `com.invaract %% invaract-spark-adapter`
today would not have inherited a single one of these 8 criticals through
us, regardless of severity. That doesn't make the work worthless — Delta/
Iceberg/Hive/ClickHouse-dependent tests, `./dev/test`'s demo run, and this
repo's own CI all exercise these versions for real — but it does mean the
*next* alert to prioritize is whatever's flagged against `snakeyaml` (§2's
one true externally-facing coordinate today), not whatever GitHub happens
to label Critical elsewhere in the tree.

**A "safe" transitive bump broke something two hops away.** The
ZooKeeper 3.6.3 → 3.9.2 bump pulls a newer Netty (4.1.105.Final for 9
`io.netty` artifacts) that Ivy doesn't cleanly evict against the rest of
the tree's 4.1.96.Final — both versions end up on the classpath. Every
`ClickHouseConnectorSpec` write test started failing with
`NoSuchFieldError: Class io.netty.buffer.PoolArena does not have member
field 'int chunkSize'`, because `arrow-memory-netty` (already pinned
in `spark-adapter/build.sbt` for the JDK 21 fix) reflects into
Netty-internal fields that only exist in the specific version it was
validated against. Fixed by explicitly pinning those 9 `io.netty`
coordinates back to 4.1.96.Final alongside the ZooKeeper bump — running
only the two modules that actually declare Delta/Iceberg/Hive/ClickHouse
as test deps (`plugin`/`runner` don't touch Arrow at all, and their own
test suites passed with the ZooKeeper bump alone) would have missed this
entirely. This is exactly why §5 says to run the real test suite after
every bump, not just trust that a "transitive-only" dependency can't
affect anything else on the classpath.

**Sometimes there really is no fix, even when a newer artifact exists.**
Derby 10.17.1.0 is the only version on Maven Central that actually fixes
CVE-2022-46337 (the advisory's other named fixed releases —
10.14.3/10.15.2.1/10.16.1.2 — were apparently never published; see
[DERBY-7178](https://issues.apache.org/jira/browse/DERBY-7178)). It was
tried anyway, JDK 21+-only (Derby's own release notes say 10.17 doesn't
support Java below 21) — and it broke `HiveConnectorSpec` outright:
`unzip -l` on the actual jar shows Derby restructured its packaging
between these releases, and 10.17.1.0 no longer contains
`org/apache/derby/jdbc/EmbeddedDriver.class` at all, while Hive 2.3.9's
own metastore code hardcodes that exact class name. There is no version
of Derby that is simultaneously CVE-2022-46337-fixed and compatible with
this Hive version's metastore client. This is left as a **documented
accepted risk** (see `spark-adapter/build.sbt`'s comment at the
`dependencyOverrides` block) rather than forced through: the mitigating
factor is that `HiveConnectorSpec`'s embedded-metastore JDBC URL
configures no LDAP authenticator at all, so the specific vulnerable code
path is never reachable through this module's own tests regardless of
version — but the alert itself stays open until Hive's own metastore
client moves off this Derby generation, which isn't something a
dependency override can fix.

Verification for all four: `spark-adapter`'s full suite (286/286,
twice — once to catch the Netty regression, once clean after fixing it),
`plugin`'s suite (4/4), `sbt mimaReportBinaryIssues` skipped for
`spark-adapter` specifically since the diff is 100% `build.sbt` (no
`.scala` touched, so binary API cannot have changed) but run for
`contract` per §6, and the actual shipped jars inspected directly
(`unzip -l`/`dependencyTree`) rather than trusting the build log — the
`invaract-spark-runner.jar` DemoJobHarness assembles resolves
`avro:1.11.4`/`zookeeper:3.9.2` for real, and `jackson-mapper-asl` is
confirmed absent (`0` matches) from the assembled `spark-adapter` jar.

## 7a. Worked example: a high-severity batch, and a three-deep regression chain

The next batch — a mix of high-severity alerts across `plugin`/`runner`/
`spark-adapter` — is the clearest illustration yet of why §5 insists on
running the real suite after every bump, not trusting that a fix is safe
because the reasoning sounds right. One coordinate bump here triggered a
chain of three distinct regressions, each only visible by actually
running `spark-adapter`'s full suite and reading the real exception —
never by inspecting the diff or trusting the previous fix's success.

| Artifact | Module(s) | Before | After | CVE(s) |
|---|---|---|---|---|
| `org.apache.avro:avro` (already fixed, unaffected by this batch) | — | — | — | — |
| `org.codehaus.jackson:jackson-mapper-asl` (XXE, #34) | `spark-adapter` | already excluded | no change needed | CVE unspecified — same artifact already excluded entirely in the critical-alert pass |
| `com.google.protobuf:protobuf-java` (#205/#131/#52) | all three | 3.19.6 | 3.25.5 (see §7g — this row originally recorded "already fixed", which was wrong) | CVE-2024-7254 |
| `commons-io:commons-io` (#206/#132/#53) | all three | already 2.16.1 (fixed) | no change needed | CVE-2024-47554 (fixed 2.14.0) — same eviction story |
| `org.apache.ivy:ivy` (#191/#117/#38) | all three | 2.5.1 | 2.5.2 | CVE-2022-46751 (XXE) |
| `io.netty:*` (16 artifacts, #223/#149/#73, #208/#134/#57, + more) | all three | 4.1.96.Final | 4.1.132.Final | CVE-2025-24970 (SslHandler), CVE-2026-33871 (HTTP/2 CONTINUATION flood) |
| `org.apache.arrow:arrow-{vector,memory-core,memory-netty}` (not itself alerted — broke as a side effect) | `spark-adapter` | 14.0.1 | 17.0.0 | n/a — required by the Netty bump above, not a CVE fix in its own right |
| `com.fasterxml.jackson.core:{jackson-core,jackson-databind,jackson-annotations}` (not itself alerted — broke as a side effect) | `spark-adapter` | Spark's own 2.15.2 | pinned back to 2.15.2 | n/a — Arrow 17.0.0 tried to pull 2.17.1; pinned back down |
| `org.apache.thrift:libthrift` (#35/#36) | `spark-adapter` | 0.12.0 | 0.13.0 | CVE-2019-0205 fixed; CVE-2020-13949 left as accepted risk (0.14.0's fix is incompatible with Hive 2.3.9) — **later fixed, see §7m** |

**Three alerts needed zero code change.** `jackson-mapper-asl`'s XXE
alert (#34) is against the exact artifact already excluded entirely for
its earlier CVE-2019-10202 alert — one exclusion, multiple alerts closed.
`protobuf-java` and `commons-io` both already resolve, tree-wide, to
versions past their fix floor (`3.19.6` and `2.16.1` respectively); the
vulnerable nodes GitHub's graph still shows are evicted losers, never on
the real classpath. Worth checking before assuming every alert needs a
`build.sbt` edit.

**The regression chain, in the order it was actually found:**

1. **Netty 4.1.96.Final → 4.1.132.Final alone**: broke `ClickHouseConnectorSpec`
   with the identical `NoSuchFieldError: ... PoolArena ... 'int chunkSize'`
   from §7's Arrow lesson — except this time pinning Netty back to
   4.1.96.Final wasn't an option, since 4.1.96.Final is exactly what's
   vulnerable. Root-caused properly this time instead of just reverting:
   Netty's own PR #13613 restructured `PoolArena` (moved `chunkSize` out
   of it, into a `SizeClasses` field) somewhere around Netty 4.1.7x —
   meaning `arrow-memory-netty:14.0.1` was never going to survive *any*
   Netty version modern enough to carry these CVE fixes, independent of
   which one got picked. Confirmed against Arrow's own issue tracker
   (apache/arrow#36713, apache/arrow#39265), which points at Arrow 17.0.0
   as the version that fixed this on Arrow's side.
2. **Arrow 14.0.1 → 17.0.0 fixed that — and broke almost everything else.**
   245→286 tests now failing in 15 seconds (a real run takes minutes),
   the signature of a startup-level break, not scattered test failures:
   `JsonMappingException: Scala module 2.15.2 requires Jackson Databind
   version >= 2.15.0 and < 2.16.0 - Found jackson-databind version
   2.17.1`. Arrow 17.0.0's own dependency management pulls a newer
   Jackson (2.17.1) that wins eviction over Spark 3.5.1's own 2.15.2 —
   and Spark's `jackson-module-scala_2.12:2.15.2` (untouched, still on
   the classpath) enforces that version range in a static initializer
   that Spark's own error-formatting path (`ErrorClassesJsonReader`)
   depends on, so the break surfaced everywhere an exception got
   formatted, not just in Arrow-adjacent tests.
3. **Pinned `jackson-core`/`jackson-databind`/`jackson-annotations` back
   to 2.15.2** — what `jackson-module-scala` actually needs and what
   Spark 3.5.1 already ships — overriding Arrow's newer preference.
   `spark-adapter`'s full suite finally passed clean, 286/286, on the
   third attempt.

Each of the three attempts was verified by actually running the suite,
not by inspecting the diff or by extrapolating from the previous fix's
success — the second regression in particular (Jackson) was not
predictable from the first one's lesson (Netty/Arrow) at all; it's a
different dependency, a different mechanism, only visible by running the
real tests again after the "fix" for the first problem.

`libthrift` got the same Derby-style check as before: 0.14.2 (the
version needed for CVE-2020-13949) repackages `TFramedTransport` into a
`layered` subpackage — confirmed via `unzip -l` across every 0.1x
release, which pinpointed 0.14.0 as exactly where the move happens —
while Hive 2.3.9's compiled code references the pre-0.14.0 package by
name. 0.13.0 fixes CVE-2019-0205 alone while keeping the old package, so
that's what shipped; CVE-2020-13949 is accepted risk, same reasoning
pattern as Derby (not reachable — `HiveConnectorSpec` runs Hive's
*embedded* metastore, never a real Thrift RPC server that could receive
the malicious-client payload this CVE describes).

## 7b. Worked example: a second high-severity batch, a clean run, and two new accepted risks

The next batch — a mix of alerts GitHub's own scan turned up against
artifacts already touched by §7a, plus several new ones — is a useful
contrast to §7a: same modules, same kind of coordinate bumps, but no
cascading regression this time, because the bumps were smaller and closer
to what had already been proven compatible.

| Artifact | Module(s) | Before | After | CVE(s) |
|---|---|---|---|---|
| `org.apache.zookeeper:zookeeper` | all three | 3.9.2 | 3.9.5 | CVE-2026-24308 (config-value log exposure), CVE-2024-51504 (Admin Server IP-auth bypass) |
| `io.netty:*` (same 16 artifacts as §7a) | all three | 4.1.132.Final | 4.1.136.Final | CVE-2025-55163 (MadeYouReset HTTP/2 DDoS), CVE-2026-44249 (IPv6 subnet filter bypass), plus ByteBuf-leak/infinite-loop DoS bugs in `SpdyHttpDecoder`/`Bzip2Decoder` |
| `io.airlift:aircompressor` | all three | 0.25 | 0.27 | CVE-2024-36114 (unchecked `sun.misc.Unsafe` access — JVM crash / memory leak) |
| `org.apache.commons:commons-lang3` | all three | 3.12.0–3.14.0 | 3.18.0 | CVE-2025-48924 (`ClassUtils.getClass` uncontrolled recursion) |
| `org.xerial.snappy:snappy-java` | all three | 1.1.10.3 | 1.1.10.4 | CVE-2023-43642 (`SnappyInputStream` unbounded chunk-length allocation) |
| `org.lz4:lz4-java` → `at.yawk.lz4:lz4-java` | all three | `org.lz4:lz4-java:1.8.0` | `at.yawk.lz4:lz4-java:1.11.1` | CVE-2025-12183, CVE-2025-66566 |
| `org.codehaus.jackson:jackson-mapper-asl` (XXE variant) | `spark-adapter` | already excluded | no change needed | — |
| `com.google.protobuf:protobuf-java` | all three | already 3.19.6 | no change needed | — |
| `commons-lang:commons-lang` (2.x — not itself alerted, found while researching the commons-lang3 CVE) | `spark-adapter` | 2.6 | **not changed** — accepted risk | CVE-2025-48924 also affects this pre-rename 2.x line |
| `com.google.guava:guava` | all three | 16.0.1 | 33.4.8-jre (see §7h — originally left as accepted risk, later reversed) | CVE-2018-10237 |

**Two alerts, again, needed zero code change**: the `jackson-mapper-asl`
alert this batch cites is a different CVE flavor (XXE) against the exact
artifact already excluded in §7 — one exclusion still covers it.
`protobuf-java` remains resolved at the already-fixed `3.19.6`, unchanged
since §7a.

**`lz4-java` needed an actual coordinate switch, not a version bump.**
The upstream `org.lz4:lz4-java` project is archived; no fix for either
CVE was ever published under that groupId. Confirmed directly against
Maven Central: `org.lz4:lz4-java:1.8.1`'s own POM is a real Sonatype
relocation pointing at `at.yawk.lz4:lz4-java`, the community fork that
continues shipping fixes (up through `1.11.1`, which covers both CVEs).
Rather than lean on Ivy to follow that relocation — sbt/Ivy's handling of
Maven relocation POMs has a history of being inconsistent — the old
coordinate was excluded outright and the fork added directly. Verified
concretely, not just assumed compatible: the fork kept the same
`net.jpountz.lz4` Java package namespace as the original (confirmed via
`unzip -l` on the rebuilt `invaract-spark-runner.jar` — 48 matching class
files), so Spark's own shuffle-compression code, a real code path
exercised by any shuffle stage even under `local[*]`, needed no changes
to keep working.

**Two new accepted risks, each for a different reason than Derby/libthrift's
"the fix breaks Hive" pattern:**

- **`commons-lang` (2.x)**: this is not the same artifact as
  `commons-lang3` above — the pre-rename `org.apache.commons.lang`
  package and `commons-lang3`'s `org.apache.commons.lang3` package
  coexist on the classpath and are not interchangeable, so old
  Hadoop-ecosystem code that imports the former can't simply be pointed
  at the latter. CVE-2025-48924 affects the 2.x line too (2.0–2.6, the
  same `ClassUtils.getClass` recursion bug, in the codebase
  `commons-lang3` was forked from) but no 2.x fix was ever released — the
  line is EOL, confirmed via multiple downstream trackers listing "no fix
  planned." Excluding it outright (the `jackson-mapper-asl` playbook) was
  considered and rejected here specifically because, unlike
  `jackson-mapper-asl`, this module's own source doesn't establish that
  nothing transitively needs `org.apache.commons.lang.*` — removing it
  risks a `NoClassDefFoundError` with no way to verify safety short of
  exercising every transitive code path that might reach it.
- **`guava`**: traced to its actual source rather than assumed —
  `sbt Test/dependencyTree` shows it arrives via
  `org.apache.curator:curator-client:2.13.0`, which backs Spark's
  ZooKeeper-based standalone-cluster recovery mode
  (`spark.deploy.recoveryMode=ZOOKEEPER`). CLAUDE.md's Execution Model
  has every test and the demo harness running against a `local[*]`
  master, which never touches this code at all. That's a materially
  different situation from every other override in this doc: a full
  suite pass couldn't actually *prove* a Guava bump safe here, because if
  Curator's own code (compiled against Guava 16.0.1's decade-old API
  surface) never loads under `local[*]`, an incompatibility simply
  wouldn't surface as a test failure regardless of whether it's real — a
  green run would be confirming nothing. Combined with the CVE's
  Moderate severity (§2's lowest-urgency tier), left as an accepted risk
  rather than pushed through on a test result that couldn't actually back
  it up.

**No regression this time** — `spark-adapter`'s full suite passed
286/286 on the first attempt for the ZooKeeper/Netty/aircompressor/
commons-lang3/snappy-java bumps, and again on the first attempt once the
`lz4-java` fork switch was added. The Netty delta here (4.1.132.Final →
4.1.136.Final, four patch versions) was far smaller than §7a's 96 → 132
jump that broke Arrow, which is the likely reason nothing broke — but
this was *confirmed* by running the real suite both times, not inferred
from the delta being small.

**Deliberately not touched in this batch**, each held as its own future,
isolated pass given how much a single Netty/Arrow bump already cascaded
in §7a:

- Two `jackson-databind` CVEs (CVE-2026-54512, CVE-2026-54513 —
  `PolymorphicTypeValidator` bypasses) and one `jackson-core` CVE
  (GHSA-r7wm-3cxj-wff9 — async-parser number-length bypass), all fixed at
  `2.18.x`. This module's `jackson-core`/`jackson-databind`/
  `jackson-annotations` are currently pinned to `2.15.2` *specifically*
  because `jackson-module-scala_2.12:2.15.2` (Spark's own, unchanged)
  enforces that exact range — see §7a. `jackson-module-scala:2.18.8`
  does exist on Maven Central, so the fix is plausible, but it needs its
  own dedicated verification pass given this exact dependency corner's
  track record in §7a.
- The Spark History Server RCE (CVE-2025-54920, Direct dependency, High)
  — still held for its own isolated Spark 3.5.1 → 3.5.7 pass, per §7a.

## 7c. Worked example: a version-numbering jump, and a second CVE on an already-fixed artifact

A small batch, closing out most of what remained after §7a/§7b:

| Artifact | Module(s) | Before | After | CVE |
|---|---|---|---|---|
| `io.airlift:aircompressor` | all three | 0.27 (already fixed for CVE-2024-36114) | 2.0.3 | CVE-2025-67721 |
| `org.apache.thrift:libthrift` | `spark-adapter` | 0.13.0 | **not changed** — accepted risk (later fixed, see §7m) | CVE-2026-43869 |
| `org.apache.thrift:libthrift` (revisited) | `spark-adapter` | 0.13.0 | unchanged, already accepted per §7 (later fixed, see §7m) | CVE-2020-13949 (reconfirmed) |
| `com.google.protobuf:protobuf-java` | all three | already 3.19.6 | no change needed | CVE unspecified in this batch — already fixed |

**A second, distinct CVE landed on an artifact already bumped once.**
`aircompressor` was already moved to 0.27 in §7b for CVE-2024-36114; this
batch found CVE-2025-67721 still present *at* 0.27 — a different bug (a
crafted zero-offset input makes the Snappy/LZ4 decompressors copy from
not-yet-written positions in a *reused* output buffer, leaking prior
contents), fixed only in 2.0.3. Worth noting because Aircompressor's own
versioning jumped straight from the `0.x` line to `2.0.x` with nothing
published in between — exactly the shape of jump that broke Derby's and
libthrift's packaging in §7/§7a. Checked for the same failure mode before
trusting it, not assumed safe because the previous 0.27 bump had been:
`unzip -l` on both jars shows an identical class list end to end,
including the `io.airlift.compress.hadoop` adapter package Spark's own
codec integration actually calls into. Confirmed via the real suite
regardless (286/286) rather than resting on the jar comparison alone.

*(Correction: the reasoning in this paragraph — that testing a larger version
jump "would only teach the same lesson again" — was wrong. §7m tested it, found
the break was two classes wide, and fixed all three CVEs.)*

**A third Thrift CVE, and the clearest illustration yet that "the fix
breaks Hive" doesn't need re-testing every time.** CVE-2026-43869 (TLS
hostname-verification bypass in `TSSLTransportFactory.java`) is fixed in
`0.23.0` — a version *nine* minors past `0.14.0`, the exact point §7a
already proved breaks Hive 2.3.9's `TFramedTransport` package
expectations by testing it directly. There was no reason to re-run that
experiment at a larger delta to learn the same lesson again; accepted as
risk on that basis, plus an even more direct reachability argument than
CVE-2020-13949's: this CVE is specifically about certificate validation
on a *TLS* Thrift connection, and `HiveConnectorSpec`'s embedded
metastore never opens a real socket at all, TLS or otherwise — there's
no certificate to mis-validate, full stop.

**`protobuf-java` reconfirmed already-fixed** for whatever CVE this
batch's alert cited — still resolving to `3.19.6` tree-wide, unchanged
since §7a first found this.

## 7d. Worked example: the Jackson stack bump — held back three times, passed clean the fourth

The Jackson stack bump (`jackson-core`/`jackson-databind`/
`jackson-annotations`/`jackson-module-scala`, all moved together to
`2.18.8`) was deliberately kept out of every batch since §7a first
flagged it, specifically because that section's Netty→Arrow→Jackson
chain happened in this exact corner of the dependency graph. It got its
own fully isolated pass, run and verified before anything else touched
it.

| Artifact | Module(s) | Before | After | CVE(s) |
|---|---|---|---|---|
| `com.fasterxml.jackson.core:jackson-core` | all three | 2.15.2 | 2.18.8 | GHSA-r7wm-3cxj-wff9 |
| `com.fasterxml.jackson.core:jackson-databind` | all three | 2.15.2 | 2.18.8 | CVE-2026-54512, CVE-2026-54513 |
| `com.fasterxml.jackson.core:jackson-annotations` | all three | 2.15.2 | 2.18.8 | (moved in lockstep, not itself alerted) |
| `com.fasterxml.jackson.module:jackson-module-scala` | all three | 2.15.2 (unpinned, Spark's own default) | 2.18.8 | (moved in lockstep — this is what actually resolves the version-check conflict) |

**It passed clean, first attempt, both directions.** §7a's regression
happened because Arrow's *own* dependency management pulled a newer
Jackson than `jackson-module-scala` would tolerate — an unplanned side
effect of a different bump. This time the Jackson bump was the deliberate,
direct target, with all four related artifacts moved to a single
version that's actually a real `jackson-module-scala` release (`2.18.8`
exists as a genuine, matched set — confirmed on Maven Central before
touching anything), rather than one artifact racing ahead of what
another still expected. `spark-adapter`'s full suite passed 286/286 on
the first run; `plugin`'s passed 4/4. The lesson isn't "Jackson bumps are
actually safe" — it's that *this specific* bump was safe because the
four pieces that need to agree on a version were bumped as the matched
set they actually are, not because bumping Jackson is inherently
lower-risk than bumping Netty.

**`plugin` and `runner` needed the override added, not adjusted** — unlike
`spark-adapter`, neither had ever needed to pin Jackson before (no Arrow,
no prior regression to fix), so they were still resolving Spark's own
unpinned `2.15.2` default. Confirmed via `dependencyTree` that both
modules genuinely resolved the vulnerable version, even though this
alert batch (like the critical-alert Avro/ZooKeeper case in §7) only
named `spark-adapter/build.sbt`.

**Verified past the build log, one more time**: `runner`'s assembled
`invaract-spark-runner.jar` was rebuilt (`sbt clean assembly`, not just
relying on `assembly`'s own staleness check, which reported "up to date"
against a jar from *before* the Jackson bump on the first attempt — a
real trap this session hit directly) and the embedded
`com/fasterxml/jackson/databind/cfg/PackageVersion.class` was extracted
and inspected directly, confirming `2.18.8` is what a real
`spark-submit` of that jar would run. `spark-adapter`'s and `plugin`'s
own assembled jars, by contrast, are byte-identical before and after
this bump (confirmed via jar hash) — expected and correct, since their
Jackson override is `test`/`provided`-scope only, exactly like every
other CVE fix in those two modules; only `runner`'s compile-scope
dependencies actually ship.

## 7e. Worked example: the Spark version bump, and a fourth regression it uncovered

The Spark History Server RCE (CVE-2025-54920, GHSA-jwp6-cvj8-fw65) is a
Direct dependency, not a transitive jar — Spark's own event-log
deserialization bug, fixed in 3.5.7. There's no `dependencyOverrides`
workaround for a bug in Spark's own code, so unlike every other fix in
this document, this one is a real `sparkVersion` bump. It was held back
from every prior batch specifically because a Spark bump can shift many
other pinned transitive versions at once — confirmed necessary caution,
not just caution for its own sake, since it did exactly that.

| Artifact | Module(s) | Before | After | CVE |
|---|---|---|---|---|
| `org.apache.spark:spark-core`/`spark-sql` | `spark-adapter` (`provided`), `plugin` (`provided`), `runner` (compile-scope) | 3.5.1 | 3.5.7 | CVE-2025-54920 |
| `io.delta:delta-spark` | `spark-adapter` (`test`-only) | 3.2.0 | 3.3.3 | not itself CVE-driven — see below |

**Checked before touching it, not assumed:** fetched `spark-core_2.12:
3.5.7`'s own published POM and confirmed it still declares
`fasterxml.jackson.version=2.15.2` and `jackson-module-scala_2.12:
2.15.2`, identical to 3.5.1 — since `dependencyOverrides` always wins
regardless of what any POM in the tree declares, this ruled out the
bump reopening §7a/§7d's Netty→Arrow→Jackson conflict class before a
single test ran.

**It still found a real regression — just not the one already
guarded against.** `spark-adapter`'s full suite failed 1/286 on the
first attempt: `ContractEnforcementRuleSpec`'s
`.format("delta").saveAsTable()` case on a *brand-new* table started
failing Spark's own analysis with `Table ... does not support truncate
in batch mode.`, before `ContractEnforcementRule` ever got a chance to
run. Root-caused rather than reverted, the same discipline as §7a's
chain:

1. Confirmed it wasn't a stale-warehouse artifact or test-order
   collision — isolating just `ContractEnforcementRuleSpec` with a wiped
   `spark-warehouse/` reproduced it standalone, so it was real.
2. Diffed `TableCapabilityCheck.scala` and `DataFrameWriter`'s
   `saveAsTable` logic between Spark 3.5.1 and 3.5.7 directly (bytecode
   diff for the former, source fetch for the latter) — both were
   unchanged in the ways that would matter here; `SaveMode.Overwrite`
   still always builds `ReplaceTableAsSelect(orCreate = true)`
   regardless of whether the table exists, exactly as this module's own
   pre-existing test comment already documented.
3. The actual failing plan (`OverwriteByExpression` against a
   placeholder `DataSourceV2Relation` reporting neither `TRUNCATE` nor
   `OVERWRITE_BY_FILTER`) pointed at the target catalog, not Spark's
   analyzer: `delta-spark:3.2.0`'s `DeltaCatalog` predates whatever
   Spark 3.5.x point release changed about the DSv2 write path it
   exercises here. Checked delta-io/delta's own release metadata (each
   git tag's `build.sbt` sets `LATEST_RELEASED_SPARK_VERSION` — `3.2.0`
   was built/tested against Spark `3.5.0`; `3.3.3`, the newest published
   `delta-spark_2.12` release at the time, against `3.5.6`) rather than
   guessing a version to try.
4. `3.3.3` is also safely past the reason `3.2.0` was pinned in the
   first place: [delta-io/delta#3737](https://github.com/delta-io/delta/issues/3737),
   a `NoSuchMethodError` the issue's own thread isolates to exactly
   Scala 2.12 + Spark 3.5.1 + Delta 3.2.1, naming "upgrade past Spark
   3.5.3" as a workaround — moot at Spark 3.5.7.

Bumped `deltaVersion` to `3.3.3` alongside the Spark bump (both land in
the same commit, since the Delta move exists *because of* the Spark
move, not independently of it). `ContractEnforcementRuleSpec` alone then
passed 49/49; the full `spark-adapter` suite passed 286/286;
`plugin` (no Delta dependency, never hit this) passed 4/4 unchanged.

**Verified past the unit suites, per this repo's Critical Requirement**:
this environment didn't have a `spark-submit` binary on `PATH` at all —
`./dev/test`'s local-execution fallback path isn't a substitute for it
(it hit its own unrelated log4j2 classloading error, a pre-existing gap
in that fallback, not a regression from this change), so a matching
Spark 3.5.7 binary distribution was installed before treating anything
as verified. With real `spark-submit` in place: `./dev/test` passed,
`report.json` shows `"sparkVersion": "3.5.7"` and
`"contractVerification": {"status": "PASSED", "violations": []}`; and
`./dev/regression` passed both cases (2/2) — a satisfying transformation
still writes normally, and a violating one is still aborted with zero
bytes written, proving `ContractEnforcementRule` itself is unaffected by
either version bump, not just that a harness run completed.

## 7f. Worked example: a 14-alert moderate batch, a real Hive-version spike, and two duplicate alerts

The first batch drawn from the moderate tier rather than critical/high —
a useful test of whether this document's triage framework (§2) still
holds up once severity alone no longer forces the pace. All 14 alerts
named `spark-adapter/build.sbt` specifically.

| Artifact | Module(s) | Before | After | CVE(s) |
|---|---|---|---|---|
| `com.fasterxml.jackson.core:jackson-databind` (+core/annotations/module-scala) | all three | 2.18.8 | 2.18.9 | CVE-2026-59889, CVE-2026-54515 |
| `io.netty:netty-codec-http` (+15 other `io.netty` artifacts) | all three | 4.1.136.Final | 4.1.137.Final | CVE-2026-59903 |
| `org.apache.logging.log4j:log4j-core`/`log4j-api`/`log4j-1.2-api`/`log4j-slf4j2-impl` | `spark-adapter`, `plugin`, `runner` (newly added — see below) | 2.20.0 | 2.25.5 | CVE-2025-68161, CVE-2026-34477, CVE-2026-34480, CVE-2026-34479, CVE-2026-49844 |
| `com.google.guava:guava` | `spark-adapter`, `plugin`, `runner` (newly documented — see below) | 16.0.1 | unchanged, accepted risk | CVE-2020-8908 (new); CVE-2018-10237 (duplicate of an existing accepted risk) |
| `commons-lang:commons-lang` | `spark-adapter` | 2.6 | unchanged, already accepted | CVE-2025-48924 (duplicate of an existing accepted risk) |
| `org.apache.hive:hive-llap-common` | `spark-adapter` | 2.3.9 | unchanged, accepted risk | CVE-2024-23953 |
| `org.apache.hive:hive-exec` | `spark-adapter` | 2.3.9 | unchanged, accepted risk | CVE-2024-29869 |
| `com.fasterxml.jackson.core:jackson-databind` (EXTERNAL_PROPERTY creator bypass) | `spark-adapter`, `plugin`, `runner` | 2.18.9 | unchanged, accepted risk | GHSA-mhm7-754m-9p8w |

**Two of the fourteen were already-decided duplicates, not new work.**
The Guava DoS alert and the `commons-lang` recursion alert are the exact
same CVEs (CVE-2018-10237, CVE-2025-48924) §7b already investigated and
accepted as risk, with the reasoning already sitting in
`spark-adapter/build.sbt`'s own comments — Dependabot re-surfacing an
alert doesn't mean re-deriving the decision, just confirming the
existing one still applies (it does; nothing about the dependency tree
or this module's test reachability changed).

**A third Jackson-databind CVE in this batch has no available fix in the
2.x line at all**, a case this document hadn't hit before for Jackson
specifically: GHSA-mhm7-754m-9p8w (a `@JsonView` bypass for a creator
property that also carries `@JsonTypeInfo(include = As.EXTERNAL_PROPERTY)`)
was fixed only on Jackson's 3.x line (a different Maven groupId,
`tools.jackson.core` — a full migration, not a version bump) and was
never backported to 2.18/2.21. Accepted risk, same "no available patched
version" bucket as the Derby/`jackson-mapper-asl` precedents in §7,
just the first time this document has hit it for an *actively
maintained* library rather than an abandoned one.

**The real work of this batch was the Hive pair, and it's the first time
this document tried a fix and disproved it via a real test run rather
than reasoning about it up front.** Both Hive CVEs (CVE-2024-23953 in
`hive-llap-common`, CVE-2024-29869 in `hive-exec`) require Hive `4.0.x`
— a major-version jump from the `2.3.9` Spark 3.5.7's own `spark-hive`
bundles. Rather than assuming that's too large a jump (the instinct
`§7`'s Derby/libthrift entries warn against), it was tried: overriding
just `hive-exec`/`hive-llap-common`/`hive-llap-client` to `4.0.1`.
`Test/compile` passed — meaningless on its own, since this module never
imports Hive classes directly, only via reflection/class-name matching
(`WriteCommandSupport`'s own convention) — so the real check was running
`HiveConnectorSpec` for real. It failed all 14 of its own tests, 1 suite
aborted: `ClassNotFoundException:
org.apache.hadoop.hive.ql.metadata.HiveException` while Spark's
`HiveExternalCatalog` reflectively constructs itself. Root cause: only
three of the many `org.apache.hive` artifacts were overridden, leaving
the rest (`hive-common`, `hive-metastore`, etc., still pulled at `2.3.9`
by `spark-hive` itself) on the old version — a split-version classpath,
the same class of failure the Netty/PoolArena lesson in `spark-adapter/
build.sbt`'s own comments already warns about, just for a different
library. Overriding *every* `org.apache.hive` artifact to `4.0.1` to
close that gap would mean replacing `spark-hive`'s entire bundled Hive
client — no longer a transitive-CVE override at that point, but
reimplementing Spark's own Hive integration against a metastore-client
generation it was never built for. Accepted risk; reverted the override
back to `2.3.9` (implicit, via `spark-hive`'s own resolution) and
documented the finding directly in `spark-adapter/build.sbt`'s comment,
the same place Derby's and libthrift's own disproved attempts live.

**`plugin`/`runner` got the Jackson/Netty/log4j fixes and the Guava
accepted-risk documentation too, matching §7d's precedent** — this
alert batch named only `spark-adapter/build.sbt`, but `dependencyTree`
confirmed both modules resolve the identical vulnerable Jackson/Netty/
log4j/Guava versions via the same Spark dependency footprint. Hive and
`commons-lang` 2.x, by contrast, don't appear in `plugin`/`runner`'s
trees at all (neither module depends on `spark-hive`), so those two
stayed `spark-adapter`-only — confirmed via `dependencyTree`, not
assumed from the alert batch's own file list either way.

`spark-adapter`'s full suite passed 286/286 with the confirmed fixes in
place (Jackson `2.18.9`, Netty `4.1.137.Final`, log4j `2.25.5`, Hive
reverted to `2.3.9`); `plugin` passed 4/4. `runner`'s `sparkVersion`/
`deltaVersion` aren't touched by this batch, but its own log4j pin is
newly added here and does change what `invaract-spark-runner.jar`
bundles (compile-scope, like every other override in that module) — a
full `./dev/test` run with real `spark-submit` confirmed `Status: PASS`
and contract verification still passing after the rebuild.

## 7g. Correction: protobuf-java 3.19.6 was never past CVE-2024-7254's fix floor

§7a (and §7b/§7c, which repeat "already 3.19.6, fixed") recorded the
`protobuf-java` alerts (#205/#131/#52, one per module) as needing no code
change. That was wrong: `3.19.6` is the fix for the *older*
CVE-2022-3509/3510, but CVE-2024-7254 (GHSA-735f-pc8j-v9w8 — the parser
has no recursion limit when skipping nested unknown fields/groups or
handling `Any`/`MessageSet`, so a crafted message causes a
`StackOverflowError`) is only fixed in `3.25.5` (also `4.27.5`/`4.28.2`).
The `2.5.0` node being evicted (by `hive-metastore`'s edge) was true, but
the winner, `3.19.6`, is itself below the floor.

| Artifact | Module(s) | Before | After | CVE |
|---|---|---|---|---|
| `com.google.protobuf:protobuf-java` | all three | 3.19.6 (via `tink` from Spark, and `hive-metastore`) | 3.25.5 | CVE-2024-7254 |

Fixed with a `dependencyOverrides` entry in `spark-adapter`, `plugin` and
`runner`, staying on the 3.x line (no package or groupId change, so none
of the Hive/Thrift/Derby-style repackaging risk). Confirmed via
`show Test/dependencyClasspath` that all three modules resolve
`protobuf-java-3.25.5.jar`. Verification: `spark-adapter`'s full suite
(893/893), `plugin`'s (5/5), `./dev/test` (PASS, Spark 3.5.7, contract
verification PASSED) and `./dev/regression` (10/10). `mimaReportBinaryIssues`
was not needed: the diff is 100% `build.sbt`, no `.scala` touched.

Lesson: "already fixed" for a package with several CVEs must be checked
against *each* advisory's fix floor, not just the version that fixed the
first one seen.

## 7h. Reversal: Guava's "accepted risk" rested on an unchecked premise

§7b/§7f left `com.google.guava:guava:16.0.1` (CVE-2018-10237, alert #199 and
its per-module twins; also CVE-2020-8908 and CVE-2023-2976) as an accepted
risk, on the argument that its only source, `curator-client:2.13.0`, is
never loaded under `local[*]`, so a green suite couldn't prove a bump safe.
That premise was never checked against the jar itself. Checking it:

- `unzip -l curator-client-2.13.0.jar` shows 1,690 classes under
  `org/apache/curator/shaded/com/google/common` — Curator **bundles its own
  relocated Guava** and calls that copy. The unshaded
  `com.google.guava:guava:16.0.1` edge in its POM is not what Curator
  executes.
- A `javap -c` sweep of all three Curator jars (`client`/`framework`/
  `recipes`) extracted every remaining unshaded `com/google/common`
  reference (19) and checked each against Guava `33.4.8-jre`: every real one
  resolves. The only misses are `TypeToken` members whose descriptors are
  themselves relocated (`org/apache/curator/shaded/...`) — internal to the
  shaded copy and unresolvable against 16.0.1 as well, so not a regression.

| Artifact | Module(s) | Before | After | CVE(s) |
|---|---|---|---|---|
| `com.google.guava:guava` | all three | 16.0.1 | 33.4.8-jre | CVE-2018-10237 (fixed 24.1.1), CVE-2020-8908 (30.0), CVE-2023-2976 (32.0.0) |

One bump closes all three Guava CVEs; `failureaccess`/`listenablefuture`
arrive as new transitive deps, nothing else in the tree moves. The other
real consumer, Hive 2.3.9, is exercised for real: `HiveConnectorSpec`
passes 53/53. Full verification: `spark-adapter` 893/893, `plugin` 5/5,
`./dev/test` PASS (contract verification PASSED), `./dev/regression`
10/10, rebuilt `invaract-spark-runner.jar` confirmed to bundle Guava 33's
`failureaccess`. Diff is 100% `build.sbt`, so no MiMa or mutation run.

Lesson: an accepted-risk entry justified by "unreachable, therefore
unverifiable" should say what was actually inspected. Looking at the
vulnerable jar's real consumer (here, a one-line `unzip -l`) turned an
unverifiable claim into a verified one.

## 7i. Gap: `contract` was never covered by the Jackson passes (§7d/§7f)

A `jackson-databind` alert (`BasicPolymorphicTypeValidator.Builder.
allowIfSubTypeIsArray()` allowlist bypass; affected `>= 2.10.0 < 2.18.8`,
fixed `2.18.8`) looked already-fixed: §7d/§7f moved Jackson to `2.18.8`/
`2.18.9` in `spark-adapter`/`plugin`/`runner`. It wasn't. Resolving every
module's real `Test/fullClasspath` (not just the three that §7d named)
showed `contract` still on `jackson-databind-2.17.1`; `ir`, `fingerprint`,
`registry-client` and `notification-kafka` have no Jackson at all.

| Artifact | Module | Scope | Downstream-inherited? (§2) | Before | After |
|---|---|---|---|---|---|
| `jackson-{core,databind,annotations,dataformat-yaml}` | `contract` | `test` (via `json-schema-validator:1.4.1`) | **No** — the published POM has 0 Jackson references and `json-schema-validator` is `<scope>test</scope>` | 2.17.1 | 2.18.9 |

Worked in the usual order: the source, `json-schema-validator`, is used by
`ContractSchemaSpec`/`OrgPolicySchemaSpec`, so it can't be removed;
bumping it doesn't help — its newest 1.x release (1.5.9) still depends on
Jackson 2.18.3, below the floor, and 2.x/3.x are a different API
generation — so Jackson is pinned with `dependencyOverrides` in
`contract/build.sbt`, to the same `2.18.9` the other modules use, with
`dataformat-yaml` moved in lockstep (§7d's "matched set" lesson). `sbt
test` passed 499/499 and the resolved Test classpath shows all four
artifacts at 2.18.9. The diff is `build.sbt`-only, so MiMa and mutation
testing don't apply; `dependencyOverrides` isn't published, so the POM is
unchanged.

Lesson: a fix recorded for "the modules the alert named" is not a fix for
the *artifact* — when an alert names a coordinate, resolve it in every
module's classpath, including the ones with no obvious reason to have it.

## 7j. `commons-lang` 2.x re-checked: removal tried and disproved, risk now evidenced

The `commons-lang:commons-lang` alert (CVE-2025-48924, `>= 2.0 <= 2.6`, no
patched version) is the same CVE §7b/§7f accepted as risk, but that
acceptance rested on an unchecked "may be referenced, can't verify"
premise — the same shape §7h reversed for Guava. Re-checked properly, in
the §4 order:

| Step | Result |
|---|---|
| 1. Remove if unused | **Used.** A scan of all 230 jars on `spark-adapter`'s Test classpath finds 110 classes in 10 jars referencing `org/apache/commons/lang/` (Hive 2.3.9's `hive-common`/`-exec`/`-metastore`/`-serde`/`-shims-*`/`-llap-common`/`-storage-api`, plus Iceberg's shaded copy of one). Tried excluding it (`excludeDependencies += ExclusionRule("commons-lang", "commons-lang")`, session-only): `HiveConnectorSpec` aborts at startup, `NoClassDefFoundError: org/apache/commons/lang/StringUtils`. |
| 2. Bump the direct dependency | n/a — it is a direct dependency of Hive 2.3.9's own modules (via `spark-hive`), and Hive 4 breaks the metastore (§7f). |
| 3. Pin a patched version | **None exists** — 2.6 is the last 2.x release (EOL); the fix is only in `commons-lang3` ≥ 3.18.0 (already resolved at 3.18.0), a different package Hive's compiled code can't be pointed at. |
| 4. Report | Accepted risk, below. |

**Scope and inheritance (§2):** only `spark-adapter` resolves it (`plugin`,
`runner`, `contract`, `ir`, `fingerprint`, `registry-client`,
`notification-kafka` resolve only `commons-lang3` 3.18.0 or neither), and
only on the `test` classpath via `spark-hive` — never in a published POM, so
no downstream user inherits it.

**Reachability, from the bytecode rather than the advisory:** the CVE is
`ClassUtils.getClass(...)` throwing `StackOverflowError` on a very long
class-name string. Only two classes on the entire classpath reference
`ClassUtils` at all, and `javap -c` shows they call
`getAllInterfaces(Class)` (hive-metastore `RawStoreProxy`) and
`wrapperToPrimitive(Class)` (hive-serde `AvroLazyObjectInspector`) — both
take a `Class`, not a string, and neither is the vulnerable method.

**Risk rating:** upstream rates the CVE Medium (CVSS 6.5, availability-only:
a `StackOverflowError`, no confidentiality/integrity impact). For this
repo: **Low** — test-scope only, not shipped, the vulnerable method is not
called by any code on the classpath, and the embedded test metastore takes
no attacker-controlled input. Revisit when Hive's metastore client moves off
`commons-lang` 2.x; `spark-adapter/build.sbt`'s comment at this coordinate
carries the same evidence.

Lesson (same as §7h): an accepted-risk entry should say what was
actually inspected. Here it turned "might be needed" into "is needed, and
the vulnerable method is not called" with a jar scan, one `javap`, and one
short test run.

## 7k. Reversal: Derby 10.17.1.0 does work with Hive 2.3.9 — the earlier test never added `derbytools`

§7's "sometimes there really is no fix" case (CVE-2022-46337, Derby
LDAP-authentication bypass; affected `= 10.14.2.0` in this module) concluded
that Derby 10.17.1.0, the only published fixed release, "no longer contains
`org/apache/derby/jdbc/EmbeddedDriver.class` at all" and so breaks Hive
2.3.9's metastore. The `unzip -l` was accurate for `derby-10.17.1.0.jar`.
The conclusion was not, because the attempt only swapped that one artifact.
Looking at the companion jars (the same "inspect the real consumer"
lesson as §7h):

| Jar | `org/apache/derby/jdbc/EmbeddedDriver.class` |
|---|---|
| `derby-10.14.2.0.jar` | present |
| `derby-10.17.1.0.jar` | absent |
| `derbyshared-10.17.1.0.jar` | absent (arrives transitively from `derby`'s POM) |
| **`derbytools-10.17.1.0.jar`** | **present** — Derby 10.15+ moved it here |

| Step | Result |
|---|---|
| 1. Remove if unused | n/a — it is the embedded metastore's database; `HiveConnectorSpec`/`CatalogIdentitySupportSpec` use it. |
| 2. Bump the direct dependency | n/a — transitive via `spark-hive` (Hive 2.3.9); Hive 4 breaks the metastore (§7f). |
| 3. Pin | **Done, JDK 21+ only** — see below. |
| 4. Report | Residual accepted risk on JDK 11/17, below. |

**What was verified.** With `derby` overridden to `10.17.1.0` and
`derbytools` `10.17.1.0` added (test scope): `HiveConnectorSpec` 53/53 on
JDK 21. The full `spark-adapter` suite on JDK 21 (which also covers
`CatalogIdentitySupportSpec`'s in-memory Derby use) was still running when
this was first committed; its result is recorded in the follow-up note at
the end of this section. The alert's own suggested fix, `10.14.2.1`, does
not exist — 10.14.2.1, 10.14.3.0, 10.15.2.1 and 10.16.1.2 all 404 on Maven
Central; the published versions are 10.14.1.0, 10.14.2.0, 10.15.1.3,
10.15.2.0, 10.16.1.1 and 10.17.1.0, and only the last is fixed.

**The real constraint is the JDK, not the packaging.** Derby 10.17 needs
Java 21 (Derby's release notes; every class in `derby`/`derbytools`/
`derbyshared` 10.17.1.0 is class-file major version 63, i.e. Java 19+, so
JDK 11 and 17 cannot load it either way). CI's main `test` job runs `./dev/build`,
which runs `spark-adapter`'s whole `sbt test`, `HiveConnectorSpec` included,
on a JDK 11/17/21 matrix; every other `spark-adapter` job (mutation,
coverage, the Spark/Delta/Iceberg matrices, Docker) and the Dependabot
dependency-graph submission already run on 21. So `spark-adapter/build.sbt`
applies the override only when the build itself runs on JDK 21+
(`runningOnJdk21Plus`, parsed from `java.specification.version`):

- JDK 21+: `derby` pinned to `10.17.1.0`, `derbytools` `10.17.1.0` added
  at `test` scope. The Dependabot graph (JDK 21) sees the fixed version, so
  the alert clears.
- JDK 11/17: unchanged — still Spark's Derby 10.14.2.0.

Both branches were exercised rather than assumed: the parse expression was
evaluated over `1.8`/`8`/`11`/`17`/`21`/`22`/`25` and malformed input
(only 21+ is true; malformed safely means "no pin"), and with the threshold
temporarily raised so the condition was false, the module resolved only
`derby-10.14.2.0.jar`. (Overriding `-Djava.specification.version` does not
work for this — the JVM ignores it — so don't rely on that to test the
fallback.)

**Residual risk (JDK 11/17 test legs only).** Upstream rates the CVE
**Critical (CVSS 9.8)** — but only for LDAP-authenticated Derby
installations; the advisory lists affected `10.14.2.0`, `10.15.1.3`-`10.15.2.0`
and `10.16.1.1`, with fixes `10.14.2.1`/`10.15.2.1`/`10.16.1.2` that were
not on Maven Central (checked: all three 404; Apache's own download site
was not checked) — the advisory's mitigation for those JDKs is to build a
distribution from the release-family source branch yourself. For this repo the rating is **Low**, because: Derby 10.14.2.0
stays on those legs' *test* classpath only; test scope is not inherited by
a consumer of the published artifact. The
vulnerable path is `LDAPAuthenticationSchemeImpl`, which only runs when
`derby.authentication.provider` selects LDAP; `HiveConnectorSpec`'s embedded
metastore URL (`jdbc:derby:;databaseName=...;create=true`) and
`CatalogIdentitySupportSpec`'s in-memory URL set no authentication provider
at all. Drop the JDK condition once the CI matrix's minimum JDK reaches 21.

**Follow-up, verification result:** the full `spark-adapter` suite on JDK
21 with the pin in place passed 893/893 (41 suites, 0 aborted), including
`CatalogIdentitySupportSpec`'s in-memory Derby use. `sbt makePom` lists
`derbytools` only as `<scope>test</scope>` (and, being a
`dependencyOverrides` entry, the `derby` pin itself is not published at
all). Not run: a real JDK 11 or 17 build (only JDK 21 is installed in the
authoring environment) — the fallback branch was verified by forcing the
condition false on JDK 21, so CI's 11/17 matrix legs are the first real
exercise of it. `./dev/test`/`./dev/regression` were not run: Derby is a
`spark-adapter` test dependency, absent from the runner's runtime classpath.

Lesson: when a "fix breaks the dependent" finding rests on one artifact
missing a class, check the sibling artifacts the library split into before
accepting it — and check what the *build* runs on, not just what the
developer's machine does, before pinning something with a JDK floor.

## 7l. Jackson 2.18.9 → 2.18.11, and a third npm lockfile

Two more alerts, and the second time §7i's lesson applied: an alert names one
file, but the fix has to be applied to every place the artifact lives.

### `jackson-core` ReDoS (affected `>= 2.17.0 <= 2.18.10`, fixed `2.18.11`)

`NumberInput.looksLikeValidNumber()` runs two backtracking regexes
(`PATTERN_FLOAT`, then `PATTERN_FLOAT_TRAILING_DOT`) over a non-matching
string, quadratic in its length (the reporter measured 74 s for one
160,000-character string). The length gate on that path is
`StreamReadConstraints.maxStringLength` (default 20,000,000), not
`maxNumberLength` (default 1,000). The alert I was given named
`contract/build.sbt` only and did not state an upstream severity or CVE ID.

| Step | Result |
|---|---|
| 1. Remove if unused | n/a — used by `json-schema-validator` (`contract`'s schema specs) and by Spark. |
| 2. Bump the direct dependency | Doesn't help — `json-schema-validator`'s newest 1.x (1.5.9) still depends on Jackson 2.18.3, below the floor (§7i). |
| 3. Pin | **Done** — `dependencyOverrides` 2.18.9 → 2.18.11. |

The same `2.18.9` pin lived in **four** modules (`contract`, `spark-adapter`,
`plugin`, `runner`), so all four moved, as the matched set: `jackson-core`,
`-databind`, `-annotations`, `jackson-module-scala_2.12` (and
`jackson-dataformat-yaml` in `contract`). All five coordinates have a
`2.18.11` release on Maven Central (checked before touching anything).

**Scope (§2):** `contract` — test only, via `json-schema-validator`. `plugin`/
`spark-adapter` — `provided`/`test` (their assembled jars bundle no Jackson,
§7d). `runner` — compile scope, so it *does* ship in
`invaract-spark-runner.jar`, but `runner` is the demo harness and nobody
depends on it as a library. None of these reach a user of the published
`contract`/`ir`/`spark-adapter` artifacts. **Reachability:** exploiting it needs
attacker-controlled, very long numeric-looking text parsed by Jackson. The only
direct Jackson use in this repo's own sources is two `contract` test specs
(`ContractSchemaSpec`, `OrgPolicySchemaSpec`, via `ObjectMapper`) parsing
repo-owned fixtures — checked with a source search, not assumed. I did not
trace Spark's or other libraries' own internal Jackson use. Rated **Low** for
this repo.

**Verified:** every module's `Test/fullClasspath` resolves all Jackson
artifacts at 2.18.11 with nothing left on 2.18.9. `./dev/test` exit 0:
`contract` 499, `ir` 236, `plugin` 5, `fingerprint` 197 and `spark-adapter`
893 tests, all passing; the demo job ran through real `spark-submit` on Spark
3.5.7, `report.json` `Status: PASS`, contract verification `PASSED`, no
violations. `./dev/regression` 10/10 (the pass cases write, the violating
cases are aborted with no output written). The freshly built
`invaract-spark-runner.jar` was checked directly:
`com/fasterxml/jackson/core/json/PackageVersion.class` and
`.../databind/cfg/PackageVersion.class` both read `2.18.11` (the §7d trap —
`assembly` reusing a stale jar — does not apply: `dev/build` runs `clean`, and
the jar's timestamp postdates the change). The web UI (`./dev/report`) was not
opened; the report JSON was examined directly. The diff is `build.sbt`-only, so
MiMa and mutation testing do not apply.

### `devalue` in a third npm lockfile

`devalue` `>= 5.8.0 <= 5.9.2` (fixed `5.9.3`): when `stringifyAsync`
serializes several promises and a later one rejects before an earlier one
settles, an internal rejected promise stays unhandled and can terminate a Node
process. The advisory itself calls it essentially impossible to exploit.

| Lockfile | astro | devalue |
|---|---|---|
| `web/package-lock.json` | — | — |
| `docs-site/package-lock.json` | 7.2.9 | 5.9.4 (fixed in #84) |
| **`contributor-docs/package-lock.json`** | 7.3.2 | **5.9.2 → 5.9.4** |

Transitive via `astro` (unchanged), so a lockfile refresh was enough; `npm
audit` 0 vulnerabilities, `npm ci` + `npm run build` pass (21 pages).
`contributor-docs` builds to static HTML, so there is no runtime server to
crash — rated **Low**.

**Why it was missed, and what to check next time:** #84's `npm audit` covered
`web/` and `docs-site/` only; `contributor-docs/` is a second Starlight site
with its own lockfile. `git ls-files '*package-lock.json'` lists all three.
Separately, `.github/dependabot.yml` configured npm updates for `/web` and
`/docs-site` but **not** `/contributor-docs`, so Dependabot never opened a
version-update PR for it (alerts still appeared, since GitHub reads the
lockfile). `/contributor-docs` has now been added there, mirroring the
`docs-site` entry (weekly, minor/patch grouped, majors as their own PR).

## 7m. Reversal: libthrift 0.24.0 does work with Hive 2.3.9 — the break was two classes wide

A new `libthrift` advisory (affected `< 0.24.0`: "loop with unreachable exit
condition", Java/Python/Go/PHP bindings; no CVE ID in the alert I was given)
joined three already on file for the same artifact: CVE-2019-0205 (fixed
0.13.0), CVE-2020-13949 (fixed 0.14.0) and CVE-2026-43869 (fixed 0.23.0).
§7/§7a/§7c had accepted the last two as risk because "0.14.0+ breaks Hive
2.3.9's `TFramedTransport` package expectations", and §7c explicitly declined
to retest a larger version jump. That is the third time an "accepted because
the fix breaks the dependent" call turned out to rest on an unchecked premise
(Guava §7h, Derby §7k). Worked in the §4 order:

| Step | Result |
|---|---|
| 1. Remove if unused | n/a — Hive's metastore code references 104 distinct Thrift classes. |
| 2. Bump the direct dependency | n/a — transitive via `spark-hive` (Hive 2.3.9); Spark 3.5.7 is not bumped for a transitive CVE (§4). |
| 3. Pin | **Done** — `libthrift` 0.13.0 → **0.24.0**, with a test-only shim and two compensating pins (below). |

**What actually breaks, measured instead of assumed.** A scan of all 232 jars
on `spark-adapter`'s Test classpath for `org/apache/thrift/**` references,
checked against 0.24.0's class list: 104 distinct Thrift classes are referenced
outside libthrift; **only two are missing** — `TFramedTransport` and
`TFramedTransport$Factory`, moved to `transport/layered/` in 0.14.0 with the
same public API (only the parent class differs). Both are referenced only by
`hive-metastore-2.3.9.jar`: `HiveMetaStore` (server side,
`new TFramedTransport.Factory()`) and `HiveMetaStoreClient` (client side,
`new TFramedTransport(TTransport)`) — real-network code the embedded test
metastore never runs, but which the JVM must still link. Without a class at the
old name, `HiveConnectorSpec` aborts with `NoClassDefFoundError:
org/apache/thrift/transport/TFramedTransport` (reproduced by removing the shim).

**The fix, and a second break found by testing.**
1. A thin shim, `spark-adapter/src/test/scala/org/apache/thrift/transport/TFramedTransport.scala`:
   the two old names as subclasses of the relocated classes. It inherits the real
   implementation and adds no behavior; only the two constructors Hive calls are
   provided. Test sources only — never in a published jar. Its class files are
   Java 8 (major 52), like libthrift 0.24.0's.
2. 0.24.0's own new runtime dependencies evict Spark's: `jakarta.servlet-api`
   4.0.3 → 5.0.0 and `jakarta.annotation-api` 1.3.5 → 2.1.1 (the `jakarta.*`
   namespace), after which Spark 3.5 fails at `SparkSession` startup with
   `NoClassDefFoundError: javax/servlet/Servlet` (diagnosed by comparing the
   classpath before/after, and finding `jakarta.servlet-api-4.0.3.jar` was the
   only provider of `javax/servlet/Servlet.class`). Pinned back to 4.0.3 / 1.3.5.
   `httpclient5`/`httpcore5` (libthrift's HTTP transport; nothing else uses them)
   are excluded.

**Verified:** the committed branch, built fresh from `main`'s base:
`HiveConnectorSpec` + `CatalogIdentitySupportSpec` 57/57; Test classpath resolves
`libthrift-0.24.0`, `jakarta.servlet-api-4.0.3`, `jakarta.annotation-api-1.3.5`,
`httpclient-4.5.14`/`httpcore-4.4.16` (Spark's own) and no `httpclient5`. The full
`spark-adapter` suite on the same configuration: **893/893, 41 suites, 0 aborted**.
`./dev/test` on the branch merged with `main` (after #85/#86): exit 0, 499 + 236 +
5 + 197 + 893 tests, 0 failed, demo `report.json` Status PASS /
contractVerification PASSED. Not run locally: the JDK 11/17 CI legs (libthrift
0.24.0 and the shim are both Java 8 bytecode, so none is expected);
`mimaReportBinaryIssues` (build.sbt and test sources only, no `src/main` change);
`./dev/regression` (libthrift resolves only on `spark-adapter`'s test classpath —
`plugin`, `runner` and every other module resolve none — so neither the demo job
nor the enforcement rule can see it; CI's `test` matrix and Docker job run it).

**Scope and risk (§2): none now.** Test scope, never reaches a downstream user; and
with 0.24.0 there is no libthrift advisory left open against this module. (Even
before, every advisory concerned a real Thrift RPC/TLS path, and the embedded
test metastore opens no Thrift socket.) **When the shim can go:** once
`spark-hive` bundles a Hive whose metastore references
`transport/layered/TFramedTransport` (not Hive 2.3.9).

**Lesson (third time):** an "accepted because X breaks Y" entry should say
*which* classes break. A reference scan of the dependent against the target
version's class list turns "it breaks" into a short, concrete list — here two
classes — which is often small enough to bridge. Also check what the *new*
version's own dependencies evict, not just whether it compiles and links.

## 7n. `at.yawk.lz4:lz4-java` 1.10.1 via `kafka-clients` — pinned in `notification-kafka`

Advisory: affected `<= 1.11.0`, fixed `1.11.1`. Insufficient validation of the
array/offset/length arguments of the **JNI-based XXHash** methods lets a caller
that controls those arguments crash the JVM. It does not affect the common case
where only the *contents* of a valid array are attacker-controlled, and the
Java-based XXHash implementations are not affected. Alert path:
`org.apache.kafka:kafka-clients 3.9.2 -> at.yawk.lz4:lz4-java 1.10.1`
(runtime scope in kafka-clients' own POM), which exists only in
`notification-kafka` — the module #84 moved from kafka-clients 3.8.0 to 3.9.2
for the `kafka-clients` / `org.lz4:lz4-java` alerts of that round.

| Step | Result |
|---|---|
| 1. Remove if unused | **Not possible.** It is `kafka-clients`' own transitive dependency, and the sink passes producer properties straight through, so a user who sets `compression.type=lz4` needs it at runtime; excluding it would turn that setting into a `NoClassDefFoundError`. |
| 2. Bump the direct dependency | **Doesn't help.** 3.9.2 is the last 3.x release; kafka-clients 4.0.2 and 4.1.2 still declare `lz4-java 1.10.1` and the newest, 4.3.1, declares `1.10.2` — all `<= 1.11.0` (each release's POM on Maven Central). 4.x would also be a major-version move for a sink that only needs the producer. |
| 3. Pin | **Done** — `dependencyOverrides += "at.yawk.lz4" % "lz4-java" % "1.11.1"` in `notification-kafka/build.sbt`, the same coordinate and version `spark-adapter` already pins (test scope) for §7b. An override rather than a direct dependency, so it stays a runtime-only transitive. |

**Compatibility, checked rather than assumed.** 1.10.1, 1.11.1 and newer
releases all have the `net.jpountz.lz4`/`net.jpountz.xxhash` classes kafka-clients
uses (`LZ4Factory`, `LZ4Compressor`, `LZ4SafeDecompressor`, `XXHashFactory`,
`XXHash32`) and Java 7 class files. `KafkaLz4CodecSpec` (new) builds a real
LZ4-compressed record batch with Kafka's own `MemoryRecords` — the compressor,
decompressor and XXHash frame checksums a real producer/consumer use — and reads
it back. Nothing else in this module's tests reaches the LZ4 codec (the sink
only hands records to a `MockProducer`), so before this a pin to a version
kafka-clients couldn't use would have passed every test.

**Verification:** `notification-kafka`'s test classpath resolves
`lz4-java-1.11.1.jar` (was 1.10.1); 8/8 tests pass (5 existing + 3 new); the
rebuilt `invaract-notification-kafka-0.2.0.jar` contains 32/32 `net.jpountz.xxhash`
classes byte-identical to 1.11.1's (28/32 for 1.10.1's).

**Scope (§2):** `notification-kafka` is an optional extension a user opts into
by adding its assembled jar to their own classpath; it is not part of
`contract`/`ir`/`spark-adapter`, and a job that never configures a Kafka sink
never loads it. **Reachability — Low:** kafka-clients calls the XXHash methods
internally with its own valid buffers (LZ4 frame checksums), not with
attacker-supplied array references or ranges, and only when LZ4 compression is
configured. I did not trace other callers of lz4-java outside kafka-clients. The
alert text I was given did not state an upstream severity or CVE ID.

## 7o. Worked example: a second, distinct Spark CVE — 3.5.7 → 3.5.9

A second Spark History Server CVE, unrelated to §7e's (CVE-2025-54920,
the Jackson deserialization RCE that 3.5.7 already fixed): **CVE-2026-32773
/ GHSA-9437-39hj-3c93**, a stored XSS via unescaped application names
(CWE-80, reported by Google, fixed by SPARK-53337). Affected `>= 3.0.0,
< 3.5.8`; patched in 3.5.8. Checked against the actual advisory before
touching anything, not the scanner's prose alone — GHSA-9437-39hj-3c93
confirms the CWE-80 classification, the fix PR (apache/spark#52851), and
that this is genuinely a different bug than GHSA-jwp6-cvj8-fw65 (§7e's
CVE), which is CWE-502 (deserialization) and was already fixed at 3.5.7.
A Direct dependency again, same as §7e — no `dependencyOverrides`
workaround exists for a bug in Spark's own code.

| Artifact | Module(s) | Before | After | CVE |
|---|---|---|---|---|
| `org.apache.spark:spark-core`/`spark-sql` | `spark-adapter` (`provided`), `plugin` (`provided`), `runner` (compile-scope) | 3.5.7 | 3.5.9 | CVE-2026-32773 |

**Promoted straight to 3.5.9, not the bare-minimum 3.5.8.** 3.5.9 was
already this repo's newest `spark.verified` entry in
`supported-versions.properties`, with its own real, passing
`spark-version-matrix` CI leg against this exact `spark-adapter` codebase
(Delta/Iceberg/Hive/ClickHouse connectors and `HadoopFsNotificationSink`
included) from before this fix even existed — a zero-new-risk promotion
of an already-proven version, rather than introducing an untested patch
release that would need its own first-time verification pass.

**Mechanism change, not just a version bump.** Unlike §7e (which hardcoded
`sparkVersion` directly), this repo's Spark pin is now centralized in
`spark-adapter/src/main/resources/supported-versions.properties`'
`spark.primary` key (added by the version-matrix feature after §7e — see
ROADMAP.md). Moving that one value is what moves every consumer:
`spark-adapter/build.sbt`'s default, `ContractEnforcementRule`'s bundled
compatibility guard, and `dev/generate-version-docs`' generated tables.
`plugin`/`runner` still hardcode their own `sparkVersion` val (they don't
read the properties file), so those needed a direct edit each, same as
§7e. The CI workflow's three Spark-binary-download blocks (`test`,
`mutation-testing-spark-adapter`, `docker-regression`), `docker/Dockerfile`,
`.devcontainer/post-create.sh`, and `.claude/hooks/session-start.sh` all
hardcode the runtime `spark-submit` distribution version independently of
`build.sbt` entirely (confirmed by grepping the whole repo for the
literal `3.5.7` string — 26 matches, each individually checked: some
were this class of operational pin needing an edit, some were historical
Scaladoc/test-fixture mentions of a specific past investigation left
untouched, and a few were prose docs needing a careful correction rather
than a silent rewrite) — exactly the propagation-gap class ROADMAP.md's
own history already recorded once before (the 3.5.1 → 3.5.7 move not
reaching CI/Docker/devcontainer until a later, separate pass caught it).
All six were updated in this same change.

**Verified past the unit suites, per this repo's Critical Requirement,**
with a real matching `spark-submit` binary, not the one already on
`PATH` from session provisioning (which was still 3.5.7 — this
environment's dev container was provisioned before this fix, so trusting
its pre-existing binary would have silently proven nothing): downloaded
and installed the real Spark 3.5.9 `bin-hadoop3` distribution from
`archive.apache.org` (the same source `.devcontainer/post-create.sh`
uses) in place of it, confirmed `spark-submit --version` reports `3.5.9`,
then re-ran everything against it:

- `./dev/build`: all 8 modules built; `spark-adapter`'s full suite passed
  733/733 with `sparkVersion` now resolving 3.5.9 by default (no
  `INVARACT_TEST_SPARK_VERSION` override needed — the properties file
  already made it primary).
- `./dev/test`: passed; `report.json` shows `"sparkVersion": "3.5.9"` and
  `"contractVerification": {"status": "PASSED", "violations": []}`.
- `./dev/regression`: passed 10/10 cases (schema enforcement, static
  data-quality, role-consistency, checkpoint-transparency, and
  per-output input scoping via `derivedFrom`) — both the satisfying and
  every violating case behaved exactly as contracted, proving
  `ContractEnforcementRule` itself is unaffected by the version bump, not
  just that a harness run completed.

**Scope:** unlike §7e, this bump found no new regression — 3.5.9 already
had a full, passing test history against this module's Delta/Iceberg/
Hive/ClickHouse connectors from the version-matrix CI job, so there was
no new DSv2/Catalyst-compatibility surface to discover here.

## 7p. `beam-adapter`'s first pass: kafka-clients, and a scope finding

`beam-adapter` (`main` PR #148 onward) is new to this repo and needed its
own first triage pass per §2's framework, not an assumption carried over
from `spark-adapter`'s.

**Scope finding first, per §2's own priority rule.** `beam-adapter`'s own
`build.sbt` declares exactly three unscoped (compile-scope) dependencies -
`com.invaract:invaract-contract`/`invaract-ir`/`invaract-verification-core`
- all three this repo's own already-published, already-vetted modules (no
non-`com.invaract` compile-scope coordinate of its own). `invaract-ir`
declares no external compile dependency; `invaract-verification-core`'s
only non-`com.invaract` dependency is `slf4j-api`, `% "provided"`; that
leaves `invaract-contract`'s `org.yaml:snakeyaml:2.2` as the one
externally-facing coordinate reachable through `beam-adapter`, already
checked clean in §8's first checklist item. Apache Beam itself is
`% "provided"` (the job being checked brings its own, same reasoning as
`spark-core`/`spark-sql` in `spark-adapter` - see this module's own
`build.sbt` comment and docs/BEAM_ADAPTER.md, D2), and every other new
dependency this module adds - `beam-runners-direct-java`,
`beam-sdks-java-io-{parquet,google-cloud-platform,kafka,jdbc,csv}`,
`beam-sdks-java-extensions-sql`, `beam-runners-flink-*`, `hadoop-client`,
`hadoop-common`, `kafka-clients` - is `% "test"`. **So `beam-adapter`
introduces zero new downstream-inherited CVE risk**: nothing it adds
reaches a real user's classpath through our artifact, the same
"check scope before severity" conclusion §2 already reached for
`contract`/`ir`/`spark-adapter`.

That leaves the test-scope (bucket 3, CI/dev-machine attack surface)
walk, same category as `notification-kafka`'s in §7n. One concrete,
fixable finding from this first pass:

| Artifact | Module | Before | After | CVE |
|---|---|---|---|---|
| `org.apache.kafka:kafka-clients` | `beam-adapter` (test scope) | 3.9.1 | 3.9.2 | CVE-2026-33558 |

**CVE-2026-33558**: with `DEBUG` logging enabled, `kafka-clients`'
`NetworkClient` logs full request/response contents (can include SASL
credentials and SCRAM salts); affected 0.11.0 through 3.9.1/4.0.0, fixed
3.9.2/4.0.1/4.1.0. Default log level is INFO, so this was never reachable
by this module's own tests (none of which touch `NetworkClient`'s
logging configuration) - hardening, not a live exposure, but a real,
patched CVE in a coordinate this module itself declares (unlike
`notification-kafka`'s own kafka-clients, which already sat on 3.9.2 by
the time CVE-2026-33558 was disclosed - confirmed against that module's
`build.sbt` directly, so no separate fix was needed there).

**Same `at.yawk.lz4:lz4-java` transitive this repo has already fully
investigated twice** (spark-adapter's own `build.sbt` comment; §7n for
`notification-kafka`): bumping to `kafka-clients:3.9.2` pulls in
`at.yawk.lz4:lz4-java:1.10.1` as a transitive (the `org.lz4:lz4-java`
coordinate is relocated to this fork on Maven Central), which is affected
by the same four advisories (GHSA-4v53-57pg-c464, GHSA-gm45-99xc-r7wv,
GHSA-343h-94h5-c4wr, GHSA-mcr4-qmvw-px4g) already fixed in both
`spark-adapter` and `notification-kafka` by pinning `1.11.4`. Rather than
re-deriving that analysis, `beam-adapter/build.sbt` pins the same
coordinate and version with `dependencyOverrides`, scoped by nothing
else needing the override elsewhere in this module's graph (`kafka-clients`
itself is test-scope here, so the override only ever affects the test
classpath).

**Verified**, not assumed: `cd beam-adapter && sbt test` - 311 succeeded,
0 failed, 75 canceled (expected: scenarios this adapter's own
`invaract-capabilities-beam.yaml` declares unsupported or not-applicable,
per the conformance kit's own judging rules, docs/MULTI_ENGINE_ADAPTERS.md
Stage 4) - including the Flink production-runner handoff tests and the
real in-process-runner conformance suite, not just a resolution check.
No code in `src/main/scala` changed, so neither the Mutation Testing nor
Coverage Gating requirements apply to this change (a dependency-version
edit in `build.sbt` only, the same shape every other fix in this
document has been).

**Not yet done**: this module's remaining test-scope dependency surface
(Hadoop, the Beam IO modules' own GCP/gRPC/Jackson/Guava/Netty transitive
web) has not had the exhaustive, batch-by-batch walk §7a-§7l gave
`spark-adapter`'s - this pass checked the one alert with clear, concrete
evidence in hand, not the full set. Hadoop (`hadoop-client`/
`hadoop-common` 3.4.1) was checked for CVE-2025-27821 (fixed 3.4.2) and
found **not applicable**: that CVE is in `org.apache.hadoop:hadoop-hdfs-
native-client`, which `sbt Test/dependencyTree` confirms never resolves
onto this module's classpath at all (hadoop-client's own transitive edges
stop short of it); the Avro version these two pull in (1.12.0, confirmed
via the same `dependencyTree` output) is also already past the versions
named in the bundled-Avro CVEs (2024-47561/2023-39410, fixed 1.11.4) that
motivated Hadoop's own 3.4.2 release notes - already-resolved-without-a-
code-change, the same pattern §7a/§7b/§7c record for `protobuf-java`/
`jackson-mapper-asl`. Add this module to the "walk the rest of the bucket"
checklist item in §8.

## 7q. `beam-adapter`'s second finding: `bcprov-jdk18on`, from a real Dependabot alert

Unlike §7p (derived by hand from `build.sbt` plus a real `dependencyTree`
run, with no Dependabot alert text in hand), this one started from an
actual alert: Dependabot flagged `org.bouncycastle:bcprov-jdk18on` 1.80,
naming all four of its real routes into this module's graph —
`hadoop-client`/`hadoop-common` 3.4.1 (Hadoop's own Credential Provider/
SSL support) and `beam-sdks-java-io-google-cloud-platform`/
`beam-sdks-java-extensions-sql` 2.77.0 (their own TLS/crypto needs) — all
four already test-scope in `beam-adapter/build.sbt`, confirmed again via
`sbt Test/dependencyTree` (1.80 the sole resolved winner, no sibling
`bcpkix-jdk18on`/`bcutil-jdk18on` anywhere in this module's graph).

**CVE-2026-8763** (CWE-295, CVSS 9.3 Critical): a trailing dot in an
`rfc822Name`/URI name constraint lets `PkixNameConstraintValidator` accept
a certificate its issuer's constraints should have rejected — enabling
impersonation or MITM against whatever validates certificates through it.
Affected `< 1.85`, fixed in Bouncy Castle for Java 1.85 (`bc-java` tag
`r1rv85`).

| Artifact | Module | Before | After | CVE |
|---|---|---|---|---|
| `org.bouncycastle:bcprov-jdk18on` | `beam-adapter` (test scope) | 1.80 | 1.85.2 | CVE-2026-8763 |

**Pinned to 1.85.2, not the bare-minimum 1.85** — the same "take every
examined fix for the release line, not just the floor" judgment §7n's
`lz4-java` pin already used, applied the other way: 1.85.2's own one
listed defect fix (AES-256/CBC under the `id_aes256_CBC` OID silently
deriving a 192-bit key from a password instead of 256-bit) is unrelated
to CVE-2026-8763 but already published and already checked — ordinary
`SecretKeySpec` use (what a TLS/JCE-provider path here would do) is
unaffected, so there is no "could in theory break some users" caveat like
the one that kept §7n at `1.11.4` instead of `lz4-java`'s own `1.12.0`.
1.86 exists on Maven Central (confirmed via the real
`maven-metadata.xml`), but `bouncycastle.org`'s release notes were not a
reachable host from this environment to examine its contents against —
so, per this same file's own standard (check before trusting, don't
assume "latest" is safe), the pin stops at 1.85.2, the newest release
this pass could actually examine, not the newest release that exists.

**Verified**: `sbt Test/dependencyTree` shows `bcprov-jdk18on:1.85.2` as
the sole resolved version everywhere it appears (no eviction, no
conflict), and `sbt test` passes with the override in place: 360
succeeded, 0 failed, 26 canceled, all tests passed (a different
canceled/run split than §7p's 311/0/75 run — this one picked up the
Python conformance suites that need `INVARACT_TEST_PYTHON`, an
environment difference between the two runs, not a regression from this
change). No code in `src/main/scala` changed, so neither Mutation Testing
nor Coverage Gating apply here either.

## 7r. `web/`'s own Next.js out-of-band security release — 16.3.8 → 16.4.3

A real Dependabot alert, this time against `web/`'s own direct (not
transitive) `next` dependency: `next` `>= 16.0.0 <= 16.4.0` (fixed
`16.4.1`), named for its Image Optimization path's bundled `sharp` →
`librsvg`, a memory-safety bug reachable via `dangerouslyAllowSVG` or
`next/og` on glibc-based Linux (**CVE-2026-96889**, GHSA-2464-fhr4-w9xw,
CVSS 9.5). This was Vercel's October 14, 2026 out-of-band security
release, and 16.4.1 is a bundle of **three** disclosed issues, not one —
checked against Vercel's own advisory before treating the Dependabot
alert's text as the whole picture: alongside CVE-2026-96889, the same
release fixes a second critical RCE in React's server packages (`use
cache` with Cache Components returning multiple typed arrays,
GHSA-673q-mjm6-r5xr, also CVSS 9.5, no workaround) and a CPU-exhaustion
DoS in App Router Server Actions (GHSA-p3m5-59mp-jv5r).

| Package | Lockfile | Before | After | CVE/advisory |
|---|---|---|---|---|
| `next` | `web/package-lock.json` | 16.3.8 | 16.4.3 | CVE-2026-96889 + GHSA-673q-mjm6-r5xr + GHSA-p3m5-59mp-jv5r |
| `eslint-config-next` | `web/package-lock.json` | 16.3.8 | 16.4.3 | (version-matched to `next`, not itself a CVE fix) |

**Promoted to 16.4.3, not the bare-minimum 16.4.1** — the newest published
stable release at the time of this change (checked against the real npm
registry, not assumed), same "take the newest release actually available
and checked" judgment as §7o's Spark promotion, with no indication of any
withheld caveat the way the lz4-java 1.12.0 case had.

**Reachability, checked rather than assumed — all three low for this
module specifically**: `web/` (ARCHITECTURE.md's "example harness," not
the product) is a thin report viewer — `grep` across `web/app` and
`next.config.js` for `next/image`, `next/og`, `ImageResponse`,
`dangerouslyAllowSVG`, `"use cache"`, and `"use server"` returns nothing.
It has one API route (`app/api/report/route.ts`, reads and returns
`demo/output/report.json`) and no Server Actions at all, so none of the
three vulnerable code paths are in this app's own routes. Fixed anyway,
on the same principle as the Hadoop/Beam alerts above: a direct
dependency that already has a clean, available patched version gets
updated regardless of this module's own exposure, rather than left
because the immediate blast radius happens to be low.

**A second finding along the way**: `eslint-config-next`'s own
transitive `zod` (via `eslint-plugin-react-hooks`) resolved to `4.4.3`,
affected by GHSA-mrhx-c7xc-m3w5 (memory exhaustion validating oversized
constrained collections, High) — `npm audit` surfaced this only after the
`next`/`eslint-config-next` bump re-resolved the tree. `npm audit fix`
cleared it to `4.6.7` with no `package.json` change needed (resolved
within the existing semver range). Dev-tooling only (`eslint`'s own
transitive, never shipped in the built app), so this was never reachable
by anything `web/` serves — same bucket-3 reasoning as `notification-kafka`'s
`lz4-java` finding, just in the npm ecosystem instead of Maven's.

**Verified**: `npm install` (regenerates `package-lock.json`), `npm audit`
— 0 vulnerabilities after the `zod` fix — `npm run build` (Turbopack,
compiles clean, all 3 routes generate) and `npm run lint` (clean, no
output) all pass.

**Scope note for §1's table**: unlike the Scala/Maven bucket, `web/`'s npm
ecosystem already has Dependabot's automated version-update path
configured (`.github/dependabot.yml`) — this alert would normally surface
as an automated PR Dependabot opens itself. This entry exists because the
alert was handed over directly rather than through that automated path;
the fix is identical either way.

## 7s. `beam-adapter`'s third finding: Netty, a real version split, and CVE-2026-75595

A third real Dependabot alert against `beam-adapter`, against
`io.netty:netty-handler <= 4.1.136.Final` (fixed `4.1.137.Final`):
**CVE-2026-75595** (GHSA-c4c3-7fpv-j4q5, CVSS 9.1 Critical) — a fragmented
TLS ClientHello whose handshake header spans multiple records makes
`SslClientHelloHandler#decode` read it at the wrong offset, throw, and
silently fall back to the default `SslContext`; where per-SNI selection
is the sole mTLS gate, an unauthenticated attacker bypasses that route's
mTLS requirement. The same release also fixes the related
**CVE-2026-75596**, a quadratic-CPU DoS in the same pre-handshake
reassembly path.

`spark-adapter`/`plugin`/`runner` already carry an identical Netty pin at
this exact floor (`4.1.137.Final`, with its own `build.sbt` comment
documenting seven earlier CVEs it already fixes), so this alert did not
apply to them — checked before concluding `beam-adapter` was the only
module in scope, not assumed. `beam-adapter` itself had no Netty pin at
all before this change, and `sbt Test/dependencyTree` turned up something
worse than a single outdated version: the tree was **split across two
Netty releases at once** — `netty-handler`/`netty-buffer`/`netty-codec`/
`netty-common`/`netty-transport`/etc. resolving to 4.1.133.Final (from
Beam's GCP/SQL IO modules and the Flink runner), while
`netty-codec-dns`/`netty-codec-haproxy`/`netty-handler-ssl-ocsp`/
`netty-resolver-dns*`/`netty-transport-classes-*`/`netty-transport-
native-{epoll,kqueue}`/`netty-transport-{rxtx,sctp,udt}`/`netty-all`
itself stayed on 4.1.100.Final (from Hadoop's own tree). Both are below
the fix floor, and the split itself is the same classpath-consistency
risk `spark-adapter`'s own build.sbt comment already documents (Ivy
doesn't evict cleanly across a tree this deep, so Netty-internal classes
from two releases can coexist on the same classpath and crash with a
`NoSuchFieldError` the moment reflective code built against one version's
internals meets a jar from the other).

| Artifact (32 total) | Module | Before | After | CVE |
|---|---|---|---|---|
| Every `io.netty:*` artifact except `netty-tcnative-*` | `beam-adapter` (test scope) | split: 4.1.100.Final / 4.1.133.Final | 4.1.137.Final | CVE-2026-75595, CVE-2026-75596 |

Pinned the full set via `dependencyOverrides`, mirroring `spark-adapter`'s
identical block artifact-for-artifact (`netty-tcnative-boringssl-static`/
`netty-tcnative-classes` excluded, same reasoning: OpenSSL's own version
line, no CVE flagged against them).

**Reachability**: test scope only, same as every other finding in §7p-§7q
— none of this module's own test dependents run an SNI-routed TLS server,
so neither CVE was reachable through anything this module does. Fixed
anyway, same principle as the rest of this module's findings.

**Verified**: `sbt Test/dependencyTree` — every `io.netty` artifact now
resolves to `4.1.137.Final`, no evictions, confirming the split itself is
closed, not just papered over by one coordinate. `sbt test`: 360 passed,
0 failed, 26 canceled — identical to §7q's run, confirming the pin
changes nothing about this module's own behavior.

## 7t. `beam-adapter`'s fourth and fifth findings: `commons-beanutils` and `zookeeper`

Two more real Dependabot alerts against `beam-adapter`'s `hadoop-client`/
`hadoop-common` 3.4.1 transitives (both test scope, confirmed via
`sbt Test/dependencyTree` — each resolves to a single version, no
eviction):

| Artifact | Before | After | CVE |
|---|---|---|---|
| `commons-beanutils:commons-beanutils` | 1.9.4 | 1.11.0 | CVE-2025-48734 |
| `org.apache.zookeeper:zookeeper` | 3.8.4 | 3.9.5 | CVE-2026-24308 |

**CVE-2025-48734** (CVSS 8.8): `PropertyUtilsBean`'s (and
`BeanUtilsBean`'s) `getProperty()`/`getNestedProperty()` let a caller
that controls the property path reach a Java enum's `declaredClass`
property, exposing its classloader. A `BeanIntrospector` added in 1.9.2
could suppress this, but it was never enabled by default until 1.11.0 —
the latest published 1.x release on Maven Central, so there is no later
floor to consider.

**CVE-2026-24308** (CWE-532, CVSS 8.7 High): `ZKConfig` logs
configuration values — which can include credentials or connection
strings — at INFO level with no masking, so a client's own logfile can
leak sensitive config it was never meant to disclose. Affected
3.8.0-3.8.5 (fixed 3.8.6) and, separately, 3.9.0-3.9.4 (fixed 3.9.5).
Pinned to 3.9.5, not the bare-minimum 3.8.6: the same coordinate and
version `spark-adapter`'s own `build.sbt` already pins (its own,
separate zookeeper CVE pass), reusing an already-proven, already-tested
choice in this exact codebase rather than introducing a second,
never-before-verified zookeeper version. Checked rather than assumed
that this doesn't interact with the Netty-style version-split risk: both
zookeeper 3.8.4's and 3.9.5's own POMs declare `jetty-client`/
`jetty-server`/`jetty-servlet` as `provided`, so zookeeper itself never
forces a Jetty version transitively at either release — the Jetty in
this module's tree (§7u) comes directly from Hadoop, with no shared root
cause.

**Reachability**: test scope only, same as every other finding in
§7p-§7s. No code in this module's own test suites passes an external
property path into `PropertyUtilsBean`, starts a ZooKeeper client, or
logs its configuration.

**Verified**: `sbt Test/dependencyTree` — both resolve cleanly to the
pinned version everywhere, no evictions. `sbt test`: 360 passed, 0
failed, 26 canceled — identical to §7s's run.

## 7u. `beam-adapter`'s sixth finding: Jetty, with no available fix — accepted risk

A sixth real Dependabot alert, against `org.eclipse.jetty:jetty-security`
(and its whole 9.4.53.v20231009 family — `jetty-server`/`-http`/`-io`/
`-util`/`-util-ajax`/`-servlet`/`-webapp`/`-xml`/`-client`, all the same
version, confirmed via `dependencyTree` — no split, unlike the Netty
finding in §7s): a transitive of `hadoop-client`/`hadoop-common` 3.4.1
(test scope), which bundles Jetty as the embedded HTTP server for
Hadoop's own web UIs.

**CVE-2026-10050** (GHSA-2fvj-hgj9-j2gr, CVSS 8.7 High):
`DigestAuthentication.apply()` in Jetty's HTTP *client* encodes the
username/password/realm with `getBytes(StandardCharsets.ISO_8859_1)`
before hashing; any character above U+00FF silently becomes `?`, so a
password with every non-Latin-1 character replaced by `?` produces the
identical MD5 Digest response hash as the original — letting an attacker
who knows a victim's username bypass Digest authentication. Affected
`9.4.0.v20161208`-`9.4.58.v20250814`; the advisory names `9.4.63` as the
fix for this line.

**No such artifact exists on Maven Central** — checked directly, not
assumed from the advisory text: `9.4.58.v20250814` is the newest 9.4.x
release actually published for `jetty-security`/`jetty-util`/every
sibling in this family (`maven-metadata.xml`, `lastUpdated` well after
this CVE's own disclosure date), and fetching `9.4.63`'s own expected
path on `repo1.maven.org` returns a plain 404. The 9.4.x line is EOL;
Eclipse's real fix landed only in the 10.x/11.x/12.x lines, which would
be a major-version jump for an API Hadoop's own compiled 3.4.1 code was
built against — the same class of risk `spark-adapter`'s `build.sbt`
documents for an unexamined Netty/Arrow jump (§7e), except here there is
no later 9.4.x release to fall back to if it breaks, and verifying a
cross-major-line swap is out of proportion to a test-scope-only finding.

**Accepted risk**, per §3's template — the same shape as this document's
own Derby case in §7: no patched version of the affected line exists at
all, so there is no honest "bump" or "pin" to apply, only document and
accept. **Superseded by §7af:** Jetty is now excluded from `beam-adapter`
altogether, since nothing its tests run needs it. Low reachability: test scope only (never reaches a job under
check), and nothing in this module's own code, or in Hadoop's test-scope
use here, configures an HTTP client to authenticate via Jetty's
`DigestAuthentication` class in the first place.

## 7v. `beam-adapter`'s seventh through ninth findings: a second lz4-java path, kaml, Jackson

A fourth real Dependabot alert batch against `beam-adapter`, all test
scope, confirmed via `sbt Test/dependencyTree`:

| Artifact | Before | After | CVE |
|---|---|---|---|
| `org.lz4:lz4-java` | 1.8.0 (via `beam-runners-flink-1.19`) | excluded | CVE-2025-12183 |
| `com.charleskorn.kaml:kaml` | 0.20.0 | 0.53.0 | memory exhaustion via YAML anchors/aliases |
| `com.fasterxml.jackson.core:jackson-core` | 2.18.8 | 2.18.11 | CVE-2026-89425 |
| `com.fasterxml.jackson.core:jackson-databind` | 2.18.8 | 2.18.11 | CVE-2026-59889 |
| `com.fasterxml.jackson.core:jackson-annotations` | 2.18.8 | 2.18.11 | (version-matched to jackson-core/-databind) |

**`org.lz4:lz4-java`, a second, independent path for a coordinate this
module already has a fix for.** §7n's `at.yawk.lz4:lz4-java` override
(line 132 of this module's `build.sbt`) only resolves version conflicts
*within* a groupId:artifactId — it does nothing for a different
groupId, and `beam-runners-flink-1.19` 2.77.0 declares the old,
unrelocated `org.lz4` coordinate directly. `dependencyTree` showed both
`org.lz4:lz4-java:1.8.0` (5 occurrences, no eviction) and
`at.yawk.lz4:lz4-java:1.11.4` resolved simultaneously, side by side — the
override alone never closed this gap. Excluded outright
(`excludeDependencies += ExclusionRule("org.lz4", "lz4-java")`), the
other half of `spark-adapter`'s own identical fix for this exact
pattern, reused rather than re-derived: CVE-2025-12183 (out-of-bounds
memory read via untrusted compressed input, affected `<= 1.8.0`,
"fixed" 1.8.1 — itself still within the four advisories the
`at.yawk.lz4` override already fixes, so bumping instead of excluding
would just reintroduce an already-fixed problem under a different
coordinate).

**`com.charleskorn.kaml:kaml`**: a transitive of
`beam-sdks-java-io-google-cloud-platform`/`beam-sdks-java-extensions-sql`/
`beam-sdks-java-io-kafka` 2.77.0, resolving to 0.20.0, the sole version
(no split). Affected `< 0.53.0`: parsing untrusted YAML containing
anchors and aliases can be made to consume excessive memory (a "billion
laughs"-style expansion). Pinned to 0.53.0, the advisory's own named
floor, not kaml's own latest (0.104.0 at the time of this change): kaml
is still pre-1.0, where a release can carry a real API break, not just a
patch-level fix the way the `at.yawk.lz4` 1.11.x line is — the same
"examined minimum over an unexamined jump" judgment as §7n's lz4-java
1.12.0 case, applied the other way (there the examined choice was higher
than the bare minimum; here the bare minimum is already the
proportionate choice).

**Jackson (`jackson-core`/`-databind`/`-annotations`)**: a transitive of
`beam-sdks-java-core` 2.77.0 among others, all three resolving to
2.18.8, the sole version. Two CVEs, fixed by the same bump:
CVE-2026-89425 (GHSA-7hhh-6rmp-j9qf, jackson-core, affected 2.8.0-2.18.10,
fixed 2.18.11 — a malformed token through `createParser(DataInput)`
builds its exception message from the full attacker payload rather than
a bounded excerpt; reproduced upstream as a 20,000,109-character message
from a 20-million-character payload, versus a correctly-bounded
367-character message for the identical payload via
`createParser(InputStream)`) and CVE-2026-59889 (GHSA-mhm7-754m-9p8w,
jackson-databind, affected 2.18.0-2.18.8, fixed 2.18.9 —
`UnwrappedPropertyHandler.processUnwrapped()` replays a buffered
`@JsonUnwrapped` property's JSON with no `visibleInView()` guard, the
same guard a sibling creator-property path and `BeanDeserializer`'s own
directly-matched-property path already have, so a property marked both
`@JsonView(PrivilegedView.class)` and `@JsonUnwrapped` is written from
attacker JSON even under a more-restrictive active view). Bumped all
three together to 2.18.11 (the higher of the two fix floors), the
"move the matched set together" rule this document's own `spark-adapter`
passes already established (§7d, §7l) — these three version-lock
against each other, so moving one alone risks the exact split-classpath
failure the Netty/`commons-beanutils` findings above warn about.

**Reachability**: test scope only for all three, same as every other
finding in §7p-§7u.

**Verified**: `sbt Test/dependencyTree` — `org.lz4` gone entirely (only
`at.yawk.lz4:lz4-java:1.11.4` remains), `kaml`/all three Jackson
artifacts each resolve to a single version, no evictions. `sbt test`:
360 passed, 0 failed, 26 canceled — identical to every prior run on this
module.

## 7w. Spark's own `snappy-java`/`guava` pins, overtaken by newer CVEs

Two more real Dependabot alerts, this time against `spark-adapter`/
`plugin`/`runner` — not `beam-adapter` — each an *existing*, explicit
`dependencyOverrides`/`libraryDependencies` pin from an earlier CVE pass
(§7a/§7b) that a newer CVE has since overtaken:

| Artifact | Module(s) | Before | After | CVE |
|---|---|---|---|---|
| `org.xerial.snappy:snappy-java` | `spark-adapter`, `plugin`, `runner` | 1.1.10.4 | 1.1.10.12 | CVE-2026-90559, CVE-2026-93451 |
| `com.google.guava:guava` | `spark-adapter`, `plugin`, `runner` | 33.4.8-jre | 33.7.2-jre | CVE-2026-102554 |

**`snappy-java`**: 1.1.10.9's own release notes name CVE-2026-90559 "and
others" as its security content — checked against the project's real
GitHub security advisories rather than taken on faith: GHSA-q233-g92q-qxp6
(unbounded allocation — `Snappy.uncompress`/`uncompressString`/the typed
`uncompress*Array` methods/`SnappyInputStream`/`SnappyFramedInputStream`
all size an output buffer from the attacker-declared uncompressed length
before validating it, so a few crafted bytes can force up to a 2 GB
allocation) and CVE-2026-93451 (a distinct heap-corruption bug in the
same typed `uncompress*Array` family — `uncompressCharArray`/
`uncompressShortArray`/`uncompressIntArray`/`uncompressLongArray`/
`uncompressFloatArray`/`uncompressDoubleArray` size the *Java* result
array by dividing the declared byte length by the element size, but the
native decompressor still writes the full, undivided byte length, up to
7 bytes past the end of the array, whenever the declared length isn't a
multiple of the element size). Promoted past 1.1.10.9 itself to 1.1.10.12
not for a further CVE but because 1.1.10.9's own artifact hit a
persistent Maven Central CDN 429 in this environment — the same
specific-path quirk CLAUDE.md's "Coverage Gating Requirement" section
documents for `scalac-scoverage-plugin`, confirmed independently
resolvable by a direct, repeated HTTP check yet still refused by
Coursier's own resolution. `.10`/`.11`/`.12`'s own GitHub release notes
list only Hadoop ByteBuffer-compression/block-header-size compatibility
fixes, no CVEs — a strict superset of `.9`'s security content, not the
undisclosed-tightening risk §7n's lz4-java-1.12.0 case flagged (that
case had an explicit maintainer caveat; this one has none, and
Hadoop-compatibility fixes are net-positive for a module that pulls
Hadoop transitively).

**`guava`**: CVE-2026-102554 (GHSA-xxph-c9ww-hj94) — `MapMaker`/
`CompactHashMap`/`CompactHashSet` deserialization eagerly allocates as
much memory as a serialized payload's own declared size claims, before
validating it, the same "trust the attacker-declared size" shape as the
`snappy-java` allocation CVE just above. 33.7.2's own changelog lists
only this one fix over 33.7.1 — a narrow, examined bump, not a jump to
an unexamined latest. (A real editing mistake caught before it shipped:
the first pass wrote the override as `"33.7.2"`, dropping the `-jre`
classifier every other Guava coordinate in this file already carries —
caught because the bare `33.7.2` artifact simply doesn't exist on Maven
Central, a 404 on the very first resolution attempt, not a behavior that
could have passed silently.)

**Reachability**: `spark-adapter`'s own copies are `% "provided"`/
`% "test"` (see §2's scope table); `plugin`/`runner` carry both as real,
unscoped compile-scope dependencies in their assembled jars (confirmed
against each module's own `build.sbt`), since those two modules *are*
what a real `spark-submit` runs — the only two places in this repo where
these specific coordinates would actually reach a real Spark execution,
not just a test classpath.

**Verified**: `sbt Test/dependencyTree` in `spark-adapter` — both
resolve to a single version, no evictions. `sbt test` across all three
modules: `spark-adapter`'s full real-Spark/Delta/Iceberg/Hive/ClickHouse
suite, plus `plugin`'s and `runner`'s own suites.

## 7x. `beam-adapter`'s tenth and eleventh findings: `aircompressor`, and a two-major-version `wire-runtime` jump

Two more real Dependabot alerts against `beam-adapter`, both test scope,
confirmed via `sbt Test/dependencyTree` (each resolves to a single
version, no eviction):

| Artifact | Before | After | CVE |
|---|---|---|---|
| `io.airlift:aircompressor` | 2.0.2 (via `beam-sdks-java-io-parquet`) | 2.0.3 | CVE-2025-67721 |
| `com.squareup.wire:wire-runtime` | 4.8.0 (via `beam-sdks-java-io-google-cloud-platform`/`-io-kafka`/`-extensions-sql`) | 6.4.5 | CVE-2026-63126 |

**`aircompressor`**: CVE-2025-67721 (GHSA-vx9q-rhv9-3jvg, CWE-125/CWE-201)
— the Java Snappy/LZ4 decompressor implementations mishandle malformed
compressed input, letting leftover bytes from a reused output buffer
leak into the decompressed result; a real risk only for code that
reuses one fixed-size output buffer across many decompress calls
without clearing it. Affected 0.3 to `< 2.0.3`, the latest published
2.0.x release — no later floor to consider.

**`wire-runtime`, a real major-version jump, not a patch bump.**
CVE-2026-63126 (CVSS 8.7): the Kotlin/JVM protobuf decoder lets a
positive, oversized attacker-controlled length-delimited size wrap
`pos + length` to a negative limit, escaping the existing
negative-length check and computing an invalid cursor/limit/pointer
position before validating it against the reader's actual bounds — an
*incomplete* fix of an earlier CVE (CVE-2026-45799) in the same decoder.
Affected `>= 1.0.0, < 6.4.5` — a wide range spanning this library's
1.x-6.4.x major-version history, which is why 4.8.0 falls inside it
despite not being especially old. Pinned to 6.4.5 specifically, not
wire-runtime's own latest (7.1.2 at the time of this change): 6.4.5 is
the named fix for this exact CVE and the smallest move off 4.8.0 that
clears it, whereas 7.x is a further major-version line Beam's own
compiled 2.77.0 classes were never built against — the same "examined
minimum over an unexamined jump" judgment as the `kaml` 0.53.0 override
(§7v). Unlike that case, this one genuinely crosses two major versions
(4→6), so it got the full real-suite run rather than being waved through
on reasoning alone — see Verified below.

**Reachability**: test scope only for both, same as every other finding
in §7p-§7w.

**Verified**: `sbt Test/dependencyTree` — both resolve to a single
version, no evictions. `sbt test`: 360 passed, 0 failed, 26 canceled —
identical to every prior run on this module, confirming the two-major-
version `wire-runtime` jump changes nothing observable about this
module's own behavior.

## 7y. `beam-adapter`'s twelfth and thirteenth findings: `guava` and `snappy-java`, both already fixed in `spark-adapter`

Two more real Dependabot alerts against `beam-adapter`, both test scope,
both CVEs this document already investigated and fixed for
`spark-adapter`/`plugin`/`runner` in §7w — this pass hadn't yet checked
whether `beam-adapter` carried the same exposure, and it did:

| Artifact | Before | After | CVE |
|---|---|---|---|
| `com.google.guava:guava` | 33.6.0-jre (via `beam-runners-flink-1.19`/`beam-sdks-java-io-kafka`/`beam-sdks-java-io-google-cloud-platform`/`beam-sdks-java-extensions-sql`/`hadoop-client`/`hadoop-common`) | 33.7.2-jre | CVE-2026-102554 |
| `org.xerial.snappy:snappy-java` | 1.1.10.7 (via `beam-sdks-java-core`) | 1.1.10.12 | CVE-2026-90559, CVE-2026-93451 |

**`guava`**: confirmed via `dependencyTree` as the sole winner across a
wide tree of older `-jre`/`-android` losers (every one shows its own
`evicted by: 33.6.0-jre`) — not a Netty-style split, a clean single
winner that's simply still vulnerable. Pinned to the same coordinate and
version `spark-adapter`'s own `build.sbt` already carries for the
identical CVE (§7w), reused rather than re-derived.

**`snappy-java`, a discrepancy between the alert's named node and the
real resolved version, checked rather than assumed.** The Dependabot
alert names `1.1.10.4` (what `beam-sdks-java-core` itself declares), but
`dependencyTree` shows that exact node evicted by `1.1.10.7` elsewhere in
this module's tree — the real winner on the classpath is `1.1.10.7`, not
`1.1.10.4`. That distinction doesn't change the outcome here: `1.1.10.7`
is still within the affected range (`<= 1.1.10.8`), so the alert's
underlying finding holds regardless of which specific node it happened
to name. Pinned to `1.1.10.12`, the same coordinate and version
`spark-adapter` already carries for this identical CVE pair (§7w).

**Reachability**: test scope only for both, same as every other finding
in §7p-§7x.

**Verified**: `sbt Test/dependencyTree` — both resolve to a single
version, no evictions. `sbt test`: 360 passed, 0 failed, 26 canceled —
identical to every prior run on this module.

## 7z. `beam-adapter`'s fourteenth finding: `wire-runtime-jvm`, a sibling coordinate `wire-runtime`'s own override doesn't reach

One more real Dependabot alert against `beam-adapter`, test scope,
confirmed via `sbt Test/dependencyTree` (sole winner, no eviction):

| Artifact | Before | After | CVE |
|---|---|---|---|
| `com.squareup.wire:wire-runtime-jvm` | 4.9.3 (via `beam-sdks-java-io-google-cloud-platform`/`-io-kafka`/`-extensions-sql`) | 6.4.5 | CVE-2026-45799 |

**A different artifactId the existing override doesn't reach, the same
lesson `org.lz4:lz4-java`/`at.yawk.lz4:lz4-java` already taught (§7v).**
`wire-runtime-jvm` is a distinct Maven coordinate from `wire-runtime`,
which §7x already pinned to 6.4.5 for a different CVE (CVE-2026-63126).
`dependencyOverrides` only resolves version conflicts *within* a
groupId:artifactId, so that existing override does nothing for this one
— confirmed via `dependencyTree`, which shows `wire-runtime-jvm:4.9.3`
resolving on its own, unaffected by the sibling pin.

**CVE-2026-45799** (GHSA-7xpr-hc2w-34m9, CVSS not Critical but a real
decode-time DoS): Wire's protobuf group-skip logic never rejected a
negative length before skipping a length-delimited field inside a group,
so a crafted 10-byte payload throws an unchecked exception instead of
Wire's own documented checked decode failure — any service decoding
untrusted protobuf without its own guard against an unchecked exception
from the decoder can be crashed by it. This is the *earlier*, originally
disclosed bug; CVE-2026-63126 (§7x) is a later, separate advisory for an
*incomplete* fix of this one in the decoder's length-handling path —
checked directly rather than assumed, since the two numbers are easy to
conflate. The advisory text explicitly lists `wire-runtime-jvm` alongside
`wire-runtime` with identical ranges (affected `<= 6.2.0` and
`7.0.0-alpha01`/`02`, fixed `6.3.0`/`7.0.0-alpha03`) — not a coordinate
it leaves unaddressed.

**A "discontinued legacy artifact" framing that doesn't hold up, checked
rather than trusted.** Several mirrors of this advisory describe
`wire-runtime-jvm` as a discontinued coordinate that "will not receive a
patched release," pointing at older confirmed-vulnerable 5.3.1/5.3.3
releases. Checked directly against Maven Central's own
`maven-metadata.xml` for this exact artifactId: real releases continue
well past the fix, through `6.4.0`, `6.4.1`, `6.4.5`, `6.4.6`, `6.4.7`,
and into the `7.x` line (`7.0.0` through `7.1.2`) — so "discontinued"
describes those old 5.x releases' own support status, not an absent fix
for this finding. Pinned to `6.4.5`, not the advisory's bare `6.3.0`
floor: the same version already chosen for the sibling `wire-runtime`
coordinate (§7x), for the same consistent-release-line reasoning that
pin used — an examined, already-tested version in this exact codebase —
and confirmed to actually exist for this coordinate too via the same
Maven Central check.

**Reachability**: test scope only, same as every other finding in
§7p-§7y.

**Verified**: `sbt Test/dependencyTree` — resolves to a single version
(`6.4.5`), no evictions, confirmed alongside the sibling `wire-runtime`
override resolving independently to the same version. `sbt test`: 360
passed, 0 failed, 26 canceled — identical to every prior run on this
module.

## 7aa. `notification-kafka`'s `snappy-java`: the first finding of this pair that's actually reachable at runtime

A real Dependabot alert naming `org.xerial.snappy:snappy-java` 1.1.10.5,
introduced via `org.apache.kafka:kafka-clients` 3.9.2. This CVE pair has
already been fixed in four other modules (`spark-adapter`, `plugin`,
`runner` — §7w; `beam-adapter` — §7y), all test scope. This fifth finding
is different, and worth stating plainly rather than filing it as another
routine repeat:

| Artifact | Before | After | CVE |
|---|---|---|---|
| `org.xerial.snappy:snappy-java` | 1.1.10.5 (via `kafka-clients` 3.9.2) | 1.1.10.12 | CVE-2026-90559, CVE-2026-93451 |

**Checked which module(s) this alert actually names, rather than
assuming it was a repeat of an already-fixed finding.** `kafka-clients`
is declared directly in exactly two places in this repository
(confirmed via a repo-wide grep): `beam-adapter` (test scope — already
pinned, §7s/§7y) and `notification-kafka` (no scope qualifier at all —
see its own `libraryDependencies` comment: this module is compiled
directly against `kafka-clients`' producer API, precisely so a user who
never configures a Kafka sink never resolves it). Re-ran
`Test/dependencyTree` in `beam-adapter` first to rule it out: every
`snappy-java` node there, including the one `kafka-clients` itself
introduces, already resolves to `1.1.10.12` from the existing override —
confirmed clean, nothing to do there. `notification-kafka` had no
`snappy-java` override at all; its own `Compile/dependencyTree` showed
the raw `1.1.10.5` node kafka-clients' POM declares, unmodified.

**Why this one is the most reachable `snappy-java` finding in this
document so far.** Every prior `snappy-java` fix (§7w, §7y) sits behind
`% "provided"`/`% "test"` in `spark-adapter`/`beam-adapter`, or a
compile-scope copy in `plugin`/`runner` that only a Spark job's own
Parquet codec path would exercise. `notification-kafka` has neither: its
one real dependency, `kafka-clients`, is unscoped (compile and runtime
both), and `KafkaNotificationSink` passes a caller's own producer
properties straight through with no allowlist — the same reasoning this
module's own `lz4-java` override above already gives for why `lz4-java`
can't simply be excluded. A user who sets `compression.type=snappy` on
their sink's producer config loads this exact vulnerable jar in a real
process, the first time one of this pair's findings has had a concrete,
non-hypothetical trigger rather than "test scope only, no reachable
path."

**The CVEs themselves**: CVE-2026-90559 and CVE-2026-93451 — see
`spark-adapter/build.sbt`'s identical comment for the full technical
detail of both. Affected `<= 1.1.10.8`, fixed `1.1.10.9`. Pinned to
`1.1.10.12`, the same coordinate and version every other module in this
repository already carries for this identical pair, reused rather than
re-derived: `1.1.10.9`'s own artifact hit the same Maven Central CDN 429
pattern CLAUDE.md documents for `scalac-scoverage-plugin` (confirmed
directly here too — the first `dependencyTree` attempt 429'd fetching
`1.1.10.5`'s own jar, not even the target version, and cleared on a
plain retry), and `.10`-`.12` are a pure Hadoop-compatibility superset
with no new CVEs, per every sibling module's own investigation.

**Verified**: `Compile/dependencyTree` — resolves to a single version
(`1.1.10.12`), no eviction. A real `sbt test` run: 8 passed, 0 failed, 0
canceled, including `KafkaNotificationSinkSpec`'s own round-trip tests
against a real `KafkaProducer` built from properties (not a mock).

## 7ab. `docs-site`'s `undici` and `contributor-docs`'s `vite` — a mirrored pair of findings, inverted between the two sites

Two real Dependabot alerts, both transitive of Astro, both npm — but
each one against a *different* one of this repository's two independent
Astro Starlight sites, confirmed by checking each lockfile's own
resolved versions rather than assuming either alert applied to both:

| Site | Artifact | Before | After | Advisories |
|---|---|---|---|---|
| `docs-site` | `undici` (via `astro` 7.3.5) | 8.11.2 | 8.12.3 | 6 advisories bundled under one `npm audit` finding (GHSA-4qv8-2p9j-2685, GHSA-f72v-6w45-q472, GHSA-xjj6-f33q-929c, GHSA-4w7w-5xrc-9h26, GHSA-2m5v-pch6-74hx, GHSA-qrxm-fqhp-jwvm) |
| `contributor-docs` | `vite` (via `astro` 7.3.5) | 8.3.0 | 8.3.5 | 6 advisories bundled under one `npm audit` finding (GHSA-698v-4r3x-3vcv, GHSA-r825-w8mm-5pxw, GHSA-587h-7wmj-h5pm, GHSA-9jrq-w75r-8gcw, GHSA-rq7h-c2jc-7f22, GHSA-vfpm-58rq-9qcg) |

**Checked which site each alert actually named, rather than fixing both
coordinates in both lockfiles on the assumption they'd drifted
together.** Both `package-lock.json` files declare `astro ^7.2.9`/
`^7.3.5` and resolve it to the identical `7.3.5`, but each site's own npm
resolution landed on a *different* side of the two findings:
`docs-site` already had `vite` at a safe `8.3.5` (past the `8.3.3` fix)
but a vulnerable `undici` at `8.11.2`; `contributor-docs` already had
`undici` at a safe `8.12.3` but a vulnerable `vite` at `8.3.0`. Confirmed
directly against each lockfile's `node_modules/<pkg>` resolved version
before touching either file — this is the same "two independent Astro
Starlight sites, two independent `package-lock.json` files, a fix in one
does not propagate to the other" gap pattern this document's own history
already recorded once for `devalue`, and that an earlier pass of this
document left as `contributor-docs`'s own unresolved `undici` gap —
except here the gap runs the other direction for each package, so
fixing only the alert's own named package in its own named site (not
reflexively mirroring the fix into the other site "for consistency")
was the correct scope, confirmed by each site's own `npm audit` coming
back clean afterward.

**Both fixed via `npm audit fix`, purely transitive — neither site's own
`package.json` names either package directly**, confirmed via `git
diff`: `docs-site`'s lockfile changed exactly one line (`undici`);
`contributor-docs`'s lockfile moved `vite` and the small cluster of its
own transitives that version-lock against it (`@rolldown/binding-*`,
`rolldown`, `@oxc-project/types`, `nanoid`, plus an incidental `zod`
patch bump npm's own resolver picked up along the way) — no top-level
package added or removed in either file.

**Verified**: `npm audit` — 0 vulnerabilities in both sites, after. `npm
run build` in both — `docs-site`: 43 pages built; `contributor-docs`: 28
pages built (the generated-docs sync `contributor-docs` itself runs as
part of that build, per `contributor-docs/README.md`). No build error,
no changed output page count from before the bump in either site.

## 7ac. `web`'s `minimatch` — checked and ruled out updating the direct dependency, before overriding the transitive

A real Dependabot alert against `web`: `org.xerial.snappy`'s npm cousin
here is `minimatch`, nested three levels deep under `eslint`'s own
dependency tree, introduced two ways at once:

| Artifact | Before | After | CVE |
|---|---|---|---|
| `minimatch` | 3.1.5 (via `eslint` 9.39.5's own `@eslint/eslintrc`/`@eslint/config-array`, and separately via `eslint-config-next` 16.4.3's bundled `eslint-plugin-react`) | 11.0.4 | GHSA-g3hv-75wg-m249 |

**Checked whether updating the direct dependency (`eslint`) actually
clears this, rather than assuming an `overrides` entry was the only
option.** Tried it directly: bumped `eslint` from `^9.39.5` to
`^10.14.0` (the latest major) and ran `npm install`. Two things went
wrong, confirmed rather than guessed at:

1. `eslint-config-next` 16.4.3 bundles its own `eslint-plugin-react`,
   whose peer range (`^3 || ^4 || ^5 || ^6 || ^7 || ^8 || ^9.7`) caps
   below `eslint` 10 — npm couldn't satisfy it and fell back to
   installing a second, nested `eslint@9.39.5` copy alongside the
   bumped top-level one, with its own bundled `minimatch@3.1.5` still
   present (`node_modules/eslint-config-next/node_modules/minimatch`).
2. Even where it resolved cleanly, the top-level `minimatch` landed at
   `10.2.6` — still `< 11.0.1`, because `eslint` 10.14.0 (checked via
   `npm view eslint@10.14.0 dependencies`, the actual latest release at
   the time) still declares `minimatch: "^10.2.6"` itself. There is no
   `eslint` release yet whose own declared range reaches the fixed
   `minimatch` line.

So "update the direct dependency" was the right first instinct to check,
but doesn't clear this alert on its own — confirmed by an actual `npm
install` and `npm audit` after the bump, not inferred from version
numbers alone. Reverted the `eslint` bump and used an `overrides` entry
instead, this repository's first (`web/package.json` had none before):

```json
"overrides": {
  "minimatch": "11.0.4"
}
```

**Why `11.0.4`, a real major-version jump, and why it's safe here.**
The CVE's own fix floor is `11.0.1`; checked minimatch's changelog
before picking a version past that floor, since `11.0.0` is described
there as an internal rewrite (path matching moved from `RegExp` to a new
`Matcher` class from `@isaacs/nonrecursive-glob-match`; `makeRe()`, the
`regexp` property, the `AST` class, and the `debug`/`maxExtglobRecursion`
options were removed). None of those removed APIs are touched by `eslint`
or `eslint-config-next`'s own glob-ignore-pattern matching, which calls
only `.match()` — the surface those packages actually use is unchanged.
`11.0.4` specifically (not the bare `11.0.1`) because the floor and the
latest 11.x release declare the identical `engines.node` range except for
one difference already checked against this repository's own CI: `11.0.4`
drops Node 18 support (`"20 || >=22"` vs. `11.0.1`'s `"18 || 20 ||
>=22"`), and `.github/workflows/test.yml` runs `web` on Node 20 only — so
the dropped floor costs nothing here, and `11.0.4` is otherwise a pure
patch-level superset of `11.0.1`.

**Reachability**: `eslint` and everything under it is a `devDependency`,
reachable only through the `npm run lint` script — never bundled into
the Next.js app itself (confirmed: `next build`'s own output traces no
`eslint`/`minimatch` module into the production bundle). Low blast
radius, same shape as this document's other dev-tooling-only findings,
fixed anyway since a clean, verified-compatible version exists.

**Verified**: `npm install` — a single, uniform `minimatch@11.0.4`
across the whole tree afterward (no split, no leftover nested copy), and
`eslint` itself unchanged at `9.39.5`. `npm audit`: 0 vulnerabilities.
`npm run lint`: clean, exit 0 — the actual consumer of `minimatch`
exercised directly, not just a version-number check. `npm run build`:
succeeds, same four-route output as before (`/`, `/_not-found`,
`/api/report`).

**Confirmed again after a merge conflict, against a real-world case of
the exact failure mode this section tested and ruled out.** While this
PR was open, an unrelated automated Dependabot PR (#196) bumped `web`'s
`eslint` to `^10.14.0` on its own and merged — precisely the bump this
section already tried and reverted, because it doesn't clear the alert
by itself. Confirmed directly against the merged result: `main` after
#196 still resolved `minimatch` to `10.2.6` at the top level *and* a
second, still-`3.1.5` copy nested under `eslint-config-next` — the exact
two-part failure described above, now actually live rather than just
tested in isolation. Merging `main` into this branch and resolving the
conflict (`eslint` stays at the now-merged `^10.14.0`; this branch's
`overrides` entry carries over) and regenerating the lockfile from
scratch produced a single `minimatch@11.0.4` with no duplicate `eslint`
copy this time — re-verified with the same three checks (`npm audit`: 0
vulnerabilities; `npm run lint`: exit 0; `npm run build`: same four
routes).

## 7ad. `beam-adapter`'s fifteenth finding: the whole `org.apache.kerby` family, moved together

A real Dependabot alert naming `org.apache.kerby:kerby-asn1` 2.0.3, test
scope, via `hadoop-client`/`hadoop-common` 3.4.1:

| Artifact | Before | After | CVE |
|---|---|---|---|
| `org.apache.kerby:kerb-core`/`kerb-crypto`/`kerb-util`/`kerby-asn1`/`kerby-config`/`kerby-pkix`/`kerby-util` | 2.0.3 (via `hadoop-client`/`hadoop-common` 3.4.1) | 2.1.2 | CVE-2026-57914 |

**CVE-2026-57914** ("StackOverflow on parsing deeply nested ASN1
structures", CWE-400, CVSS 6.5 Medium, vector
`AV:N/AC:L/PR:L/UI:N/S:U/C:N/I:N/A:H` — availability-only): `kerby-asn1`'s
ASN.1 decoder recurses once per nested structure with no depth bound, so
a crafted, sufficiently-deeply-nested payload exhausts the stack and
crashes the parsing thread. No GHSA ID was found for this CVE at the
time of this change (checked directly via a GitHub Advisory Database
search rather than assumed absent) — cited via Apache's own CNA record
and the NVD/CVE.org mirrors instead, both of which name the Maven
artifact `org.apache.kerby:kerby-asn1` explicitly. Affected `< 2.1.2`,
fixed `2.1.2`.

**Moved the whole family together, not just the alert's own named
artifact.** The Dependabot alert names only `kerby-asn1`, but
`dependencyTree` showed six sibling `org.apache.kerby:*` artifacts
(`kerb-core`, `kerb-crypto`, `kerb-util`, `kerby-config`, `kerby-pkix`,
`kerby-util`) all resolving to the identical `2.0.3` alongside it, all
coming from the same upstream Apache Kerby release — the same "move the
matched set together" rule this file's own Jackson/Netty overrides
already follow, applied here because bumping only `kerby-asn1` would
split the family across two releases rather than fix a single
coordinate. Checked rather than assumed that a real `2.1.2` release
exists for every one of the other six (direct Maven Central
artifact-path fetches for each, not inferred from `kerby-asn1`'s own
availability) before pinning all seven.

**A rolling Maven Central CDN 429, same pattern as every prior case in
this document.** The first three `dependencyTree` attempts each 429'd on
a different artifact in the batch (`kerby-pkix` twice, then `kerby-config`)
— confirmed as transient rather than a persistent per-coordinate block by
directly `curl`ing the exact failing URL outside sbt, which cleared on
its second attempt. A fourth `dependencyTree` run resolved clean.

**Reachability**: test scope only, same as every other finding in
§7p-§7ac.

**Verified**: `sbt Test/dependencyTree` — all seven resolve to a single
version (`2.1.2`), no evictions. A real `sbt test` run: 348 passed, 0
failed, 26 canceled (the same working-as-intended cancellations as every
prior run on this module).

## 7ae. `lineage-crosscheck`'s first pass, and Kafka 3.4.1 → 3.9.2 in it and `spark-adapter`

`lineage-crosscheck` (not published; its whole classpath is test scope, §2 bucket 3) had never had a pass, and resolved
every vulnerable version `spark-adapter` had already fixed, because it builds the same Spark/Hive/Delta/Iceberg/Kafka
tree without any of `spark-adapter`'s pins. The Dependabot alerts against `lineage-crosscheck/build.sbt`:

| Artifact | Before | After | How |
|---|---|---|---|
| `org.apache.kafka:kafka_2.12` (2 alerts, fixed 3.9.1) | 3.4.1 | 3.9.2 | direct dependency upgraded |
| `org.apache.kafka:kafka-clients` (CVE-2026-33558, fixed 3.9.2) | 3.4.1 | 3.9.2 | follows `kafka_2.12` (wins eviction over `spark-sql-kafka`'s 3.4.1) |
| `org.apache.zookeeper:zookeeper` (fixed 3.7.2) | 3.6.4 | 3.9.7 | `spark-adapter`'s pin, then moved to the newest 3.9.x everywhere (below) |
| `com.google.protobuf:protobuf-java` (CVE-2024-7254, fixed 3.25.5) | 3.19.6 | 3.25.5 | `spark-adapter`'s pin |
| `io.netty:netty-codec-http` (19 alerts, fixed 4.1.137.Final) | 4.1.96.Final | 4.1.137.Final | `spark-adapter`'s pin, all 16 `io.netty` artifacts together |
| `org.apache.thrift:libthrift` (5 alerts, fixed 0.24.0) | 0.12.0 | 0.24.0 | `spark-adapter`'s pin, with its `TFramedTransport` shim (§7m) copied into this module's test sources |
| `com.fasterxml.jackson.core:jackson-core` (3 alerts, fixed 2.18.11) | 2.15.2 | 2.18.11 | `spark-adapter`'s pin (core/databind/annotations/module-scala together) |
| `org.lz4:lz4-java` | 1.8.0 | excluded; `at.yawk.lz4:lz4-java` 1.11.4 | `spark-adapter`'s fork switch (§7b) |

**Copied first, as a set.** Rather than re-derive each fix, the module takes every pin `spark-adapter/build.sbt` holds
for the same tree (the table above, plus Arrow 17.0.0 — Netty 4.1.137 needs it — Guava, snappy-java, aircompressor,
commons-lang3, log4j, Derby 10.17.1.0 on Java 21 with `derbytools`, and the `jackson-mapper-asl`/`httpclient5`/
`httpcore5` exclusions). Two were not copied, because this classpath already resolved a newer fixed release: Avro
(1.11.5, against the pin's 1.11.4) and Ivy (2.5.3, against 2.5.2). The comment in `lineage-crosscheck/build.sbt` points
at `spark-adapter/build.sbt` for each CVE's detail rather than repeating it; the two should move together.

**Kafka: the direct dependency, upgraded first.** Only `kafka_2.12` (the in-process test broker) is declared here;
`kafka-clients` comes through it and through `spark-sql-kafka-0-10`. 3.9.2 is the newest `kafka_2.12` there is: Kafka 4
publishes no Scala 2.12 build and drops ZooKeeper mode. Upgrading it lifts `kafka-clients` to 3.9.2 too, so no pin was
needed for the client. `spark-adapter` declared the same `kafka_2.12` 3.4.1 (it had the same alerts) and moved with it.

**A real incompatibility, found by running the corpus, not by resolution.** The classpath resolved cleanly, and the first
run aborted `LineageCrossCheckSpec` at its first Kafka job: `IllegalAccessError: failed to access class
org.apache.kafka.common.utils.SystemTime from class org.apache.spark.sql.kafka010.KafkaTestUtils`. Spark 3.5's
`KafkaTestUtils` (the broker in `spark-sql-kafka-0-10`'s test jar, which both modules used) is compiled to call `new
SystemTime()`; Kafka 3.9 made that class package-private, behind `Time.SYSTEM` (checked with `javap`: public with a
public constructor in 3.7.2, package-private in 3.9.2). No 3.5 connector build is compiled against a newer Kafka, so it
cannot run on any Kafka that has these fixes. Both modules now use `KafkaTestBroker` (test sources, one copy in each):
an embedded ZooKeeper and one `KafkaServer` in ZooKeeper mode on free ports, through Kafka's and ZooKeeper's public
server API, with the five calls the tests made (`setup`, `createTopic`, `sendMessages`, `brokerAddress`, `teardown`).
The connector's test jar is no longer a dependency of either module, and neither is the explicit
`com.yammer.metrics:metrics-core` 2.2.0, which `kafka_2.12` 3.9.2's POM now declares itself.

**One pin with no CVE.** `kafka-clients` 3.9.2 asks for `zstd-jni` 1.5.6-4, which Maven Central's CDN refuses to serve
(`notification-kafka`'s comment, 2026-12-05); both modules pin 1.5.6-5, as `notification-kafka` does. Here it replaces
Spark's own 1.5.5-4, so Spark's zstd codec runs on it as well as Kafka's.

**New tests, for what the upgrade changes that nothing tested** (`spark-adapter`):

- `KafkaConnectorSpec`, "a write compressed with each codec Kafka offers reads back whole": a write under a contract with
  `kafka.compression.type` gzip, snappy, lz4 and zstd, each read back through the broker, and an unknown codec failing
  the write (so the option provably reaches the producer). Kafka 3.9.2's codecs run on the lz4 fork, `zstd-jni` and
  snappy-java this build pins; no other test compressed a record.
- `ZstdCodecSpec`: a shuffle and a broadcast with `spark.io.compression.codec=zstd`, and a Parquet file written with
  zstd, on the new `zstd-jni` (Spark's default codecs are lz4 and snappy, so nothing else reached it).

`lineage-crosscheck` takes no copy of these: its corpus compresses no Kafka record and sets no zstd codec, and its
versions of all three libraries are `spark-adapter`'s.

**Verified.** `lineage-crosscheck`: before any change, 139 passed, 0 failed, 13 canceled (the PySpark jobs, which need
`INVARACT_CROSSCHECK_PYTHON`); after, the same 139 passed, with every baseline (`crosscheck-baseline.txt`,
`fingerprint-baseline.txt`) and the generated docs-site page unchanged; and `PySparkCrossCheckSpec`, run with a Python
holding `python/requirements.txt` and Java 17, 13 passed. `spark-adapter`: `KafkaConnectorSpec` (15) and
`ZstdCodecSpec` (2) pass; the full suite, 1160 passed, 0 failed, 29 canceled (`JdbcDatabasesSpec`, which needs real databases, and the opt-in
`FingerprintPerformanceSpec`). Each classpath was checked to resolve exactly the
fixed versions (`export Test/fullClasspath`, before and after).

**Reachability:** test scope in both modules; nothing here reaches a published jar.

**ZooKeeper 3.9.5 → 3.9.7 in every module that pins it** (`spark-adapter`, `plugin`, `runner`, `beam-adapter`,
`lineage-crosscheck`), so they stay on one version. 3.9.7 is the newest 3.9.x. 3.10.0, the newest release, was not
taken: its class files are Java 17's (major version 61, checked on `ZooKeeper.class`; 3.9.7's are Java 8's), and CI's
`test` matrix runs `plugin`, `runner` and `spark-adapter` on Java 11. In `runner` this was compile scope: its assembled
jar bundled Spark's tree (until §7al), so the demo job's `spark-submit` ran on it. Each module's test classpath resolves
`zookeeper`/`zookeeper-jute` 3.9.7 alone, with Netty still 4.1.137.Final (`netty-tcnative` moves to 2.0.84.Final with it;
`beam-adapter` keeps its own 2.0.52.Final).

## 7af. Eight alerts across `spark-adapter` and `beam-adapter`; Jetty removed rather than accepted

Every module's test classpath (`export Test/managedClasspath`, all thirteen in `modules.json`) was searched for each
alerted coordinate first, so a CVE is fixed in every module it appears in, not only the one the alert names. Each turned
out to be in exactly one: `plugin`, `runner`, `spark-adapter` and `lineage-crosscheck` reach Hadoop only through Spark's
shaded `hadoop-client-api`/`hadoop-client-runtime` 3.3.4, so none of Hadoop's Jetty, `commons-configuration2` or
`nimbus-jose-jwt` resolves there as its own coordinate.

| Artifact | Module | Before | After | How |
|---|---|---|---|---|
| `org.postgresql:postgresql` (affected `>= 42.2.0, < 42.7.11`) | `spark-adapter` | 42.7.3 | 42.7.15 | direct dependency, newest release |
| `com.microsoft.sqlserver:mssql-jdbc` (affected `>= 12.8.0, < 12.8.2`) | `spark-adapter` | 12.8.1.jre11 | 13.6.3.jre11 | direct dependency, newest non-preview release, Java 11 build |
| `com.nimbusds:nimbus-jose-jwt` (fixed 9.37.4) | `beam-adapter` | 9.37.2 | 10.11 | Hadoop 3.4.1 → 3.4.3 (brings 10.4), then pinned to the newest |
| `org.apache.commons:commons-configuration2` (fixed 2.15.0) | `beam-adapter` | 2.10.1 | 2.15.1 | pinned: Hadoop 3.4.3 still declares 2.10.1 |
| `org.json:json` (fixed 20260719) | `beam-adapter` | 20250517 | 20260814 | pinned: via Beam's GCP IO and SQL extension |
| `io.opentelemetry:opentelemetry-api` (fixed 1.67.0) | `beam-adapter` | 1.62.0 | 1.68.0 | pinned with the stable 1.x family (api, common, context, sdk-*): Beam 2.78.0, the newest, still declares 1.62.0 |
| `org.eclipse.jetty:jetty-security` (fix 9.4.63, not on Maven Central) | `beam-adapter` | 9.4.53 | removed | excluded |
| `org.eclipse.jetty:jetty-http` (fixed only in 12.0.12) | `beam-adapter` | 9.4.53 | removed | excluded |

**Direct dependencies first.** The JDBC drivers are `spark-adapter`'s own declarations; Hadoop is `beam-adapter`'s.
Hadoop 3.4.3 is the newest release with Java 8 class files: 3.5.0's `javac.version` is 17, and `dev/build` builds and
tests `beam-adapter` in every leg of CI's `test` matrix, Java 11 included. Every existing `beam-adapter` pin was checked
against what Hadoop 3.4.3 declares (Guava, ZooKeeper, Kerby, Netty, Avro, snappy-java, commons-compress, ...): none is
below it, so no pin downgrades anything. Upgrading Beam would not have fixed OpenTelemetry (2.78.0 declares the same
1.62.0), and Beam versions move through `supported-beam-versions.properties`' matrix-first process, so those are pins.
All new jars have Java 8 class files (`mssql-jdbc`'s `jre11` build: Java 11).

**Jetty: removed, reversing §7u's accepted risk.** §7u accepted `jetty-security` because no fixed 9.4 release exists on
Maven Central; that is still true (9.4.58.v20250814 is the newest, and Hadoop 3.5.0 ships it too), and the new
`jetty-http` alert is fixed only on Jetty 12. What §7u did not try was whether anything here needs Jetty at all. Only
Hadoop brings it, as the embedded server of its web UIs and its HTTP client; `beam-adapter`'s tests use Hadoop only
through `FileSystem` for Parquet reads and writes. `excludeDependencies` now drops both `org.eclipse.jetty` and
`org.eclipse.jetty.websocket` (hadoop-yarn-common's websocket jars, the same 9.4 family), leaving no Jetty jar on the
classpath, and the full suite passing without them is the evidence: 412 passed, 0 failed, 26 canceled, the same as
before the change (the cancellations are the scenarios its capability declaration marks unsupported or not applicable).

**`commons-beanutils` left the classpath.** It came only through `commons-configuration2` 2.10.1; 2.15.1 does not
depend on it. `beam-adapter`'s §7t override for it is now inert; kept, since a Beam release in the version matrix could
bring it back by another path.

**Verified.** `spark-adapter`: `JdbcDatabasesSpec` with the new drivers against real PostgreSQL 16 and SQL Server 2022
containers (the images CI's `jdbc-databases` job uses), every PostgreSQL and SQL Server case passing (15 passed, 10
canceled: the MySQL and Oracle cases, with no server here; CI runs all four), plus `JdbcConnectorSpec`. `beam-adapter`:
the full suite, above. Each module's classpath resolves exactly the versions in the table.

**Reachability:** test scope (and Beam's `provided` scope for OpenTelemetry) in both modules; nothing here reaches a
published jar.

## 7ag. Bouncy Castle in the release-signing plugin, from the first FOSS scan

The first finding fixed from the FOSS scan's fix plan (§9), and one Dependabot could not show: it is in the plugin build
(`project/`), not in any module's dependencies. Every published module signs its artifacts with sbt-pgp 2.3.2
(`project/pgp.sbt`, identical in all eight), which brings Bouncy Castle 1.78.1 through `pgp-library` → `bcpg-jdk18on`.

| Artifact | Advisories at 1.78.1 | After |
|---|---|---|
| `org.bouncycastle:bcprov-jdk18on` | GHSA-574f-3g2m-x479 and GHSA-9pwp-9qqc-pr26 (Critical), GHSA-c3fc-8qff-9hwx, GHSA-p93r-85wp-75v3, GHSA-qp49-qgx5-5m26 | 1.87 |
| `org.bouncycastle:bcpg-jdk18on` | GHSA-cj8j-37rh-8475 | 1.87 |
| `org.bouncycastle:bcutil-jdk18on` | none; moved with the other two | 1.87 |

**An override, because no plugin release fixes it.** sbt-pgp 2.4.0, the newest, still declares `bcpg-jdk18on` 1.78.1.
`dependencyOverrides` in each module's `project/pgp.sbt` moves all three Bouncy Castle jars to 1.87 together, since they
are released as a set and must match. 1.87 (2026-11-11) is the newest release, and none of the three has an advisory at
1.85, 1.86 or 1.87 in the OSV database. The comment at the override says to drop it once sbt-pgp depends on a fixed
release.

**Evidence that signing still works**, from `release-dry-run.yml`'s own steps, run locally with a throwaway key:
`publishLocal publishSigned` in `contract` (sbt 1.9.8) and `spark-adapter` (sbt 1.11.7), so both sbt versions in this
repository. Each produced a signed jar, sources jar, javadoc jar and POM, and `gpg --verify` reports a good signature on
every one. The key existed only in gpg's own keyring, which Bouncy Castle does not read, so signing ran through `gpg`.
The other six modules' plugin builds load and resolve 1.87. CI's release dry run, which triggers on `*/project/*.sbt`,
signs all of them.

**The scan's gate did its job:** with the override in, the six findings showed as stale baseline entries, and
`--update-baseline` removed exactly those six (151 → 145 findings; both build-tool criticals gone).

## 7ah. The rest of the build tools: sbt-assembly, sbt-sbom, sbt-pgp's HTTP client, sbt-sonatype

The FOSS scan's remaining 41 build-tool findings (§9), all in the sbt plugins of each module's `project/`, which run on
CI and developers' machines and never reach users. Each module's plugin files are the same apart from comments, so each
change was made in every module that has the file: `assembly.sbt` in 11, `sbom.sbt` in all 13, `pgp.sbt` and
`sonatype.sbt` in the 8 published ones.

| Plugin | Brought, with advisories | Change |
|---|---|---|
| sbt-assembly 2.1.1 | Ant 1.9.9, plexus-utils 3.0.22 (through jarjar 1.8) | upgraded to 2.5.0, whose jarjar 1.18 depends on neither |
| sbt-sbom 0.4.0 | cyclonedx-core-java 10.1.0 (XXE in BOM validation), Jackson 2.18.2, commons-lang3 3.17.0 | overridden: 11.0.1, 2.18.12, 3.22.0 |
| sbt-pgp 2.3.2 | okhttp 3.14.0 and okio 1.17.2 (through gigahorse-okhttp) | okhttp overridden to 4.12.1, bringing okio 3.6.0 |
| sbt-sonatype 3.12.2 | Guava 16.0.1 and httpclient 4.3.5 (through spice-zapper), msgpack-core 0.9.8, logback-core 1.5.8 (through airframe) | overridden: 33.8.0-jre, 4.5.14 with httpcore 4.4.16, 0.9.12, 1.5.38 |

**Why overrides rather than upgrades for three of them.** sbt-sonatype 3.12.2 is the newest release. sbt-sbom's
releases after 0.4.0 need sbt 1.10 or later, and `contract`, `plugin`, `runner` and `notification-kafka` stay on sbt
1.9.8. okhttp 3.x has no fixed release, so the override moves to 4.x, which OkHttp designed to be binary compatible with 3.x;
sbt-pgp uses it only for key-server requests, which this build never makes. spice-zapper, the source of Guava 16 and
httpclient 4.3, serves only sbt-sonatype's upload to the retired OSSRH host: releases go through
`sonatypeCentralRelease`, which uses `sonatype-central-client`. Every version chosen is the newest in its line released
at least two weeks earlier, and none has an advisory in the OSV database. Each override's comment says to drop it once
the plugin's own dependency reaches a fixed release.

**Evidence that every plugin still does its job:**

- **sbt-assembly:** `plugin` (sbt 1.9.8) and `spark-adapter` (sbt 1.11.7) assembled before and after the change give
  jars with the same entries and the same CRC for every one. `runner` and `beam-adapter` (the Beam Python checker) also
  assemble.
- **sbt-sbom:** `makeBom` in `plugin`, `contract` (sbt 1.9.8) and `spark-adapter` writes the same SBOM as before, apart
  from its serial number and timestamp, which change every run.
- **sbt-pgp and sbt-sonatype:** `release-dry-run.yml`'s steps again, with a throwaway key: `publishLocal publishSigned`
  in `contract` and `spark-adapter`, and `gpg --verify` reports a good signature on every jar and POM.
  `sonatypeCentralRelease` without credentials stops where it should, with `MISSING_CREDENTIAL ... central.sonatype.com`,
  so its client and logging load with the overridden libraries. The upload itself can only be proved by a real release.
- **Every module:** each of the 13 plugin builds loads and resolves the new versions, in both sbt versions.

The FOSS scan found the 41 findings stale, and `--update-baseline` removed exactly those (145 → 104). No build-tool
finding is left.

## 7ai. The test-only connector runtimes: ClickHouse 0.11.0, Iceberg 1.12.0

Both runtimes are fat jars that bundle shaded copies of their own dependencies, so the FOSS scan (§9) found the
vulnerable copies inside them and no `dependencyOverrides` can replace those. The only fix is a release of the runtime
that bundles fixed copies. Both are `% "test"` in `spark-adapter`: they never reach a user, only CI and developers'
machines.

| Runtime | Before | Bundled, with advisories | After | Left |
|---|---|---|---|---|
| `clickhouse-spark-runtime-3.5_2.12` | 0.10.0 | Guava 33.4.6-jre, httpclient5 5.4.4, httpcore5(-h2) 5.3.4 (4 advisories) | 0.11.0 | none |
| `iceberg-spark-runtime-3.5_2.12` | 1.11.0 | Jackson 2.15.2, Guava 33.6.0-jre, httpclient5 5.6.1, httpcore5(-h2) 5.4 (19 advisories) | 1.12.0 | Jackson 2.18.8, Guava 33.7.1-jre (12 advisories) |

**Choosing the releases.** Each candidate jar was downloaded and scanned before anything changed. ClickHouse 0.10.1
and 0.10.2 bundle the same vulnerable copies as 0.10.0; 0.11.0 (2026-11-11) bundles none, and its classes are still
Java 8 bytecode, so it can stay on the classpath of CI's Java 11 legs. Iceberg 1.12.0 (2026-09-25) is the newest release
and still bundles Jackson 2.18.8 and Guava 33.7.1, so 12 advisories remain. They are recorded as accepted in the
baseline (test-only; shaded inside the newest Iceberg, so nothing reaches them; re-check on the next Iceberg release).

**ClickHouse: a changed connector behaviour, recorded, not hidden.** 27 of `ClickHouseConnectorSpec`'s 28 tests passed
on 0.11.0 unchanged. The 28th, a feature-surface observation, expected ClickHouse to reject a non-nullable sorting key,
because 0.10.0's `DataFrameWriterV2.create()` dropped `nullable = false` from the DDL it generated. 0.11.0 carries it
across. The test now checks both halves against the real server: a non-nullable key is created as `Int64` (from
`system.columns`), and a genuinely nullable key is still rejected with `allow_nullable_key`. The point it exists for,
that ClickHouse enforces this itself and Invaract neither checks nor reports it, is unchanged.
`docs/connectors/clickhouse.md`'s ledger row says the same.

**Iceberg: a new verified version, the matrix first.** Moving `iceberg.primary` changes what users are told is
supported (the runtime `VersionCompatibilityGuard` reads `iceberg.verified`), so 1.12.0 joined `iceberg.verified` and
CI's `iceberg-version-matrix` (1.10.2 and 1.11.0 stay verified), and `dev/generate-version-docs` regenerated the
version cells in `docs/COMPATIBILITY.md` and docs-site's connector-support page. Evidence: the matrix job's three
specs (`IcebergConnectorSpec`, `SparkAdapterListenerIcebergSpec`, `MultiCatalogQualifierSpec`, 67 tests) and
`VersionCompatibilityGuardSpec` pass with 1.12.0 as the default.

The FOSS scan found the 23 old findings stale and the 12 new ones; `--update-baseline` made exactly that change
(104 → 93), and every test-only finding now has a disposition.

## 7aj. The FOSS scan on every module

The scan (§9) started on `spark-adapter`; it now runs on all 13 sbt modules in `modules.json`. First scan of each, then
what had to change to make it true for modules that are not `spark-adapter`:

| Module | Components | Findings | Where | Disposition |
|---|---:|---:|---|---|
| `contract`, `ir`, `fingerprint`, `verification-core`, `adapter-testkit`, `pythonio-adapter`, `registry-client`, `notification-kafka` | 60-180 | 0 | | clean |
| `spark-adapter` | 397 | 93 | 78 provided by Spark, 15 test only | 93 → 23 by §7ak; every remaining one accepted with its reason |
| `beam-adapter` | 555 | 26 | 2 shipped, 24 test only | 2 accepted (below); the 24 fixed by §7ak |
| `plugin` | 202 | 78 | provided by Spark | 78 → 8 by §7ak; every remaining one accepted with its reason |
| `runner` | 187 | 78 | in the demo job's own jar | 78 → 8 by §7al, none in the jar any more |
| `lineage-crosscheck` | 287 | 95 | test only | 95 → 25 by §7al; the rest accepted: CI-only, never published |

**jawn-parser, in five modules' plugin builds.** `sbt-sbom` brings `jawn-parser` 1.6.0 through circe (two High
advisories, fixed in 1.7.0). `contract`, `plugin`, `runner`, `notification-kafka` and `lineage-crosscheck` had it; the
other eight already resolved circe 0.14.16, which brings 1.7.0. The override goes in every module's `project/sbom.sbt`
so the files stay identical. `sbt makeBom` still writes the SBOM (run in `contract`, on sbt 1.9.8, and in
`lineage-crosscheck`), and the verification run below loaded all 13 plugin builds.

**Beam's checker jar ships Beam.** `beam-adapter`'s library jar leaves Beam to the job (`provided`), but the checker jar
the Python package runs (`invaract-beam-checker`) bundles Beam's SDK core. The scan found 27,118 classes in that jar
that came from no component it had treated as shipped. It now compares the assembled jar with the `provided`
components: one whose classes are mostly in the jar counts as shipped (`mark_bundled`, reported on the shipped-jar
line). That turned two findings from "provided" into "shipped": Guava 33.3.1 and 32.1.2 inside Beam's vendored
`beam-vendor-grpc-1_69_0` and `beam-vendor-guava-32_1_2-jre` (GHSA-xxph-c9ww-hj94, a deserialization allocation).
Neither can be overridden (shaded) and Beam still ships both vendored jars at 0.1. Accepted: the advisory needs Java
deserialization of untrusted data, and the module has no `ObjectInputStream`; re-check on each Beam upgrade.

**Jars listed by path.** `notification-kafka` and `runner` build against other modules' jars by path
(`unmanagedJars`), which sbt's dependency report does not list. The scan now reads them: one inside the repository is
another module's own output, scanned as that module and named on the shipped-jar line; one outside it fails the scan,
since nothing could scan what is inside.

**The "provided" wording.** "Provided by Spark" is now "Provided by <engine>", the engine being the module's `engine`
in `modules.json` (Spark when absent; `beam-adapter` says Beam, and `dev/new-adapter` writes the new adapter's).

**Harness and test-only modules.** `plugin`, `runner` and `lineage-crosscheck` are not published, so their 251 findings
are the same Spark, Hadoop and lineage-tool copies `spark-adapter` lists, in artefacts no user receives. Each has an
`accepted:` reason saying so; that is a statement about the module, not about the copy, so a new finding in one of them
still fails the scan until it is looked at.

**Evidence.** `./dev/foss-scan <module>` with no rewrite passes on all 13, with the shipped-jar check on the 11 that
assemble a jar; the two that do not (`adapter-testkit`, `lineage-crosscheck`) have none to check. `spark-adapter`'s
baseline did not change. `foss_scan.py` has 122 tests (96% line and branch coverage), `check_modules.py` and
`dev/new-adapter` 66 between them.

## 7ak. What Spark and Beam bring: Hadoop 3.4.3, parquet-jackson 1.18.2 and jline, on the test classpath

§7aj left `spark-adapter`'s 78 Spark-supplied findings untriaged and `plugin`'s 78 accepted as "only a Spark release changes
them". That was too quick: most sit in two shaded jars Spark 3.5 declares, and both can be replaced on the test classpath.
Spark 3.5.10, the newest 3.5 release, changes nothing: its parent POM declares the same Hadoop (3.3.4), Parquet (1.13.1),
Jetty (9.4.58) and Guava (14.0.1) as 3.5.9.

| Change (build and test classpath only) | Effect | Why this version |
|---|---|---|
| shaded `hadoop-client-api`, `hadoop-client-runtime` 3.3.4 → unshaded `hadoop-client` 3.4.3, `provided` | Hadoop's libraries become ordinary dependencies, so the pins reach them: the ones both builds already had, plus `hadoop-shaded-guava` 1.6.0, `commons-beanutils` 1.11.0, `commons-configuration2` 2.15.1, `nimbus-jose-jwt` 10.11, `bcprov-jdk18on` 1.85.2 and Kerby 2.1.2 | the newest Hadoop with Java 8 class files (3.5.0's `javac.version` is 17 and CI tests Java 11); `beam-adapter` already runs on the same set (§7af) |
| `org.eclipse.jetty` and `org.jline:jline` excluded | Hadoop's own web UIs and YARN's command line, which nothing here runs | Spark's UI uses its own shaded Jetty, and its shell `jline:jline` |
| `parquet-jackson` 1.13.1 → 1.18.2 | Jackson 2.13.4 → 2.22.4 | same `shaded.parquet.com.fasterxml.jackson` package, Java 8 class files; Parquet uses it only for its own metadata JSON |

`spark-adapter`: 93 findings → 23, and the one Critical (Avro 1.7.7, CVE-2024-47561) is gone. `plugin`: 78 → 8. It was done in two
steps: overriding the shaded clients to 3.4.3 left 50 and 35, because 3.4.3 still shades Jackson 2.12.7, jline 3.9.0 and Kerby
2.0.3; replacing them cleared the other 27 in each. Spark stays `provided`, so the shipped jar and a user's own Spark are
unchanged. The cost: these tests now run on Hadoop jars that Spark 3.5 does not ship, so a problem only Spark's shaded client has
would not show here; `runner` (and with it `./dev/regression`, CI's Docker pack) still runs on Spark's own. The full
`spark-adapter` suite passes on Java 21 (1,267 tests, 0 failures; the 29 cancelled are the opt-in performance measurements and the
Docker database tests, which CI's `jdbc-databases` job runs), and so does `plugin`'s (5).

**`beam-adapter`: 26 findings → 2.** `parquet-jackson` 1.15.2 → 1.18.2 (17 findings), Hadoop's `hadoop-shaded-guava` 1.5.0 →
1.6.0 (Guava 33.7.2), and `org.jline:jline` excluded: only `hadoop-yarn-client` declares it, for YARN's interactive command line
(6 findings), the way §7af removed Jetty. Its suite passes (418 tests; the 26 cancelled are scenarios its declaration rules out).
The 2 left are Beam's own vendored Guava, accepted in §7aj.

**What is left in `spark-adapter` (23) and `plugin` (8), and what would clear it.** The Iceberg step was tried on a copy, not applied;
the others are what the scan's list and the published releases say:

| Step | `spark-adapter` | `plugin` | Result, and what it costs |
|---|---:|---:|---|
| now | 23 | 8 | |
| replace `iceberg-spark-runtime` with the unshaded Iceberg modules, and Avro 1.11.4 → 1.12.2 | 12 | | the Iceberg, Avro and plan-adapter suites pass (125 tests; the full suite was not run); without Avro 1.12 44 fail; users run the shaded runtime jar this stops testing |
| drop Hive 2.3.9 from the test classpath (`hive-exec`, `hive-llap-common`, `commons-lang` 2.6) | 9 | | loses the Hive connector tests, unless they move to a module of their own; Spark 4.3 still declares Hive 2.3.10, and the fixes are in Hive 4.0 |
| an Iceberg release whose bundled Guava is 33.7.2 | 8 | | not released (1.12.0 is the newest) |
| Spark's own shaded Jetty (4) and Guava (4) | 0 | 0 | not possible on Spark 3.5: needs Spark 4 (Scala 2.13, Java 17), and Spark 4.3.0, the newest, declares Jetty 12.1.8 (fixes: 12.1.9, 12.1.10) and Guava 33.6.0 (fix: 33.7.2), so not zero there yet either |

None of this changes a shipped jar: every one of these is on the build and test classpath, and a user's own Spark brings its own copies.
`runner` and `lineage-crosscheck` followed in §7al.

The direct dependencies of `spark-adapter` (`contract`, `ir`, `fingerprint`, `verification-core`, `adapter-testkit`) have no
findings.

## 7al. The demo job stops bundling Spark, and the lineage cross-check moves to unshaded Hadoop

**`runner`: 78 findings → 8, and none in its jar.** The demo job declared Spark at compile scope, so its jar carried a second copy
of Spark and Hadoop next to the one `spark-submit` runs it on. Spark is now `provided`, as in a real job: the jar goes from 229 MB
to 9 MB, and holds Invaract and the demo job only. With the unshaded Hadoop client of §7ak, the 8 left are Spark 3.5's own Jetty
and Guava, as in `plugin`.

`dev/lib.sh` also runs the demo job with plain `java` where there is no `spark-submit`, which used to work because the jar carried
Spark. `runner/build.sbt`'s `sparkClasspath` now writes where the build's own Spark jars are (`runner/target/spark-classpath.txt`)
each time the jar is built, and `dev/lib.sh` adds them. The regression pack passes both ways, 10 of 10 cases each: with
`spark-submit`, and with it taken off the `PATH`.

**`lineage-crosscheck`: 95 findings → 25**, the one Critical (Avro 1.7.7) included, by the same change as §7ak. Left: the Iceberg
runtime's shaded Jackson and Guava (12), Spark's own Jetty and Guava (8), Hive 2.3.9 and `commons-lang` 2.6 (3), and
`commons-configuration` 1.10 (2, one of them inside Spline's agent), which has no fixed 1.x release.

## 7am. `web/` removed

The demo results viewer (`web/`, a Next.js app) is gone, and its npm dependencies with it: the one open advisory it had left
(`minimatch`, High, through its ESLint tooling) and the regular upkeep §7r and §7ac describe. Those sections stay as the record of
what was done. `./dev/report` now prints the same report as text, in plain Python with no dependencies.

## 7an. Two Kafka protocol advisories: the sink upgraded to 4.2.2, the test copies accepted

GHSA-7xcv-9qfj-9q57 (CVE-2026-111115) and GHSA-ppj6-m59w-vr92 (CVE-2026-111108): oversized allocations in Kafka's
protocol readers, rated critical, fixed from 4.2.2. Four modules' FOSS scans reported them.

- **`notification-kafka`: upgraded**, `kafka-clients` 3.9.2 → 4.2.2, because this one is shipped to users. What it costs:
  the sink needs **Java 11 or newer** at runtime (Kafka 4 dropped Java 8 for clients) and brokers 2.1 or newer.
  `MockProducer`'s constructor gained a partitioner argument, the only source change (in the tests). The `zstd-jni`
  pin went: the new client asks for 1.5.6-10, which downloads again. The `lz4-java` and `snappy-java` pins stay, both
  still above what the client asks for.
- **`spark-adapter`, `lineage-crosscheck`, `beam-adapter`: accepted**, test scope only, each with its reason in the
  module's `foss-baseline.txt`. The first two run a broker from `kafka_2.12`, which has no release after 3.9.2 for Scala
  2.12, so the broker's own finding cannot be fixed while Spark is on Scala 2.12. Accepted by the repository owner.

## 7ao. Pins for the Spark 4.1 build

Spark 4.1 brings other libraries than 3.5, so `spark-adapter`'s build for it (`INVARACT_TEST_SPARK_VERSION=4.1.4`) is scanned on its
own: `./dev/foss-scan spark-adapter@spark4`, held to `spark-adapter/foss-baseline-spark4.txt`. With no pins that found 161
findings; with these, 25.

- **Pins both builds share.** One for Spark 3.5 that also raises what 4.1 brings applies to both, so raising it there raises both:
  ZooKeeper, Guava, Log4j, snappy, libthrift, Derby, Kerby, Bouncy Castle, `parquet-jackson` and a few more.
- **Pins for 3.5 only.** The rest would *lower* 4.1's version (its Netty is 4.2, its Jackson 2.21, its Arrow 18, its Avro 1.12):
  `spark35Pins` and `spark35PinsByGroup` at the end of `spark-adapter/build.sbt` name them.
- **Pins for 4.1 only** (`spark4Pins`, same place): Netty 4.2.7 → 4.2.22 and Jackson 2.21.2 → 2.21.10, each a patch release of the
  line Spark uses, and Log4j's JSON layout with the other Log4j modules. Every Netty module `netty-all` brings is listed: they
  have to move together, and one left behind would be found by the scan.

**What is left** is the same as on 3.5, each accepted in the baseline with its reason: copies inside Spark's and Iceberg's own jars,
Hive's client, and the test Kafka broker. Two differ from 3.5:

- **Kafka 3.9.2 does have a fixed release for Scala 2.13** (4.2.2), but Kafka 4 dropped the ZooKeeper mode `KafkaTestBroker` runs
  in. It stays accepted as test scope, on 127.0.0.1; ending it takes a test broker in KRaft mode.
- **`jjwt-impl` 0.12.6** is new with Spark 4, for an optional filter on its web UI. No release fixes GHSA-j78m-9g88-c867.

## 7ap. Ivy 2.5.2 → 2.6.0

GHSA-j482-hm6j-v5jj, medium: a path traversal in Ivy's `PackagerResolver`, fixed in 2.6.0. The FOSS scan reported it the day it was
published, in `spark-adapter` (both builds), `runner`, `plugin` and `lineage-crosscheck`. Spark brings Ivy, to resolve
`--packages`; no jar of ours contains it, and nothing here uses that resolver.

The pin is raised in all four modules. It is no longer one of `spark35Pins`: Spark 4.1 brings 2.5.3, which the pin now raises too.

## 7aq. PyArrow's Brotli decoder

GHSA-9v8h-qqgm-4m35 (CVE-2026-111497), critical: a crafted Brotli stream overflows the decoder PyArrow bundles, fixed in 26.0.1. Reported in the
PySpark cross-check's two package lists, which only its tests install. No jar has any Python in it.

- **Spark 4.1's list: raised**, 23.0.1 → 26.0.1, with the PySpark cross-check run on it.
- **Spark 3.5's list: accepted.** PySpark 3.5 fails with PyArrow 15 or later. The tests read only files they have written.

The `invaract` package asks for `pyarrow>=15`, so a new install gets a fixed one, and an existing one keeps what it has. A job that reads Brotli files
from outside the team should be on 26.0.1 or later.

## 8. Next steps checklist

- [x] Add `.github/dependabot.yml` for `web`, `docs-site`, `github-actions`
      (this change).
- [x] Switch `ContractParser` to `SafeConstructor` as defense-in-depth
      (this change) — see §6's correction for what this does and doesn't
      fix.
- [x] Fix the 8 critical alerts (this change) — see §7 for the worked
      example, including the one left as an accepted risk, and the
      finding that none of the 8 were externally-facing per §2.
- [x] **First**, every triage pass: check whether any open alert names
      `snakeyaml` (`contract`) — today's *entire* externally-facing,
      downstream-inherited surface across `contract`/`ir`/`spark-adapter`
      per §2, and the one check that outranks severity. Checked now:
      `snakeyaml 2.2` has no known CVE (the two historical SnakeYAML CVEs,
      2022-1471 and 2022-25857, were both fixed before 2.2). **As of this
      writing, zero of the 238 open alerts fall in the bucket that would
      reach a real downstream user** — re-run this check every pass, since
      that can change the moment `snakeyaml` gets bumped or a new
      compile-scope dependency is added to `contract`/`ir`/`spark-adapter`.
- [x] Fix the first high-severity batch (Ivy, Netty, libthrift; this
      change) — see §7a for the worked example, including the three-deep
      Netty→Arrow→Jackson regression chain it triggered, and
      `jackson-mapper-asl`/`protobuf-java`/`commons-io` alerts in this
      batch that were already resolved without a code change.
- [ ] Triage the remaining alerts (down from 97 high / 121 moderate / 12
      low) into the buckets in §2's "blast radius" list; bucket 1 (any
      *new* compile-scope dependency in `contract`/`ir`/`spark-adapter`)
      and bucket 5 (Actions) next after the snakeyaml check above.
- [x] Fix the second high-severity batch (ZooKeeper, Netty, aircompressor,
      commons-lang3, snappy-java, lz4-java fork switch; this change) —
      see §7b, including two new accepted risks (`commons-lang` 2.x EOL;
      `guava`, unreachable through this module's `local[*]`-only testing)
      and the `jackson-mapper-asl`/`protobuf-java` alerts already resolved
      without a code change.
- [x] Fix the third high-severity batch (aircompressor's second CVE; this
      change) — see §7c, including a third Thrift CVE left as accepted
      risk without needing to re-run the §7a Hive-compatibility
      experiment, and `protobuf-java` reconfirmed already-fixed.
- [x] Fix the two `jackson-databind` CVEs and one `jackson-core` CVE from
      §7b/§7c (this change) — see §7d. Bumped `jackson-core`/
      `jackson-databind`/`jackson-annotations`/`jackson-module-scala`
      together to `2.18.8`, as its own fully isolated pass given this
      exact corner's §7a history. Passed clean on the first attempt in
      both `spark-adapter` and `plugin` — the earlier regression was
      Arrow racing ahead of what `jackson-module-scala` tolerated, not
      evidence that Jackson bumps themselves are risky; this one moved
      all four pieces that need to agree as the matched set they are.
- [x] Fix the Spark History Server RCE (CVE-2025-54920, Direct dependency,
      High) — Spark 3.5.1 → 3.5.7 (this change). See §7e: it needed its
      own isolated pass, and it found a fourth regression (this one in
      `delta-spark:3.2.0`'s compatibility with the bumped Spark's DSv2
      write path, fixed by moving `deltaVersion` to `3.3.3` alongside it)
      — confirmed via `./dev/test` and `./dev/regression` with a real
      `spark-submit` 3.5.7, not just the unit suites.
- [x] Fix the first moderate-severity batch (this change) — see §7f:
      Jackson/Netty/log4j bumped across all three modules, two Hive CVEs
      tried and disproved via a real `HiveConnectorSpec` run (accepted
      risk — a split Hive 2.3.9/4.0.1 classpath breaks
      `HiveExternalCatalog`), a Jackson-databind CVE with no available
      2.x-line fix accepted as risk, and two alerts (Guava DoS,
      `commons-lang` recursion) confirmed as duplicates of §7b's existing
      accepted-risk decisions rather than new work.
- [x] Fix the Spark History Server stored-XSS CVE (CVE-2026-32773,
      GHSA-9437-39hj-3c93, Direct dependency, Low/Moderate depending on
      source) — Spark 3.5.7 → 3.5.9 (this change). See §7o: a second,
      distinct Spark CVE from §7e's (unescaped application names, not the
      Jackson deserialization RCE), patched in 3.5.8; promoted straight to
      3.5.9 since it was already this repo's newest verified/CI-proven
      patch, confirmed via `./dev/test` and `./dev/regression` with a real
      `spark-submit` 3.5.9.
- [x] First pass on `beam-adapter` (new to this repo as of PR #148) — see
      §7p: a scope finding (zero new downstream-inherited CVE risk — its
      only compile-scope deps are our own already-vetted `contract`/`ir`/
      `verification-core`, and Beam itself is `% "provided"`), one real
      fix (`kafka-clients` 3.9.1 → 3.9.2 for CVE-2026-33558, with the same
      `at.yawk.lz4:lz4-java` transitive pin already used in `spark-adapter`/
      `notification-kafka`), and one already-resolved-without-a-code-change
      finding (Hadoop's CVE-2025-27821 doesn't reach this module's
      classpath). Confirmed via a real `sbt test` run (311 passed, 0
      failed). This module's own remaining test-scope surface (Beam's GCP/
      gRPC IO modules pull a very large transitive tree) still needs the
      full batch-by-batch walk below, same as `spark-adapter` got in
      §7a-§7l.
- [x] Fix `beam-adapter`'s `bcprov-jdk18on` alert (this change) — see
      §7q: the first of this module's findings to start from a real
      Dependabot alert rather than hand-derived research. CVE-2026-8763
      (CWE-295, CVSS 9.3 Critical, name-constraints bypass), reaching this
      module through `hadoop-client`/`hadoop-common` and two of Beam's own
      GCP/SQL IO modules (all test scope). 1.80 → 1.85.2. Confirmed via
      `dependencyTree` (single resolved version, no conflicts) and a real
      `sbt test` run (360 passed, 0 failed, 26 canceled).
- [x] Fix `web/`'s Next.js out-of-band security release (this change) —
      see §7r: `next` 16.3.8 → 16.4.3, fixing CVE-2026-96889 (the
      Dependabot-named sharp/librsvg RCE) plus two more disclosed in the
      same Vercel release (a React `use cache` RCE, a Server Actions DoS)
      — none of the three reachable by this app's own routes, fixed
      anyway. A second finding along the way: `eslint-config-next`'s
      transitive `zod` (dev-tooling only), cleared by `npm audit fix`.
      Confirmed via `npm audit` (0 vulnerabilities), `npm run build` and
      `npm run lint`.
- [x] Fix `beam-adapter`'s Netty alert (this change) — see §7s:
      CVE-2026-75595 (CVSS 9.1 Critical, SNI/mTLS bypass via a fragmented
      TLS ClientHello) plus CVE-2026-75596, and a real classpath split
      found along the way (two Netty releases, 4.1.100.Final and
      4.1.133.Final, resolved simultaneously across different artifacts).
      Pinned the full 32-artifact `io.netty:*` set to 4.1.137.Final via
      `dependencyOverrides`, mirroring `spark-adapter`'s identical pin.
      Confirmed via `dependencyTree` (single resolved version everywhere)
      and a real `sbt test` run (360 passed, 0 failed, 26 canceled).
- [x] Fix `beam-adapter`'s `commons-beanutils` and `zookeeper` alerts
      (this change) — see §7t: CVE-2025-48734 (`commons-beanutils` 1.9.4
      → 1.11.0) and CVE-2026-24308 (`zookeeper` 3.8.4 → 3.9.5, reusing
      `spark-adapter`'s already-proven pin). Confirmed both don't
      interact with the Jetty finding below (both zookeeper releases'
      own POMs mark Jetty `provided`). Confirmed via `dependencyTree` and
      a real `sbt test` run (360 passed, 0 failed, 26 canceled).
- [x] Document `beam-adapter`'s Jetty alert as an accepted risk (this
      change) — see §7u: CVE-2026-10050 (Digest auth bypass via lossy
      ISO-8859-1 encoding). The advisory names `9.4.63` as the 9.4.x
      line's fix, but checked directly against Maven Central and
      confirmed **no such artifact was ever published** — the line is
      EOL, `9.4.58.v20250814` is the newest real release, and a
      cross-major-line Jetty bump is out of proportion to a test-scope
      finding with no reachable attack path in this module's own code.
- [x] Fix `beam-adapter`'s second `lz4-java` path, `kaml`, and Jackson
      (this change) — see §7v: `org.lz4:lz4-java` 1.8.0 (via
      `beam-runners-flink-1.19`, a path the existing `at.yawk.lz4`
      override couldn't reach) excluded outright; `kaml` 0.20.0 → 0.53.0;
      `jackson-core`/`-databind`/`-annotations` 2.18.8 → 2.18.11
      (CVE-2026-89425, CVE-2026-59889). Confirmed via `dependencyTree`
      (the `org.lz4` coordinate gone entirely; all others single-version,
      no evictions) and a real `sbt test` run (360 passed, 0 failed, 26
      canceled).
- [x] Fix `spark-adapter`/`plugin`/`runner`'s overtaken `snappy-java` and
      `guava` pins (this change) — see §7w: `snappy-java` 1.1.10.4 →
      1.1.10.12 (CVE-2026-90559, CVE-2026-93451; promoted past 1.1.10.9
      itself only because that artifact hit a persistent Maven Central
      CDN 429 in this environment) and `guava` 33.4.8-jre → 33.7.2-jre
      (CVE-2026-102554 — caught a real editing slip along the way: the
      first attempt dropped the `-jre` classifier, which 404'd
      immediately rather than passing silently). Confirmed via
      `dependencyTree` (both single-version, no evictions), real `sbt
      test` runs in all three modules (`spark-adapter`: 812 passed, 0
      failed; `plugin`: 5 passed, 0 failed), and a full `./dev/build` +
      `./dev/test` run proving the real `spark-submit` path still works
      end-to-end with `plugin`/`runner`'s bumped compile-scope copies
      (`Status: PASS`, `Contract verification: PASSED`, no violations).
- [x] Fix `beam-adapter`'s `aircompressor` and `wire-runtime` alerts
      (this change) — see §7x: `aircompressor` 2.0.2 → 2.0.3
      (CVE-2025-67721) and `wire-runtime` 4.8.0 → 6.4.5 (CVE-2026-63126,
      an incomplete fix of an earlier CVE in the same decoder). The
      latter is a real two-major-version jump, not a patch bump, so it
      got the full real-suite run rather than being waved through on
      reasoning alone. Confirmed via `dependencyTree` (both
      single-version, no evictions) and a real `sbt test` run (360
      passed, 0 failed, 26 canceled, identical to every prior run).
- [x] Fix `beam-adapter`'s `guava` and `snappy-java` alerts (this
      change) — see §7y: both CVEs already fixed in `spark-adapter`/
      `plugin`/`runner` (§7w), just not yet checked for `beam-adapter`'s
      own, separate transitive exposure. `guava` 33.6.0-jre → 33.7.2-jre
      (CVE-2026-102554) and `snappy-java` 1.1.10.7 → 1.1.10.12
      (CVE-2026-90559, CVE-2026-93451 — the alert names the evicted
      `1.1.10.4` node, but the real winner, `1.1.10.7`, is equally
      affected). Both reuse the exact coordinate/version `spark-adapter`
      already carries. Confirmed via `dependencyTree` (both
      single-version, no evictions) and a real `sbt test` run (360
      passed, 0 failed, 26 canceled).
- [x] Fix `beam-adapter`'s `wire-runtime-jvm` alert (this change) — see
      §7z: CVE-2026-45799 (GHSA-7xpr-hc2w-34m9, the original, earlier
      advisory `wire-runtime` itself was separately re-flagged for under
      an incomplete fix, §7x's CVE-2026-63126). A different artifactId
      from `wire-runtime` the existing override doesn't reach — the same
      "override doesn't cross-apply to a different coordinate" lesson as
      §7v's `org.lz4`/`at.yawk.lz4` pair. `4.9.3` → `6.4.5`, matching the
      sibling `wire-runtime` pin rather than the advisory's bare `6.3.0`
      floor. Checked, and ruled out, a "discontinued legacy artifact"
      framing some advisory mirrors use — Maven Central's own metadata
      shows real releases for this exact coordinate through `6.4.7` and
      into `7.x`. Confirmed via `dependencyTree` (single resolved
      version, no eviction) and a real `sbt test` run (360 passed, 0
      failed, 26 canceled).
- [x] Fix `notification-kafka`'s `snappy-java` alert (this change) — see
      §7aa: the same CVE pair already fixed in `spark-adapter`/`plugin`/
      `runner` (§7w) and `beam-adapter` (§7y), but this module's own
      `kafka-clients` dependency is unscoped (compile and runtime), not
      test scope — the most reachable finding of this pair so far, since
      a user setting `compression.type=snappy` on their notification
      sink's producer config actually loads this jar. `1.1.10.5` →
      `1.1.10.12`. Confirmed `beam-adapter`'s own existing override
      already covers the identical `kafka-clients`-introduced path there
      (re-checked, nothing to do). Confirmed via `Compile/dependencyTree`
      (single resolved version, no eviction) and a real `sbt test` run
      (8 passed, 0 failed, 0 canceled).
- [x] Fix `docs-site`'s `undici` and `contributor-docs`'s `vite` alerts
      (this change) — see §7ab: a mirrored pair of findings against
      Astro's own transitives, inverted between the two independent
      Astro Starlight sites (`docs-site` was vulnerable on `undici` but
      already safe on `vite`; `contributor-docs` the other way around) —
      checked each lockfile's own resolved versions before fixing either,
      rather than assuming the two sites had drifted together. `undici`
      8.11.2 → 8.12.3 in `docs-site`; `vite` 8.3.0 → 8.3.5 in
      `contributor-docs`. Both via `npm audit fix`, purely transitive —
      neither site's `package.json` names either package directly.
      Confirmed via `npm audit` (0 vulnerabilities in both, after) and a
      real `npm run build` in both (`docs-site`: 43 pages; `contributor-
      docs`: 28 pages, no change in either's output page count).
- [x] Fix `web`'s `minimatch` alert (this change) — see §7ac: nested
      three levels under `eslint`'s own tree. Actually tried updating
      the direct dependency first (`eslint` → `^10.14.0`) rather than
      assuming an override was the only path — confirmed by a real `npm
      install` that it doesn't clear the alert (a stale peer range in
      `eslint-config-next`'s bundled `eslint-plugin-react` forces a
      duplicate nested `eslint@9.39.5`/`minimatch@3.1.5`, and even
      `eslint`'s own latest release still declares `minimatch: "^10.2.6"`,
      below the fix). Reverted that, added `web/package.json`'s first
      `overrides` entry (`minimatch` → `11.0.4`, a real major jump past
      the `11.0.1` floor, checked against the changelog's removed APIs
      and this repo's own Node-20 CI before picking the newer patch).
      `devDependency`-only, never bundled into the Next.js app itself.
      Confirmed via `npm audit` (0 vulnerabilities), a real `npm run
      lint` (clean, exit 0 — the actual consumer exercised, not just a
      version check), and `npm run build` (same four-route output as
      before).
- [x] Fix `beam-adapter`'s `org.apache.kerby` family alert (this change)
      — see §7ad: CVE-2026-57914 (StackOverflow parsing deeply nested
      ASN.1 structures, CWE-400). The alert names only `kerby-asn1`, but
      six sibling artifacts (`kerb-core`/`kerb-crypto`/`kerb-util`/
      `kerby-config`/`kerby-pkix`/`kerby-util`) resolve to the identical
      `2.0.3` from the same upstream release, so all seven were moved
      together to `2.1.2`, each confirmed to actually exist on Maven
      Central first. Hit the same rolling CDN 429 this document has seen
      before (three different artifacts across three attempts); cleared
      on a fourth `dependencyTree` run. Confirmed via `dependencyTree`
      (all seven single-version, no evictions) and a real `sbt test` run
      (348 passed, 0 failed, 26 canceled).
- [x] `lineage-crosscheck`'s first pass, and Kafka 3.4.1 → 3.9.2 there and in `spark-adapter` — see §7ae: the module
      copies `spark-adapter`'s pins; Spark 3.5's `KafkaTestUtils` cannot run on Kafka 3.9, so both modules use their own
      `KafkaTestBroker`; new tests for Kafka's record compression codecs and Spark's zstd codec; ZooKeeper 3.9.7 in every
      module that pins it (not 3.10.0, which needs Java 17).
- [x] Eight alerts across `spark-adapter` (PostgreSQL and SQL Server drivers) and `beam-adapter` (Hadoop 3.4.3,
      `commons-configuration2`, `nimbus-jose-jwt`, `org.json`, OpenTelemetry, Jetty) — see §7af: every module searched
      for each coordinate first; Jetty excluded, superseding §7u's accepted risk.
- [ ] Walk the rest of the Scala/Maven bucket per §4's manual workflow,
      batched per §5 — one coordinate (or tightly-related group, per §7a's
      Netty→Arrow→Jackson chain) at a time, real test suite run after
      each, no matter how confident the reasoning sounds. Record each
      one's scope/inheritance status per §2's table format (see §7/§7a/§7b).
      Now includes `beam-adapter`'s own test-scope transitive surface
      (§7p), not just `contract`/`ir`/`spark-adapter`/`plugin`/`runner`.
- [ ] Fix or explicitly document-and-accept every alert with no available
      patched version, per §3 — Derby (§7) and `commons-lang`/`guava`
      (§7b) are templates for how to document one, each for a different
      underlying reason (no fix exists at all; fix exists but breaks a
      dependent; fix exists but can't be verified reachable).
- [ ] Once the backlog is current, treat "zero unaddressed alerts older than
      the SLA in §3" as the steady-state target, not "zero alerts" — new
      ones will always arrive with new versions of Spark's own dependency
      tree.
- [x] Bouncy Castle 1.78.1 → 1.87 in every module's release-signing plugin build — see §7ag: the first fix from the
      FOSS scan's fix plan, an override since no sbt-pgp release has one, signing proved with a throwaway key.
- [x] The rest of the build-tool findings (sbt-assembly, sbt-sbom, sbt-pgp's okhttp, sbt-sonatype) in every module's
      plugin build — see §7ah: one plugin upgrade and overrides for the rest, each plugin's output checked unchanged.
- [x] The test-only connector runtimes — see §7ai: ClickHouse 0.11.0 (clean), Iceberg 1.12.0 (12 advisories left,
      accepted until a newer Iceberg), one ClickHouse test rewritten for a changed connector behaviour.
- [x] The FOSS scan on every module — see §7aj: 13 of 13 scanned, 8 clean, jawn-parser fixed in five plugin builds,
      Beam's bundled provided libraries counted as shipped, jars listed by path read.
- [ ] Triage the `untriaged` entries of the FOSS-scan baselines (§9): `spark-adapter` (78, all Spark's own copies) and
      `beam-adapter` (24, test only), each fixed or given an `accepted:` reason, working down the report's fix plan.

## 9. The FOSS scan: every component, including what is bundled inside jars

`./dev/foss-scan <module>` checks every open-source component a module uses against the
[OSV](https://osv.dev) vulnerability database (which includes GitHub's advisories, the ones Dependabot shows), and holds
the result to a checked-in baseline. CI runs it (`.github/workflows/foss-scan.yml`, called by `test.yml`, so the
`summary` gate waits for it, and daily on `main`). It scans every sbt module in `modules.json` (§7aj): on a pull request
or a push only the ones a change can have affected, and all of them daily.

### Why it exists alongside Dependabot

Dependabot sees what `dependency-graph.yml` submits: the dependency list of the module's build. Two things are not in
that list, and the first scan of `spark-adapter` found 148 of its 151 findings there (101 bundled copies, 47 in build
tools; §7ag and §7ah fixed all 47); the other 3 are the `commons-lang` and Hive findings §7b and §7f already record:

- **Copies bundled inside other jars.** `hadoop-client-runtime` (which Spark 3.5 depends on) shades its own Jackson,
  Guava, protobuf, Avro, Jetty and more; `iceberg-spark-runtime` and `clickhouse-spark-runtime` bundle their own
  Jackson, Guava and HTTP clients; `spark-core` carries a shaded Jetty. No `dependencyOverrides` reaches these: the fix is
  a release of the jar that bundles them. The scan opens every resolved jar and reads the Maven metadata of what is
  inside.
- **The build's own tools.** The sbt plugins in `project/` (sbt-pgp's Bouncy Castle, sbt-sbom's CycloneDX library, ...)
  run on CI and developers' machines with the release signing key nearby.

### What the scan covers, and checks that it covered

| Layer | How |
|---|---|
| Every resolved module, every configuration | sbt's own `updateFull` report, after overrides and evictions: exactly what the build uses, with the modules that pull each one in. Read by a task defined on the sbt command line, so no module's build carries scan code. |
| Inside every jar | OSV-Scanner's Java archive reader over each resolved jar (hard-linked into `target/foss/jars`). |
| The plugin build | The same report, after `reload plugins`. |
| The shipped jar (`--shipped-jar`) | The assembled jar drops `META-INF`, so it cannot be scanned by its own metadata. Instead every class in it must come from a component scanned above (its own `com/invaract` classes aside), or the scan fails: nothing the published jar carries goes unscanned. |
| The scanner itself | A canary, `log4j-core` 2.14.1, must come back with Log4Shell, and every component written to the scanner must come back as read; otherwise the scan fails rather than report a clean result it did not earn. |

### Reading the report

On a pull request, what the scans found that is new goes in one comment, laid out to read on a phone and updated in place:
for each module with news, and for the SAST scan, the verdict and each new finding as a collapsed section with its fix, then
a link to the run for the whole report. When nothing is new there is no comment, and one posted earlier is changed to say so
(`.github/scripts/scan_comment.py`, test.yml's `scan-comment` job). It is made of each scan's own
`<module>/target/foss/comment.md`, which also counts the known findings and lists every fix.

The whole report is `<module>/target/foss/report.md` (in CI: the job's summary on the run page, and the
`foss-report-<module>` artifact with `report.json` too). It has:

- **By severity and reach.** Severity is the advisory's own rating (GitHub's, as Dependabot shows it), else its CVSS
  band. Reach is §2's question answered per component: **Shipped** (inside the published jar or its POM: every user gets
  it), **Provided by Spark** (`provided`: users run their own Spark's copy), **Test only**, **Build tools**.
- **Fix plan.** The findings as the changes that clear them, most severe first: one row per component to upgrade (with
  the version that clears all its advisories), or per jar whose bundled copies need a newer release of it.
- **Findings**, by severity. Each has the advisory and its CVE, CVSS and CWE; where the component reaches; how it gets
  in (the chain of modules from the build's root); the first release that fixes it, and every fixed release above it
  (an advisory fixed in several lines lists each); **how to fix it in this build** (bump a declaration, raise an existing
  `dependencyOverrides` pin, add one, or upgrade the jar that bundles it, naming the file and line); the baseline's
  disposition; and the advisory's details.

### The baseline and the gate

`<module>/foss-baseline.txt` lists every finding the project knows of, one per line:

```text
GHSA-j288-q9x7-2f5v commons-lang:commons-lang@2.6 resolved | accepted: test-only (via spark-hive); no fixed 2.x ...
GHSA-r7pg-v2c8-mfg3 org.apache.avro:avro@1.7.7 in:org.apache.hadoop:hadoop-client-runtime@3.3.4 | untriaged
```

The key holds the version, so a bump that does not clear an advisory shows up as a new finding, and one that does as a
stale entry. The scan fails on either, and on any coverage check. The exception is a pull request that changes no
build file (`build.sbt`, `project/`) of the module or of a module it is built from, nor the baseline: its dependencies
are the base branch's, so a new finding is an advisory published since, not something the pull request added. That
is reported as a warning, and the next push to `main` or the daily run fails on it.

Working through it:

1. Take the top of the fix plan. Make the change the finding's "How to fix" names, then follow §4 and §5 as for any
   alert (scope first, one coordinate at a time, the module's real tests after each).
2. Run `./dev/foss-scan <module> --update-baseline`: entries the change cleared drop out, and anything new it brought
   in appears as `untriaged`. Every other entry keeps its disposition.
3. For a finding that cannot be fixed now, replace `untriaged` with `accepted: <why the risk is acceptable, and what
   would end it>` (§3's accepted-risk rule), or `fixing: <the change under way>`.

### Running it

```bash
./dev/foss-scan spark-adapter                       # report + gate; exit 0 passed, 1 failed, 2 could not run
./dev/foss-scan spark-adapter --update-baseline     # rewrite the baseline from this scan, keeping dispositions
./dev/foss-scan spark-adapter --shipped-jar spark-adapter/target/scala-2.12/invaract-spark-adapter-0.12.2.jar
./dev/foss-scan spark-adapter@spark4                # its Spark 4 build, against foss-baseline-spark4.txt (section 7ao)
```

It needs sbt, Java, Python 3 and Go: OSV-Scanner is installed at the version pinned in `dev/foss-scan` with
`go install`, which checks it against Go's checksum database. The vulnerability database is downloaded on each run
from `osv-vulnerabilities.storage.googleapis.com`, and the scan itself makes no other network calls.

### The packages sbt knows nothing about

`./dev/foss-scan packages` does the same for the npm packages the two documentation sites are built with, and for the Python
packages this repository publishes, builds with and tests against (`MANIFESTS` in `.github/scripts/package_scan.py`; a
package list not named there fails `test_package_scan.py`). Its baseline is `.github/foss/packages-baseline.txt`, its CI job
is "FOSS scan (npm and Python packages)", and it needs Go and Python but no sbt.

- **npm**: every package in `package-lock.json`, each of which must come from the npm registry with a checksum.
- **Python**: what a new install picks today, with every extra and all it brings in. The published packages state
  ranges, so there is no lockfile to read, and a new release upstream can change the result with no change here.

It reads OSV, not `npm audit`, and the two can differ: when it was added (22 December 2026), `npm audit` reported nothing
for either site once `parse5` and `css-what` were upgraded, while OSV had seven more advisories against `domutils` 3.2.2 and
`postcss-selector-parser` 7.1.6. All were fixed:

| Package | Was | Now | How |
|---|---|---|---|
| `parse5` | 7.3.0 | 8.1.1 | `npm update`, with `hast-util-raw` 9.2.2 |
| `css-select`, with `css-what` and `domutils` | 6.0.0, 7.0.0, 3.2.2 | 7.0.0, 8.1.0, 4.1.2 | `overrides`: `svgo` 4.1.0 still asks for the older ones |
| `postcss-selector-parser` | 7.1.6 | 7.2.1 | the existing `overrides` entry raised |

Drop the `css-select` and `css-what` overrides once `svgo` asks for those versions itself.

### Every module

`foss-scan.yml` starts with a `plan` job (`foss_scan.py --plan`) that lists the modules to scan, and scans each in a
matrix leg of its own, with its own report and artifact:

- On the daily run and a manual run: every module in `modules.json`.
- On a pull request or a push: the modules whose dependencies the change can have moved, that is a `build.sbt` or
  `project/` file of the module or of a module before it in `modules.json` (the modules it is built from), its own
  baseline, or the scan itself (`dev/foss-scan`, `foss_scan.py`, `foss-scan.yml`, `.github/actions`), which selects all
  of them. A change to sources only scans nothing. A base commit the plan cannot diff selects all of them.
- A module marked `spark4` in `modules.json` is scanned a second time, as `<module>@spark4`: the same build for Spark 4, with a
  baseline (`foss-baseline-spark4.txt`) and a report of its own.
- A module built against another module's jar (`runner`, `notification-kafka`) or published library (`runner`,
  `lineage-crosscheck`) has that built first (the "Build what the module is built from" step).
- A module with no `project/assembly.sbt` has no jar of its own to check, and skips the shipped-jar check.

**What counts as shipped.** A component is shipped when it is `compile` or `runtime`, and also when it is `provided` but
its classes are mostly in the module's assembled jar (a checker jar that carries the engine it checks). Jars the build
lists by path are read when they are inside the repository, and fail the scan when they are not. Each module's
`provided` libraries are worded for its engine: `engine` in `modules.json`.

**Adding a module.** Register it in `modules.json` (`dev/new-adapter` does for an adapter, including its `engine` and an
empty baseline), then `./dev/foss-scan <module> --update-baseline` for its first baseline: `check_modules.py` (CI's
"Workflow script tests") fails a module with no `foss-baseline.txt`. No workflow edit is needed: the plan reads
`modules.json`. If its build needs another module built first, add a case to that step.
