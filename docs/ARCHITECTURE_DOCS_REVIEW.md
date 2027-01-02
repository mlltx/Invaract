# Architecture Documentation Review

A review of the technical documentation against the implementation, 2027-01-02: the
structure it now has, where the two disagreed, and what is still worth doing.

## Structure

| Reader's question | Page (`docs-site/src/content/docs/concepts/`) |
|---|---|
| How does it work, end to end? | `how-invaract-works.md`: layers, lifecycle, one sequence per engine |
| What is a contract, and what isn't it? | `data-contracts.md` |
| What can it see on my engine? | `adapters.md`: comparison table and per-engine limits |
| What is the IR? | `transformation-ir.md` |
| How is a verdict reached and applied? | `verification-vs-enforcement.md` |
| What is guaranteed? | `guarantees.md` |
| Show me | `one-contract-three-engines.md` |
| Edge cases | `fail-closed.mdx`, `what-invaract-cannot-see.mdx` |

Implementation detail (class names, call order) stays in `ARCHITECTURE.md` and the
module design documents under `docs/`.

## Discrepancies found

### Corrected in this change

| Where | Said | Implementation |
|---|---|---|
| `ARCHITECTURE.md` | The product is `contract`, `ir`, `spark-adapter`, `fingerprint`; no mention of Beam or Python | Beam and Python adapters, `verification-core` and `adapter-testkit` exist |
| `ARCHITECTURE.md` | `verification-core` is in package `com.invaract.sparkadapter` | `com.invaract.verification` |
| `ARCHITECTURE.md` | `StructuralVerifier` is part of `spark-adapter` | It is in `verification-core` |
| `ARCHITECTURE.md` | Coverage gating and a Spark version matrix are outstanding (and, further down, that nothing is) | Both exist |
| `ARCHITECTURE.md` | Only `contract`/`ir`/`spark-adapter` are published; other engines are future | Six modules are publishable; two more engines are built |
| `concepts/transformation-ir.md` | Plan nodes end at `Window` | Also `Generate`, `Expand`, `UnknownPlan`; expressions also include struct nodes |
| `concepts/transformation-ir.md` | The IR comes from a Spark plan or a Beam pipeline | Python jobs produce it too, with an opaque middle |
| `concepts/verification-vs-enforcement.md` | The check rule checks only recognised writes | Also state-changing calls, `DROP`/`TRUNCATE`/`ALTER`, and unrecognised commands |
| `concepts/data-contracts.md` | An empty schema is a validation error | A dataset with no fields is a warning; no outputs is an error |

### Open

| Where | Problem | Suggested fix |
|---|---|---|
| `docs/COMPATIBILITY.md` | Calls Spark 3.5.7 primary | 3.5.9 (`supported-versions.properties`) |
| `getting-started/run-on-your-platform.mdx` | Downloads from the `spark-v<version>` release, which lags the version the docs name (0.15.0 has none yet; it is on `jars-latest`) | Publish the release, or name the released version |
| `MISSION.md` | Speaks of implementations "proven to conform" | The checks are of structure, not business logic; say which |
| Contract defaults | Spark refuses undeclared inputs and output columns by default; Beam and Python don't (Python refuses undeclared reads regardless) | Documented in `adapters.md`. Aligning the defaults is a product decision |
| Beam file locations | A write's location is the file name prefix, so the same declared folder needs the prefix to equal it | Documented. A folder-aware match would need a design |

## Behaviour confirmed by running it

Spark 3.5.9 with the released 0.15.0 jar, Beam Python 2.77.0 with the released checker,
and the Python package with a checker built from this source:

- One contract passes the Spark, Python and Beam forms of one job.
- A wrong output location is refused on Spark and Beam; a renamed required column on
  Spark and Python; an undeclared source on Spark by default and on Beam only with
  `rejectUndeclaredInputs`.
- With `spark.sql.extensions` and no jar, the job runs unchecked and exits 0. With
  `spark.plugins` it fails to start.
- `rdd.saveAsTextFile` to an undeclared location succeeds with exit 0; only
  `MISSING_OUTPUT` is logged.
- A refused second write leaves the first write's output in place.

Not run: streaming, row-level changes, Spark 4.1, Beam Java. Statements about them rest on
the code, the capability files and the existing conformance and regression tests. The
unverifiable-input path is described from the code alone.

## Priorities

1. **Decide the strictness defaults across engines.** The same contract gives different
   verdicts, which is the likeliest surprise for a platform running more than one.
2. **Surface `unverifiableInputs`.** It is the one place an unknown passes; consider an
   option that refuses it.
3. **Publish the release the docs name**, or generate the version from the release.
4. **Turn the three-engine example into a CI test**, so the quoted output can't drift.
5. **Rendered diagrams** in place of text ones, if the site gains a diagram plugin.
6. **Correct `COMPATIBILITY.md` and `MISSION.md`.**
