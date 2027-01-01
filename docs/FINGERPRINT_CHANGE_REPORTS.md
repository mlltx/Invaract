# Fingerprint Manifests and Change Reports — Plan

**Status:** Built: phases 0 to 4 (section 4); phase 5, gating, is not, and needs its own design.
Section 7 records where the build departs from this plan and why. The user guide is docs-site's
*Find Out What Changed Between Two Runs*. It builds on the fingerprint as it stands
(docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, sections 1-19), and it lifts two of that document's non-goals
on purpose and narrowly: comparing two fingerprints, and publishing what a comparison needs. Both happen
offline, through channels that already exist. Storing a history of fingerprints stays out of scope:
whatever sink a deployment already has is the store.

---

## 1. The problem, from the user's side

A fingerprint today answers one question well: *is this the same transformation as before?* Each level
answers it for one part of the job (`overall`, `logic`, `equivalent`, `code`, `configuration`, and each
column's `combined`). When the answer is **no**, the user is on their own. The person asking is usually
one of these three:

- **An analytics engineer chasing an incident.** The revenue dashboard dropped 4% on Tuesday. They have
  Monday's and Tuesday's validation events from the sink, and `logic` differs. The job belongs to
  another team, was deployed from one of forty commits, and has 300 output columns. Their questions are
  simple: *which column changed, and how? A formula, a filter, a UDF's body, a setting? Is the
  difference even real, or did Invaract's version change?* The fingerprint can only say "something".
- **The owner of a regulated metric** (finance, risk). They want to sign off on every change to how
  `net_revenue` is computed, and to know immediately when an unapproved change ships. "The hash moved"
  is not reviewable. They need *what* moved, in terms they can read without knowing Spark.
- **A reviewer of a refactoring PR.** The author says "no logic change". The reviewer wants that
  checked, and when it is not true, wants to see the one place where it isn't.

Each of them can already detect a change in O(1). Explaining it is what costs them hours: reading two
versions of the code, guessing which commit was deployed, re-running the job. This plan makes the
explanation come from the same place as the detection, so it needs no access to the job's source.

**What they should get** (illustrative, not real output):

```
orders_daily  (fingerprint v6, Monday 02:00 run vs Tuesday 02:00 run)
  logic: CHANGED      equivalent: CHANGED      code: CHANGED      configuration: same      inputs: same

  Columns
    revenue      VALUE CHANGED     amount * 0.9   ->   amount * 0.95
                                   at outputs.revenue / Arithmetic(*) / operand 2
    email_norm   FUNCTION EDITED   normalize_email (ScalaUDF): jvm:3f2a91... -> jvm:9c1be0...
    298 others   unchanged

  Rows (every column)
    Filter gained a condition:     status <> 'test'

  Not compared (no code identity): score (PythonUDF)
```

Requirements, from those three people:

1. **Works from what is already published.** Two validation events, two OpenLineage facets, or two
   dry-run events are enough. No source, no rerun, no cluster.
2. **Says where and what.** It names the column, and the smallest part of its computation that changed,
   with the code before and after rendered readably. It tells a value change from a change to which
   rows there are, from a function's body, a configuration change, or a rewrite that is equivalent.
3. **Is honest about what it cannot see.** Unidentified functions, an Invaract version change, and
   anything the translation marks opaque are said, never silently dropped.
4. **Is cheap when nothing changed.** If the roots are equal, there is nothing to report: one comparison.
5. **Does not leak data.** A literal can be a customer's email (`WHERE email = 'bob@example.com'`).
   Whether its value is published is the operator's choice, made through configuration.

---

## 2. What already exists

More than it may seem:

- **The hashes are already a Merkle tree.** `Digests.of` (`fingerprint/Fingerprint.scala`) hashes each
  canonical node from its tag and its children's hashes, and remembers each one. Today every hash except
  the root's is thrown away. Keeping them is the manifest, so no new hashing scheme is needed and the
  root of a manifest *is* the fingerprint, bit for bit.
- **The canonical tree carries structure.** `CTag(tag, fields)` and `CLeaf(bytes)`, with stable tags
  (`Project`, `Filter`, `Comparison`, `UDF`, ...), field order fixed per tag, and set-like fields
  already sorted by hash (`GroupBy`, `PartitionBy`, `Projections`).
- **The levels already sort a change by kind.** `combined` against `logic` separates a value change from
  a row-set change; `equivalent` against `logic` separates a rewrite from a change; `code` against
  `logic` separates a function body edit; `configuration` has its own list of settings.
- **Channels to publish through:** the validation event, the OpenLineage facet, the dry-run event and
  the exception message, all versioned (`event.schema.json`).
- **A corpus to test against:** the lineage cross-check's real Spark and PySpark jobs, with their
  fingerprints pinned on every Spark version tested.

---

## 3. Design

### 3.1 The manifest

A **manifest** is the canonical tree of a fingerprint, with every node's hash, stored as a
content-addressed graph so a subtree that appears twice (a shared plan node, an expression several
resolved columns share) is stored once:

```
FingerprintManifest(
  version: Int,                       // FingerprintHasher.CurrentVersion
  roots: Map[String, String],         // level -> root hash: "overall", "logic", "equivalent", "code",
                                      //   "configuration", "outputs/<name>/combined", "outputs/<name>/code", ...
  nodes: Map[String, ManifestNode]    // hash -> node
)
ManifestNode = Tag(tag, children: List[hash]) | Leaf(kind, display: Option[String])
```

- `roots` uses the same hashes the fingerprint publishes, so a consumer can check a manifest against
  the fingerprint it accompanies (recompute every hash, and compare the roots).
- `Leaf.display` is what a person reads (`0.95`, `amount`, `status`). The leaf's bytes are not stored:
  the hash already commits to them. Under the literal policy (3.5) a string literal's display can be
  left out, so the report says "a string literal changed" without its value.
- **Tag schemas.** Each tag gets a small fixed description of its fields (`Comparison: operator, left,
  right`; `Project: input, column...`; `Filter: input, condition`), kept next to the canonicaliser in
  `fingerprint`, so paths read as `outputs.revenue / Arithmetic(*) / operand 2`, not `/2/1/3`. A test
  fails when a tag has no schema, the way `ExpressionParametersSpec` fails on an undecided parameter.
- **A printer** renders any manifest subtree back to readable text from the tag schemas (`amount *
  0.95`, `status <> 'test'`), as `PlanPrinter` does for `ir.Plan`. That makes a report readable with no
  access to the IR or the job.

**Size** is the main risk. A thousand-column job's validation event already grows by about 418 KB from
the per-column fingerprints (section 16). The manifest is measured first (phase 0) on the cross-check
corpus and the performance spec's jobs. Then, in this order of preference:

- dedupe by hash (already in the design);
- compress (gzip, then base64) in the event;
- leave out subtrees that are identical in every level a consumer compares;
- for very large manifests, write the manifest to the file or Hadoop sink as its own record and put
  only its hash and location in the event.

### 3.2 The diff

`FingerprintDiff.diff(before: FingerprintManifest, after: FingerprintManifest): ChangeReport` is pure,
engine-neutral and lives in `fingerprint`.

1. **Versions.** If they differ, the report is marked *incomparable by hash*. It still runs, and says
   which differences come from the rules that changed between the two versions (3.4).
2. **Levels.** Compare each root: `overall`, `logic`, `equivalent`, `code`, `configuration`, each
   input, and each column's `combined` and `code`. Equal roots end the work for that level.
3. **Descent.** For each unequal pair of roots, walk down in step:
   - equal hashes: stop, nothing below changed;
   - same tag, ordered fields: compare position by position. A list whose length changed (a
     `Project`'s columns, a `Union`'s branches, an `AND`'s operands) is aligned first: `NamedExpr`s by
     column name, anything else by longest common subsequence of child hashes;
   - same tag, set-like fields (already sorted by hash): a multiset difference, which reports children
     added and removed rather than "moved";
   - different tags: this node is the smallest change, so report it whole, before and after.
4. **Classification of each column**, from the levels and the descent:
   - *unchanged*;
   - *value changed* (`combined` moved), with the smallest changed subtrees;
   - *dependencies changed* (`lineage` moved: other source columns, or a different derivation);
   - *function edited* (`code` moved, `combined` did not), naming the function from the code lists;
   - *added*, *removed*, *renamed* (a `combined` that disappeared under one name and appeared under
     another).
5. **Rows.** When `logic` moved and the changed nodes lie outside every column's resolved expression (a
   `Filter`, a `Join`'s type or condition, a `Sample`, a de-duplication, a MERGE's `ON` condition),
   they are reported once, as a change to which rows there are, for every column.
6. **Rewrites.** When `logic` moved and `equivalent` did not, the report says *rewritten, equivalent*:
   reordered conditions, mirrored comparisons. It lists where, and ranks the change below any real one.
7. **Configuration**: the difference between the two `settings` lists. **Inputs**: datasets added,
   removed or moved, which explains an `overall` change with `logic` unchanged.

The **report** is structured data first (`ChangeReport`, serialisable, with a severity per change for
CI gating), and text second (the rendering in section 1).

Severity order: incomparable, then value changed, then rows changed, then function edited, then
dependencies changed, then configuration changed, then inputs moved, then rewritten-equivalent, then
unchanged.

### 3.3 Where users get it

- **The library** in `fingerprint`, which any adapter and any tool can call.
- **A command:** `dev/fingerprint-diff <before> <after>`, and the same entry point in the published
  `verification-core` jar (`java -cp invaract-verification-core.jar com.invaract.verification.FingerprintDiffCommand`). It reads two validation or
  dry-run events (a file sink's JSON lines, picking a job's output by name) or two manifests, and prints
  the report as text or JSON.
- **Publishing the manifest** is opt-in and attachable without touching the job (CLAUDE.md's External
  Attachability Requirement): `spark.invaract.fingerprintManifest=true` (and `invaractFingerprintManifest`
  for Beam once it fingerprints), read through `InvaractConf`/`VerificationSetup`. The validation and
  dry-run events gain an optional `manifest` field. The OpenLineage facet carries only the manifest's
  hash, since lineage stores are not the place for a tree this size.
- **docs-site:** a guide, *Find Out What Changed Between Two Runs*, with a real report from a real pair
  of runs. Plus a page for the manifest and report formats under Reference.

### 3.4 Comparing across an Invaract upgrade

Today a version bump makes every earlier fingerprint incomparable. The manifest gives two ways out:

- **Rules that change only how the canonical tree is hashed or encoded** (not what it contains): an old
  manifest can be re-hashed under the new rules offline, because it keeps the tree. The diff does this
  itself when it is given two versions.
- **Changes to translation** (a version that sees more of a job, as versions 5 and 6 did): the tree
  itself differs, so nothing can be replayed. Instead, each version bump records *what it changed*, as
  tags and kinds of node (version 6: "the names of aliases Spark's analyzer generates"). A cross-version
  diff marks differences in those places as *attributable to the upgrade*, and everything else as the
  job's. The record is held by the cross-check: a version bump has to declare its areas, and the
  corpus's cross-version diff must find nothing outside them.

### 3.5 Literals and privacy

`spark.invaract.fingerprintManifest.literals` takes `all`, `numeric` or `none`, and says which
literals' values a manifest shows. The hash covers every literal either way, so a change is always
detected: under `none` the report says *a string literal changed at ...* without the values. The
default is an open question (section 6). The recommendation is `numeric`: numbers, booleans and dates
are what a reviewer most needs to see (`0.9 -> 0.95`), and strings are what most often carry personal
data.

---

## 4. Phases

Each phase meets the repository's own bar before the next starts: tests, scoped Stryker4s of at least
70% on the files touched, coverage gates, MiMa, docs-site where users see it, and `./dev/test`.

| Phase | What | Done when |
|---|---|---|
| 0. Measure | Manifest size and build time on the cross-check corpus and the performance spec's jobs: raw, deduped and compressed. | Numbers are in the design doc, and the publication format is chosen on them. |
| 1. Manifest | `FingerprintManifest` built from the same `Canon`/`Digests` pass (no second canonicalisation); tag schemas; the printer; verification (recompute the root from the nodes). | Every root equals the published fingerprint on the whole corpus; a test fails on a tag with no schema; the golden manifest is pinned. |
| 2. Diff | Alignment, descent, column classification, rows, rewrites, configuration, inputs; `ChangeReport` and its text rendering. | Property tests on generated IR (below); for each corpus job paired with a one-edit variant, the report names exactly that edit. |
| 3. Publish | The conf key, the event field, the OpenLineage facet's hash, schema updates, `DiffMain` and `dev/fingerprint-diff`. | A real `spark-submit` pair of runs gives a report through the file sink alone; the docs-site guide quotes it. |
| 4. Upgrades | Re-hashing old manifests; per-version change areas; cross-version attribution in the diff. | The corpus diffed across version 5 and 6 attributes every difference to version 6's declared area. |
| 5. Gating (optional) | A rule in a contract or org policy: "block the write when column X's value changed without a contract version bump", reading the previous fingerprint from a registry. | Separate design. It needs the history store this plan leaves out. |

---

## 5. Testing strategy

- **Round trip.** For any plan, the manifest's roots equal the fingerprint's values, and every node's
  hash recomputes from its children.
- **Single-edit property tests.** Take a generated plan (`PropertyBasedSpec`'s generators) and apply one
  random edit: a literal, an operator, a column dropped or added, a filter condition, a join type, a
  function body. The diff must report exactly one change, at the edited path, with the right
  classification. With no edit, the report is empty, and the diff is symmetric.
- **Equivalence.** For the rewrites the equivalent level undoes, the report says *rewritten,
  equivalent* and nothing else. The test reuses `EquivalentFingerprintSparkSpec`'s generators on real
  Spark.
- **The corpus.** Each cross-check job, paired with a hand-made variant (one formula, one filter, one
  UDF body, one setting), gets a pinned golden report. The pinned reports are regenerated the way
  `CROSSCHECK_UPDATE` regenerates baselines.
- **Size and time** are held by the performance spec, with a budget per column.
- **Mutation testing** on the diff engine: alignment off-by-ones and classification thresholds are
  exactly where surviving mutants hide, so the property tests are written to kill them first time.

---

## 6. Open questions

1. **Literal policy default.** `numeric` (recommended), `all` or `none`? This is a privacy call for the
   project, not a technical one.
2. **Where large manifests go.** Inline (compressed) in the event up to a limit, or always as a separate
   record? Phase 0's measurements decide the limit.
3. **Renames.** Is a column whose `combined` reappears under another name reported as *renamed*, or as
   *removed and added*? Recommended: *renamed*, with both names, and the descent shows it was not
   edited.
4. **Beam.** It publishes no fingerprints yet (the same blind spot the code level closed for Spark).
   Manifests follow automatically once it does, since nothing here is Spark-specific.
5. **A history.** "Compare with the last good run" needs to know which run that was. This plan reads it
   from whatever the user points it at (two events). Choosing it automatically belongs with the
   registry work (docs/CONTRACT_REGISTRY.md), not here.

---

## 7. As built

Where the build follows the plan, the plan above is the description. Where it does not:

- **One setting, not two.** The literal policy is the value of `fingerprintManifest` itself, not a
  separate `fingerprintManifest.literals` key: `numeric` (also `true`), `all`, `hidden`, or `false` (off).
  Any other value stops the job when it starts, naming the setting and every value it takes
  (`ConfigSource.choice`, of which an on/off setting's `ConfigSource.flag` is the two-value case): read as off, `fingerprintManifest=yes` would silently publish nothing. The plan's
  `none` is spelled `hidden`, since `fingerprintManifest=none` reads as "no manifest". A policy set in
  code (`VerificationOptions.fingerprintManifest`) wins over the setting. Either asks for a
  fingerprint: every place that decides whether one is computed (and whether functions' code is read) asks
  `VerificationOptions.fingerprintRequested`, not `computeFingerprint`, so the two cannot disagree. **The default is `numeric`** (open question 1): a decision for the project
  to confirm, taken because numbers are what a reviewer needs to see and strings are where personal
  data sits in a job's code. A hidden value that changed is still reported, without its values.
- **Node ids are 64 bits.** A node is named by the first 16 hexadecimal digits of its SHA-256
  (`FingerprintManifest.id`), and so is each root: a root is the start of the hash the fingerprint publishes
  for that level, and `node` takes either. A node is only ever compared with one other manifest's nodes, where
  a collision between two manifests of a million nodes each has odds of about one in ten billion. It more than
  halved the size, which is mostly ids. A collision within one manifest is detected and withholds the manifest (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 20).
- **Built once per distinct subtree.** The builder stores nodes by content, so a subtree already recorded
  (under another root: `logic`, `equivalent`, `code` and every column share most of their trees) is not walked
  again, and each node's id is computed once, from the hash already in `Digests`' memo.
- **Size and time (phase 0), measured** by `FingerprintPerformanceSpec` (`INVARACT_MEASURE_PERFORMANCE=true`) on
  real Spark 3.5.9 writes, medians of nine runs:

  | Job | Columns | Nodes | Fingerprint | With manifest | Event grows by | With manifest |
  |---|---|---|---|---|---|---|
  | filter, join, aggregate | 5 | 139 | 2.5 ms | 2.6 ms | 3.9 KB | 16 KB |
  | join and project | 100 | 2,060 | 9.4 ms | 11 ms | 56 KB | 254 KB |
  | join and project | 1,000 | 20,060 | 127 ms | 192 ms | 553 KB | 2.5 MB |
  | 200 chained `withColumn` | 4 | 666 | 10 ms | 11 ms | 3.1 KB | 89 KB |
  | union of 50 branches | 2 | 839 | 3.5 ms | 5.7 ms | 10 KB | 88 KB |
  | star join of 20 tables | 21 | 744 | 3.0 ms | 3.7 ms | 16 KB | 84 KB |

  About 100 bytes a node. The manifest is inline in the event, uncompressed (open question 2): it is opt-in,
  the typical job's is small, and a compressed one would make the event unreadable to every consumer that is
  not Invaract. The user guide says what a thousand-column job costs, for sinks with a size limit. Writing
  large manifests as a record of their own stays the next step if a deployment needs it. `toMap` is computed
  once per manifest, since an event is written once per sink.
- **The OpenLineage facet carries neither the manifest nor its hash.** Its consumers have no use for a
  hash they cannot resolve, and the manifest travels on the validation event.
- **The command** is `com.invaract.verification.FingerprintDiffCommand`, in `verification-core` rather
  than `fingerprint`: reading events needs the event JSON and YAML readers that live there.
  `dev/fingerprint-diff` runs it with plain Java from `verification-core`'s jar (`INVARACT_JAR` names
  another; not `spark-adapter`'s, which leaves Scala to Spark); it needs no Spark. Without `--fail-on` it only
  reports (status 0); `--fail-on LEVEL` exits 1 at that severity or a more serious one; 2 when there is
  nothing to compare (a file that cannot be read or holds no fingerprint, wrong arguments). Its title is
  the contract the AFTER run was checked against.
- **Its messages say what to do.** Each failure names the side and the file, what it holds instead of a
  run (nothing, no JSON, which line isn't an event, events without a fingerprint, which contracts
  `--select` could have matched) and the fix; a mistyped option or level gets a "did you mean". A
  comparison that runs but looks unintended (one file twice, two contracts, AFTER older than BEFORE)
  prints a `Note:` on stderr, so `--json` stays plain JSON. The why is only worked out on failure, so a
  successful run still reads an events file last line first and stops at the first match.
  `dev/fingerprint-diff` checks Java and `INVARACT_JAR` itself, in the same style.
- **A file is input, not something Invaract wrote.** `FingerprintManifest.fromMap` refuses a manifest whose root or
  child names no node, or that has a cycle (one iterative pass, so a chain as deep as any plan is checked without a deep
  recursion), and `TransformationFingerprinter.fromMap` one whose roots are not the starts of the hashes its fingerprint
  publishes, or of another version: an edited file, or one put together from two events. So what walks a manifest can
  assume it is whole and acyclic. The diff walker still compares each pair of differing nodes once (a subtree shared at
  every level, as a self-joined job's is, is otherwise reached by exponentially many paths), aligns a list of children
  in full only up to 4,000,000 table cells (past that, by what the two share at both ends), and `ManifestPrinter.render`
  is total (a node not laid out as its tag's are reads as `<Tag>`). Status 1 means a change found and nothing else: any
  failure of the comparison, a stack overflow or a class missing from a broken jar included, is 2, and the script turns
  the JVM giving up (out of memory, a `JAVA_OPTS` it cannot start with) into 2 as well.
- **Computing one never fails a write.** `VerificationPipeline.fingerprintSafely`: a manifest that cannot be built
  leaves the fingerprint without one, a fingerprint that cannot be computed leaves none, each said at WARN.
- **Hidden values are not encrypted, unless keyed.** A hidden literal's node id is a hash of its value alone, which a
  guess can be checked against, as it can against the fingerprint itself. `fingerprintKeyEnv` closes it: every hash an
  HMAC-SHA256 under a per-deployment secret (`FingerprintKey`; docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 20), at
  the cost of fingerprints comparable only between runs keyed alike. `fingerprint-diff` refuses (status 2) two runs
  whose `algorithm`s differ.
- **Literals and data classification.** Whatever the policy, a literal is hidden when its expression reads a field the
  contract tags (`sensitivityTags`), a column computed from one, or computes an output field the contract tags
  (`SensitiveColumns`, from `SensitivityLineage.sensitiveColumns`). The unit is an expression directly under a plan
  node (a projected column, a condition, a sort key, all of an aggregate's grouping keys) or a non-plan root (a
  column's expression and lineage, which carry its grouping and partitioning): coarse on purpose, since over-hiding
  costs a reader a value and under-hiding leaks one. Derived columns are found by name, to a fixed point over every
  `NamedExpr`/`Alias`. A value hidden anywhere is hidden everywhere in that manifest (`FingerprintManifest.Builder`
  decides before it stores a node). The hashes do not change. Where both a job's code and its configuration choose a
  policy, the more restrictive holds (`LiteralPolicy.mostRestrictive`), so a pinned `hidden` caps the job.
  `fingerprint-diff --literals` narrows a report the same way after the fact (`FingerprintManifest.restrict`, which
  also drops what only the hidden values held).
- **Readable reports.** A column is named after its dataset without a file's format suffix
  (`orders.amount` for `/data/orders.csv`); keys whose order means nothing (grouping, partitioning)
  print alphabetically; an expression with more than one changed part is reported whole (`a AND b ->
  b AND a` is one change, not four), and one with a single changed part at that part.
- **Upgrades (phase 4).** No version so far changed only how the tree is hashed, so nothing is
  re-hashed. Each version records the canonical tags of the nodes it fingerprints differently
  (`VersionChanges.Change.tags`); an `Edit` carries the tag of the node it is reported at, and an edit at such a
  tag, between two versions, is listed under "changed by the Invaract upgrade". Version 6 is the first that
  publishes manifests, so no version before it is ever compared node by node, and its entry declares no tags; a
  test fails when the current version has no entry. (A first draft matched the printed text with regular
  expressions; the review that replaced it found that those entries, for versions 5 and 6, could never apply.)
- **Rows, and what cannot be placed.** The rows are what `logic` changed outside the columns: a filter's
  condition, a join's type and condition, a grouping's keys, a limit, a generator, a MERGE's condition. A plan
  node's columns are not walked for the rows: a column that changed shows in every output computed from it.
  When a hash moved and the walk finds nothing (an intermediate column only a filter reads; the catalog a table
  is read through), `ChangeReport.unplaced` names the level, and the report says so and counts it as a change to
  the rows or the datasets: a moved hash proves a change, and the report never reads as less than it. A write's
  catalog is compared with its location, format and save mode.
- **"Used by"** comes from the manifests: the output columns whose `code` tree holds a call carrying the
  function's code identity.
- **`--select`** matches an event's own fields (its contract, its job, where it wrote), never what its
  manifest mentions. The command reads each file once, last event first, and stops at the first that matches.
- **The printer** renders each node once per depth, cut to the report's length, so an expression that uses
  another twice, many times over, renders in time linear in its nodes rather than its paths.
- **Known limit.** The equivalent level undoes the rewrites Spark treats as the same *expression*.
  Splitting `.where(a && b)` into `.where(a).where(b)` is equivalent, but it is two plan nodes instead
  of one, and is reported as a change to the rows. The user guide says so.
- **Tests.** `FingerprintManifestSpec` (roots equal the fingerprint, every child present, ids, the
  literal policies, the JSON round trip), `ManifestPrinterSpec` (every tag named, every node rendered),
  `FingerprintDiffSpec` (each kind of change, the golden worked example of section 1, renames, rows,
  rewrites, upgrades, a random single edit found at its column and only there, symmetry, a 3,000-node
  plan walked without recursion), `FingerprintDiffCommandSpec`, and a `ContractEnforcementRuleSpec` test
  that attaches the manifest through `spark.invaract.fingerprintManifest` alone on a real session and
  diffs two real writes. The guide's reports come from real `spark-submit` runs of a PySpark job.

