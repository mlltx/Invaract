# Semantic Lineage Fingerprinting — Design

**Status:** Implemented. The `fingerprint/` sbt module (depending only on
`ir`, per §1) implements the canonicalisation/encoding/hashing scheme this
document specifies, and `spark-adapter` surfaces it per §14. See
"Implementation notes" at the end of this document for exactly what
shipped and its real measured mutation-testing score. Maven Central
publishing, MiMa and CI wiring for `fingerprint` itself, once outstanding,
are all in place now (`release.yml`, the `api-compatibility` job and
`mutation-testing-fingerprint`). The design below is
otherwise unchanged from the original proposal; treat it as the accurate
description of what the code does, not a superseded plan.

**Scope.** This document covers exactly two of the six stages in the
architecture below — canonicalisation and fingerprinting — and nothing
else:

```
Spark Logical Plan
        ↓
Semantic Lineage Model        (exists: ir.Plan / ir.Expr / ir.Lineage)
        ↓
Canonical Representation      ← this document
        ↓
Fingerprint                   ← this document
        ↓
Compare with previous fingerprint     (future work, not designed here)
        ↓
Semantic Change Detection             (future work, not designed here)
```

Persistence, remote comparison services, CI/CD workflows, Spark plan
extraction, and Virtual Data Environment functionality are all explicitly
out of scope. Where a decision here has a consequence for one of those
later stages (e.g. "the fingerprint must carry its own version number so
a future comparator can refuse to compare across versions"), that
consequence is noted, but the comparator itself is not designed.

**One narrow exception, added after initial review:** *emitting* a
computed fingerprint through the Spark contract extension's two existing
output channels — the human-readable validation message
(`ContractEnforcementRule.explain`) and the already-existing
`NotificationSink` publishing mechanism — is in scope, and specified in
§14. This is not the "publication" this document otherwise excludes: it
adds no new transport, no new sink, no storage of a fingerprint's
history, and no comparison logic. It reuses two channels that already
exist today for unrelated reasons (the violation-explanation text and
`ContractValidationEvent`), and simply carries the already-computed
fingerprint value through them, the same way those channels already
carry other structured data (`Violation`s). Persisting a fingerprint
somewhere queryable, and comparing it against a *prior* fingerprint, both
remain out of scope, since they require design decisions (storage format,
retention, what "prior" means across branches/environments) this
document does not make.

**Grounding.** Every design decision below is written against the actual
types in `ir/src/main/scala/com/invaract/ir/` (`Expr.scala`, `Plan.scala`,
`Identifiers.scala`, `Lineage.scala`) as they exist today, not a
hypothetical or idealized IR. Where the real IR has a gap that limits what
fingerprinting can do (e.g. no first-class non-determinism flag), that gap
is named as a limitation rather than papered over.

---

## 1. Recommended fingerprinting architecture

A new module, conceptually `fingerprint/` (sibling to `contract`/`ir`/
`spark-adapter`), depending only on `ir` — no Spark dependency, the same
engine-independence `ir` itself has from `contract`. This keeps
fingerprinting usable by any future front end that produces `ir.Plan`
(not just Spark), exactly as the IR's own design intends downstream
consumers to be written once against the IR rather than once per engine.
Because a fingerprint is a claim about the transformation's public
meaning, this module would join `contract`/`ir`/`spark-adapter` under
CLAUDE.md's Mutation Testing and API Compatibility requirements once
implemented — noted here as a consequence of the architecture, not
designed in this document.

The module has three responsibilities, kept as separate concerns so each
can be tested independently:

1. **Canonicalisation** — a pure function from `ir.Plan`/`ir.Expr` (and,
   for the per-output lineage layer, `ir.Lineage.ColumnLineage`) to a
   small, engine-agnostic tree type, `CanonicalNode`, that contains only
   information that should affect a fingerprint.
2. **Encoding** — a pure function from `CanonicalNode` to a byte string,
   using an unambiguous, length-prefixed, tagged encoding — never
   `.toString`, never delimiter-based concatenation.
3. **Hashing** — wraps the encoded bytes in a versioned digest,
   `Fingerprint(version, algorithm, value)`.

```scala
package com.invaract.fingerprint

sealed trait CanonicalNode
final case class CTag(tag: String, fields: List[CanonicalNode]) extends CanonicalNode
final case class CLeaf(bytes: Array[Byte]) extends CanonicalNode

object Canonicalizer {
  /** One walk over the whole plan, building the alias/self-join scope
    * table (see §2.3) once, before canonicalizing any subtree. */
  def buildScopeTable(plan: ir.Plan): Map[String, String]

  def canonicalizePlan(plan: ir.Plan, scope: Map[String, String]): CanonicalNode
  def canonicalizeExpr(expr: ir.Expr, scope: Map[String, String]): CanonicalNode
  def canonicalizeLineage(cl: ir.Lineage.ColumnLineage, scope: Map[String, String]): CanonicalNode
}

case class Fingerprint(version: Int, algorithm: String, value: String)

object FingerprintHasher {
  def hash(node: CanonicalNode): Fingerprint
}
```

A `TransformationFingerprinter` composes these into the hierarchy in §3.
The design deliberately does **not** produce one monolithic
"fingerprint the whole plan" function as the only entry point: the
canonicalizer works on any subtree, so the hierarchy in §3 is just "call
it at the granularities that matter," not a separate algorithm per level.

---

## 2. Canonicalisation strategy

### 2.1 Node representation

Every `Plan` and `Expr` case class becomes a `CTag(tag, fields)`, where
`tag` is a short, stable, registered string (`"Arithmetic"`, `"Read"`,
...) and `fields` is an ordered list of that node's own fields, each
itself canonicalized. This directly answers the "node representation"
requirement: the canonical form of `amount * 1.20` is

```
CTag("Arithmetic", [
  CLeaf(utf8("*")),
  CTag("ColumnReference", [ CTag("ColumnRef", [ CLeaf(utf8("amount")), CLeaf(utf8("src0")) ]) ]),
  CTag("Literal", [ CLeaf(decimal(120, 2)), CLeaf(utf8("decimal")) ])
])
```

never `node.toString()` (which would depend on `PlanPrinter`'s display
formatting — a separate, presentation-only concern per its own module
doc — and could change for cosmetic reasons without the IR itself
changing).

**Tag table.** A fixed, versioned map from every `Plan`/`Expr` case class
to its tag string (`ColumnReference`, `Literal`, `Alias`, `Cast`,
`Arithmetic`, `Comparison`, `BooleanExpr`, `Conditional`, `Function`,
`UDF`, `AggregateCall`, `UnknownExpression`, `Read`, `Write`, `Project`,
`Filter`, `Join`, `Aggregate`, `Union`, `Sort`, `Limit`, `Window`,
`UnknownPlan`, plus small structural helpers `NamedExpr`, `SortOrder`,
`ColumnRef`, `DatasetRef`). Adding a tag is append-only within a version;
changing what an existing tag means, or its field order, requires a
version bump (§10).

### 2.2 Which values are stable, which are excluded or normalised

This is the central table the "deterministic" requirement asks for.

| Model value | Stable across runs? | Fingerprint treatment |
|---|---|---|
| `ColumnRef.name` | Yes | Hashed as-is |
| `ColumnRef.qualifier` | Yes, but **relabelable** (an alias is a chosen label, not an identity) | Hashed via the scope-substitution table (§2.3), not the raw string |
| `ColumnRef.id` | **No** — populated from Spark's `exprId.id`, a per-session, per-run assigned integer (see `Identifiers.scala`'s own doc: "never exposed as anything but an integer this IR doesn't interpret") | **Always excluded.** This is exactly the "runtime-generated identifier" the determinism requirement warns about, and the IR's own documentation confirms it: it "strengthens" equality for a translator with real per-attribute identity but "never replaces" name/qualifier — fingerprinting relies on name/qualifier alone and never reads `id` |
| `DatasetRef.location` | Yes | Hashed as-is |
| `Read.alias` | Yes, but **relabelable** | Never hashed directly; replaced everywhere by a positional occurrence index (§2.3) |
| `Literal.value` / `literalType` | Yes | Canonical per-runtime-type encoding (§4) |
| `Cast.targetType` | Yes | Hashed as an opaque string (§5) |
| `Arithmetic`/`Comparison`/`BooleanExpr.operator` | Yes | Hashed as-is |
| `Function.name` / `UDF.name` / `AggregateCall.function` | Yes | Hashed as-is (`UDF.name` is `Option[String]`; see §7 for `None`) |
| `UDF.engineType` | Best-effort, translator-classification-dependent, not a stable business-logic fact | Surfaced as metadata, **excluded** from the hash (§7) |
| `UnknownPlan`/`UnknownExpression.description` | Free text — may reword across translator versions for the same unrecognized construct | Surfaced as metadata, **excluded** from the hash (§8) |
| `UnknownPlan`/`UnknownExpression.sourceType` | Yes — a stable class/kind name | Hashed as-is (§8) |
| `Write.format` / `Write.saveMode` | Yes | Included in the **overall** fingerprint only, never in a per-output fingerprint (§3) |
| `Read.catalog` / `Write.catalog` (`CatalogIdentity`: technology/catalogName/location/namespace/table) | Yes | Included in the **overall** fingerprint only, never in a per-output fingerprint — same bucket, and same reason, as `Write.format`/`saveMode` (§3): describes where data is registered, not any column's business logic. Unlike `format`/`saveMode`, included on `Read` too (a `Read`'s catalog registration is exactly as much "where does this data live" as its already-hashed `dataset.location`) — but this still only reaches `overall`, since per-output/per-expression fingerprints resolve through `ColumnRef`s, never a `Read` node's own canonical form |
| List order where SQL semantics make it observable (see §2.4) | Yes | Preserved exactly as declared |
| List order where it's set-like (`groupBy`, `partitionBy`) | N/A — no ordering exists in the semantics | Canonically sorted (§2.4) |
| `Set[ColumnRef]` / `Set[AggregationDetail]` from `Lineage.trace` | **No** — Scala's `Set` iteration order is hash-based and not guaranteed stable across JVM/Scala versions | Canonically sorted by each element's own encoded bytes before hashing (§2.4) |
| JVM object identity, memory addresses | N/A | Never touched — canonicalization is a pure structural fold over immutable case class fields, nothing else is observed |

### 2.3 Stable source/output identity (the self-join / alias problem)

Requirement 6 gives a concrete example: `orders.id` and `customers.id`
must never collapse to `id`, `id`. The IR already carries the identity
needed for this — a `ColumnRef`'s qualifier, resolved through `Read`, is
exactly `alias.getOrElse(dataset.location)` (see `Lineage.resolveInScope`'s
`Read` case) — so as long as the qualifier string participates in the
hash, two different `DatasetRef.location`s can never collapse. That part
requires no new mechanism; it falls out of hashing `ColumnRef.qualifier`
and `Read.dataset` at all.

The harder case the design brief also raises is the opposite direction:
**"different aliases with equivalent meaning" should not automatically
create a fingerprint change.** Renaming a self-join's alias from `o1`/`o2`
to `a`/`b`, with every reference to it updated consistently, changes no
observable behaviour — it is exactly alpha-renaming (relabelling a
bound identifier used only for internal disambiguation), the same
well-established, safe equivalence that lets you rename a local variable
in a program without changing what it computes. This is the **one**
identity-level normalisation this design recommends, and it is safe
specifically because it is total and mechanical, not a semantic
judgement about what two different-looking expressions "really mean."

**Mechanism.** Before canonicalizing anything, walk the whole `Plan`
being fingerprinted once, in the same pre-order the IR's own `children`
traversal already defines (the order `PlanPrinter`/`Lineage` use — never
re-sorted), and for every `Read(dataset, alias)` encountered, record its
scope string `s = alias.getOrElse(dataset.location)` in encounter order,
assigning it a positional id `"src0"`, `"src1"`, ... This produces
`scope: Map[String, String]` (raw scope string → positional id), built
**once** for the entire plan being fingerprinted, then threaded into
every subtree canonicalization call — including a later, isolated
recomputation of just one output column's subtree, so the same physical
`Read` always gets the same positional id regardless of which subtree is
being canonicalized in isolation.

Two rules make this safe rather than merely convenient:

- The **positional id replaces only the label** used to refer to a
  `Read` occurrence (in the `Read` node's own canonical form, and in
  every `ColumnRef.qualifier` that matches that scope string elsewhere in
  the tree). It never replaces `DatasetRef.location`, which is always
  hashed in full — two different physical tables can never collapse, no
  matter what they're aliased to.
- The table is built from a **single deterministic traversal that is
  never itself reordered**. Swapping which physical `Read` occupies
  `Join.left` vs. `Join.right` (even for an `Inner` join, where that
  swap is relationally sound) changes encounter order and therefore
  still produces a different canonical tree. This is a deliberate,
  accepted conservatism — see §11's risk about it — not an oversight:
  detecting that an `Inner` join's sides were swapped, and that this
  particular swap happens to be safe for this particular join type, is
  exactly the kind of "clever but unsafe" equivalence this design
  chooses not to attempt.

A qualifier string that matches no `Read`'s scope (e.g. an unqualified
`ColumnRef` in a `Filter` condition that hasn't been resolved against its
producing `Project`) is left untouched — it isn't a relabeling target,
it's an unresolved reference, and resolving it is exactly what the
separate lineage-summary layer in §3 does via `Lineage.trace`, not
something the structural canonicalizer invents its own resolution pass
for.

### 2.4 Field ordering

The governing rule: **preserve declared order wherever SQL/relational
semantics make that order observable; canonically sort only where the
model's own semantics are already order-independent.** Never sort
"to be safe" — an unjustified sort is itself a silent equivalence claim.

| Field | Order meaningful? | Why | Treatment |
|---|---|---|---|
| `Function.args`, `UDF.args`, `AggregateCall.arg` | Yes (assumed generically) | Argument position is meaningful for most functions (`SUBSTRING(str, start, len)`), and this IR has no per-function metadata saying which specific functions are commutative | Preserve |
| `Arithmetic.operands`, `BooleanExpr.operands` | Yes, even where the operator is abstractly commutative | Reordering `+`/`*` risks floating-point rounding differences under a 3+-operand fold (associativity ≠ commutativity for floats); reordering `AND`/`OR` risks masking a translator/engine difference in evaluation order when a non-deterministic or erroring expression sits on one side. See §6 | Preserve — no commutative normalisation by default |
| `Comparison.left`/`right` | Yes | `a > b` ≠ `b > a`; fixed fields, not a list, so there is nothing to reorder in the first place | Preserve |
| `Conditional.branches` | Yes | First matching branch wins; reordering branches changes which value a row gets when more than one condition could hold | Preserve |
| `Join.left`/`right` | Yes | Not symmetric in general (`LeftOuter`/`RightOuter`/`LeftSemi`/`LeftAnti`), and even for `Inner`/`Cross`, swapping sides changes the plan's declared structure (see §2.3) | Preserve, never reordered |
| `Union.inputs` | Yes | The IR's own doc: "Output column names follow the first branch" — branch order is part of the plan's declared meaning | Preserve |
| `Project.columns`, `Aggregate.aggregates`, `Window.windowExprs` (the node's *own* list) | Yes, for the **plan-level** fingerprint (output position is part of the declared schema shape) | A real positional output format (CSV, a fixed-width sink) can make column order observable | Preserve for the overall/plan fingerprint. **But** each named output also gets its own fingerprint (§3) computed purely from its own `NamedExpr.expr`, independent of its siblings' position — so reordering two unrelated output columns changes the overall fingerprint (correctly — the schema's shape changed) without falsely flagging either individual column's own fingerprint as changed |
| `Sort.order`, `Window.orderBy` (`List[SortOrder]`) | Yes | `ORDER BY a, b` ≠ `ORDER BY b, a` — different tie-breaking, different row order | Preserve |
| `Aggregate.groupBy` (`List[Expr]`) | **No** | Plain `GROUP BY` (this IR models no `ROLLUP`/`CUBE`/`GROUPING SETS`) partitions rows into groups; `GROUP BY a, b` and `GROUP BY b, a` produce identical groups. Unlike `Arithmetic`, there is no per-key rounding/evaluation-order compounding across the list — each key is evaluated independently and only used for equality-partitioning | **Canonically sort** — by each key's own encoded canonical bytes, ascending, after encoding (so the sort itself doesn't depend on `Expr`'s Scala `hashCode`/`equals`, only on the same deterministic bytes the hash will use) |
| `Window.partitionBy` (`List[Expr]`) | **No** | Same reasoning as `groupBy` — partitioning keys, not an evaluation order | Canonically sort, same rule |
| `Lineage.ColumnLineage.sources: Set[ColumnRef]` | **No — and not even ordered to begin with** | It's a Scala `Set`; iterating it directly for hashing would make the fingerprint depend on hash-bucket layout, not semantics | Canonically sort by each element's encoded bytes before hashing |
| `Lineage.ColumnLineage.aggregations: Set[AggregationDetail]` | Same as above | Same as above | Same as above |

Sorting "by encoded canonical bytes" (rather than by, say, `Expr`'s
natural Scala ordering, which doesn't exist for most of these types
anyway) means the sort key is exactly the same byte string that will be
hashed — no separate, potentially-inconsistent comparator to keep in
sync with the encoder. Since version 4 (§10) the key is each element's own
hash in hex (`Encoding.sortKey`) rather than its full encoding: the same
deterministic, content-only order property, without re-encoding a large
element, and it is exactly what the element contributes to its parent's hash.

---

## 3. Fingerprint hierarchy

```
TransformationFingerprint
├── version: Int
├── logic: Fingerprint                          // overall without the datasets (§15): reads by position, no write location or catalogs
├── overall: Fingerprint                        // canonicalize(whole Plan, incl. Write) —
│                                                 // or, when rowMutation is Some, hash(Transformation(that plan node, the row mutation node))
├── inputs: Map[String, Fingerprint]             // key = "<location>#<occurrenceIndex>"
│                                                 // value = canonicalize(that Read node alone)
├── code: Option[CodeFingerprint]                 // logic with each function's code identity folded in (§18)
├── equivalent: Option[Fingerprint]               // logic with the rewrites Spark treats as the same undone (§19)
├── outputs: Map[String, OutputFingerprint]      // key = output column name
│       ├── expression: Fingerprint              // canonicalize(that NamedExpr.expr alone)
│       ├── lineage: Fingerprint                 // canonicalize(Lineage.trace's ColumnLineage for this output)
│       ├── combined: Fingerprint                // hash(expression ++ lineage) — the practical "did this column change" signal
│       ├── code: Option[Fingerprint]            // combined with the code of the functions the column calls (§18)
│       └── nonDeterministic: Option[Boolean]    // metadata only, see §9 — never affects any hash above
└── rowMutation: Option[Fingerprint]             // canonicalize(ir.RowMutation), only for MERGE/UPDATE/DELETE — see "Row mutation facts" below
```

Plus, **on demand, not eagerly precomputed** (to avoid materializing a
fingerprint for every node of a large plan when nothing asks for that
granularity):

- `Canonicalizer.canonicalizeExpr` / `canonicalizePlan` applied to any
  subtree, keyed by a stable structural path (e.g. `outputs.value.expr`,
  `outputs.value.expr.operands[1]`, `plan.filter.condition`) — the
  **expression fingerprints** and **operator/subtree fingerprints** the
  brief's illustrative hierarchy names. These are not a separate
  algorithm; they're the same canonicalizer called on a smaller subtree,
  so they exist "for free" once the canonicalizer and hasher exist. This
  design does not mandate precomputing and storing all of them — that's
  a policy decision for whatever consumes this hierarchy (out of scope
  here), not a property of the canonicalization itself.

**Why two hashes per output, not one.** `expression` and `lineage`
answer genuinely different questions and can disagree usefully:

- `expression` changes for *any* syntactic change to that column's own
  declared computation, including one that a future, more aggressive
  normalisation pass might one day decide is cosmetic (a renamed local
  alias inside the expression, for instance).
- `lineage` is coarser and reuses `Lineage.trace`'s already-tested
  resolution: it changes only when the column's *resolved* source set,
  derivation kind (`Direct`/`Constant`/`Computed`/`Opaque`), or
  aggregation set changes — so it stays stable across a change that
  doesn't affect what the column structurally depends on (e.g. a
  `Filter` elsewhere in the plan gaining an unrelated condition doesn't
  touch `value`'s lineage), while still flipping to `Opaque` the moment
  a `UDF` or `UnknownExpression` enters that column's resolved chain,
  independent of exactly where in the expression tree it sits.
- `combined` is what a change-detection consumer should treat as the
  primary "did column X change" signal — it changes whenever either
  input does, and its own hash is stable/reproducible from the other
  two (`hash(encode(expression) ++ encode(lineage))`), not recomputed
  from raw model data a second time.

`Write.format`/`Write.saveMode`/`Write.dataset`/`Write.catalog`/`Read.catalog`
feed only `overall` — they describe how the result is persisted or where
it's registered, not any column's business logic, and per this design's
own principle (report vs. hash — see §7, §8) that distinction is enforced
structurally: an output's `expression`/`lineage` fingerprints are computed
strictly from the subtree rooted at that `NamedExpr`, never from the
enclosing `Write` (or, for `Read.catalog`, from any `Read` node at all —
per-output resolution goes through `ColumnRef`s, not `Read`'s own
canonical form).

`inputs` is keyed by `"<location>#<occurrenceIndex>"` rather than by the
raw alias, for the same alpha-renaming reason as §2.3 — but
`<location>` itself, the real identifying half, is always present, so
"which physical datasets does this transformation read from, and how
many distinct occurrences of each" is legible directly from the map's
keys without decoding anything. An occurrence is a `Read` reached on the walk:
a `Read` reached directly from two parents is two occurrences (a self-join),
while one beneath a node with children that two parents share (`ir.Plan`) is one,
since that node is walked once - the same counting `PlanFacts` in
verification-core uses for reads. For a plan that shares nothing, which is every
plan Spark's translation produces, the keys are what a tree walk gives.

**Row mutation facts (`rowMutation`).** `ir.Plan` alone cannot represent
a MERGE's `ON` condition or a conditional DELETE/UPDATE's predicate:
`spark-adapter`'s `WriteCommandSupport` translates a MERGE's `query` as
its `source` side only, and an UPDATE/DELETE's `query` as a bare
reference to the `target` — the condition/predicate itself has no `ir.Plan`
representation at all (this is also why `RuleVerifier`'s DML rules, e.g.
`merge_condition`/`forbid_unconditional_delete`, are checked against a
*separately* extracted `ir.RowMutation`, not against `translated.plan`;
see docs/SPARK_ADAPTER.md). Fingerprinting `translated.plan` alone would
therefore be blind to exactly the part of a MERGE/UPDATE/DELETE that
usually matters most — *which rows* get touched, not just what the
touched columns are computed from.

`Canonicalizer.canonicalizeRowMutation(mutation: ir.RowMutation, scope)`
closes this gap by canonicalizing the same `RowMutation` value
`RuleVerifier` already checks — `matchCondition` (via the ordinary
`Expr` canonicalizer), `delete` (a 3-way tag over `DeleteScope.
NotApplicable`/`Unconditional`/`Conditional(condition)`), and
`updatedColumns` (set-like, canonically sorted like `Aggregate.groupBy` —
an UPDATE's assigned-column list carries no meaningful order).
`TransformationFingerprinter.fingerprint` takes this as a second, optional
parameter (`fingerprint(plan: Plan, rowMutation: Option[RowMutation] =
None)`); when absent (the default, and every ordinary INSERT/overwrite
`Write`), `overall`/`rowMutation` are byte-identical to a version of this
module with no `RowMutation` support at all. When present, `overall`
becomes `hash(Transformation(planNode, rowMutationNode))` — wrapping,
not replacing, the plan's own canonical form — so a MERGE's `ON`
condition changing moves `overall` (and the standalone `rowMutation`
fingerprint) even though `translated.plan`'s own shape (`source`, in
`ir.Write.input`) is byte-identical. `inputs`/`outputs` are computed from
`plan` exactly as before and never see `rowMutation` — the per-column
layer answers "what does this column compute," which a MERGE's `ON`
condition or a DELETE's predicate never changes.

---

## 4. What is included and excluded

**Included (identity- and logic-bearing):** every `Plan`/`Expr` field
enumerated in §2.2's table as "hashed", plus, for the lineage layer,
`ColumnLineage.sources`/`derivation`/`aggregations`, plus — when the
transformation is a MERGE/UPDATE/DELETE and a `RowMutation` is supplied —
`RowMutation.matchCondition`/`delete`/`updatedColumns` (§3's "Row
mutation facts").

**Excluded (never influences any hash):**

- `ColumnRef.id` (§2.2) — the one field the IR itself documents as
  engine-runtime-derived.
- The raw text of `Read.alias` (replaced by positional identity, §2.3).
- `UDF.engineType` (§7) — surfaced, not hashed.
- `UnknownPlan`/`UnknownExpression.description` (§8) — surfaced, not
  hashed.
- Anything not reachable through `Plan`/`Expr`/`Lineage`'s own case
  class fields — there is no separate "extra metadata" channel to
  accidentally leak into a hash, because the canonicalizer only ever
  walks these fields.

This "hash the shape and identity, report but don't hash the prose"
split is applied uniformly (§7, §8 are the same rule applied to two
different node kinds), rather than as two unrelated special cases.

---

## 5. Literal and type normalisation rules

`Literal(value: Any, literalType: String)` is the one place the IR
stores an untyped JVM value, so canonicalization must dispatch on
`value`'s actual runtime type — never on `literalType` (a free-form
string matching the contract module's own type vocabulary, not a closed
enum this module should hardcode assumptions about). `literalType`
itself is always hashed alongside the value (as its own field in the
`Literal` tag), so a translator declaring the same underlying number as
`"integer"` in one version and `"long"` in another is a real, visible
difference — a translation-consistency concern for `spark-adapter`, not
something fingerprinting should paper over by treating the two as equal.

| Runtime type | Canonical encoding | Rationale |
|---|---|---|
| `Int`/`Long`/`java.math.BigInteger`/similar integral types | Exact canonical decimal ASCII digits, explicit `-` only when negative, no leading zeros, no leading `+` | A stable, encoding-width-independent form; avoids "does 1 fit in 4 bytes or 8" ambiguity from a fixed-width binary encoding |
| `scala.math.BigDecimal`/`java.math.BigDecimal` | The exact `(unscaledValue, scale)` pair, each canonicalized as above — **never** a display-normalized value | `1.20` and `1.2` are different declared precisions (`DECIMAL(_,2)` vs `DECIMAL(_,1)`), which can carry real rounding-behaviour meaning; stripping trailing zeros to make them equal is exactly the "canonicalisation based on display formatting" the brief warns against |
| `Double`/`Float` | The IEEE-754 bit pattern (`java.lang.Double.doubleToLongBits`/`floatToIntBits`, the non-raw variant so all NaN payloads canonicalize identically) | Avoids ambiguity between different textual renderings of the same float (`0.1` vs `1.0E-1`); using the non-raw bit conversion is the one deliberate literal normalisation here, justified narrowly: distinguishing NaN *payloads* is not a plausible business-logic signal, while `-0.0` vs `0.0` is preserved bit-exact (not folded together) since IEEE-754 sign matters to some computations |
| `Boolean` | A single canonical byte, `0x00`/`0x01` | Trivial, unambiguous |
| `String` | UTF-8 bytes of the string after Unicode **NFC** normalisation, length-prefixed | NFC is the one endorsed string normalisation: two byte-different Unicode encodings of the identical rendered text (e.g. a precomposed vs. decomposed accented character) are the same string by any reasonable definition, and NFC is a standard, narrowly-scoped transform — not case-folding, not trimming, not locale-aware comparison, none of which this design applies |
| `null` (typed SQL `NULL`, `literalType` still populated) | A canonical `NULL` tag, no value bytes, `literalType` still hashed | Distinct from `UnknownExpression` per the IR's own doc — "fully understood, just empty" — and the fingerprint reflects that: a typed-null literal has a real, stable canonical form, not an opaque one |
| `Array[Byte]` (a `BinaryType` literal — confirmed directly against a real Spark session: `Literal.value.getClass.getName == "[B"`) | The raw byte content itself, length-prefixed — never `value.toString` | `Array`'s own `toString`/`equals`/`hashCode` are JVM-identity-based (`[B@1a2b3c4d`), not content-based, unlike every other literal runtime type this design falls through to the generic fallback for (e.g. Catalyst's `GenericArrayData` for an `ArrayType` literal has a stable, content-based `toString`, confirmed directly too) — the one literal runtime type that would silently break "same model → same fingerprint" (a different hash on every JVM run, for the exact same literal) if it were ever hashed via the generic fallback below instead of its own dedicated, content-based case |
| Anything else (`value`'s runtime type isn't one of the above — `Literal.value: Any` is otherwise unconstrained) | A distinct `UNRECOGNIZED_LITERAL_VALUE_TYPE` tag, then `value.toString`'s UTF-8 bytes, length-prefixed | Best-effort and explicitly labeled as such — never silently reusing the `String` encoding, so a future reader of the canonical form can tell "this was genuinely a string literal" from "this was some other runtime value the fingerprinter didn't have a dedicated encoder for." Flagged as a real, open limitation in §11, not a design gap this document pretends to close |

**Dates/timestamps.** The IR has no dedicated date/timestamp node; a
translator represents one as a `Literal` with an appropriate
`literalType` (e.g. `"date"`, `"timestamp"`) and a runtime value that is
presumably one of the integral types above (epoch days/millis/micros).
This falls out of the table above with no special case needed — the
value is hashed by its actual runtime type, and `literalType` is hashed
alongside it — **provided** the translator represents it as an exact
numeric value rather than a display string. If some future translator
path ever produces a formatted date/time string instead, this design
explicitly recommends *against* the fingerprinter re-parsing or
timezone-normalising it: that would require inventing calendar semantics
this module has no business owning, and get it wrong silently. Such a
string would fall through to the plain `String` encoding, verbatim.

### Types

`Cast.targetType` and `Literal.literalType` are both hashed as opaque
strings — no separate type system is introduced for fingerprinting. (Since version 5 `spark-adapter` gives a cast's
full type, `decimal(18,2)`, where it used to give `decimal`; §15.)
Whatever precision the model records is exactly the precision the
fingerprint has: if `spark-adapter`'s translator ever emits
`"decimal(18,2)"` as `targetType` for one cast and `"double"` for
another, those two casts already produce different canonical bytes with
no extra logic required, correctly resolving the brief's own example
(`CAST(amount AS DECIMAL(18,2))` vs `CAST(amount AS DOUBLE)`). If a
translator instead collapses both to a coarser string (e.g. both become
`"decimal"` with no precision), that is a translation-fidelity gap in
`spark-adapter`, not something the fingerprinting stage can or should
compensate for — this design is deliberately "driven by the semantic
lineage model," per the brief's own instruction, not by reverse-engineered
Spark type internals.

---

## 6. Semantic equivalence

**Default: none, beyond the one identity-level normalisation in §2.3.**
No arithmetic or boolean operand is ever reordered on the theory that the
operator is "commutative" — see §2.4's table for the concrete
floating-point-rounding and evaluation-order reasons this is unsafe as a
blanket default, not merely unproven.

`a + b` vs. `b + a`, and `a AND b` vs. `b AND a`, therefore fingerprint
**differently** by default, even though both pairs are truth-table/
arithmetic-identical in the idealized case. This is a deliberate,
named trade-off (§11): a rewrite that only reorders operands will show
up as a "changed" fingerprint. The brief is explicit that this is the
right default ("Correctly detecting a real business-logic change is more
important than performing clever but unsafe equivalence rewriting"), and
in practice a pure operand-swap with no other change is a narrow, easy-
to-recognize false positive for a human reviewing a diff, whereas a
false *negative* (two genuinely different expressions silently declared
equal) is not recoverable after the fact.

The `equivalent` level (section 19) is that mode, built as recommended here: `logic` keeps every
order; `equivalent` undoes exactly the rewrites Spark's own `Canonicalize` makes.

If this project later wants operand-order-insensitive comparison for a
specific, provably-safe case, this design's recommendation is: introduce
it as an **explicitly named, separately versioned canonicalization mode**
(not a silent change to the default encoding), scoped as narrowly as
possible (e.g. "sort `AND`/`OR` operands, and only those, never
`Arithmetic`"), and backed by the same property-based and golden-test
rigor §12 describes for the rest of this design — never introduced
incidentally while implementing something else.

**Null behaviour, floating-point behaviour, non-determinism.** These are
exactly why the default stays conservative rather than "normalise
commutative operators, they're obviously safe": SQL's three-valued logic
makes `AND`/`OR` truth-table-symmetric even with `NULL` operands, but an
operand containing a non-deterministic call or a UDF that could error
means "the operator is abstractly commutative" and "swapping these two
subtrees never changes anything observable" are not the same claim — the
latter is false in general, and this design only ever makes the former
claim, never the latter.

---

## 7. UDF strategy and limitations

`UDF(name: Option[String], args: List[Expr], engineType: Option[String])`
is hashed as:

```
CTag("UDF", [ optionField(name), listField(args) ])
```

`engineType` is **not** one of the two fields fed into the hash — it is
attached to the `CTag` as separate, surfaced-but-non-hashed metadata
(mirroring §8's treatment of `UnknownPlan.description`), for a specific
reason: it is documented as "purely diagnostic metadata" and there is no
guarantee it is classified identically for the same real UDF across
translator versions or code paths (e.g. `"ScalaUDF"` vs. a more specific
future classification for what is, underneath, the same registered
function). Mixing a possibly-noisy classification into the hash risks a
false-positive "this column changed" purely from translator churn — the
opposite of what a foundational fingerprint should do. It is still
reported (never silently dropped, per requirement 5's spirit applied
here too), just not hash-affecting.

**What this fingerprint can detect for a UDF:**

- The UDF's `name` changing (`Some("a") → Some("b")`, or `Some(_) ↔
  None`).
- Its declared `args` changing — including a source column being swapped
  for a different one, an extra argument being added, or a nested
  expression inside an argument changing.
- A UDF appearing where a `Function`/built-in used to be, or vice versa
  (different tags entirely).
- Via the lineage layer (§3): the resolved `derivation` for any output
  column whose computation passes through this UDF is `Opaque`, and
  that classification participates directly in the `lineage` hash — so
  "a column now depends on a UDF where it didn't before" is visible even
  if a consumer only looks at the coarse lineage fingerprint, not the
  raw expression tree.

**What this fingerprint cannot detect, and does not claim to:**

- A change to the UDF's *implementation* with the same name and the
  same arguments. The IR carries no version, hash, bytecode reference,
  or any other implementation identity for a UDF — `name`, `args`, and
  `engineType` are the entirety of what the model exposes. If a job
  author edits a registered UDF's body without renaming it or changing
  its call site, **this fingerprint stays identical**, correctly
  reflecting that the model it was built from contains no information
  about the change. This is a limitation of the underlying semantic
  lineage model, not something this design works around — per the
  brief's own instruction, inventing a synthetic "UDF version" out of
  nothing here would be worse than naming the gap.
- Two structurally-identical-but-actually-different anonymous UDFs
  (`name = None` on both). With no name to distinguish them, they
  fingerprint identically if their `args` also happen to match. Also an
  honestly-reported limitation, not a solved problem.

`ir.UDF` has since gained that implementation identity (`code`, section 18), computed by the adapter from the function's
bytecode or pickle. It is hashed only by the code level, never by the `UDF` node's canonical form above, so everything
this section says about `expression`, `lineage`, `combined`, `logic` and `overall` still holds; the code level is where
an implementation change shows.

---

## 8. Unknown-node strategy

`UnknownPlan(description, sourceType, children)` and
`UnknownExpression(description, sourceType, children)` are hashed as:

```
CTag("UnknownPlan", [ CLeaf(utf8(sourceType)), listField(children) ])   // description excluded
CTag("UnknownExpression", [ CLeaf(utf8(sourceType)), listField(children) ])
```

- **`sourceType` is hashed** — it's a stable, structural label for *what
  kind* of construct wasn't understood (e.g. Catalyst's own
  `getClass.getSimpleName`), so a plan that starts hitting a different
  unrecognized construct than before produces a different fingerprint,
  as it should.
- **`description` is excluded from the hash**, for the same reason as
  `UDF.engineType` (§7): it is documented as "a human-readable summary,"
  free text that could be reworded by a translator change without the
  underlying unrepresented construct itself changing. It is still
  carried into the fingerprint hierarchy's metadata (not silently
  dropped) so a human investigating a "this column is opaque due to an
  unknown node" result can read *why*, matching the IR's own existing
  philosophy that an unsupported construct "must always be visible... ,
  never silently dropped" — this design extends that same guarantee
  through to the fingerprint, it doesn't relax it.
- **`children` are canonicalized and included recursively** — the IR's
  own doc: an unrecognized node's "still-resolvable children" carry real
  understood structure and must not be hidden. A change nested inside an
  `UnknownPlan`/`UnknownExpression`'s children is therefore still
  detected even though the node itself is opaque.

**How an unknown node affects the fingerprint hierarchy overall:** it
never disappears at any level. It contributes its own canonical bytes to
the `overall`/subtree hash it's part of (via `sourceType` + children, as
above); and, through `Lineage.trace`, every output column whose resolved
computation passes through it gets `derivation = Opaque` — the same
"opaque wins, even nested arbitrarily deep" rule the IR already applies
for `UDF`, unmodified here, just now also feeding a fingerprint. There is
no code path in this design where an `UnknownPlan`/`UnknownExpression`
contributes zero bytes to any fingerprint it's reachable from — that
would be the "unknowns silently disappear" failure mode requirement 5
forbids.

---

## 9. Non-deterministic expression strategy

The IR has **no first-class non-determinism flag** today — unlike
Catalyst, which carries a real `deterministic: Boolean` on every
`Expression`, `ir.Function`/`ir.UDF` carry only a `name`/`args` (and
`engineType` for `UDF`). This is a real, named gap this design works
within rather than pretends isn't there.

**Core principle, directly from the brief:** fingerprint the
transformation's *definition*, never its *runtime result*. This falls
out of the design with no special handling required: canonicalization
never evaluates an expression, it only walks the static AST — a call
like `Function("rand", Nil)` canonicalizes to the same bytes every time
it appears with the same (here, empty) argument list, regardless of what
`rand()` would actually return if executed. The "fingerprint changes
between runs just because `rand()` produced a different number" failure
mode the brief warns about **cannot occur** in this design, because
nothing in it ever reads a runtime value.

**What's still worth doing:** surfacing *that* a transformation contains
a non-deterministic construct, per the brief's explicit ask. Given the
IR's gap above, this design recommends a small, explicit, versioned
allowlist of known non-deterministic **function names**
(`rand`/`random`/`randn`, `uuid`, `current_timestamp`/`current_date`/
`now`, `unix_timestamp` in its no-argument form, `monotonically_increasing_id`,
`input_file_name`, `spark_partition_id`, and similar), maintained
alongside the fingerprinting code and bumped through the same version
counter as everything else in §10 (growing this list changes what a
fingerprint's *metadata* says, even though — critically — it never
changes the hash bytes themselves, since the underlying `Function` node
is hashed identically either way).

> **Superseded in part (docs/MULTI_ENGINE_ADAPTERS.md, Stage 5).** The allowlist above began as a
> list of Spark's function names kept in this module, so the same logic on another engine -
> BigQuery's `GENERATE_UUID()` is Spark's `uuid()` - would have been classified deterministic and
> fingerprinted differently, silently. It is now `ir.FunctionCatalog`, one engine-independent
> catalog of canonical function names and their properties (non-deterministic, seed-bearing); an
> adapter folds its engine's own spellings onto it when it translates (`ir.FunctionAliases`;
> Spark's table is `SparkFunctionAliases`), so this module only ever sees canonical names and
> `NonDeterminism`/`Canonicalizer` ask the catalog. Spark's table is proven complete by a test that
> sweeps Spark's own function registry - which found two functions the hand-kept list had missed
> (`input_file_block_start`, `input_file_block_length`) - and the conformance kit checks a generated
> id is flagged on every adapter. `FingerprintHasher.CurrentVersion` went 2 -> 3, because an aliased
> function (`random()`, `now()`) now hashes under its canonical name. Everything below still
> describes the behaviour; read "the allowlist" as "the catalog".

Classification is **tri-state**, not boolean, to avoid the same
"invented certainty" failure mode as everywhere else in this design:

- `Function(name, _)` with `name` in the allowlist → `Some(true)`.
- `Function(name, _)` with `name` **not** in the allowlist, and any other
  named node kind (`Arithmetic`, `Cast`, ...) → `Some(false)`. This does
  **not** claim to have verified every non-allowlisted name is truly
  deterministic — it leans on `Function`'s own documented meaning in `ir`
  ("a claim this IR understands what the named operation computes," i.e.
  an ordinary per-row computation): absence from this allowlist is read
  as "not flagged as non-deterministic," the practical, useful default,
  rather than `None` for every unrecognized name — which would make this
  classification collapse to "unknown" for nearly every real
  transformation and defeat its purpose. Named explicitly as a judgement
  call in §11, not a proven safety property.
- Any `UDF`, regardless of its arguments' own classification → `None`
  ("unknown" — an opaque UDF body could do anything, including calling
  a non-deterministic primitive internally, and this IR has no way to
  know either way).

This flag is attached as the `nonDeterministic: Option[Boolean]`
metadata field on each output in §3's hierarchy (computed as "does any
node along this output's resolved computation classify as
`Some(true)`/`None`, combining conservatively — a single `None` anywhere
makes the column's own flag `None`, a single `Some(true)` with no `None`
makes it `Some(true)`, otherwise `Some(false)`"), and — consistent with
§7/§8's pattern — **never influences any hash**. Two definitions that are
byte-identical except for which non-deterministic function name they
call already differ in their `Function.name` field and are correctly
flagged as changed by the ordinary hash; the allowlist only adds the
"and by the way, this one is non-deterministic" annotation on top, it is
never the thing doing the change-detection.

**Named limitation:** this classification is only as good as the
hand-maintained allowlist; it will not catch a non-deterministic
built-in this design's authors didn't think to list, and (as with §7)
would ideally be replaced by reading a real `deterministic` flag off the
model directly. That would require `ir.Function`/`ir.UDF` gaining an
optional field populated from Catalyst's own flag — an IR change, and
therefore out of this document's scope — but the canonicalizer's
tri-state design is written so that, if such a field appears later, it
is a strict improvement in the same slot (metadata only, never hash
input) with no restructuring needed.

---

## 10. Hashing and versioning recommendation

**Algorithm:** SHA-256. Widely available in every runtime without an
extra dependency, collision-resistant well beyond any practical need
here, and fast enough that hashing even a large canonicalized plan is
negligible next to the Spark job it describes. The brief is correct that
the algorithm choice is the least important decision in this design; the
canonical bytes fed into it are what matters, and every section above is
about getting those bytes right.

**Input encoding.** Every `CanonicalNode` is encoded as
`TAG ++ LEN ++ PAYLOAD`:

- `TAG`: the node's registered tag id (a single byte or short integer
  from the version's tag table — see §2.1).
- `LEN`: a varint byte length of `PAYLOAD`.
- `PAYLOAD`: for a `CTag`, the concatenation of each field's own full
  `TAG ++ LEN ++ PAYLOAD` encoding, in the field order §2's tables
  specify; for a `CLeaf`, the literal's own encoded bytes from §5.

This length-prefixed scheme is the reason canonicalization never risks
the classic "concatenation collision" bug (`"a" ++ "bc"` producing the
same bytes as `"ab" ++ "c"`): every field's length is explicit, so no
two different trees can ever encode to the same byte string by
coincidence of where one field's text happened to end and the next
began.

**What is actually hashed: each node from its children's hashes (version 4).**
Hashing the encoding above in one piece costs as much as the canonical tree
drawn out in full, and that tree can be exponential in the plan's size: a plan
may share a node between parents (`ir.Plan`'s doc: Beam's branches that rejoin,
Spark's resolved checkpoints), and a column's resolved definition (§3's
`expression`) inlines every column it refers to, so `v = v + v` repeated `k`
times is `2^k` copies of the bottom definition even in a plain tree. So since
version 4 the fingerprint is a Merkle hash (`Digests`, `Fingerprint.scala`):

- a leaf's hash is `SHA-256(0x01 ++ varint(len) ++ bytes)`;
- a tag's hash is `SHA-256(0x00 ++ varint(len(name)) ++ name ++ varint(fieldCount) ++ hash(field1) ++ ... ++ hash(fieldN))`,
  each field's 32-byte hash in field order.

Each `CanonicalNode` object is hashed once and its hash remembered, and the
canonicalizer makes one `CanonicalNode` object per plan or expression object
(`Canonicalizer.Canon`, `IdentityMemo` in `ir`), so a fingerprint costs the
plan's distinct nodes. The rule keeps everything this section asks of the
encoding: a node's hash still depends on its kind, its tag, the number and order
of its fields and each field's content, and an equal copy of a node hashes the
same as the node itself, so sharing never changes a fingerprint (a plan with a
shared node fingerprints exactly as the same plan with that node copied;
`SharedNodesSpec` holds both, and the bytes hashed, by hand).
`Encoding.encode`/`decode` remain as the readable form of a canonical tree and
for the round-trip property tests.

**Fingerprint shape:**

```scala
case class Fingerprint(version: Int, algorithm: String, value: String)
// value: lowercase hex SHA-256 digest, e.g.
// Fingerprint(version = 5, algorithm = "SHA-256", value = "4f2a...c9")
```

**Versioning.** A single monotonically increasing integer,
`fingerprint_version`, bumped on **any** change that could change output
bytes for some input: a new/renamed/reordered tag, a changed field-order
rule, a changed literal or type encoding, a changed alias-substitution
algorithm, a change to an adapter's translation that moves a fingerprint of an unchanged job (held for Spark by the
lineage cross-check's fingerprint baseline, §15), a change to the non-deterministic-function allowlist (even
though it never changes hash bytes today, per §9 — bump it anyway,
since the *contents* a consumer should trust to mean "computed under
ruleset N" includes the metadata rules, not only the hash rules), or a
change to the hash algorithm itself. This is deliberately coarse and
conservative — an integer that changes "too often" costs nothing, while
one that fails to change when it should silently corrupts every future
comparison. Comparing two `TransformationFingerprint`s with different
`version`s is a decision for the (out-of-scope) comparison stage, but
this design's responsibility is making sure that stage always has the
information to detect the mismatch rather than assume comparability —
which is why `version` is part of the fingerprint's own shape, not
carried out-of-band.

**Collision considerations.** SHA-256's collision resistance
(~2^128 for a birthday-bound preimage) is not the practical risk in this
design — a bad canonicalization rule producing the same bytes for two
genuinely different plans is. §12's testing strategy is aimed
overwhelmingly at that risk, not at hash-algorithm cryptanalysis.

**Multiple hashes at different levels.** Yes — §3's hierarchy is the
answer: `overall`, one per `inputs` entry, `expression`/`lineage`/
`combined` per output, plus subtree/operator hashes computed on demand.
All share the same `version`/`algorithm`, since they're all produced by
the same canonicalizer and hasher, just applied to different subtrees.

---

## 11. Key risks and design trade-offs

- **Conservatism produces some false positives, by design.** A pure
  `Join` operand swap on a relationally-commutative `Inner` join, or a
  pure `Arithmetic`/`BooleanExpr` operand reorder, changes the
  fingerprint even though the two plans could be argued equivalent. This
  design accepts that trade-off deliberately (§6, §2.3) rather than
  attempt equivalence detection that could produce a false *negative*
  instead — judged the worse failure mode per the brief's own framing.
- **UDF and unknown-node coverage is honest, not complete.** §7 and §8
  are explicit about exactly what changes these nodes can and cannot
  make visible. A consumer of this fingerprint must not be told (and
  this design does not claim) that an unchanged UDF fingerprint proves
  an unchanged UDF implementation.
- **`engineType` and `description` exclusion is a judgement call, not a
  provable safety property.** Unlike `ColumnRef.id` (provably unstable —
  the IR's own doc says so) or NFC string normalisation (a standard,
  narrowly-scoped transform), the decision to exclude `UDF.engineType`
  and `Unknown*.description` from the hash rests on a prediction that
  they are more translator-noise-prone than signal-bearing. If that
  prediction turns out wrong in practice (e.g. `engineType` proves
  perfectly stable and a real project wants it to gate a fingerprint
  change), that's a one-line, version-bumped change to move a field from
  "metadata" to "hashed" — flagged here so it's a deliberate, visible
  decision if it's ever revisited, not a silent one.
- **Fingerprint determinism is guaranteed only relative to a fixed
  `ir.Plan` value.** This design proves "the same `Plan` always
  canonicalizes to the same bytes." It does *not* prove "two separate
  Spark runs of the syntactically identical job always produce
  byte-identical `ir.Plan` values" — that is `spark-adapter`'s
  translation-determinism concern. Since version 5 it is measured: `FingerprintFidelitySpec` fingerprints the same
  job in two sessions, and the lineage cross-check pins every corpus job's fingerprints run to run (§15). It was
  not complete: a name Spark's analyzer generates carried Spark's JVM-wide expression ids until version 6 (§15.1).
  `UDF.engineType`'s exclusion (above) is
  partly a hedge against exactly this dependency being imperfect.
- **The non-deterministic-function allowlist (§9) is inherently
  incomplete** and will need maintenance as new built-ins are
  discovered; it is metadata-only specifically so an incomplete
  allowlist degrades to "a non-deterministic call isn't flagged as such"
  rather than "a non-deterministic call is missed by the hash too" (it
  never was — the hash doesn't depend on the allowlist at all).
- **The `Literal.value: Any` fallback encoding (§5) is best-effort.**
  Because the IR itself leaves `value` unconstrained, a value of an
  unanticipated runtime type falls back to `toString`-based hashing,
  which loses the length-prefix-based collision safety the rest of the
  design has for recognized types (`toString` output for two different
  objects could theoretically coincide). This is flagged as a real,
  narrow gap rather than silently accepted; tightening `Literal.value`'s
  type in the IR itself would close it, but that's an IR change outside
  this document's scope.
- **Positional alias substitution (§2.3) assumes the IR's existing
  guarantee that a self-join requires distinct scope strings — a real gap
  was found (and fixed) where that assumption used to be false.** This
  design itself adds no new validation for that; it inherits whatever
  guarantee already exists in `ir`/`spark-adapter` for well-formed plans,
  the same way `Lineage`'s own resolution does. That guarantee used to
  fail for one concrete, reproduced case: an unaliased DataFrame-API
  self-join of the same catalog table (`spark.table("t")` on both sides,
  no `.as()` anywhere) — Spark's analyzer wraps both physical `Read`
  occurrences in a `SubqueryAlias` using the table's own name, the
  identical string on both sides, and `SparkPlanAdapter` used to carry
  that collision straight into both `ir.Read.alias` fields, with nothing
  in `ColumnRef.qualifier` left to tell the two occurrences apart (Spark's
  own disambiguation lives entirely in per-session `exprId` values, which
  this design deliberately never hashes — see `ColumnRef`'s own doc);
  `buildScopeInfo` then collapsed both to the same positional id,
  indistinguishable from a legitimate consistent-alias-rename. Confirmed
  concretely reachable via `.toDF(colNames*)` (a positional rename over
  the join's own already-`exprId`-distinct output attributes — Spark's
  `Dataset.join` deduplicates the right side's `exprId`s internally
  specifically to make self-joins usable at all) — no special Spark config
  needed, an ordinary, everyday pattern. (A tempting *broader*-looking
  repro — referencing a specific side's column via a `left(...)`/
  `right(...)` Dataset-column handle in a `.select()` after the join — is
  *not* actually reachable: Spark's own `DetectAmbiguousSelfJoin` rule
  blocks it by default, and confirmed empirically, even with that guard
  turned off Spark's column-object resolution collapses `left("x")` and
  `right("x")` to the identical `exprId` anyway, since those handles were
  captured before the join-triggered deduplication — there is no
  genuinely different query being conflated there, so this is not a
  reachable false negative and isn't what the fix targets.)
  `canonicalizeLineage` (§3's `lineage` layer) resolves
  `ColumnLineage.sources` through the exact same `scope` substitution
  table via `canonicalizeColumnRef`, so this was not an `expression`-layer-
  only gap — the `lineage` and `combined` hierarchy levels for an affected
  output collapsed identically too, for the same reason. **Fixed** by
  `SparkPlanAdapter.computeAliasDisambiguation`: one pass over the whole
  plan (via Catalyst's own `TreeNode.collect`) that groups every
  `SubqueryAlias` occurrence by its default name and, for any name shared
  by more than one occurrence, assigns each a distinct, deterministic
  `"<name>#<index>"` suffix (in encounter order — the same convention
  `buildScopeInfo`'s own `ReadOccurrence` already uses), keyed by each
  occurrence's output attributes' `exprId`s so both `ir.Read.alias` and
  every `ColumnRef.qualifier` referencing it agree. A name with only one
  occurrence (an ordinary read, or an explicitly-aliased self-join with
  two different names) is left completely unchanged, so this is a
  no-op — byte-for-byte identical translation output — for every
  already-correct case. Verified against a real Spark session
  (`SparkPlanAdapterSpec`'s/`ContractEnforcementRuleSpec`'s self-join
  translation tests), including a test asserting the exact
  `"<name>#<index>"` value per occurrence (not merely that the two
  differ), which pins the index arithmetic itself against an off-by-one
  or sign-flip mutation. A whole-file-scoped `sbt stryker --mutate
  "SparkPlanAdapter.scala"` run reported two apparent survivors on this
  method's own boundary check (`countByName(name) > 1` mutated to `>= 1`
  and to `== 1`) — both verified by hand to be false: manually applying
  each mutation and rerunning `SparkPlanAdapterSpec`/
  `ContractEnforcementRuleSpec` failed 2-3 tests each time, confirming
  real test coverage that this particular run's coverage-based test
  selection simply missed (a known limitation of scoping Stryker to one
  file in isolation, not a gap in the tests themselves). Every other
  survivor that run reported sits in pre-existing, untouched code
  elsewhere in this large file (JDBC/HadoopFsRelation/HiveTableRelation/
  StreamingRelation fallback branches, `JoinType` translation, UDF-name
  filtering) — unrelated to this change and out of this fix's scope.

---

## 12. Detailed testing strategy

All tests target the `fingerprint` module directly, over hand-constructed
`ir.Plan`/`ir.Expr` values — the same style `PlanSpec`/`LineageSpec`
already use in `ir`'s own suite, no Spark session required, since
canonicalization never touches Spark.

**1. Determinism.**
- Canonicalize and hash the same hand-built `Plan` (including at least
  one `Join`, one `UDF`, one `UnknownPlan`) 100+ times in the same JVM
  process; assert every `Fingerprint.value` is identical.
- Canonicalize the same `Plan` value built two different ways that
  should be `==`-equal as Scala case classes (e.g. constructed via two
  different helper functions producing structurally identical trees);
  assert identical fingerprints — guards against any accidental reliance
  on object identity rather than structural equality.
- A property-based test (ScalaCheck, already a project dependency per
  `spark-adapter`'s `SparkPlanAdapterFuzzSpec`): a recursive
  `Gen[Plan]`/`Gen[Expr]` generator with a depth bound, generating across
  every node kind including `UnknownPlan`/`UnknownExpression`/`UDF`;
  property: `canonicalize(p) == canonicalize(p)` for the same generated
  `p`, and hashing twice yields the same `Fingerprint`.

**2. Meaningful changes — one test per bullet in requirement 3,** each
structured as: build plan A, derive plan B by changing exactly one
element, assert the relevant fingerprint differs and (where applicable)
an unrelated fingerprint in the same hierarchy does not:
- `amount * 1.20` → `amount * 1.25`: `outputs("value").expression`
  differs; `outputs("value").lineage` does **not** (same source, same
  `Computed` derivation) — asserting this explicitly demonstrates the
  two-hash split (§3) is pulling real weight, not redundant.
- A source column changes (`ColumnReference(ColumnRef("amount"))` →
  `ColumnReference(ColumnRef("quantity"))` in the same position):
  `expression` and `lineage` both differ (`sources` changed).
  changes.
- `SUM(amount)` → `AVG(amount)`: `AggregateCall.function` differs, both
  `expression` and `lineage`'s `aggregations` differ.
- `status = 'ACTIVE'` → `status = 'INACTIVE'`: the `Literal` differs
  (via §5's string encoding), `expression` differs; if this sits in a
  `Filter.condition`, assert `overall` differs while every `outputs`
  entry *unaffected by that filter's presence* stays stable.
- `INNER` → `LEFT OUTER` join: `Join.joinType` differs, `overall` and
  every output on both sides of the join differ (a join type change is
  observable in row multiplicity/nulls for every downstream column).
- A join condition changes (`o.id = c.id` → `o.id = c.customer_id`):
  `overall` differs; assert this specifically alongside the "aliases
  renamed" test below to show the alias-substitution table doesn't
  accidentally mask a real condition change.
- A function changes (`UPPER(name)` → `LOWER(name)`), function arguments
  change (`SUBSTRING(s, 1, 3)` → `SUBSTRING(s, 1, 5)`), a filter's
  comparison operator flips (`>` → `>=`), a `CASE WHEN` branch's
  condition or result changes, a UDF's name or args change (§7's own
  dedicated tests below), an output expression changes, a cast's target
  type changes (`DECIMAL(18,2)` → `DOUBLE`) — one focused test each,
  same pattern.

**3. Locality.** Build a `Project` with at least three `NamedExpr`
outputs; change only the middle one's expression; assert:
- That output's `expression`/`lineage`/`combined` fingerprints all
  differ from before.
- Every other output's `expression`/`lineage`/`combined` fingerprints
  are **byte-identical** to before (not merely "probably unaffected" —
  assert equality directly, per output, in the same test).
- `overall` differs (since the whole-plan fingerprint always reflects
  any change anywhere).

Repeat the same shape once for a plan with a `Join` (change one side's
projection, assert the other side's outputs are unaffected) and once
for `Aggregate` (change one aggregate, assert `groupBy`-derived and
sibling aggregate outputs are unaffected).

**4. Incidental differences do not change fingerprints.**
- Two `Read`/self-join plans identical except for the literal alias
  strings used (`"o1"`/`"o2"` vs. `"a"`/`"b"`), with every downstream
  `ColumnRef.qualifier` updated consistently: assert identical `overall`
  and identical `inputs`/`outputs` fingerprints.
- Two otherwise-identical `ColumnRef`s differing only in `id`
  (`Some(101L)` vs. `Some(202L)`, or `Some(_)` vs. `None`): assert
  identical fingerprints — the direct regression test for the "must not
  depend on Spark exprId values" requirement.
- Two `UDF` nodes identical in `name`/`args` but differing `engineType`
  (`Some("ScalaUDF")` vs. `Some("PythonUDF")`): assert identical
  fingerprints (hash), but differing reported `engineType` metadata in
  the fingerprint hierarchy's surfaced (non-hash) fields.
- Two `UnknownPlan`s identical in `sourceType`/`children` but differing
  `description` text: assert identical fingerprints, differing surfaced
  `description` metadata.
- A negative-zero vs. positive-zero `Double` literal: assert these
  **do** differ (documented exception in §5 — a positive assertion that
  the "no incidental differences" principle stops exactly where §5 says
  it does, not a blanket "all floats normalize").

**5. Unknown nodes.**
- `UnknownPlan`/`UnknownExpression` at the root, mid-tree, and nested
  inside an otherwise-fully-understood expression (e.g. inside one
  branch of a `Conditional`): assert the node's `sourceType` and
  `children` are reachable in the encoded bytes (a targeted structural
  assertion on the `CanonicalNode` tree, not just "the hash differs from
  some baseline") for every position.
- Two plans differing only in `UnknownPlan.sourceType` (same
  `description`, same `children`): assert fingerprints differ.
- An output whose resolved computation passes through an
  `UnknownExpression` nested two levels deep beneath an otherwise-
  understood `Cast`/`Arithmetic`: assert that output's `lineage`
  fingerprint reflects `derivation = Opaque` (i.e., differs from an
  otherwise-identical plan where that node is fully understood), proving
  "opaque wins even nested arbitrarily deep" survives into the
  fingerprint, not just into `Lineage.trace`'s own return value.

**6. UDFs — the four bullets requirement 3/4 name, individually:**
- UDF identity is represented: two plans differing only in `UDF.name`
  produce different `expression` fingerprints for the affected output.
- Dependencies affect the fingerprint: two plans differing only in one
  element of `UDF.args` (a swapped source column) produce different
  `expression` and `lineage` fingerprints.
- Changes to arguments/dependencies are detected: an added/removed `UDF`
  argument changes the fingerprint (covered by the `listField` encoding
  naturally including arity — assert it explicitly, since a length-
  prefixed list encoding must be shown, not assumed, to distinguish
  different arities).
- The design does not over-claim: a test that builds two `UDF` nodes
  with **identical** `name`/`args`/`engineType` (standing in for "same
  declared call site, implementation silently edited") and asserts their
  fingerprints are **equal** — a test that documents the limitation from
  §7 as an executable, intentional assertion, not an accidental gap a
  future contributor might "fix" without realizing it's a deliberate,
  documented property of this design.

**7. Property-based testing.** Beyond determinism (test 1), two more
properties worth encoding as ScalaCheck properties over the `Gen[Plan]`/
`Gen[Expr]` generators:
- **Injectivity-in-practice / no accidental collisions on structural
  change:** for pairs of generated plans that differ in exactly one
  randomly chosen leaf (a small, targeted mutation generator — flip an
  operator, change a literal, swap a `ColumnRef` name), assert the
  fingerprints differ. This is the property-based generalization of
  test 2's individual hand-written cases, and is valuable precisely
  because it can find a field the encoder forgot to include (a common
  real bug class in hand-rolled encoders: a case class field that exists
  but was never wired into the canonicalizer, so two structurally
  different values silently canonicalize the same way).
- **Ordering invariants from §2.4, generalized:** for generated
  `Aggregate`/`Window` nodes, assert `canonicalize(plan-with-groupBy-in-
  order-X) == canonicalize(plan-with-groupBy-permuted)` for every
  permutation of a generated `groupBy`/`partitionBy` list — and the
  *negation* for a generated `Sort.order`/`Window.orderBy`/`Join`-sides/
  `Arithmetic`-operands permutation (assert these are **not** treated as
  equal in general, i.e. that no field in that second group is
  accidentally being sorted).

**8. Golden tests, with structural/behavioural assertions, not
string-snapshot-only.** For each worked example in §13, freeze the
literal `Fingerprint.value` hex strings as regression fixtures — these
catch an accidental, unintended change to the canonicalization/encoding
rules between commits (the same role a golden `PlanPrinter` snapshot
plays for rendering, per `PlanPrinterSpec`'s own precedent). But every
golden test is paired with the corresponding structural/behavioural
assertion from tests 1-7 in the same test (e.g. "the value fingerprint
equals this frozen hex string, **and** differs from the 1.25-literal
variant's frozen hex string, **and** the customer_id fingerprint equals
its own frozen hex string in both variants") — a golden string alone
proves nothing about *why* it changed or didn't; pairing it with the
explicit comparison is what this brief's "not exclusively string
snapshots" instruction is asking for.

---

## 13. Worked examples

### Example A — the brief's own literal-change example

**Input (`ir` values, both variants):**

```scala
val orders = Read(DatasetRef("raw.orders"))
def plan(rate: BigDecimal) = Write(
  DatasetRef("gold.customer_values"),
  Project(orders, List(
    NamedExpr("customer_id", ColumnReference(ColumnRef("customer_id", Some("raw.orders")))),
    NamedExpr("value", Arithmetic("*", List(
      ColumnReference(ColumnRef("amount", Some("raw.orders"))),
      Literal(rate, "decimal")
    )))
  ))
)
val before = plan(BigDecimal("1.20"))
val after  = plan(BigDecimal("1.25"))
```

**Canonical representation (human-readable view; §10 shows the actual
length-prefixed byte encoding this maps to) — `before`'s `value` output:**

```
Arithmetic(*,
  ColumnReference(ColumnRef(amount, src0)),
  Literal(decimal:120/scale2, decimal))
```

(`raw.orders` is the sole `Read`, so it gets scope id `src0`; the decimal
is shown as `unscaledValue/scale` per §5, not as display text.)

`after` differs only in the `Literal` leaf: `decimal:125/scale2`.

**Resulting fingerprint hierarchy (illustrative hex, not real digests):**

| | `before` | `after` |
|---|---|---|
| `overall` | `f1a2...` | `9c3d...` (differs) |
| `inputs("raw.orders#0")` | `77bb...` | `77bb...` (**identical** — the source table itself didn't change) |
| `outputs("customer_id").expression` | `55ee...` | `55ee...` (**identical**) |
| `outputs("customer_id").lineage` | `de01...` | `de01...` (**identical**) |
| `outputs("value").expression` | `a001...` | `b902...` (differs) |
| `outputs("value").lineage` | `c777...` | `c777...` (**identical** — same source `{raw.orders.amount}`, same `Computed` derivation) |
| `outputs("value").combined` | `2f4e...` | `9a11...` (differs) |

This is exactly the report shape the brief asks for: `value`'s
`combined` fingerprint flags `CHANGED`, `customer_id`'s stays
`UNCHANGED`, and `value.lineage` staying identical alongside
`value.expression` changing is itself informative — the column's
*shape of dependency* (which columns, what kind of derivation) didn't
change, only the specific arithmetic performed on it did.

### Example B — self-join alias invariance and stable source identity

**Input, variant 1** (a self-join comparing each order against the
customer's most recent prior order, aliased `o1`/`o2`):

```scala
val o1 = Read(DatasetRef("raw.orders"), Some("o1"))
val o2 = Read(DatasetRef("raw.orders"), Some("o2"))
val cust = Read(DatasetRef("raw.customers"))
val joined = Join(
  Join(o1, o2, JoinType.Inner, Some(Comparison("=",
    ColumnReference(ColumnRef("customer_id", Some("o1"))),
    ColumnReference(ColumnRef("customer_id", Some("o2")))))),
  cust, JoinType.Inner, Some(Comparison("=",
    ColumnReference(ColumnRef("customer_id", Some("o1"))),
    ColumnReference(ColumnRef("id", Some("raw.customers"))))))
```

**Variant 2**: identical structure, `o1`/`o2` renamed to `a`/`b`
everywhere (including inside both `Comparison` conditions).

**Scope table (§2.3), variant 1:** pre-order traversal encounters
`Read("raw.orders", Some("o1"))` first → `src0`; `Read("raw.orders",
Some("o2"))` second → `src1`; `Read("raw.customers")` third → `src2`.
Variant 2 encounters the same three `Read`s in the same order (renaming
an alias doesn't change traversal order), producing the identical table
shape, just keyed by different raw strings (`"a""→"src0"`,
`"b"→"src1"`) that map to the same positional ids.

**Canonical form of the inner join's condition, both variants (identical):**

```
Comparison(=,
  ColumnReference(ColumnRef(customer_id, src0)),
  ColumnReference(ColumnRef(customer_id, src1)))
```

**Result:** `overall` (and every input/output fingerprint) is
**identical** between variant 1 and variant 2 — the "different aliases
with equivalent meaning" case the brief names explicitly. Meanwhile,
`inputs` is keyed `{"raw.orders#0": ..., "raw.orders#1": ..., "raw.customers#0": ...}`
in both variants — `raw.orders.id`-style collapsing across the two
self-join occurrences never happens, because each retains its own
positional key and its own resolved `ColumnRef.qualifier` (`src0` vs.
`src1`) throughout every downstream expression, exactly satisfying
requirement 6's `orders.id`/`customers.id` example (here, the
self-join variant of the same hazard).

A **variant 3**, differing only in swapping which physical `Read` is
`o1` vs. `o2` (i.e., literally swapping the two `Read(DatasetRef(
"raw.orders"), ...)` values at the tree positions currently held by
`o1`/`o2`, without touching the condition's `Comparison`), changes
traversal-encounter order and therefore **does** produce a different
`overall` fingerprint from variants 1/2 — the accepted conservatism from
§2.3/§11: this happens to be a relationally-meaningless swap for this
particular self-join, but this design does not attempt to prove that in
general, and flags it as a fingerprint difference rather than silently
declaring it equivalent.

### Example C — UDF and unknown-node conservatism

**Input:**

```scala
val plan = Write(DatasetRef("gold.scored_events"),
  Project(Read(DatasetRef("raw.events")), List(
    NamedExpr("event_id", ColumnReference(ColumnRef("event_id", Some("raw.events")))),
    NamedExpr("risk_score", UDF(
      Some("score_risk"),
      List(ColumnReference(ColumnRef("amount", Some("raw.events"))),
           ColumnReference(ColumnRef("country", Some("raw.events")))),
      Some("PythonUDF"))))))
```

**Canonical form of `risk_score`'s expression:**

```
UDF(Some(score_risk), [
  ColumnReference(ColumnRef(amount, src0)),
  ColumnReference(ColumnRef(country, src0))
])
```

(`engineType = Some("PythonUDF")` is recorded as surfaced metadata on
this node, per §7 — not part of the bytes above.)

**Lineage layer:** `Lineage.trace` reports
`ColumnLineage(risk_score, Set(raw.events.amount, raw.events.country), Opaque, Set())`
(after applying the same `src0` substitution to the reported sources for
consistency with the expression layer) — canonicalized as a sorted-by-
bytes `Set` per §2.4, tagged with `Opaque`.

**Three follow-up variants, each demonstrating a specific claim from §7:**

- **Rename the UDF** (`Some("score_risk")` → `Some("score_risk_v2")`,
  same args): `outputs("risk_score").expression` differs (name is
  hashed); `.lineage` is **unchanged** (`sources`/`derivation` didn't
  move — the UDF is still opaque, over the same two columns). Shows the
  two layers disagreeing usefully: something about this column changed,
  but not its dependency shape.
- **Swap an argument** (`country` → `country_code`, a different column):
  both `.expression` and `.lineage` differ (`sources` set changed).
- **Change only `engineType`** (`Some("PythonUDF")` → `Some("ScalaUDF")`,
  name/args identical): **both** `.expression` and `.lineage`
  fingerprints are unchanged — the documented, deliberate exclusion from
  §7, verified here as a worked case rather than only asserted in prose.
- **Edit the UDF's actual implementation with no change to the IR at
  all** (not representable as an IR diff, since the IR carries none of
  that information): by construction, **every** fingerprint in the
  hierarchy is identical to the original. This is the concrete
  illustration of §7's named limitation: this design correctly reports
  "no detectable change" here, because none of the information the
  brief allows this stage to use (name, args, dependencies) changed —
  and it does not claim otherwise.

If `score_risk`'s call had instead not been resolvable at all (e.g. a
translator encountering a construct with no IR equivalent), the same
plan with `UDF(...)` replaced by
`UnknownExpression("unrecognized Python UDF wrapper", "PythonUDFWrapper", List(ColumnReference(...), ColumnReference(...)))`
would canonicalize its `sourceType` and `children` exactly as in Example
C's `UDF` case (the two node kinds are structurally parallel by design,
per §8), with `description` similarly excluded from the hash — the same
worked numbers apply with `"UnknownExpression"` in place of `"UDF"` as
the tag.

---

## 14. Integration: surfacing fingerprints in the Spark contract extension

This section specifies how a computed `TransformationFingerprint` (§3)
reaches the two places a user of the verification engine already looks —
the exception text a rejected write raises, and whatever
`NotificationSink` a deployment has configured — grounded in
`spark-adapter`'s real `ContractEnforcementRule.scala`,
`StructuralVerifier.scala`, and `notification/NotificationEvent.scala` as
they exist today, the same way every other section of this document is
grounded in `ir`.

### 14.1 Enablement — one new opt-in flag, no new toggle for publishing

`VerificationOptions` already carries two opt-in toggles
(`rejectUndeclaredInputs`, `rejectUndeclaredFields`), documented as "off
by default, matching how most contract/schema tooling treats an unlisted
extra column: permitted unless a caller opts into strict mode." This
design adds a third, following the same convention:

```scala
case class VerificationOptions(
  rejectUndeclaredInputs: Boolean = false,
  rejectUndeclaredFields: Boolean = false,
  computeFingerprint: Boolean = false
)
```

Off by default, for the same reason the existing two are: canonicalizing
and hashing a whole plan on every check is real, non-trivial additional
work this design should not impose on every existing caller the moment
it ships. A caller opts in explicitly by constructing
`VerificationOptions(computeFingerprint = true)`.

There is deliberately **no separate "publishing enabled" flag.**
"Publish if enabled" (the user-facing ask this section answers) is
already exactly what `ContractEnforcementRule.publishValidation`
does today — `sink.foreach { s => s.publish(...) }`, a no-op unless a
`NotificationSink` was supplied to `forContract`. Once a fingerprint is
computed at all (`computeFingerprint = true`), it rides along
unconditionally on whichever of the two existing channels below are
already active; there is nothing to separately "enable" for publishing
that isn't already governed by "is a sink configured."

### 14.2 Where the fingerprint is computed, and where it deliberately isn't

`verifyOrThrow`'s `ir.Write` branch already produces `translated.plan`
(via `SparkPlanAdapter.translate(plan)`) before calling
`StructuralVerifier.verify`. This is the one place a real, complete
`ir.Plan` for the write being checked already exists — fingerprinting
reuses it directly, computing `TransformationFingerprinter.fingerprint
(translated.plan, mutation)` immediately alongside `StructuralVerifier.
verify`'s own call, only when `options.computeFingerprint` is true. No
second Spark-plan translation, and no fingerprinting of anything
`SparkPlanAdapter` hasn't already turned into IR.

**A checkpoint boundary is resolved where it can be, and disclosed where it can't, at this same
call site.** `docs/SPARK_ADAPTER.md`'s "`CheckpointRegistry`: seeing through a checkpoint" section
describes how `ContractEnforcementRule` replaces each `.checkpoint()` boundary (`LogicalRDD`) in the
Catalyst plan with the plan it was made from — recorded synchronously, at the moment the pre-checkpoint
Dataset was created, and matched by attribute id — *before* `SparkPlanAdapter.translate` runs. So
`translated.plan` is structurally the plan the job would have had with no checkpoint at all, and the
fingerprint computed from it is **identical to the un-checkpointed job's** — a checkpoint stops being
something the fingerprint has to caveat. That includes a self-join of a checkpointed Dataset: the
copy Spark makes of the checkpoint (fresh attribute ids, same `rdd`) is resolved to a renewed copy of its
origin with fresh ids, so the plan matches the un-checkpointed self-join's structure — and since
`ColumnRef.id` is never hashed (§8), fingerprints match run to run. (Node-level correlation through the checkpoint's RDD, which an
earlier iteration of this design concluded was infeasible, was never needed: the output attribute ids
Spark preserves across `.checkpoint()` are the key.)

What still cannot be resolved stays an opaque `ir.UnknownPlan` that canonicalizes exactly per §8 (its
`description` excluded from the hash), so the fingerprint remains **fully stable and deterministic for
the plan shape actually visible to it**, but cannot reflect whatever real transformation happened
upstream of that boundary: a checkpoint whose creation the rule never observed, an origin evicted from
the bounded registry, or an ambiguous origin (see that section for the full list). A resolution that had
to pick the most recent of several same-source plans sharing the boundary's output columns is used but
flagged. Rather than leave either undiscovered until a fingerprint is compared with different
expectations than it can meet, `ContractEnforcementRule` logs a WARN — naming any unresolved
`UnknownPlan.sourceType`(s) and any such assumed resolution — whenever `computeFingerprint` produces a
fingerprint that crossed one.

`mutation` here is not a second, independent extraction: this same branch
already calls `RowMutationSupport.classify(plan)` once, to feed
`RuleVerifier.verify`'s DML rule checks (`merge_condition`,
`forbid_unconditional_delete`, ...) — the classification result is
computed exactly once and reused for both purposes, so `ruleViolations`
and the fingerprint can never see a different view of the same MERGE/
UPDATE/DELETE. Only `RowMutationSupport.Classification.Extracted`'s own
`RowMutation` value is ever passed through; `Unverifiable` (recognized as
DML of some kind, but this module couldn't extract everything a rule of
that kind needs) and `None` (not row-level DML at all) both mean "no
`RowMutation` to fold in" for fingerprinting purposes — the fingerprint in
that case is exactly what it would have been before `RowMutation` support
existed, not a silently-degraded one.

The state-changing-CALL branch and the invalid-contract branch
(`requireValidContract`) do **not** get a computed fingerprint, even with
the flag on. Both already fall back to a synthetic `describedPlan =
UnknownPlan(...)` stand-in purely so `explain()` has something to render
(see `verifyOrThrow`'s and `requireValidContract`'s own code) — it is not
a real transformation plan, just a placeholder description. Fingerprinting
it would canonicalize to "one `UnknownPlan` node holding a human-authored
message string, with `description` itself excluded from the hash per
§8" — a fingerprint that is technically well-defined but carries no real
information, since there is no `ir.Plan` behind it to begin with. Rather
than manufacture a misleadingly-present-looking `Some(fingerprint)` for a
case with nothing genuine to fingerprint, `VerificationResult.fingerprints`
(§14.3) stays `None` here, honestly reflecting "not applicable to this
kind of check" — the same "unknowns must stay visible, never invented"
discipline the rest of this document applies to the model itself, applied
here to what counts as a fingerprintable transformation at all.

### 14.3 Carrying the fingerprint on `VerificationResult`

`VerificationResult(status, contract, violations)` gains one new,
appended, defaulted field:

```scala
case class VerificationResult(
  status: String,
  contract: String,
  violations: List[Violation],
  fingerprints: Option[TransformationFingerprint] = None
)
```

populated exactly once, in `verifyOrThrow`'s `ir.Write` branch, from the
computation in §14.2, and left `None` everywhere else (`computeFingerprint
= false`, or either of the branches in §14.2 that have no real plan).
Both `explain()` (§14.4) and `publishValidation` (§14.5) read this one
field rather than each recomputing or independently deciding whether to
fingerprint — a single source of truth for "was this fingerprinted, and
with what," so the printed message and the published event can never
disagree about the value.

This is the same reasoning `ContractViolationException`'s own doc already
states about `result` generally: a caller inspecting `result` directly
(not just reading `getMessage`) gets full, structured access to
`fingerprints`, the same way it already gets full, structured access to
`violations` rather than only their rendered text.

### 14.4 The human-readable validation message

`explain()` builds `ContractViolationException`'s message deterministically
from `result.violations` and the plan's own rendering (see its own doc:
"the same violation always produces the same message, byte for byte").
A fingerprint section is appended on the same deterministic basis,
**only when `result.fingerprints` is `Some`**, after the existing
"How to correct it" section:

```
Fingerprints (v5, SHA-256):
  overall: 9c3d1a...
  logic: 4e07b2...
  outputs:
    customer_id: 55ee0f... (unchanged shape n/a — no prior fingerprint available here)
    value:       9a11b2...
```

Two things are deliberately restrained here, both to keep the exception
text readable rather than dumping the entire hierarchy:

- Only each output's **`combined`** hash (§3) is printed, not its
  separate `expression`/`lineage` components — those remain available on
  `result.fingerprints` for any caller that wants them, unprinted here.
- `explain()` never attempts to say "changed" or "unchanged" for any
  fingerprint — this document's own architecture diagram places
  "compare with previous fingerprint" as a later, out-of-scope stage
  (§ "Scope"/"Non-goals"). `explain()` only ever prints the current
  check's own fingerprint values, exactly as it only ever prints the
  current check's own violations — it has no access to, and this
  section does not give it, any prior fingerprint to diff against.

This section is appended only to `explain()`'s output, i.e. it appears in
`ContractViolationException.getMessage` for a **failed** check. A
passing check never raises an exception at all today, so there is no
analogous "print" for a PASS — `result.fingerprints` remains available
to a caller inspecting a passing `VerificationResult` directly (e.g. from
`verifyOrThrow`'s callers, or a future harness surfacing it in a report),
the same as any other field on that already-returned value; this document
does not add a new printed side channel for the PASS case, since none
exists today for anything else `VerificationResult` carries.

### 14.5 Publishing through the existing `NotificationSink` mechanism

`ContractValidationEvent` gains one new, appended, defaulted field,
following the exact precedent `runId` already set on this same
case class:

```scala
case class ContractValidationEvent(
  contract: String,
  status: String,
  violations: List[Violation],
  timestamp: Long,
  metadata: Map[String, Any],
  runId: Option[String] = None,
  fingerprints: Option[TransformationFingerprint] = None
) extends NotificationEvent { val eventType: String = "CONTRACT_VALIDATION" }
```

`publishValidation` passes `result.fingerprints` straight through
unchanged:

```scala
ContractValidationEvent(
  contract = result.contract,
  status = result.status,
  violations = result.violations,
  timestamp = System.currentTimeMillis(),
  metadata = contract.extensions,
  runId = runId,
  fingerprints = result.fingerprints
)
```

exactly the "publish if enabled" the user-facing ask names: `sink` being
configured is the existing, only gate (§14.1), and — following
`publishValidation`'s existing behaviour — this reaches a subscriber for
**every** check, PASS or FAIL, not only failures, since a PASS's
fingerprint (the shape of an unchanged, passing transformation) is
exactly the baseline a future comparison stage would need, and
`publishValidation` already publishes both today for that reason.

**`NotificationJson`.** `TransformationFingerprint`/`Fingerprint`/
`OutputFingerprint` (§3, §10) each gain a `toMap: Map[String, Any]`
method, following the exact precedent `Violation.toMap` already
establishes for crossing this same JSON boundary. `NotificationJson.fields`'s
`ContractValidationEvent` case gains exactly one new line —
`"fingerprints" -> e.fingerprints.map(_.toMap)` — since `anyToJson`
already recurses through `Map`/`Iterable`/`Option`/`String`/`Number`
generically (see its own doc) and needs no changes at all to render
whatever shape `toMap` produces. `invaract-notification-kafka`'s
`KafkaNotificationSink`, and any other custom sink, gets this for free
the same way it already gets `violations`, `runId`, and every
other field for free — no per-sink change required.

### 14.6 Binary compatibility

Both changes in this section — a new field on `VerificationOptions`, and
a new field on `ContractValidationEvent` — are real, deliberate MiMa
breaks under CLAUDE.md's "API Compatibility Requirement," in exactly the
same way `ContractValidationEvent.runId` and every one of
`WriteEvent`'s later-appended `Option[...] = None` fields already were:
appending a defaulted field to an existing case class changes its
constructor's arity. This document's recommendation, consistent with
that established precedent, is not to contort the API to avoid the break
(e.g. a parallel overload class), but to take it as a normal, expected,
documented break when implemented — the exact `mimaBinaryIssueFilters`
entries `sbt mimaReportBinaryIssues` reports against a real
`publishLocal` of the pre-change module, added with a comment pointing
back to this section, per CLAUDE.md's "the break is deliberate" path.

### 14.7 Testing consequences

Two additions to §12's testing strategy follow directly from this
section, both belonging to `spark-adapter`'s own test suite (not the new
`fingerprint` module's) since they test integration, not
canonicalization:

- `computeFingerprint = false` (the default): `verifyOrThrow` produces a
  `VerificationResult` with `fingerprints = None`, and `explain()`'s
  output contains no `Fingerprints` section at all — a direct regression
  test that this feature is genuinely opt-in, not merely defaulted-quiet.
- `computeFingerprint = true`: a `ContractValidationEvent` published to a
  test double `NotificationSink` (the existing pattern
  `ContractEnforcementRuleSpec`-style tests already use for the sink
  overload) carries a non-`None` `fingerprints` field whose `overall`
  value matches `TransformationFingerprinter.fingerprint` computed
  directly and independently over the same hand-built `ir.Plan` — proving
  `ContractEnforcementRule` doesn't merely attach *some* fingerprint, but
  the correct one for the plan it just checked.

## 15. Hardening review (fingerprint version 5)

A review of the fingerprint as a principal data engineer would use it - to tell, from one run of a Spark job to the
next, whether the job's logic changed - measured on real Spark 3.5.9 jobs, not argued. Every pair below is two jobs
that differ in one thing; `FingerprintFidelitySpec` (spark-adapter) holds each one.

**What already held.** The fingerprint was stable where it has to be: the same job in two sessions (different
expression ids), in two separate JVMs, a CTE query, `rand()`/`uuid()`/`current_timestamp()`, and every literal kind
Spark produces (map, array, struct, binary, decimal, date, timestamp, interval) hashed identically run to run.

**What it missed.** These changes moved neither a column's fingerprint nor `overall`, so a job could change its
results with every fingerprint unchanged:

| The change | Why it was invisible | Fixed by |
|---|---|---|
| `cast` vs `try_cast` (an error vs a null on a bad value) | the translation kept a cast's target type only | a TRY cast is `TRY_CAST(CAST(...))` |
| a cast to `decimal(18,2)` vs `decimal(10,4)`, `array<int>` vs `array<string>` | every decimal translated as `decimal`, every array as `array` | a cast keeps its full type (`DataType.catalogString`); only `PlanPrinter` and this module read it |
| a window frame (`ROWS BETWEEN 1 PRECEDING ...` vs `2 PRECEDING`, `ROWS` vs `RANGE`) | `ir.Window` has no frame, and the translation dropped it | the frame is kept as the window function's parameter |
| `first`/`last`/`lag`/`lead`/`nth_value`/`any_value` ignoring nulls or not; `from_json`/`from_csv`'s schema and options; a `LIKE`'s escape; `approx_count_distinct`'s accuracy; a time window's durations | a function was translated as its name and child expressions; anything else it is written with was dropped | `ExpressionParameters`: the parameters a job writes are kept (a function's as `parameter` literals, an aggregate's in its name) |
| `sample(0.5)` vs no sample, vs `sample(0.9)`, with or without replacement | a sample was translated as nothing at all (lineage passes through it) | a `Filter` (or, with replacement, a `Generate` of no columns) by `SAMPLE(lower, upper)`; its seed, drawn at random per run, is not kept |

These moved `overall` but not the column whose values they decide:

| The change | Fixed by |
|---|---|
| a window's `ORDER BY` (`row_number()` ascending vs descending) or `PARTITION BY` | a window column's resolved expression carries its partitioning (a set) and ordering (a sequence) |
| an aggregate's `GROUP BY` keys (`sum(qty)` by `name` vs by `id`) | an aggregate column's resolved expression carries its grouping keys (a set) |
| a union's second branch; the right side of a join whose two sides both have the column; a computation beneath a `ROLLUP` | the per-column resolution follows `ir.Lineage`'s rule (it had kept its own older copy): a union's and an expansion's every candidate, by position; the side of a join a column is from; names matched ignoring case |

**What a fingerprint is now held to.**

- `ExpressionParametersSpec` sweeps every function Spark registers and fails on a parameter neither kept nor left out
  with a reason, so one a new Spark version adds is decided, not silently dropped. Left out: the session's
  configuration (time zone, ANSI mode, legacy flags), Spark's internal bookkeeping (aggregation buffer offsets, the
  optimizer's pruned schema), and seeds drawn at random per run.
- The lineage cross-check pins every corpus job's fingerprints (`fingerprint-baseline.txt`: `logic` and each output
  column's `combined`, none of which names a dataset, so they are the same on every run and machine). A change to how
  Spark is translated that moves one fails CI unless `FingerprintHasher.CurrentVersion` is bumped; `CROSSCHECK_UPDATE`
  refuses to rewrite a moved value under the same version. So two fingerprints with the same version were computed by
  the same rules, the translation included - the policy this replaces ("compare fingerprints taken by the same release
  of Invaract", since a translation change moved fingerprints under an unchanged version) could not be checked by the
  person comparing them.
- That holds across Spark releases too: CI's `fingerprint-spark-matrix` runs the corpus on every Spark version
  spark-adapter is tested against (3.5.6, 3.5.7, 3.5.9, 3.5.10; the primary one in `lineage-crosscheck`), with `CROSSCHECK_ONLY=fingerprints` (what openlineage-spark and
  Spline report on each release is no part of it), and holds every job's fingerprints to the same baseline. Measured on
  all three: every corpus job's fingerprints identical. A Spark upgrade whose plans translate differently fails there,
  rather than telling everyone comparing a job's fingerprints across the upgrade that its logic changed. The PySpark
  corpus is pinned the same way (`fingerprint-baseline-pyspark.txt`, `PySparkCrossCheckSpec`): Python and pandas UDFs,
  `mapInPandas`, `applyInPandas` and pandas-on-Spark plans.
- `logic` (§3) is the fingerprint without the datasets: the same code against a development and a production
  environment, or a daily partition's path, has the same `logic` and a different `overall`.
- `GoldenFingerprintSpec` pins the exact hashes of one plan with every kind of node and expression, and of a window
  column's resolved expression, so a change to a tag, a marker or a field's order is a version change too. Scoped
  Stryker4s on `Canonicalizer`, `TransformationFingerprint` and `Fingerprint` scores 98.46%. Two mutants survive, both
  left on purpose: `namesAnother`'s `exists` turned to `forall` decides only an unqualified reference, for which either
  answer takes both sides of a join (equivalent); and the `NoExpression` tag's name, used only for a column `ir.Lineage`
  traces and the resolution does not, which no plan the translation produces has.

**What it deliberately does not see.**

- **The session's configuration.** ANSI mode, the session time zone and Spark's legacy flags change what some
  expressions return; the fingerprint describes the job's code, and the same code under another configuration
  fingerprints the same. A fingerprint of the configuration that changes results would be a separate, additive level.
- **A UDF's body** (§7) - in these levels. The code level (section 18) adds it: `code` is `logic` with each function's
  code identity folded in.
- **Which rows there are, in a column's own fingerprint.** A filter, a join's type, a sample or a de-duplication
  decides which rows a column's values are in, not how each value is computed: `overall` and `logic` move, the column's
  `combined` does not. A consumer asking "did this column's values change" compares `logic` too.

### 15.1 Version 6: names Spark's analyzer generates

Adding DataHub's Spark agent to the lineage cross-check (docs/OPENLINEAGE.md, section 11) moved the `having` job's
`logic` fingerprint with nothing about the job changed. The cause was in the translation: for an aggregate that
`HAVING` or `ORDER BY` uses but the query does not select, Spark's analyzer adds an alias named by the expression's
`toString`, `max(status#431) AS max(status#431)`, and the filter or sort refers to that name. `#431` is the column's
expression id, which Spark numbers from one counter for the whole JVM, and column names are hashed (§2), so the same
query fingerprinted differently whenever other queries had been analyzed before it in the same JVM. The corpus held
it only because it ran its jobs in a fixed order; the DataHub listener analyzes plans of its own and shifted the
counter. A real driver that runs several queries before the one checked would have seen the same.

spark-adapter now names each alias the analyzer generates without the ids (`GeneratedAliasNames`): `max(status)`,
and, when two of one plan would read alike (two `status` columns of a join), `max(status)#0` and `max(status)#1` in
the order the plan has them. An alias is the analyzer's when every id in its name is the id of a column its own
expression reads, which a name a job chose never is. `FingerprintFidelitySpec` holds a `HAVING`, an `ORDER BY` and a
CTE query (used once and twice) to the same fingerprint after other queries ran; `GeneratedAliasNamesSpec` holds the
naming rule. Only a job with such an alias fingerprints differently under version 6; nothing else about how a plan
is canonicalised or hashed changed, and no lineage changed (the alias is never an output column).

### 15.2 Version 7: the same names, in a query that reads a table twice

Running every TPC-DS and TPC-H query (`BenchmarkQueriesSpec`, docs/SPARK_ADAPTER.md) on Spark 3.5 and 4.1 showed names version 6
missed: TPC-H's query 18, whose subquery has `HAVING sum(l_quantity) > 300` over a table the query reads again outside it. The
analyzer names the alias, `sum(l_quantity#116)`, and then gives the subquery's columns new ids, because two reads of one table may not
share them: `sum(l_quantity#187) AS sum(l_quantity#116)`. The id in the name was no longer one the alias reads, so it was kept, and
moved with whatever else the JVM had analyzed. An alias whose name is its expression's text, ids aside, is now the analyzer's too
(`GeneratedAliasNames`). Only a job with such an alias fingerprints differently under version 7. Spark 4 writes no ids in these names.

Spark 4.1's fingerprints are Spark 3.5's for all but the queries `BenchmarkQueriesSpec` and `Corpus.fingerprintsOnSpark4` list, each
with why. The commonest reason: where a query uses a `WITH` table twice, Spark 4 gives the columns of each copy ids of their own, and
Spark 3.5 leaves the two copies some in common, so a subquery's alias inside it is one name on 3.5 (`foo#1`) and two on 4.1.

---

## 16. Performance

What `computeFingerprint` costs a job, measured (`FingerprintPerformanceSpec` in spark-adapter, run with
`INVARACT_MEASURE_PERFORMANCE=true`): real Spark 3.5.9 writes, each write's plan checked by the rule `forContract`
returns, with fingerprinting off and on. Medians of nine runs after three warm-ups, `local[1]`, Java 21, a 4-core cloud
container. The fingerprint is computed on the job's thread, before the write, as part of the check; "Spark's write" is
the same write with no check installed (analysis, optimization, planning, and writing four rows), for scale.

| Job | Output columns | Spark's write (ms) | Check, off (ms) | Check, on (ms) | Fingerprint (ms) | Event, off (bytes) | Event, on (bytes) | Event as JSON (ms) |
|---|---|---|---|---|---|---|---|---|
| filter, join, aggregate | 5 | 345 | 1.2 | 4.0 | 1.6 | 723 | 3,506 | 0.6 |
| join and project | 100 | 297 | 1.5 | 12.0 | 9.1 | 716 | 43,964 | 3.5 |
| join and project | 1,000 | 1,281 | 4.1 | 124.6 | 121.9 | 717 | 428,267 | 19.6 |
| 200 chained `withColumn` | 4 | 238 | 3.9 | 17.8 | 7.6 | 710 | 2,886 | 0.1 |
| `v = v + v`, 22 times | 1 | 91 | 0.5 | 1.2 | 0.4 | 715 | 1,621 | 0.1 |
| union of 50 branches | 2 | 2,152 | 1.6 | 4.9 | 2.8 | 704 | 10,449 | 0.4 |
| star join of 20 tables | 21 | 621 | 1.7 | 7.3 | 4.5 | 706 | 13,635 | 0.8 |

On Spark 4.1.4 it costs the same. Both measured on one machine, one after the other, on 2026-12-28 (check with fingerprinting on, in ms, 3.5.9
then 4.1.4): 5.4 and 4.3 for the first job, 25.8 and 17.3 at a hundred columns, 199 and 154 at a thousand, 22.5 and 16.3 for the 200
steps, 8.2 and 6.9 for the union, 5.9 and 4.5 for the star join.

**What it costs.** About 1% of Spark's own time for the write on an ordinary job (a few milliseconds), 3% at a hundred
output columns, 10% at a thousand: the cost is linear in the plan, about 0.12 ms an output column, and most of it is now
SHA-256 itself. A self-referencing chain (`v = v + v`, which inlined as a tree would be `2^22` copies) costs nothing
extra: each node is hashed once (§10). The validation event grows by about 430 bytes an output column (each column's
`expression`, `lineage` and `combined` fingerprints); a sink that writes it (file, HTTP) spends 20 ms on JSON for a
thousand columns. The OpenLineage facet (docs/OPENLINEAGE.md) carries only `overall`, `logic` and the version, whatever
the width.

**What measuring it found, and fixed.** The first measurement put a thousand columns at 464 ms of fingerprint (522 ms of
check). Profiling the real plan showed three costs that grew with the square of the width, none in hashing itself:

- every walk's `traverseT` (fingerprint's `Canonicalizer`, ir's `Lineage` and `PropertyAnalysis`) recursed before
  prepending each element, leaving every element one `TailCalls` continuation deeper, which the trampoline
  reassociates at every step: a third of the time. Now each element goes onto an accumulator, the continuation in tail
  position;
- a reference was resolved by scanning every column of the node it names, case-insensitively, per reference (ir's
  `Lineage` and the fingerprint's resolution): now `NameIndex` (ir), built once per node per walk, answers exactly as the
  scan did (`NameIndexSpec` compares them over names made of case-tricky characters, dotted and dotless i, sharp s and a
  supplementary letter included). `PropertyAnalysis`, which matches names exactly, had the same scan and uses the same
  index's exact lookup; it was the last walk still quadratic, found by `ScaleSpec`'s bound under coverage
  instrumentation (3.4 s at 20,000 columns, 0.1 s now at 40,000);
- each hash was written as hexadecimal with `String.format` per byte (a quarter of the time), and each node's digest
  looked up its `MessageDigest` afresh: now a table, and one digest per fingerprint.

After: 122 ms for a thousand columns (3.8x faster), 2.8 ms for the fifty-way union (from 14.3, 5x), every fingerprint
value unchanged (`GoldenFingerprintSpec`, the cross-check's baselines). `ScaleSpec` in ir and in fingerprint holds the
walks linear on a 20,000-column plan, on every build and under mutation testing, with a bound far below what the
quadratic walks would take at that width (four hundred times the thousand-column cost).

**Default.** `computeFingerprint` stays off by default. The cost is small, but a fingerprint is worth computing when
something compares it, and the per-column part of the event grows with the table; a platform turns it on with
`spark.invaract.computeFingerprint=true`.

## 17. Configuration and UDF code

The configuration level below is built (`TransformationFingerprint.configuration`); UDF code is an investigation, not
built.

Section 15 leaves out on purpose what is not the job's code: the session's configuration, and a UDF's body (§7). Both
can change what a job computes with every fingerprint unchanged. Whether either could be fingerprinted reliably, as a
level of its own beside `logic` (which must stay what it is), measured on real Spark 3.5.9 plans and real Python:

**The configuration a plan depends on: feasible, precise.** Spark resolves the settings that change an expression's
result into the expression itself: the parameters `ExpressionParameters` leaves out as configuration. Collected from
analyzed plans under four sessions (default, ANSI on, the time zone Asia/Tokyo, `spark.sql.legacy.sizeOfNull=false`):

| Job | What its plan carries |
|---|---|
| a plain projection | nothing, under any of the four |
| arithmetic and `sum` | `evalMode` (`LEGACY`, or `ANSI` with ANSI on), on `Multiply` and `Sum` |
| a cast, `hour(ts)` | `evalMode`, and `timeZoneId` (`Etc/UTC`, or `Asia/Tokyo`) |
| a division | `evalMode` on `Divide`, and on the cast Spark inserts |
| `size(array(...))` | `legacySizeOfNull` (`true`; `false` with ANSI on, or the legacy flag off) |
| `element_at` | `failOnError` (`true` with ANSI on) |

So a `configuration` fingerprint - the sorted, distinct settings a plan's expressions carry, `evalMode=ANSI`,
`timeZoneId=Asia/Tokyo`, without the expressions' class names (which a Spark release may rename) - would move exactly
when a setting this job's results depend on changes: not for a job with no time-zone-dependent expression when the time
zone changes. One refinement the measurement found: Spark gives every `Cast` a time zone, even one from a string to an
integer (and the cast it inserts below a division); only a cast whose `needsTimeZone` holds depends on it, so a time zone
would count only there (`TimeZoneAwareExpression.needsTimeZone`). Settings a write reads that no expression carries (the
datetime rebase modes of a Parquet write, for one) would be outside it.

**A Scala UDF's code: feasible, with limits.** A Scala UDF is a serializable lambda: its `SerializedLambda` names the
method that implements it and the values it captured, and the method's bytecode can be read as Spark's own
`ClosureCleaner` reads it (ASM, which Spark ships). Hashed without debug information (line numbers, variable names) and
without the method's name:

- the same lambda in another session, and the same source written twice (`$anonfun$new$2` and `$anonfun$new$3`, names
  the compiler numbers by position): the same identity;
- `x * 2` against `x * 3`: different; `x * k` with `k = 3` captured: the captured value is part of it;
- `helper(x)`: the call names `UdfProbeHelpers$.helper(J)J`, not what `helper` does - a change inside a method the UDF
  calls would not move it unless the walk followed calls;
- a different Scala compiler can compile the same source to other bytecode, so it can move on a toolchain upgrade (as a
  `version` does for the fingerprint itself), and a lambda nested in the UDF is referred to by a name the compiler
  numbers by position, which would have to be replaced by that lambda's own identity.

**A PySpark UDF's code: not reliably, from the JVM.** Spark holds a Python UDF as cloudpickle's bytes of the function.
Run three times as the same driver script, they are identical (and they include the values of the globals it uses), but
they also include the script's absolute path - a directory per application on YARN or Kubernetes, so a new identity on
every run - the function's line number and line table (moving it in its file), and the Python version's bytecode.
Hashing them would report changes that did not happen. Doing better means reading the pickle's structure and dropping
those parts, which ties Invaract to cloudpickle's format, or an identity computed in Python, which a plain PySpark job
does not run.

**Where this leaves it.** Built, as the code level (section 18): Scala and Java UDFs with the limits above, and Python
UDFs after all - read from the pickle's structure, with what cloudpickle adds about where the function is left out, the
coupling to cloudpickle's format the paragraph above names accepted and held by tests on its real pickles.

**The configuration level, as built.**

- spark-adapter's `ExpressionParameters.configurationOf` walks the analyzed plan's expressions, subqueries' included, and
  records each parameter of `ExpressionParameters.Configuration` (the excluded ones a session sets) as `name=value`,
  with the refinements the measurement asked for: a cast's time zone only where `needsTimeZone` holds, its `evalMode`
  only where it can fail (`!Cast.canUpCast`), no `evalMode=TRY` (a `try_` function's, the job's code), no unresolved
  value, and an empty `array()`/`map()`'s element type setting only for an empty one. Run only when a fingerprint is
  computed.
- It reaches verification-core in `CheckedWrite.configuration`; `TransformationFingerprinter.fingerprint(plan,
  rowMutation, configuration)` hashes the sorted settings under a `Configuration` tag
  (`ConfigurationFingerprint(fingerprint, settings)`). `None` from an adapter that reports none (no other adapter
  computes fingerprints today); `Some(empty)` for a Spark job no setting affects. Not folded into `overall` or `logic`,
  so neither moved: no version bump, and the cross-check's pinned values are unchanged.
- Published with the rest: the exception message (`configuration: <hash> (evalMode=LEGACY)`), the validation event
  (`fingerprints.configuration`, `ConfigurationFingerprint` in event.schema.json) and the OpenLineage facet
  (`fingerprint.configuration.value` and `.settings`).
- Held by `ConfigurationFingerprintSpec` (real sessions: none for a plain selection under any session; ANSI mode and the
  time zone move it, and only for a job that depends on them, while `logic`, `overall` and every column stay; a widening
  cast, `try_cast` and `try_add` carry none; subqueries count), the fingerprint module's tests (order-independent,
  `None` vs empty, a pinned golden value) and the lineage cross-check, which pins every corpus job's settings in a fixed
  session time zone (UTC) on every Spark version CI tests.

## 18. Code identity: what a function's body does

The fingerprint describes a job by Invaract's translation of it, and a function the job calls - a Scala, Java, Python
or Hive UDF, the function a typed Dataset operation (`map`, `filter`, `mapGroups`, ...) or a pandas operation
(`mapInPandas`, `applyInPandas`) runs - is opaque to that translation: `ir.UDF` names it and its arguments (section 7).
Until this level, editing a UDF's body with nothing else changed moved no fingerprint at all, and Beam declares
`analysis.fingerprint` unsupported for the same reason (a pipeline's logic is in its functions). This level closes that
for Spark; section 17's investigation is what it builds on.

**The IR.** `ir.UDF` has a fourth field, `code: Option[String]`: an identity of the function's code the adapter
computed, prefixed by its kind (`jvm:`, `python:`, `spark:`), `None` when it could not. Nothing in the IR reads it but
the fingerprint (lineage, property analysis and the printer ignore it); `ir`'s MiMa filters name the deliberate break.

**The level.** `TransformationFingerprint.code` (`CodeFingerprint`) is `logic` with each UDF's `code` folded into its
canonical node (a `Code` field after its arguments), hashed the same way; `OutputFingerprint.code` is `combined` with
the code of the functions that column's computation calls. A UDF with no `code` is canonicalised exactly as before, so:

- with no function identified, `code` is `logic` (and each column's `code` its `combined`) - the same hash, not
  recomputed: the plan is canonicalised a second time only when a function has an identity;
- `code` is a refinement of `logic`: two jobs with the same `code` have the same `logic` and the same function bodies at
  the same places (two functions swapping bodies moves it);
- `logic`, `overall`, `combined` and every other existing fingerprint are unchanged, so no version bump, and the lineage
  cross-check's pinned values hold. `GoldenFingerprintSpec` pins a `code` value.

`CodeFingerprint.functions` lists each identified function (`name (engine type) identity`, `<anonymous>` for one without
a name), `unidentified` each whose code is unknown: a change inside one of those moves nothing, and this is where a
reader learns that. The exception message prints `code` and, when there are any, the unidentified functions; the
validation event carries the whole of it (`CodeFingerprint` in event.schema.json), the OpenLineage facet its value and
lists.

**When it is computed.** Reading bytecode is not free, so `SparkPlanAdapter.translate` fills `code` only when asked
(`codeIdentities`): `ContractEnforcementRule` asks when `computeFingerprint` is on, dry-run for every write (its drafts
are always fingerprinted). Every other translation is unchanged.

**A JVM function** (`CodeIdentity.ofJvmFunction`: a `ScalaUDF`'s function, a typed operation's `func`):

- a serializable lambda by the method that implements it (`SerializedLambda`) and the values it captured; any other
  function object (a Java `UDF1`, an anonymous class) by its class's code and its fields' values;
- bytecode read with Spark's shaded ASM, without debug information (line numbers, local names) and frames; the class
  compiled into written `<self>`; a method the compiler numbered by position (`$anonfun$new$2`, `lambda$main$0`) without
  its name; a REPL's or notebook's line class (`$line14`) without its number;
- a call into the application's own code followed: the code of the method called is part of the identity, so an edit
  inside a helper moves it (measured with classes generated in two versions under one name, `CodeIdentitySpec`). A call
  into a library (the JDK, Scala, Spark, Hadoop, Jackson, Delta, Iceberg, ...) counts by its name only. A virtual call is
  followed to the method its owner declares (or inherits), not the one dispatch picks. Methods are written breadth
  first, each once (a second call is a reference by index), up to `MaxMethods` (400), past which a method is named only;
- a lambda Spark itself wraps around the user's function (`spark.udf.register` with a Java `UDF1`, `flatMap`'s
  `mapPartitions`) is transparent: its own code is Spark's, so only what it captured counts, and a Spark upgrade does not
  move the identity;
- a captured value counts by value when it is data (numbers, strings, options, collections, tuples, the application's
  case classes, another function), a map or set by its entries whatever their order, to a depth of six, past which only
  its kind counts; any other object by what its class is and its constructors, never its state - a captured session, a
  logger or a start time would otherwise make the same code another identity on every run.

**A Python function** (`CodeIdentity.ofPython`, `PythonPickles`): PySpark sends a Python UDF as cloudpickle's bytes of
`(function, return type)`. They are read without being run, by a small pickle machine that builds a tree of what each
opcode makes (a call as its callable and arguments, a global as its module and name; a dropped call - how cloudpickle
sets a function's globals, defaults and closure - kept with the object it sets). The tree is written out without what
says where the function is rather than what it does: a code object's `co_filename`, `co_firstlineno`, line table and
`co_qualname` (its arguments' layout gives their places: 16 for Python 3.8 to 3.10, 18 for 3.11 on; another layout is
not guessed at), a namespace's `__file__`, `__path__`, `__qualname__` and `__doc__`, and the random id cloudpickle tracks a
class defined in the driver script by. The identity also carries the Python version and the UDF's evaluation type (a
pandas UDF of the same function is another). Measured on cloudpickle 2.2.1's pickles (PySpark 3.5's) under Python 3.10
and 3.11 (`PythonPicklesSpec`): the same function in another file, forty lines down, under another script path, is the
same; a body, a global it uses, a helper it calls or a default changed is another; a class pickled by two processes is
the same.

**Spark's own conversions** - `DeserializeToObject`, `SerializeFromObject` (what the Dataset's encoder does, which its
types in the plan decide) and pandas-on-Spark's `AttachDistributedSequence` - are identified by their kind
(`spark:<kind>`), so they are not listed among the functions whose code is unknown.

**What stays unidentified, said in `unidentified`:** a Python function pickled by reference (defined in an importable
module shipped with `--py-files`: its code is in that module's file, not in the plan); a Python function PySpark
broadcast because its pickle was over its threshold; a function in a MERGE's `ON` condition or a DELETE's predicate
(`RowMutationSupport` translates those standalone, without code identities); an RDD's code behind a DataFrame built from
it; a JDBC source's pushed-down query; a function the adapter's class loader cannot serve the bytes of (then the identity
is `None`, never a guess); and a JVM function whose reading would cost every check of the job too much - more than
`MaxValues` (100,000) captured values, each element of a captured collection counting (checked against a collection's
size before it is walked), a captured sequence without a definite size (a `Stream` not read to its end, which could be
infinite), or functions captured by functions more than `MaxNesting` (64) deep. Reading runs inside the write's check, so
every entry point catches a stack overflow too (which a `Try` lets through), and a function object's own `writeReplace`
is never run: only a class the compiler generated (synthetic, as Spark's `ClosureCleaner` asks) is asked for a
`SerializedLambda`. None of these bounds moves the identity of a function within them (`CodeIdentitySpec` pins them).

**What moves an identity with the code unchanged:** a different compiler (a Scala or Java upgrade can compile the same
source to other bytecode); another Python version (its bytecode is version-specific); a PySpark release whose own copy
of cloudpickle pickles functions differently (measured only on PySpark 3.5's, cloudpickle 2.2.1); in Python, renaming a local
variable or editing a docstring (both are in the code object); an edit anywhere in a class whose instance a lambda
captures, in its constructors. Each is a reported change that did not change what the function computes, never the
reverse.

**Held by:** `CodeIdentitySpec` (real Scala lambdas, captured values of every kind, Java `UDF1`s, Spark's wrappers, typed
Dataset operations in real plans, classes generated with ASM for helper edits, inherited and abstract methods, line
numbers, REPL line classes, the method bound), `PythonPicklesSpec` (every pickle protocol's opcodes, the canonical form's
rules, real cloudpickle fixtures, a `PythonUDF` through translation), `CodeFingerprintSpec` and `GoldenFingerprintSpec`
(the level itself), `ContractEnforcementRuleSpec` and `DryRunReporterSpec` (published end to end from real writes), and
the explanation, schema and facet specs in verification-core. `CodeIdentitySpec` and `PythonPicklesSpec` pin real
identities (generated classes, the spec's own functions, real pickles): how a function is read is part of the
fingerprint's rules, so a change that moves one is a new `FingerprintHasher.CurrentVersion`. Scoped Stryker4s on
`CodeIdentity` and `PythonPickles`, against those two specs alone (a lower bound for the whole suite): 91.18%. The
survivors are equivalent or defensive: the method bound's `>=` written `==` (the count grows by one), the superclass
walk's bounds, how an owner is written inside a method of another application class or a superclass (no assertion
reads it but the pins, which none of them reach), a lambda whose implementing method its own loader does not declare
(a loader that serves other bytes than it loaded), and pickle reads only a stream's last bytes reach. Also run once by hand on real PySpark 3.5.9 (Python 3.11):
a job with a Python UDF and a pandas UDF, attached through `spark.plugins` in dry-run mode, run from one path, from a
YARN-like container path with its script 25 lines further down, and again in a new process, published the same
`code` and the same two identities each time; with the Python UDF's body edited, its identity and `code` moved, the
pandas UDF's identity and `logic` did not.

## 19. The equivalent level: rewrites Spark treats as the same

Section 6 keeps the default canonical form free of every equivalence rewrite, and says that if one is ever wanted it
should be a named, separate mode, as narrow as possible, and held to real tests. `TransformationFingerprint.equivalent`
is that mode. `logic` is unchanged.

**What it undoes, and nothing else**: the rewrites Spark's own analyzer makes when it decides that two expressions are
the same one (Catalyst's `Canonicalize`, which `semanticEquals`, cache lookups and `sameResult` use):

- an `AND`'s or an `OR`'s operands in any order, when every operand is known to be deterministic (`NonDeterminism`:
  `rand()`, a UDF or an unknown expression keeps the order it was written in). Nested `AND`s, or nested `OR`s, are taken
  as one, however they are grouped. An `AND` inside an `OR` is not flattened into it;
- `a > b` canonicalised as `b < a`, and `a >= b` as `b <= a`, whatever the operands, since nothing is reordered;
- `NOT (a > b)` as `a <= b`, `NOT (a >= b)` as `a < b`, `NOT (a < b)` as `a >= b`, `NOT (a <= b)` as `a > b`. Under SQL's
  three-valued logic each pair is null exactly when the other is, and Spark orders NaN like any other value;
- the two sides of `=` and `<=>` in either order, when both are deterministic.

It does not reorder arithmetic. Spark reorders `+` and `*` only for integral types, and `ir.Expr` carries no types,
so `a + b` and `b + a` stay apart (section 2.4's floating-point reasons). It also does not touch `CASE` branches, join
sides or anything else section 2.4 keeps in order.

**What it means**: a job with the same `logic` has the same `equivalent`. A refactoring that only rewrote conditions
in these ways has another `logic` and the same `equivalent`. Different `equivalent`s mean the conditions differ in a
way none of these rewrites explains. A job with no condition these rewrites change (no `AND`, `OR`, `>`, `>=`, negated comparison, `=` or `<=>`) has
the same canonical form in both, so its `equivalent` is its `logic`, hash for hash. The level is computed with the rest, from a third canonicalisation of the plan
(and of a row mutation's conditions), and published beside `logic` in the exception message, the validation event
and the OpenLineage facet.

**One caveat**: Spark evaluates an `AND`'s operands in no guaranteed order (its optimizer reorders predicates itself), so
when one operand fails at runtime under ANSI mode and another would have made the row false, which happens first
was never fixed by the order the job wrote them in. `equivalent` treats them as the same for that reason, as Spark does.

**Held by**: `EquivalentFingerprintSpec` (fingerprint: each rewrite, both ways, and what it must not undo - `NOT =`,
`AND` vs `OR`, an `AND` inside an `OR`, non-deterministic operands, a pinned value, a chain of 5,000 `AND`s), and
`EquivalentFingerprintSparkSpec` (spark-adapter, real Spark): 150 random conditions over nullable columns, each
rewritten at random in these ways, have the same `equivalent` and the same value on every row of a table of every
combination of null, negative, zero and positive values. Spark never tells them apart, so the level never claims an
equivalence Spark does not hold. 100 random conditions with one comparison changed each have another `equivalent`.

## 20. Security hardening

A fingerprint and its manifest leave the job in events, so they are held to what an event may carry.

**Keyed fingerprints.** A plain SHA-256 of a short value can be guessed back: hash every candidate and compare. With
`fingerprintKeyEnv` naming an environment variable that holds a secret of at least 32 characters (`FingerprintKey`),
`Digests` computes each node's hash as HMAC-SHA256 under it instead, over exactly the bytes it otherwise hashes, so the
tree, its sharing and every comparison are unchanged; only the values differ. Each `Fingerprint.algorithm` is then
`HMAC-SHA256/<id>`, the id the first 8 hex digits of the key's own MAC of a fixed text: it tells keys apart and gives
nothing of the key away. A function's code identity (section 18) is replaced by its MAC (`hmac:<32 hex>`) in the tree
and in the code level's lists, so a known build cannot be matched against it. Runs compare only with runs keyed alike;
`FingerprintDiffCommand` refuses two whose algorithms differ rather than report everything changed. The key is read on
the driver, through `ConfigSource`, so every adapter's configuration surface reaches it (Beam: `--invaractFingerprintKeyEnv`;
Python: `INVARACT_FINGERPRINT_KEY_ENV`); one set in code (`VerificationOptions.fingerprintKey`) yields to the
configuration's. An unset variable or a short key stops the job at setup.

**Classified literals, restrictive policy, `--literals`:** docs/FINGERPRINT_CHANGE_REPORTS.md, section 7.

**Signed fingerprints.** With `fingerprintSigningKeyEnv` naming an environment variable that holds a PEM PKCS#8 private
key (EC, RSA or Ed25519), every sink `AttachSetup` builds (`strictSink`, `lenientSink`, `withOpenLineage`, so a sink a job's
code gives too) is wrapped in `SigningNotificationSink`. It signs each event that carries a fingerprint (validation and
inference events) and puts the signature in `TransformationFingerprint.attestation`. What is signed is
`FingerprintSigning.statement`: the event's type, contract, timestamp, run id, write key or location and job, and the
SHA-256 of the fingerprint's canonical JSON without its attestation, every string as published (`JsonText.scrubbed`,
which `NotificationJson.toJson` applies per string, so the signer and a reader of the published JSON hash the same
text). Binding the run is what stops an insider with write access to the event store from copying an older signed
fingerprint over a newer one. `fingerprint-diff --verify <public key>` recomputes the statement from the parsed event
and its fingerprint (`fromMap`, whose round trip is exact) and refuses (status 2) a run that is unsigned, changed, or a
bare fingerprint. Signing proves who published, not what the job should have done: whoever reads the key where jobs run
can sign anything, which docs-site's "Fingerprint Security" page says.

**Manifest ids.** Ids stay 64 bits: the report's verdict (severity, which levels and columns changed) rests on the
fingerprints' full 256-bit hashes, and the ids only decide where a change is shown; doubling them would grow a manifest
by about half. What 64 bits cannot rule out is two different nodes of one manifest sharing an id, by chance (about once
in ten billion million-node manifests) or by a job built to collide (about 2^32 hashes, unkeyed). The builder checks each
id against its node's full hash and throws `FingerprintManifest.IdCollision` rather than store one node in the other's
place; `VerificationPipeline.fingerprintSafely` then publishes the fingerprint without its manifest, with a WARN. A
collision crafted across two runs' manifests can at most hide where a change is; keyed fingerprints make crafting either
infeasible.

**Credentials.** `Locations.withoutCredentials` strips user information and secret query parameters (signed URLs,
SAS tokens, passwords) from a location. What is published is scrubbed as a whole text, every embedded URL in any
field or key: `NotificationJson.toJson` (every sink's events) and `JsonText.published` (OpenLineage events), along
with `ContractViolationException`'s message and `ContractParser.write`'s drafted contract. `anyToJson` and
`JsonText.render` are not: the Python checker's replies are rendered with them, and a job acts on what they say (a
`registry://<id>@<version>` reference, which `withoutCredentials` also leaves alone, or a location to write to). Location
matching compares the stripped forms. The hashed canonical form is not changed (that would move every fingerprint), so
a rotated credential still moves `overall` and the input hashes, though it is never shown.

**Sinks.** `PlainHttp` refuses, at setup, a bearer token or a credential-named header over plain `http://` to another
machine (the HTTP sink and the OpenLineage transport), unless `allowPlainHttpCredentials=true`. `OwnerOnly` creates
event files (the file sink, its dead letter, OpenLineage's file transport) as `rw-------`; `HadoopFsNotificationSink`
sets `600` where the file system has permissions.

## Non-goals (explicit)

Restated from the top of this document, because they bound every
decision above: no persistence format for a stored fingerprint, no new
transport or sink mechanism, no remote comparison service, no CI/CD
integration, no Spark-plan-extraction changes, and no Virtual Data
Environment functionality. §14's addition does not change this — it
carries an already-computed fingerprint through two channels the Spark
contract extension already has for unrelated reasons (a thrown
exception's message text, and whatever `NotificationSink` a deployment
already configured); it does not add a place fingerprints are stored,
queried, or compared against history. Those remain real future work this
design deliberately sets up for (versioned fingerprints, a hierarchy with
locality, honest metadata alongside hashes) without attempting to solve
here.

---

## Implementation notes

What actually shipped, kept separate from the design sections above so
those stay an accurate *specification* rather than a build log.

**Module.** `fingerprint/` — pure Scala, one real dependency
(`com.invaract:invaract-ir`), no Spark. `CanonicalNode.scala` (the
`CTag`/`CLeaf` tree and the length-prefixed `Encoding`, including a
test-only `decode` used for round-trip testing — §10's own note that
decodability isn't required, only unambiguity, still holds; `decode`
exists to *prove* that property, not because production code needs it),
`LiteralEncoding.scala` (§5), `NonDeterminism.scala` (§9),
`Canonicalizer.scala` (§2/§3's node canonicalisation, the alias
scope-substitution table, and the deep passthrough-resolution described
below), `Fingerprint.scala` (§10), `TransformationFingerprint.scala`
(§3's hierarchy + `TransformationFingerprinter`).

**One implementation detail this document underspecified.** §3 says an
output's `expression` fingerprint is "`canonicalize(that NamedExpr.expr
alone)`" — read literally, that's the *outermost* declared expression at
whatever `Project`/`Aggregate`/`Window` boundary a `Write` sits on
directly. For a realistic plan built from a chain of `.withColumn()`
calls, Invaract translates Spark's *analyzed* (not optimized) plan, which
nests a nested `Project` per call — so the outermost declaration for an
untouched column is frequently just a bare passthrough reference to an
inner `Project`'s real computation (`ir.Lineage`'s own "Derivation
classification" section describes the identical shape). Canonicalizing
only the outermost syntax would have missed exactly the `amount * 1.20 →
1.25` change this document's own §13 Example A depends on detecting.
`Canonicalizer.resolveExprDeep`/`resolveRefDeep` (and the
`resolvedOutputs` entry point `TransformationFingerprinter` calls)
resolve straight through any number of passthrough hops, structurally
mirroring `ir.Lineage`'s own resolution walk but reconstructing an actual
(passthrough-inlined) `Expr` rather than a summary — a descriptive move
(finding what one column's one computation actually is), not an
equivalence claim, so it doesn't compromise §6's conservatism. One
narrower-than-`Lineage` limitation this introduces: where `ir.Lineage`
merges every plausible candidate's *summary* for a genuinely ambiguous
unqualified reference (both `Union` branches matching, or both `Join`
sides), reconstructing a single concrete `Expr` means picking one
candidate deterministically (the first `Union` branch in declared order;
the `Join`'s left side) rather than representing the ambiguity itself.
The `lineage` fingerprint layer is unaffected — it's built from
`ir.Lineage.trace` directly and still unions every candidate's real
sources — so this narrows only the `expression`/`combined` layers'
precision on that one, real but narrow, edge case.

**Encoding**, concretely: every node is `kind byte (Tag=0/Leaf=1) ++
varint length ++ payload`, with a `CTag`'s tag string itself encoded as
its own length-prefixed field rather than mapped through a compact
numeric registry — a deliberate simplification of §10's "short, stable
tag id" suggestion, chosen for implementation simplicity; it costs a few
bytes per node and changes nothing about the unambiguity property the
numeric-table version would also have provided.

**Mutation testing.** A real whole-module `sbt stryker` run currently
scores **96.27%** (129/134 non-static mutants killed, of 146 generated —
12 are `[Ignored]`/static and don't count toward the score), now covered
by CI's own `mutation-testing-fingerprint` job (see "MiMa/mutation-testing
CI wiring, closed" below) rather than only run by hand. The 5 survivors
are the same categories CLAUDE.md's Mutation Testing Requirement already
names as legitimate to leave, not new ones invented for this module:

- Four `StringLiteral` mutants on `require`/exception message text
  (`CanonicalNode.scala`'s malformed-input diagnostics) and one on
  `"NoExpression"` (`TransformationFingerprint.scala`, the tag for a
  defensive fallback branch that is structurally unreachable for any real
  plan — see the code comment at its call site: `resolvedOutputs` and
  `ir.Lineage.trace` are two parallel top-level dispatches over the same
  plan shape, so every name the latter produces already has a matching
  entry in the former by construction). The message-text mutants are the
  exact human-readable-prose category `spark-adapter`'s own mutation-
  testing history documents as not worth chasing (asserting exact
  exception text is brittle and doesn't verify real behavior); the *type*
  of exception thrown for each malformed-input case is tested directly
  instead. `"NoExpression"` is kept as a fail-safe rather than a bare
  `.get`, not chased for coverage, the same "genuinely unreachable given
  how it's called" reasoning `ir.Lineage.scala`'s own documented
  `found.isEmpty` survivor uses.
- One `ConditionalExpression` mutant forcing `Encoding.writeNode`'s
  `fields.nonEmpty` check to always `true` — a documented genuine
  equivalent (see that method's own doc comment, added alongside the
  stack-safety fix below): for empty `fields`, the "forced" branch pushes
  and then immediately pops back out on the very next iteration, with zero
  difference in the bytes written.

Every genuinely load-bearing survivor category from the first,
naive test pass — every canonical tag string (`"Read"`, `"Join"`,
`"Arithmetic"`, ...) silently foldable to `""` with nothing detecting it —
was real and is now fixed (`NodeStructureSpec.scala` pins the exact
`CanonicalNode` structure, tag included, for every `Plan`/`Expr` case),
not waved away: those tags are structural identity, not display prose,
and are exactly what §12's "golden tests, with structural assertions, not
exclusively string snapshots" guidance is for.

**Verification against the real toolchain.** `sbt test` for `fingerprint`
(128 tests) and `spark-adapter`'s full suite (413 tests, run after wiring
§14's integration in) both pass against this repository's real sbt/Scala/
Spark/Delta/Iceberg toolchain, not just a syntax check. `spark-adapter`'s
own assembled fat jar was inspected directly (`unzip -l`) to confirm
`com.invaract.fingerprint`'s compiled classes are bundled into it via
`sbt-assembly`'s ordinary dependency-bundling — the same mechanism that
already bundles `ir`/`contract` into that jar — so a consumer installing
only `invaract-spark-adapter-*.jar` gets fingerprinting for free, with no
separate jar or CI publishing step required for it to reach that
artifact.

**Gap-closing pass.** A follow-up self-review after the initial
implementation above surfaced six real gaps — five since closed, one
confirmed and deliberately left open as scoped follow-up work (see
below):

- **Union/ambiguous-Join resolution paths had zero test coverage** —
  `resolveRefDeepT`'s `Union`/ambiguous-`Join` branches (the "pick the
  first/left candidate deterministically" cases described above) were
  exercised by no test at all. `CanonicalizerSpec.scala` now covers both
  directly, including the "a Union branch whose qualifier can't match is
  skipped in favor of one that does" case and order-sensitivity for both
  `Union` and `Join`.
- **No stack-safety testing — a real, not theoretical, risk.** Every
  genuinely recursive traversal in `Canonicalizer.scala` was plain
  recursion at first, despite the "hundreds of chained `.withColumn()`
  calls" shape being an ordinary, documented translation output (see
  docs/TRANSFORMATION_IR.md's "Derivation classification"), not an edge
  case. Measured directly: a plain-recursive version stack-overflowed on
  a forked default-stack JVM at roughly 700-1700 nested nodes. Fixed by
  trampolining every recursive function in `Canonicalizer.scala` via
  `scala.util.control.TailCalls` (public signatures unchanged — the
  trampoline is purely internal, run via `.result` at each entry point),
  rewriting `CanonicalNode.scala`'s `Encoding.writeNode` as an explicit-
  stack iterative pre-order walk (a `TailRec` trampoline is unnecessary
  there — it only ever appends bytes, never combines children's results,
  so a flat worklist of "remaining fields at this level" suffices), and —
  the same root cause reached through a different module — rewriting
  `ir.Lineage`'s own `outputsOf`/`resolveExpr`/`resolveInScope` the same
  way, since `TransformationFingerprinter.fingerprint` calls `Lineage.
  trace` directly. `StackSafetySpec.scala` regression-tests all of this at
  50,000 levels of depth (two orders of magnitude past the original
  failure point), verified under both a generous and a forked small-stack
  JVM.
- **Narrow property-based test generators.** `PropertyBasedSpec.scala`'s
  `genExpr`/`genPlan` originally covered only a handful of `Expr`/`Plan`
  node kinds. Rewritten to generate every kind of each (including
  `Conditional`, `UDF`, `AggregateCall`, `UnknownExpression`, `Union`,
  `Window`, `UnknownPlan`), so the determinism/round-trip/injectivity
  properties actually exercise the whole canonicalisation surface.
- **`RowMutation` (MERGE/UPDATE/DELETE facts) was invisible to
  fingerprinting entirely** — see "Row mutation facts" in §3 above for the
  fix (`Canonicalizer.canonicalizeRowMutation`, `TransformationFingerprint.
  rowMutation`, `TransformationFingerprinter.fingerprint`'s new optional
  parameter) and §14.2's updated description of how `ContractEnforcementRule`
  now reuses one `RowMutationSupport.classify(plan)` call for both rule
  verification and fingerprinting. Proven end to end (not just at the
  canonicalizer's unit-test level): a real Delta `MERGE INTO`, unchanged
  in every respect except its `ON` condition, now produces two different
  published `TransformationFingerprint`s — `ContractEnforcementRuleSpec`'s
  "computeFingerprint = true: a MERGE's ON condition changing moves the
  published fingerprint" test.
- **A `BinaryType` literal's fingerprint was silently non-deterministic
  across JVM runs, for the exact same literal.** Confirmed directly, not
  assumed: a real Spark `BinaryType` literal's `Literal.value` is a raw
  `Array[Byte]` (`getClass.getName == "[B"`), which fell through
  `LiteralEncoding`'s dispatch to the generic `UNRECOGNIZED_LITERAL_VALUE_
  TYPE` fallback — hashed via `value.toString`, which for a raw JVM
  `Array` is `[B@<identity-hash>`, not content-based, unlike every other
  runtime type this fallback ever actually sees (`ArrayType`/`StructType`/
  `MapType` literals are Catalyst-internal wrapper types — `GenericArrayData`
  and friends — with a stable, content-based `toString`, confirmed
  directly too, e.g. `[1,2,3]` for the identical array twice). This is
  exactly the "same model → same fingerprint" guarantee this whole module
  exists to provide, silently broken for any job with a fixed binary
  literal (a masking key, a hash salt, a default byte-array value).
  `LiteralEncoding.encodeValue` now has a dedicated `Array[Byte]` case
  hashing the actual byte content via `CanonicalNode`'s own `CLeaf`
  wrapper, never `toString`; `LiteralEncodingSpec`/`NodeStructureSpec`
  pin both the content-based determinism and that it's never silently
  routed through the `toString`-based fallback.
- **Every `Expr`/`Plan` match in `Canonicalizer.scala` could silently
  regress into a runtime `scala.MatchError`** the first time a future `ir`
  case class was added without a corresponding case here — Scala compiles
  a non-exhaustive match on a sealed trait with only a warning, not an
  error, by default, so this module's own doc's claim to be "pure and
  total over every node kind in `ir`" was true only by discipline.
  Confirmed directly (not assumed): temporarily removing one real case
  and recompiling reproduced exactly this — a clean compile with an
  easy-to-miss warning, no test failure, until something actually hit
  that node kind at runtime. `fingerprint/build.sbt` now compiles with
  `-Xfatal-warnings`, turning that specific warning into a build failure
  — re-verified with the same temporarily-removed-case test, which now
  fails to compile instead of just warning.
- **An unseeded `rand()`/`random()`/`randn()` call made the fingerprint of
  the exact same, unchanged code different on every single run — a real,
  confirmed false POSITIVE.** Confirmed directly: Catalyst's
  `ResolveRandomSeed` analyzer rule bakes a fresh random `Long` into an
  unseeded call as a genuine child `Expression` at analysis time, not
  Spark-session-scoped state excluded from the plan — analyzing the
  identical `.withColumn("r", rand())` twice in the same JVM produces two
  different seed literals every time, and `SparkPlanAdapter`'s generic
  expression-translation fallback (`ir.Function(name, children)`) faithfully
  carries that seed into the translated, hashed arguments. This is exactly
  the "same model to same fingerprint" guarantee this whole module exists
  to provide, broken for what is likely the single most common
  non-deterministic construct in practice - despite `rand`/`random`/`randn`
  already being correctly classified as non-deterministic in §9's metadata,
  which (by design, see §9) is never consulted by the hash itself.
  `current_timestamp()`/`current_date()`/`now()`/`unix_timestamp()`
  (Catalyst's `ComputeCurrentTime` rule runs at optimization, not analysis
  - Invaract translates the analyzed plan, so these stay zero-value,
  unevaluated function nodes) and `uuid()`/`shuffle()` (their Catalyst
  classes never expose their analyzer-assigned seed via `.children` in the
  first place) were confirmed directly, by the same empirical method, to
  **not** share this bug. Fixed with a targeted exclusion in
  `Canonicalizer.canonicalizeExprT`'s `Function` case
  (originally `SeedBearingFunctionNames = Set("rand", "random", "randn")`, now the
  catalog's seed-bearing functions `RAND`/`RANDN` - Spark's `random` alias is folded onto
  `RAND` by `SparkFunctionAliases` - matched case-insensitively) that drops the argument list
  entirely for exactly these names - an accepted trade-off is that
  an explicit seed change (`rand(42)` to `rand(43)`) is no longer detected
  either, since nothing post-analysis can distinguish "explicit, unchanged
  seed" from "analyzer-assigned, freshly different seed." Regression-tested
  both at the canonicalizer level (`CanonicalizerSpec.scala`'s "Seed-bearing
  functions: rand/random/randn" section) and end to end against a real
  Spark session (`ContractEnforcementRuleSpec`'s "computeFingerprint = true:
  an unseeded rand() call fingerprints identically across separate
  analyses of the identical code").
- **An unaliased DataFrame-API self-join of the same catalog table could
  make two genuinely different queries fingerprint identically - a real,
  confirmed false NEGATIVE.** See §11's expanded "Positional alias
  substitution" bullet above for the full mechanism, root cause, concrete
  (`.toDF(...)`-based) repro, and the fix
  (`SparkPlanAdapter.computeAliasDisambiguation`). Verified by
  `ContractEnforcementRuleSpec`'s "an unaliased self-join of the same
  catalog table translates the two physical occurrences distinctly" test
  (real Spark session: distinct `Read.alias`/`ColumnRef.qualifier` for
  both occurrences, and two genuinely different output columns —
  `lvalue`/`rvalue`, the left vs. right side's own `value` column —
  fingerprinting differently, where before the fix they collapsed to the
  same qualifier and fingerprint), and by scoped Stryker mutation testing
  on the touched method per CLAUDE.md's Mutation Testing Requirement — see
  §11's own bullet above for the two apparent survivors that run reported
  and why both were verified (by hand, against the real test suite) to be
  false negatives of that single-file-scoped run's coverage detection,
  not real gaps. An earlier draft of this
  investigation also suspected a second repro (referencing a specific
  side's column via a `left(...)`/`right(...)` Dataset-column handle
  after the join, with Spark's `DetectAmbiguousSelfJoin` guard turned
  off) — closer empirical checking showed that one isn't actually
  reachable: Spark's own column-object resolution collapses both handles
  to the identical `exprId` regardless (they were captured before the
  join's own internal deduplication), so there is no genuinely different
  query being conflated there. Worth recording as a reminder that "the
  source code looks different" isn't sufficient evidence of a real
  fingerprint gap — only "Spark itself treats them as different queries"
  is.
- **`WriteCommandSupport`'s `deleteFromTable` "no `NamedRelation` found"
  fallback reported a location built from raw `LogicalPlan.toString`,
  which embeds per-JVM-session `exprId` values — a real, if narrow,
  false-positive source for the `Write`/`Read` location this design
  hashes.** This fallback only fires when a `DeleteFromTable`'s target
  subtree contains no `NamedRelation` at all — a shape real Spark
  analysis apparently never produces via ordinary catalog- or path-based
  DELETEs (every existing DML test resolves to a `NamedRelation`), so it
  had no test reaching it before. Confirmed directly: constructing the
  identical target shape (a `LocalRelation` wrapping one
  `AttributeReference`) twice produces two different raw `toString`s
  purely from `exprId` allocation order (`id#0L` vs. `id#1L` in one
  concrete run), while Spark's own `.canonicalized` — built specifically
  for structural/semantic plan comparison that ignores `exprId` — renders
  both identically. Fixed by switching to
  `cmd.table.canonicalized.toString`; regression-tested by constructing
  the real Catalyst `DeleteFromTable`/`LocalRelation` nodes directly
  (not mocked - both are genuine Spark classes) and asserting the
  fallback location is stable across two separate constructions, with the
  test confirmed to fail against the pre-fix code by temporarily
  reverting the one-line change and rerunning it.
- **A bare (`SubqueryAlias`-free) relation leaf — reached via
  `spark.read.format(...).load(tableIdentifier)`, not `spark.table(...)` —
  got an entirely empty `ColumnRef.qualifier`, silently erasing the exact
  physical-source distinction §2.3's self-join fix depends on; a real,
  confirmed false NEGATIVE, broader than the multi-catalog scenario that
  led to finding it.** Raised as an open, unconfirmed risk in a prior audit
  pass (this document's "Implementation notes" used to carry it under
  "Spark version upgrade risk," speculating that
  `AttributeReference.qualifier.lastOption`'s truncation to the final
  namespace segment could collide two differently-qualified multi-catalog
  tables sharing a final segment name, e.g. `catalog_a.sales.orders` vs.
  `catalog_b.sales.orders`). Investigated against a real dual-catalog
  Iceberg session (two independent `hadoop`-type catalogs, each holding a
  `sales.orders` table) and the *specific* hypothesized mechanism was
  refuted, the same way the self-join fix's own `left(...)`/`right(...)`
  suspicion was: `spark.table("catalog_a.sales.orders")` does carry a real
  multi-part qualifier (`Seq(catalog_a, sales, orders)`, confirmed
  directly), but every such reference is already wrapped in a
  `SubqueryAlias` and therefore already fully covered by
  `computeAliasDisambiguation`'s existing `SubqueryAlias`-keyed pass — two
  same-final-segment-name tables joined this way are already correctly
  disambiguated by encounter order, exactly as a same-table self-join
  already was, so `.qualifier.lastOption` never actually gets consulted for
  this access pattern. Closer checking found the real mechanism instead:
  `spark.read.format(...).load(tableIdentifier)` (an ordinary, already-used
  access pattern — see `ClickHouseConnectorSpec`'s own comment that a bare
  `.load(...)` "analyzes directly to a `DataSourceV2Relation` with no
  `SubqueryAlias` wrapper") produces an `AttributeReference` whose
  `.qualifier` is confirmed directly to be completely empty
  (`Seq()`), not merely truncated — and every such attribute falls straight
  through to `None`, since `computeAliasDisambiguation` only ever walked
  `SubqueryAlias` occurrences. Confirmed as a real, severe false negative,
  not a narrow multi-catalog corner case: joining *any* two distinct
  physical tables via `.load()` (different catalogs, or even the same
  catalog) and selecting one side's column vs. the other's produced
  byte-identical `overall` and per-output (`expression`/`lineage`/
  `combined`) fingerprints for two genuinely different transformations —
  confirmed via `TransformationFingerprinter.fingerprint` on the real
  translated plans, not just inspecting `ir.ColumnRef` values by eye. The
  same root cause also silently reopened the original self-join bug
  through this different Spark API: two `.load()` calls against the
  *identical* physical table, joined without aliasing, collapsed the same
  way the pre-fix `spark.table()`-based self-join used to. Fixed by
  extending `SparkPlanAdapter.computeAliasDisambiguation` with a second
  pass (see that method's own "Bare relation leaves" doc) that groups every
  bare relation leaf *not already covered by the `SubqueryAlias` pass* by
  its own physical location (reusing the exact same `locationOf`/
  `hiveTableRelationLocationOf`/`tableLocationAndFormat`/
  `streamingRelationLocationOf`/`streamingRelationV2LocationOf` functions
  `translateNonWritePlan`'s own `ir.Read` construction already uses, so the
  map's key always matches that `Read`'s own `dataset.location`), suffixing
  only a location shared by more than one occurrence (mirroring the
  `SubqueryAlias` pass's own `"<name>#<index>"` convention) and leaving a
  unique occurrence's `Read.alias` unset — `Canonicalizer.buildScopeInfo`'s
  existing `alias.getOrElse(location)` fallback then agrees with the new
  `ColumnRef.qualifier` by construction, so this is byte-for-byte
  unaffected for every plan with no such collision (confirmed by a
  dedicated regression test asserting exactly this). Regression-tested by
  `MultiCatalogQualifierSpec.scala` (real dual-catalog Iceberg session):
  exact-value assertions on the resulting qualifiers/aliases (not merely
  inequality), the decisive fingerprint-level test for the cross-catalog
  case, the analogous same-catalog bare-self-join case, and the
  no-collision byte-for-byte-unaffected case — all confirmed to fail
  against the pre-fix code by temporarily reverting the change and
  rerunning. One existing test (`ExpressionTranslationSpec`'s "multiple
  independent references to the same input column..." test) asserted the
  old, buggy `qualifier.isEmpty` behavior for an ordinary bare CSV read as
  if it were correct; updated to assert the new, intentional qualifier
  value instead now that this fix means a bare leaf's `ColumnRef.qualifier`
  is populated even when there's only one occurrence to disambiguate. A
  whole-file-scoped `sbt stryker --mutate "SparkPlanAdapter.scala"` run
  scored 83.72% (of total; 85.71% of covered code) — above CLAUDE.md's 70%
  bar — with one apparent survivor inside this fix's own new code
  (`isBare`'s `attrs.forall(...)` mutated to `.exists(...)`), verified by
  hand to be a genuine equivalent mutant, not a real gap: manually applying
  the mutation and rerunning the full 424-test `spark-adapter` suite
  produced zero failures, because `exprId` is unique per attribute
  instance, so a single relation leaf's own output attributes are always
  either all covered or all uncovered by the `SubqueryAlias` pass, never a
  mix — documented as such directly in `isBare`'s own code comment. Every
  other survivor that run reported sits in pre-existing, untouched code
  elsewhere in this large file (the generic `BaseRelation` fallback,
  various format-detection diagnostics) — unrelated to this change and out
  of this fix's scope, the same "single-file-scoped Stryker run surfaces
  pre-existing gaps too" caveat the self-join fix's own mutation-testing
  entry above already documents.
- **A systematic re-check of every `location = ...` construction site in
  `SparkPlanAdapter.scala`/`WriteCommandSupport.scala` (prompted by the
  three toString-embeds-exprId bugs above all sharing one root cause) found
  two more real instances of the identical pattern, and two further sites
  that share the same *risk class* but were not confirmed reachable.**
  Confirmed and fixed:
  - **`WriteCommandSupport.deltaRowLevelDml`'s fallback for a Delta MERGE/
    UPDATE/DELETE whose target has no `catalogTable`** (a path-based, not
    catalog-registered, Delta table — `MERGE INTO delta.`path`` or
    `UPDATE delta.`path` SET ...`) **used `target.toString`, the same raw-
    `LogicalPlan.toString` instability as `deleteFromTable`'s fallback.**
    Unlike that fallback, this one's reachability needed no speculation:
    `catalogTable` being `None` for a path-based Delta DML target was
    confirmed directly, and so was the instability itself — two separate,
    otherwise-identical path-based Delta tables (necessarily allocated
    different `exprId`s, Spark's `exprId` counter being session-global and
    monotonic) produced two different raw `target.toString` values (e.g. a
    `SubqueryAlias` recursing into `Relation [id#348L,v#349L] parquet` for
    one, `Relation [id#1762L,v#1763L] parquet` for the other) while
    `.canonicalized` (which also strips the `SubqueryAlias` wrapper via its
    own `EliminateSubqueryAliases` rule) rendered both identically as
    `Relation [none#0L,none#1L] parquet`. Fixed by switching to
    `target.canonicalized.toString`, mirroring `deleteFromTable`'s own fix.
    Regression-tested by extending `ContractEnforcementRuleSpec`'s existing
    "path-based DML op with no catalog table" test (previously only
    checked that a diagnostic was reported, not location stability) to run
    the identical `UPDATE delta.`path`` against two separate, equivalently-
    shaped path tables and assert the resulting locations are equal —
    confirmed to fail against the pre-fix code by temporarily reverting the
    one-line change and rerunning.
    Later superseded for the case that prompted it: a path-based Delta table's
    target is a relation over the table's own directory, whose file index
    reports that directory as its root path, so the DML is now located at the
    path itself (no diagnostic), each table at its own. The canonicalized
    text stays only for a target with neither a catalog location nor a file
    index; the lineage cross-check (docs/OPENLINEAGE.md, section 11) found
    that a correct path-based `MERGE` was being refused.
  - **`WriteCommandSupport.insertIntoHiveDir`'s fallback for `INSERT ...
    DIRECTORY` with no resolved storage location used `plan.toString`, the
    same instability class.** Its own reachability is, like
    `deleteFromTable`'s original fallback, unconfirmed against a real
    analyzed plan — Hive's `INSERT ... DIRECTORY` SQL syntax always
    supplies a literal path, so `storage.locationUri` being `None` wasn't
    reproduced end to end. Fixed on the same defensive, "fix on the same
    principle regardless" basis `deleteFromTable`'s own fallback originally
    was (before *that* one turned out to matter for a different write
    shape) — the fix itself (switching to `plan.canonicalized.toString`)
    carries no risk of its own, `LogicalPlan.canonicalized` being a
    standard, already-used-elsewhere-in-this-file operation on any resolved
    plan. Regression-tested by `HiveConnectorSpec`'s new
    "insertIntoHiveDir fallback location is stable" test — a real
    `org.apache.spark.sql.hive.execution.InsertIntoHiveDirCommand`
    constructed directly (`spark-hive` is already a test-scope dependency
    of this module) with `CatalogStorageFormat.empty`, confirmed to fail
    against the pre-fix code the same way.

  A whole-file-scoped `sbt stryker --mutate "WriteCommandSupport.scala"`
  run scored 76.74% — above CLAUDE.md's 70% bar, though below Stryker4s's
  own default informational "low threshold" of 80% (not a project-defined
  gate; `strykerThresholdsBreak` for this module is unrelated to this
  informational warning). Of its 10 survivors, none sit in genuinely new
  logic from either fix above: most are pre-existing, untouched dispatch
  guards elsewhere in this large file (class-name equality checks for
  `createHiveTableAsSelect`/`insertIntoHiveTable`/`insertIntoHiveDir`/
  `deltaRowLevelDml`'s own `Function.unlift` guards, `unwrapWriteWrapper`'s
  condition, `streamSinkFormatOf`'s `FileStreamSink` check, an unrelated
  `overwrite` flag) — the same "single-file-scoped Stryker run surfaces
  pre-existing gaps too" pattern already documented above. One survivor
  does sit on a line this fix touched: `deltaRowLevelDml`'s diagnostic
  message text, `if (catalogTable.isDefined) "its table identifier" else
  "the target plan's canonicalized toString"` — but the mutated condition
  only selects which of two *message strings* is shown, never the actual
  `fallback`/`location` value (already fully and independently determined
  by the equivalent `catalogTable.map(...).getOrElse(...)` immediately
  above); confirmed by hand (forcing the condition to both `true`/`false`
  and rerunning) that no test fails, since none asserts the literal
  message text — the same message-text-mutant category CLAUDE.md's own
  Mutation Testing Requirement already names as not worth chasing.
  Documented inline at the mutation's own location.

  Investigated, same risk class, but **not** confirmed reachable by any
  currently-supported connector — left unfixed rather than shipping a
  speculative change with no repro to validate it against, the same
  "retract rather than force it" discipline the self-join gap's own
  `left(...)`/`right(...)` false alarm used:
  - `WriteCommandSupport.v2CreateOrReplaceLocation`'s fallback for a
    `ReplaceTableAsSelect`/`CreateTableAsSelect` whose `name` isn't a
    `ResolvedIdentifier` uses `other.toString` on a plan that, by
    definition, isn't fully resolved — meaning `.canonicalized` (which
    generally assumes a resolved plan) might not even be safe to call
    there without its own empirical check, and after analysis this `name`
    field should always be a `ResolvedIdentifier` for a real V2 write
    reaching this code at all. No construction was found that reaches the
    `other` branch via genuine Spark analysis.
  - `SparkPlanAdapter.locationOf`'s final fallback (`lr.relation.toString`,
    reached for a `HadoopFsRelation` with empty `rootPaths`, or any other
    `BaseRelation` that is neither Hadoop- nor JDBC-backed and has no
    `catalogTable`) has the same theoretical instability
    (`BaseRelation`'s default `toString` is JVM-identity-based unless the
    concrete class overrides it) but no currently-supported connector in
    this module (Delta/Iceberg/ClickHouse/Avro/CSV/JSON/Parquet/JDBC/Hive)
    was found to route through it — every one of them resolves via
    `HadoopFsRelation`, `JDBCRelation`, a populated `catalogTable`, or a
    `DataSourceV2Relation`/`HiveTableRelation` (both handled by their own,
    separate cases). Flagged here for the next connector investigation
    (docs/ADDING_A_SPARK_CONNECTOR.md) to check directly, rather than fixed
    speculatively against a `BaseRelation` shape this repository has no
    real instance of to test against.

Each of the gaps above was found and fixed with the same discipline this
document asks of the code itself: a clean/high mutation score does not,
by itself, prove behavioral coverage of a code path with nothing for
Stryker's own mutators to target (`case (Some(l), Some(_)) => Some(l)` has
no comparison/boolean operator to flip) — the Union/Join gap above is
exactly that shape, and was found by asking "what does this branch
actually do" rather than by trusting an aggregate score. The
binary-literal, exhaustiveness, `rand()`-seed, self-join-alias, and
bare-relation-leaf-qualifier gaps were found the same way: not by running
more tests against the existing code, but by asking what a real Spark
session actually produces — for a literal runtime type, for an unseeded
random-function call, for an unaliased self-join, for a bare `.load()`
read — that this module's tests hadn't yet exercised, and what the
compiler or the canonicalizer would actually let slip through un-flagged.
The self-join gap is also the one place this same discipline
caught its own initial overreach: a first, plausible-looking repro turned
out not to be real once checked against actual Spark execution, and was
retracted rather than shipped as a documented "known limitation."

**MiMa/mutation-testing CI wiring, closed.** `fingerprint/build.sbt` now
sets `mimaPreviousArtifacts`/`versionScheme` (a new `fingerprint/project/
mima.sbt` adds the plugin), `fingerprint` joined `api-compatibility`'s
`for module in contract ir spark-adapter` MiMa-checked list, and a new
`mutation-testing-fingerprint` CI job (mirroring `mutation-testing-ir`
exactly — whole-module Stryker plus the PR-scoped incremental 70% check)
is wired into `summary`'s `needs:`/failure-check. This PR is the one that
first adds `fingerprint/` to the repository, so `api-compatibility` finds
no `base-ref/fingerprint` to diff against and skips it gracefully this one
time — the same position `contract`/`ir`/`spark-adapter`'s own introducing
PR was in (see CLAUDE.md's API Compatibility Requirement); the check runs
for real starting with the next PR that touches this module.

**What's still outstanding**, tracked in ROADMAP.md's fingerprinting
sub-phase rather than repeated here: `fingerprint` joining `contract`/`ir`/
`spark-adapter`'s own Maven Central publishing (Sonatype/PGP) — deferred
per `fingerprint/build.sbt`'s own "FOLLOW-UP" comment, since there is no
previous release to sign or publish against yet. Persistence, publication
(beyond §14's channels), remote comparison, and Spark-plan-extraction
integration remain out of this document's scope entirely, per "Non-goals"
above.

**Spark version upgrade risk (audit).** CLAUDE.md's own "Supporting
Multiple Spark Versions" section already names the underlying gap:
`spark-adapter`'s suite runs against exactly one pinned Spark version
(3.5.1), so anything a future Spark upgrade changes about the *analyzed*
plan's shape is invisible to CI until someone actually performs that
upgrade — it cannot show up as a failing test today. This is a review of
where a real Spark upgrade is likely to change fingerprinting behavior
specifically, based on how Spark's own analyzer has historically evolved,
not a list of things currently broken:

- **The seed-bearing exclusion (`FunctionCatalog`'s `RAND`/`RANDN`; see the `rand()` gap-closing
  entry above) is a closed, two-name list, not a structural detection of
  "this argument is an analyzer-injected seed."** It works today because
  `ResolveRandomSeed` happens to name its rewritten function nodes exactly
  `rand`/`random`/`randn` (case-insensitively) and stores the seed as that
  node's sole child. A future Spark version adding a new seeded built-in
  (Spark has added several new non-deterministic functions across major
  releases — `uuid()` itself and `typedLit`-based helpers being past
  examples) would silently reintroduce the exact same false-positive bug
  for that new function unless someone remembers to extend this list by
  hand; nothing here would fail existing tests, since they only exercise
  the three names known today. The same applies in reverse if a future
  Spark version changes `Rand`/`Randn`'s internal representation to no
  longer expose the seed via `.children` at all (the way `Uuid`/`Shuffle`
  already don't) — the exclusion would become dead code, harmlessly, but
  silently.
- **ANSI mode becoming the default is a real, scheduled Spark change, not
  a hypothetical one** (Spark's own roadmap flips `spark.sql.ansi.enabled`
  to `true` by default starting with Spark 4.0). Historically, toggling
  ANSI mode changes how implicit casts and arithmetic overflow are
  represented in the *analyzed* plan (Catalyst's `Cast` expression already
  carries an eval-mode discriminator — legacy/ANSI/try — precisely because
  this behavior differs by mode). `SparkPlanAdapter`'s `Cast` translation
  does not currently distinguish eval modes. Upgrading Spark and picking
  up the new ANSI default would very plausibly change fingerprints for
  jobs whose own code never changed — arguably *correct* per this
  document's own "same model, same fingerprint" framing (the runtime
  overflow/null behavior genuinely did change), but worth calling out
  explicitly since a team upgrading Spark should expect fingerprint
  churn from this specific cause, not assume something in their job broke.
- **`UnknownPlan`/`UnknownExpression.sourceType` (`getClass.getSimpleName`
  on the untranslated Catalyst node) is hashed, and Catalyst's internal
  class names are not a stability contract Spark makes to anyone.**
  Internal Catalyst classes have been renamed and restructured across
  major versions before (e.g. `DataSourceV2Relation`'s own shape changed
  materially between Spark 3.0 and 3.3, which is why `spark-adapter`
  already has version-specific handling for it — see docs/SPARK_ADAPTER.md).
  Any node that currently falls through to `UnknownPlan`/`UnknownExpression`
  because `spark-adapter` has no dedicated case for it will silently change
  fingerprint whenever the underlying Catalyst class is renamed by a
  version upgrade, purely as a byproduct of the upgrade, not a real change
  to the job. This is inherent to the fallback's design (documented in §8
  as intentionally conservative) and is flagged here as the version-drift
  angle on that same, already-accepted trade-off.
- **Resolved.** A prior pass of this audit flagged
  `AttributeReference.qualifier.lastOption`'s truncation to the final
  namespace segment as a latent multi-catalog collision risk
  (`catalog_a.sales.orders` vs. `catalog_b.sales.orders` sharing a final
  segment name) that would only grow as Spark's multi-catalog support
  matures. Investigated to ground truth against a real dual-catalog
  Iceberg session: that *specific* mechanism turned out not to be
  reachable (every reference with a real multi-part `.qualifier` is
  already wrapped in a `SubqueryAlias` and already disambiguated by
  `computeAliasDisambiguation`'s existing pass), but a broader, more
  severe, and confirmed-real false negative was found by the same
  investigation and fixed — see the "Gap-closing pass" bullet above
  ("bare relation leaf ... got an entirely empty `ColumnRef.qualifier`")
  for the full mechanism, fix, and regression tests. Kept here, marked
  resolved rather than deleted, so this section's own history stays
  legible: the version-upgrade angle that motivated flagging it in the
  first place is now moot for this specific risk (the fix is
  Spark-version-independent, not contingent on multi-catalog adoption
  levels), but the general lesson — a hand-rolled `AttributeReference`
  disambiguation mechanism can have coverage gaps for relation shapes
  nobody thought to check — remains relevant to the next audit pass.
- **`SubqueryAlias`'s default-aliasing behavior for unaliased catalog
  references (the root mechanism behind the self-join alias-collision
  bug above, and the basis of `computeAliasDisambiguation`'s own fix for
  it) is a Catalyst analyzer implementation detail, not a documented
  Spark API contract.** `SparkPlanAdapter`'s translation of it, this
  design's reliance on `Read.alias` being distinct whenever two `Read`s
  are actually different, and the fix's own `plan.collect { case sa:
  SubqueryAlias => sa }` pre-pass all depend on that detail continuing to
  behave the way it does today. A future Spark version could change
  *when* it inserts a default `SubqueryAlias`, or use a different default
  name — Invaract would inherit whatever new behavior results without any
  code change on its side, for better or worse, and no current test would
  catch a regression since only one Spark version is under test.
- **Spark's `DetectAmbiguousSelfJoin` safeguard (`spark.sql.analyzer.
  failAmbiguousSelfJoin`) is itself version-sensitive** — its rule set and
  default have evolved since its introduction in Spark 3.0, and a future
  version could narrow or widen what it catches. Since the self-join
  collision bug above is only reachable in practice when this guard is
  off (by explicit user config) or doesn't cover a given query shape, a
  Spark upgrade that changes this rule's coverage directly changes how
  exposed real users are to that already-documented gap, independent of
  anything in this repository.

None of these are proposed as fixes to make now — the point, consistent
with the rest of this "Implementation notes" section, is that they would
not surface as a CI failure today (single pinned Spark version, no
compatibility matrix — see CLAUDE.md's "Supporting Multiple Spark
Versions") and so are worth a deliberate look the next time `spark-adapter`
takes on a new Spark version, not something to assume will announce itself.
