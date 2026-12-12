// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, Dataset, Field}
import com.invaract.fingerprint.SensitiveColumns
import com.invaract.ir.{ColumnLineage, ColumnRef, Lineage, Plan}

/** One output column's traced lineage (`ir.ColumnLineage`), enriched with
  * the union of every `sensitivityTags` label declared on any contract
  * input field this column transitively derives from.
  *
  * This is reporting, not enforcement: a non-empty `sensitivityTags` here
  * does not by itself fail verification — `StructuralVerifier` never reads
  * `Field.sensitivityTags` at all. It surfaces, for a human or downstream
  * tooling auditing a transformation, which output columns carry data a
  * contract author flagged as sensitive on the input side, even through
  * several transformation steps that say nothing about sensitivity
  * themselves (a `CASE WHEN` derived from a tagged column carries the same
  * tags forward, exactly like a plain rename would).
  */
case class SensitiveColumnLineage(lineage: ColumnLineage, sensitivityTags: Set[String])

/** Cross-references `ir.Lineage`'s traced column provenance against a
  * `Contract`'s declared input `Field.sensitivityTags`, propagating each
  * tagged input field's labels forward to every output column whose
  * `ColumnLineage.sources` resolves to it — directly, or transitively
  * through however many `Cast`/`Arithmetic`/`Conditional`/... steps sit
  * between them, since `Lineage.trace` has already resolved that chain
  * down to the real `Read` columns before this ever runs.
  *
  * Lives in `spark-adapter`, not `ir`: propagation needs both a `Contract`
  * (from the `contract` module) and traced lineage (from `ir`) together,
  * and `ir` deliberately has no dependency on `contract` (see `ir`'s own
  * module doc — an engine-independent transformation IR shouldn't know
  * what a data contract is). `spark-adapter`, which already depends on
  * both to do `StructuralVerifier`'s contract-vs-plan checking, is where a
  * type that needs both concepts belongs.
  */
object SensitivityLineage {

  /** For each entry in `lineage`, the union of `sensitivityTags` declared
    * on every one of `contract`'s input fields that entry's `sources`
    * resolves to — empty when no source is tagged (the common case,
    * for a contract that declares no sensitive fields at all). Order-
    * preserving and 1:1 with `lineage`.
    */
  def propagate(lineage: List[ColumnLineage], contract: Contract): List[SensitiveColumnLineage] =
    propagateResolving(lineage, contract, List(_))

  /** The same propagation, computed from `plan` itself: `Lineage.trace(plan)`, with each traced
    * source's qualifier resolved to the location of the `Read` it stands for through `plan`'s own
    * `Read` nodes (see `PlanRuleVerifier.locationResolver`). Prefer this over the lineage-only
    * overload: a qualifier is the scope Spark reports for a read - an explicit alias
    * (`df.as("orders")`), or `"<location>#<n>"` for a repeated unaliased read - not necessarily the
    * location a contract input declares, so the lineage-only overload contributes no tags for any
    * source read through one. This overload does; a scope shared by reads of different locations
    * stays unresolved (and so untagged) rather than guessed.
    */
  def propagate(plan: Plan, contract: Contract): List[SensitiveColumnLineage] =
  {
    val facts = PlanFacts.of(plan)
    // A source's qualifier resolves to its read's location, which answers to its table name too (`PlanFacts.namesOf`).
    propagateResolving(Lineage.trace(plan), contract, qualifier => facts.namesOf(facts.locationResolver(qualifier)))
  }

  private def propagateResolving(
      lineage: List[ColumnLineage],
      contract: Contract,
      namesOf: String => List[String]
  ): List[SensitiveColumnLineage] = {
    val taggedFields = taggedInputFields(contract)
    lineage.map(cl => SensitiveColumnLineage(cl, cl.sources.flatMap(tagsFor(_, taggedFields, namesOf))))
  }

  /** What `contract` classifies, as a fingerprint's manifest needs it to hide the literals that would reveal classified
    * data (`SensitiveColumns`): a column reference of `plan` reads a classified input field when its name is the field's
    * (without regard to case, as an engine matches a column) and its qualifier resolves to the field's dataset, the
    * same resolution `propagate` uses; and the output fields that declare a tag, by name. `SensitiveColumns.None` for a
    * contract that tags nothing. */
  def sensitiveColumns(plan: Plan, contract: Contract): SensitiveColumns = sensitiveColumns(PlanFacts.of(plan), contract)

  private[verification] def sensitiveColumns(facts: PlanFacts, contract: Contract): SensitiveColumns = {
    val byName = taggedInputFields(contract).groupBy(_._2.name.toLowerCase(java.util.Locale.ROOT)).map { case (n, fs) => n -> fs.map(_._1) }
    val outputs = contract.outputs.flatMap(_.schema.fields.filter(_.sensitivityTags.nonEmpty).map(_.name)).toSet
    if (byName.isEmpty && outputs.isEmpty) SensitiveColumns.None
    else {
      // every canonicalisation asks of each column reference, and a plan refers to the same few: each is answered once
      val answers = scala.collection.mutable.HashMap.empty[(String, String), Boolean]
      new SensitiveColumns(
        ref => ref.qualifier.exists { q =>
          val name = ref.name.toLowerCase(java.util.Locale.ROOT)
          byName.contains(name) && answers.getOrElseUpdate((q, name), {
            val names = facts.namesOf(facts.locationResolver(q))
            byName(name).exists(dataset => LocationMatching.matchesAny(dataset.location, names))
          })
        },
        outputs)
    }
  }

  /** Every (dataset, field) pair among `contract.inputs` whose field
    * declares at least one sensitivity tag — the only fields this
    * propagation ever needs to look up, computed once per call rather than
    * re-scanning every input dataset per source column.
    */
  private def taggedInputFields(contract: Contract): List[(Dataset, Field)] =
    contract.inputs.flatMap(dataset => dataset.schema.fields.filter(_.sensitivityTags.nonEmpty).map(dataset -> _))

  /** `source`'s tags, if `source` resolves — by name, and by
    * location-normalized qualifier (the same matching
    * `StructuralVerifier.locationsMatch` uses for a contract's declared,
    * portable location against Spark's actual reported one; see that
    * method's own doc) — to a tagged input field. A source with no
    * qualifier, or one that doesn't match any tagged input's location at
    * all (e.g. a self-join alias, or a plain untagged column), simply
    * contributes no tags rather than guessing.
    */
  private def tagsFor(source: ColumnRef, taggedFields: List[(Dataset, Field)], namesOf: String => List[String]): Set[String] =
    source.qualifier match {
      case None => Set.empty
      case Some(qualifier) =>
        taggedFields.collect {
          case (dataset, field) if field.name == source.name && LocationMatching.matchesAny(dataset.location, namesOf(qualifier)) =>
            field.sensitivityTags
        }.flatten.toSet
    }
}
