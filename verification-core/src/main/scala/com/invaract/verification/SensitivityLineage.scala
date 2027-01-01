// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, Dataset, Field}
import com.invaract.fingerprint.SensitiveColumns
import com.invaract.ir.{ColumnLineage, ColumnRef, Lineage, Plan, Read, UntracedOrigin}

import java.util.Locale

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

/** Which sensitivity tags one output column carries, and whether that is certain (`SensitivityLineage.classify`).
  *
  * @param tags the tags known to reach it.
  * @param unknown why it may carry others, each reason in plain words; empty when `tags` is the whole answer. A column
  *   with no tags and a reason here is not a column known to be safe.
  */
case class ColumnSensitivity(output: String, tags: Set[String], unknown: List[String]) {
  def established: Boolean = unknown.isEmpty
}

/** Cross-references `ir.Lineage`'s traced column provenance against a
  * `Contract`'s declared input `Field.sensitivityTags`, propagating each
  * tagged input field's labels forward to every output column whose
  * `ColumnLineage.sources` resolves to it — directly, or transitively
  * through however many `Cast`/`Arithmetic`/`Conditional`/... steps sit
  * between them, since `Lineage.trace` has already resolved that chain
  * down to the real `Read` columns before this ever runs.
  *
  * Lives in `verification-core`, not `ir`: propagation needs both a `Contract`
  * (from the `contract` module) and traced lineage (from `ir`) together,
  * and `ir` deliberately has no dependency on `contract` (see `ir`'s own
  * module doc — an engine-independent transformation IR shouldn't know
  * what a data contract is). This module, which already depends on
  * both to do `StructuralVerifier`'s contract-vs-plan checking, is where a
  * type that needs both concepts belongs.
  */
object SensitivityLineage {

  /** For each entry in `lineage`, the union of `sensitivityTags` declared
    * on every one of `contract`'s input fields that entry's `sources`
    * resolves to — empty when no source is tagged (the common case,
    * for a contract that declares no sensitive fields at all). Order-
    * preserving and 1:1 with `lineage`. A source that is a whole struct carries
    * the tags of every field in it: `lineage` does not say which was read.
    */
  def propagate(lineage: List[ColumnLineage], contract: Contract): List[SensitiveColumnLineage] =
    lineage.map(cl => SensitiveColumnLineage(cl, cl.sources.flatMap(read(_, contract, List(_)).tags)))

  /** The same propagation, computed from `plan` itself: `Lineage.trace(plan)`, each column with the tags `classify`
    * finds for it. Prefer this over the lineage-only overload: a traced source's qualifier is the scope Spark reports for
    * a read - an explicit alias (`df.as("orders")`), or `"<location>#<n>"` for a repeated unaliased read - not
    * necessarily the location a contract input declares, so the lineage-only overload contributes no tags for any source
    * read through one, and it cannot tell which field of a struct was read, or what lies beneath a step Invaract cannot
    * see into. This overload can; a scope shared by reads of different locations stays unresolved (and so untagged)
    * rather than guessed. Use `classify` to be told when the tags may not be all there are.
    */
  def propagate(plan: Plan, contract: Contract): List[SensitiveColumnLineage] = {
    val lineage = Lineage.trace(plan)
    if (!tagsAnInput(contract)) lineage.map(SensitiveColumnLineage(_, Set.empty))
    else lineage.zip(classify(PlanFacts.of(plan), contract, Lineage.NoReadColumns)).map { case (cl, c) => SensitiveColumnLineage(cl, c.tags) }
  }

  /** Each output column of `plan` with the sensitivity tags that reach it, and every reason there may be others: a source
    * column the contract does not declare, a dataset it does not name, a step Invaract cannot see into (whose column then
    * carries the tags of everything read beneath it). Column names are matched ignoring case, whatever the engine is set
    * to: where two fields differ only in case, both fields' tags count. Empty for a plan that lists no output columns,
    * which says nothing about what it writes.
    *
    * @param readColumns the columns each read is known to have, when the caller knows them (`Lineage.trace`): without
    *   them, a join may attribute a computed column to a read that has no such column, and so report it as undeclared.
    */
  def classify(
      plan: Plan,
      contract: Contract,
      readColumns: Read => Option[Set[String]] = Lineage.NoReadColumns
  ): List[ColumnSensitivity] = classify(PlanFacts.of(plan), contract, readColumns)

  private[verification] def classify(facts: PlanFacts, contract: Contract, readColumns: Read => Option[Set[String]]): List[ColumnSensitivity] = {
    val locations = facts.reads.map(_.dataset.location).toSet
    // A source's qualifier resolves to its read's location, which answers to its table name too (`PlanFacts.namesOf`).
    def fromSource(source: ColumnRef): Found = source.qualifier.map(facts.locationResolver).filter(locations) match {
      case Some(location) => read(source.copy(qualifier = Some(location)), contract, facts.namesOf)
      case None           => Found(Set.empty, Some(s"'${source.name}' comes from one of several datasets, and the plan does not say which"))
    }
    def fromUntraced(origin: UntracedOrigin): Found = Found(
      origin.datasets.flatMap(location => inputsAt(contract, facts.namesOf(location)).flatMap(_.schema.fields.flatMap(allTags))),
      Some(origin.step.fold("the plan does not say where it comes from")(step => s"it comes through $step, which Invaract cannot see into")))

    Lineage.traceOrigins(facts.plan, readColumns).map { column =>
      val found = column.sources.toList.map(fromSource) ++ column.untraced.toList.map(fromUntraced)
      ColumnSensitivity(column.output.name, found.flatMap(_.tags).toSet, found.flatMap(_.unknown).distinct.sorted)
    }
  }

  /** The tags one source is known to carry, and why it may carry others. */
  private case class Found(tags: Set[String], unknown: Option[String])

  /** What `contract` classifies, as a fingerprint's manifest needs it to hide the literals that would reveal classified
    * data (`SensitiveColumns`): a column reference of `plan` reads a classified input field when its name is the field's
    * (without regard to case, as an engine matches a column) and its qualifier resolves to the field's dataset, the
    * same resolution `propagate` uses; and the output fields that declare a tag, by name. `SensitiveColumns.None` for a
    * contract that tags nothing. */
  def sensitiveColumns(plan: Plan, contract: Contract): SensitiveColumns = sensitiveColumns(PlanFacts.of(plan), contract)

  private[verification] def sensitiveColumns(facts: PlanFacts, contract: Contract): SensitiveColumns = {
    // a reference names the column a field is in, so a tag on a field of a struct classifies the struct
    val tagged = for { dataset <- contract.inputs; field <- dataset.schema.fields if allTags(field).nonEmpty } yield field.name.toLowerCase(Locale.ROOT) -> dataset
    val byName = tagged.groupBy(_._1).map { case (n, fs) => n -> fs.map(_._2) }
    val outputs = contract.outputs.flatMap(_.schema.fields.filter(allTags(_).nonEmpty).map(_.name)).toSet
    if (byName.isEmpty && outputs.isEmpty) SensitiveColumns.None
    else {
      // every canonicalisation asks of each column reference, and a plan refers to the same few: each is answered once
      val answers = scala.collection.mutable.HashMap.empty[(String, String), Boolean]
      new SensitiveColumns(
        ref => ref.qualifier.exists { q =>
          val name = ref.name.toLowerCase(Locale.ROOT)
          byName.contains(name) && answers.getOrElseUpdate((q, name), {
            val names = facts.namesOf(facts.locationResolver(q))
            byName(name).exists(dataset => LocationMatching.matchesAny(dataset.location, names))
          })
        },
        outputs)
    }
  }

  /** Whether any input field of `contract`, at any depth, declares a tag: the only ones this propagation looks for. */
  private[verification] def tagsAnInput(contract: Contract): Boolean = contract.inputs.exists(_.schema.fields.exists(allTags(_).nonEmpty))

  /** `field`'s own tags and those of every field inside it: what reading the whole of it reads. */
  private[verification] def allTags(field: Field): Set[String] = field.sensitivityTags ++ field.properties.flatMap(allTags)

  /** The inputs `contract` declares at any of `names`: location-normalized, the same matching
    * `StructuralVerifier.locationsMatch` uses for a contract's declared, portable location against Spark's actual
    * reported one (see that method's own doc). */
  private def inputsAt(contract: Contract, names: List[String]): List[Dataset] =
    contract.inputs.filter(dataset => LocationMatching.matchesAny(dataset.location, names))

  /** What `source` carries: the tags of the field it names, in each input its qualifier matches. A source whose
    * qualifier matches no input at all (e.g. a self-join alias), or that no input declares, contributes no tags rather
    * than guessing, and says so. */
  private def read(source: ColumnRef, contract: Contract, namesOf: String => List[String]): Found = {
    val dataset = source.qualifier.getOrElse("")
    source.qualifier.toList.flatMap(q => inputsAt(contract, namesOf(q))) match {
      case Nil => Found(Set.empty, Some(s"'${source.name}' is read from $dataset, which the contract does not name as an input"))
      case inputs =>
        val fields = inputs.map(input => lookUp(input.schema.fields, source.name.toLowerCase(Locale.ROOT)))
        val undeclared = if (fields.exists(_._2)) None else Some(s"the contract does not declare '${source.name}' of ${inputs.head.name}")
        Found(fields.flatMap(_._1).toSet, undeclared)
    }
  }

  /** The tags of the field of `fields` that `name` (in lower case) names, and whether they declare one: a field by its
    * own name, or one inside a struct by its path (`who.salary`), which carries the tags of what it is inside too. A
    * struct the contract gives no fields for is declared as a whole. */
  private def lookUp(fields: List[Field], name: String): (Set[String], Boolean) = {
    val found = fields.flatMap { field =>
      val own = field.name.toLowerCase(Locale.ROOT)
      if (own == name) Some(allTags(field) -> true)
      else if (!name.startsWith(own + ".")) None
      else if (field.properties.isEmpty) Some(field.sensitivityTags -> true)
      else {
        val (tags, declared) = lookUp(field.properties, name.drop(own.length + 1))
        Some((field.sensitivityTags ++ tags) -> declared)
      }
    }
    (found.flatMap(_._1).toSet, found.exists(_._2))
  }
}
