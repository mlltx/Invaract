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
  def propagate(lineage: List[ColumnLineage], contract: Contract): List[SensitiveColumnLineage] = {
    val declared = new DeclaredTags(contract, List(_))
    lineage.map(cl => SensitiveColumnLineage(cl, cl.sources.flatMap(s => s.qualifier.toList.flatMap(declared.of(s.name, _).tags))))
  }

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
    val declared = new DeclaredTags(contract, facts.namesOf)
    val locations = facts.reads.map(_.dataset.location).toSet
    // A source's qualifier resolves to its read's location, which answers to its table name too (`PlanFacts.namesOf`).
    def fromSource(source: ColumnRef): Found = source.qualifier.map(facts.locationResolver).filter(locations) match {
      case Some(location) => declared.of(source.name, location)
      case None           => Found(Set.empty, Some(s"'${source.name}' comes from one of several datasets, and the plan does not say which"))
    }
    def fromUntraced(origin: UntracedOrigin): Found = Found(
      origin.datasets.flatMap(declared.anyOf),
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
    * same resolution `propagate` uses; one that no read gives, when a step Invaract cannot see into has classified data
    * beneath it; and the output fields that declare a tag, by name. `SensitiveColumns.None` for a
    * contract that tags nothing. */
  def sensitiveColumns(plan: Plan, contract: Contract): SensitiveColumns = sensitiveColumns(PlanFacts.of(plan), contract)

  private[verification] def sensitiveColumns(facts: PlanFacts, contract: Contract): SensitiveColumns = {
    val outputs = contract.outputs.flatMap(_.schema.fields.filter(allTags(_).nonEmpty).map(_.name)).toSet
    if (!tagsAnInput(contract) && outputs.isEmpty) SensitiveColumns.None
    else {
      val declared = new DeclaredTags(contract, facts.namesOf)
      val locations = facts.reads.map(_.dataset.location).toSet
      // a column no read gives may come through a step Invaract cannot see into: from anything read beneath it, as in `classify`
      val hiddenBeneath = facts.unknownPlans.flatMap(PlanFacts.of(_).reads).exists(read => declared.anyOf(read.dataset.location).nonEmpty)
      new SensitiveColumns(ref => {
        val location = ref.qualifier.map(facts.locationResolver)
        location.exists(declared.of(ref.name, _).tags.nonEmpty) || (hiddenBeneath && !location.exists(locations))
      }, outputs)
    }
  }

  /** Whether any input field of `contract`, at any depth, declares a tag: the only ones this propagation looks for. */
  private[verification] def tagsAnInput(contract: Contract): Boolean = contract.inputs.exists(_.schema.fields.exists(allTags(_).nonEmpty))

  /** `field`'s own tags and those of every field inside it: what reading the whole of it reads. */
  private[verification] def allTags(field: Field): Set[String] = field.sensitivityTags ++ field.properties.flatMap(allTags)

  /** The tags `contract` declares on the columns of its inputs: the one answer everything above goes by. A plan refers to
    * the same few columns again and again, so each is worked out once.
    *
    * @param namesOf every name the dataset at a location answers to (`PlanFacts.namesOf`). */
  private final class DeclaredTags(contract: Contract, namesOf: String => List[String]) {
    private val index = LocationIndex(contract.inputs.map(input => input.location -> new Columns(input)))
    private val inputs = scala.collection.mutable.HashMap.empty[String, List[Columns]]
    private val answers = scala.collection.mutable.HashMap.empty[(String, String), Found]

    private def inputsAt(location: String): List[Columns] = inputs.getOrElseUpdate(location, index.matchingOf(namesOf(location)))

    /** Every tag declared on any column of the dataset at `location`. */
    def anyOf(location: String): Set[String] = inputsAt(location).flatMap(_.tags).toSet

    /** What the column `name` of the dataset at `location` carries: the tags of the field it names, in each input declared
      * there. One that no input declares contributes no tags rather than guessing, and says so. */
    def of(name: String, location: String): Found = answers.getOrElseUpdate((location, name), inputsAt(location) match {
      case Nil => Found(Set.empty, Some(s"'$name' is read from $location, which the contract does not name as an input"))
      case at =>
        val fields = at.flatMap(_.naming(name.toLowerCase(Locale.ROOT)))
        Found(fields.flatMap(_.tags).toSet, if (fields.exists(_.declares)) None else Some(s"the contract does not declare '$name' of ${at.head.name}"))
    })
  }

  /** A field that a name leads to or through: the tags it gives the name, and whether it declares it. */
  private case class Named(tags: Set[String], declares: Boolean)

  /** An input's fields, each by its path in lower case (`who.salary`). */
  private final class Columns(input: Dataset) {
    def name: String = input.name
    lazy val tags: Set[String] = input.schema.fields.flatMap(allTags).toSet

    /** A field with the tags of everything it is inside, and its own. */
    private case class At(path: String, field: Field, carried: Set[String])
    private def under(prefix: String, carried: Set[String], fields: List[Field]): List[At] = fields.flatMap { field =>
      val at = At(prefix + field.name.toLowerCase(Locale.ROOT), field, carried ++ field.sensitivityTags)
      at :: under(at.path + ".", at.carried, field.properties)
    }
    private lazy val byPath: Map[String, List[At]] = under("", Set.empty, input.schema.fields).groupBy(_.path)

    /** The fields `path` leads to, which give it the tags of what is inside them too, and those it leads through. A struct
      * the contract gives no fields for declares whatever is in it. */
    def naming(path: String): List[Named] =
      byPath.getOrElse(path, Nil).map(at => Named(at.carried ++ allTags(at.field), declares = true)) ++
        path.indices.filter(path(_) == '.').flatMap(i => byPath.getOrElse(path.take(i), Nil)).map(at => Named(at.carried, at.field.properties.isEmpty))
  }
}
