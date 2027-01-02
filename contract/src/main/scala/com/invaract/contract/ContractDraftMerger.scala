// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.util.Locale

/** Why `ContractDraftMerger.merge` refused to produce a contract. Every one is
  * a fact about the drafts, reported instead of resolved by guessing.
  */
sealed trait MergeConflict {

  /** The (normalized) dataset location the conflict is about, when there is one. */
  def location: Option[String]

  def message: String
}

object MergeConflict {

  /** The columns `schemas` give different types to, each with the types. */
  private def differingTypes(schemas: List[Schema]): String = {
    val columnOf = ContractDraftMerger.columnKey(schemas)
    "different types of " + schemas.flatMap(_.fields).groupBy(f => columnOf(f.name)).toList.sortBy(_._1)
      .map { case (name, fields) => name -> fields.map(_.fieldType).distinct }.filter(_._2.size > 1)
      .map { case (name, types) => s"column '$name' (${types.mkString(" and ")})" }.mkString(", ")
  }

  /** One column of an input location was read with different types. */
  final case class InputSchemaConflict(loc: String, schemas: List[Schema]) extends MergeConflict {
    def location: Option[String] = Some(loc)
    def message: String =
      s"input '$loc' was read with ${MergeConflict.differingTypes(schemas)}; " +
        "reconcile the drafts (re-run against the same data, or fix the stale one) and merge again. A job that works the types out from " +
        "the data (inferSchema) gets others when the data changes: give it the schema"
  }

  /** One column of an output location was written with different types. */
  final case class OutputSchemaConflict(loc: String, schemas: List[Schema]) extends MergeConflict {
    def location: Option[String] = Some(loc)
    def message: String =
      s"output '$loc' was written with ${MergeConflict.differingTypes(schemas)}; " +
        "two writes to one location must agree on the type of each column they both write"
  }

  /** A draft that cannot be merged as written (a `derivedFrom` naming an input it doesn't
    * declare, two inputs sharing a name, ...). `draftIndex` is 0-based, in the order given.
    */
  final case class MalformedDraft(draftIndex: Int, message: String) extends MergeConflict {
    def location: Option[String] = None
  }

  /** `merge` was called with no drafts at all. */
  case object NoDrafts extends MergeConflict {
    def location: Option[String] = None
    def message: String = "there are no drafts to merge"
  }

  /** The merged contract failed `ContractValidator` (e.g. every draft was output-less). */
  final case class InvalidResult(message: String) extends MergeConflict {
    def location: Option[String] = None
  }
}

/** What `ContractDraftMerger` made of some drafts: the `contract`, and `notes`, what it leaves undeclared because the writes do not
  * agree on it. Each is a place where the contract asks less than one write alone would let it, so a person promoting it should know. */
final case class MergedDrafts(contract: Contract, notes: List[String])

/** Merges the single-write contract drafts a dry-run produces (one per write, with positional
  * input names `input`, `input_1`, ... and `derivedFrom` naming what that write read) into ONE
  * multi-output contract - the step a job with several writes otherwise makes by hand.
  *
  * '''The merged contract asks nothing of a write that the write did not do.''' It is what the job is enforced with next, so a
  * declaration holds of every write (or read) of the dataset it is made of, or is not made. Where the writes differ:
  *
  *  - a column only some have is `required: false` and nullable, as is one any of them allows a null in, and it keeps the `constraints`
  *    they share. Names that differ in case alone (`id`, `ID`) may or may not be one column to the engine, which a draft does not
  *    say: each is declared, as what holds of them all, unless one write has both;
  *  - `format`, `saveMode`, each `csv` option, the `catalog` and the partition keys are declared when they agree, and left out when
  *    they do not. One write that says nothing of it (the engine could not tell) is enough to leave it out: an engine refuses
  *    a write it cannot hold to what the contract declares;
  *  - an input that a write derived from it did not read is `required: false`, and so is one with another input inside it: a read of
  *    what is in both (every file in `data`, beside `data/orders.csv`) counts as a read of the inner one, and may be all there is. What is derived from the outer one may then be derived from the
  *    inner one.
  *
  * Each of those is in `MergedDrafts.notes`. What no contract can say, that one column has two types, is an `InputSchemaConflict` or
  * an `OutputSchemaConflict`, and nothing is merged.
  *
  * Pure and deterministic: no I/O, no Spark, output order follows first appearance across
  * `drafts` (draft by draft, input by input).
  *
  *  - **Inputs** and **outputs** are one per distinct location (`Locations.canonical`).
  *  - **Names**, unless the drafts' own are kept (`mergeRuns`), are derived from the location (its last folder that is not a partition's or a date's, without extension, or the
  *    last dotted part of a catalog identifier), lower-cased with anything outside `[a-z0-9]`
  *    turned into `_`; a name already taken gets `_2`, `_3`, ... in order of appearance. They
  *    do not depend on which write happened to read a dataset first, or on draft order beyond
  *    that tie-break.
  *  - Every output's `derivedFrom` is the union of what its writes read, rewritten from its drafts' own input names to the merged
  *    names, and `None` ("all inputs") if any of them said so.
  *
  * Also merged: input `description`s (distinct ones, first-appearance order, space-separated),
  * `rules` (distinct), and `extensions`/`customRuleTypes` (the earliest draft's value wins on a
  * key). The result is checked with `ContractValidator`; an invalid one is returned as an
  * `InvalidResult` rather than as a contract.
  */
object ContractDraftMerger {
  import MergeConflict._

  def merge(drafts: List[Contract], id: String, version: ContractVersion): Either[List[MergeConflict], Contract] =
    mergeRuns(List(drafts), id, version).right.map(_.contract)

  /** The same, for the drafts of several runs of one job, each run's in a list of its own: an output that only some of the runs
    * wrote is `required: false`, and a column of an input is required when each of them needed it (`neededByRun`). Datasets the drafts show to be one under a name that changes are declared as one (`aligned`).
    *
    * @param keepNames the drafts' own dataset names are the job's (a Python job reads and writes by name), so they are kept: a location's
    *   is the first a draft gives it */
  def mergeRuns(runs: List[List[Contract]], id: String, version: ContractVersion, keepNames: Boolean = false): Either[List[MergeConflict], MergedDrafts] = {
    val drafts = runs.flatten
    if (drafts.isEmpty) Left(List(NoDrafts))
    else {
      val malformed = drafts.zipWithIndex.flatMap { case (draft, index) => malformations(draft).map(MalformedDraft(index, _)) }
      if (malformed.nonEmpty) Left(malformed)
      else {
        val (same, notes) = aligned(runs.filter(_.nonEmpty), keepNames)
        mergeWellFormed(same, id, version, keepNames).right.map(merged => merged.copy(notes = notes ++ merged.notes))
      }
    }
  }

  /** `runs`, with each dataset the drafts themselves show to be one written so, and a note for each. What one location cannot tell, several
    * can:
    *
    *  - outputs (or inputs) that differ only in the value of a partition folder (`/out/tenant=acme`, `/out/tenant=bolt`) and have the same
    *    columns are one dataset a job writes a tenant at a time: `/out/tenant={any}`, which next month's new tenant is in too;
    *  - a location that is another every run, and differs only in a number (`/state/v17`, then `/state/v18`), is one: `/state/v{number}`.
    *    One run must never have two of them, which are then two datasets (`/out/part1` and `/out/part2`);
    *  - where the engine converts a value to the type a contract declares (`converts`, as the Python package does), a column that is a whole
    *    number one day and, with a value missing, a `double` the next is declared the wider of the two. To any other engine the two types
    *    are a conflict. So is what a run with no value to tell a type by (a file of headers alone) declares, no columns at all: it takes
    *    those the other runs saw, none of them required.
    *
    * A column of an input that one of a run's drafts requires is required by all of that run's (`neededByRun`).
    *
    * Doing it again changes nothing. */
  private[invaract] def aligned(runs: List[List[Contract]], converts: Boolean): (List[List[Contract]], List[String]) = {
    val (folders, folderNotes) = oneFolder(runs.map(neededByRun), sameName = converts)
    val (numbers, numberNotes) = if (runs.size < 2) (folders, Nil) else oneNumber(folders, sameName = converts)
    val (types, typeNotes) = if (converts) oneType(columnsOfOthers(numbers)) else (numbers, Nil)
    (types, folderNotes ++ numberNotes ++ typeNotes)
  }

  private val Roles: List[(String, Contract => List[Dataset])] = List("input" -> (_.inputs), "output" -> (_.outputs))

  private def relocated(runs: List[List[Contract]])(at: (String, Dataset) => Dataset): List[List[Contract]] =
    runs.map(_.map(d => d.copy(inputs = d.inputs.map(at("input", _)), outputs = d.outputs.map(at("output", _)))))

  private def noted(role: String, from: List[String], to: String, why: String): String =
    s"${role}s ${from.take(3).map(l => s"'$l'").mkString(", ")}${if (from.size > 3) s" and ${from.size - 3} more" else ""} are declared as one, '$to': $why"

  /** Each location of `pieces` (one location's, cut alike) put together again, `placeholder` where they differ. */
  private def template(pieces: List[List[String]], placeholder: String => String): List[String] =
    pieces.transpose.map(at => if (at.distinct.size == 1) at.head else placeholder(at.head))

  private def oneFolder(runs: List[List[Contract]], sameName: Boolean): (List[List[Contract]], List[String]) = {
    def folders(location: String) = Locations.canonical(location).split("/", -1).toList
    /** A partition folder that says which it is: `tenant=acme`, not `dt={yyyy-MM-dd}`, which already says every. */
    def nameOf(folder: String): Option[String] =
      Some(folder.indexOf('=')).filter(at => at > 0 && at < folder.length - 1 && !LocationPattern.isPattern(folder)).map(at => folder.take(at + 1))
    val one = Roles.map { case (role, of) =>
      val datasets = runs.flatten.flatMap(of).filter(d => !d.location.startsWith("jdbc:") && folders(d.location).exists(nameOf(_).isDefined))
      role -> datasets.groupBy { d =>
        (folders(d.location).map(f => nameOf(f).getOrElse(f)), d.format.map(_.toLowerCase(Locale.ROOT)), columnTypes(d.schema), if (sameName) d.name else "")
      }.values.toList.map(of => of.map(d => Locations.canonical(d.location)).distinct).filter(_.size > 1)
        .map(places => places -> template(places.map(folders), folder => nameOf(folder).getOrElse(folder) + "{any}").mkString("/"))
    }.toMap
    // two groups of other columns at one template would be one dataset with two schemas: both are left as they are
    val clear = one.map { case (role, groups) => role -> groups.filter(g => groups.count(_._2 == g._2) == 1) }
    val to = clear.map { case (role, groups) => role -> groups.flatMap { case (places, general) => places.map(_ -> general) }.toMap }
    (relocated(runs)((role, d) => to(role).get(Locations.canonical(d.location)).fold(d)(l => d.copy(location = l))),
      clear.toList.flatMap { case (role, groups) => groups.map { case (places, general) =>
        noted(role, places.sorted, general, "they have the same columns, and differ only in a partition's value")
      } }.sorted)
  }

  private val Digits = "[0-9]+".r

  private def oneNumber(runs: List[List[Contract]], sameName: Boolean): (List[List[Contract]], List[String]) = {
    /** A location's text around its numbers and the numbers between, those of what comes before its first folder (a host, a bucket) left in the
      * text. A JDBC location's are its server's and its query's. */
    def cut(location: String): (List[String], List[String]) = {
      val start = "^[A-Za-z][A-Za-z0-9+.-]*://[^/]*".r.findPrefixOf(location).fold(0)(_.length)
      val rest = location.drop(start)
      if (location.startsWith("jdbc:")) (List(location), Nil)
      else {
        val numbers = Digits.findAllMatchIn(rest).toList
        val around = (0 :: numbers.map(_.end)).zip(numbers.map(_.start) :+ rest.length).map { case (from, until) => rest.substring(from, until) }
        ((location.take(start) + around.head) :: around.tail, numbers.map(_.matched))
      }
    }
    def joined(around: List[String], between: List[String]) = around.head + between.zip(around.tail).map { case (n, text) => n + text }.mkString
    val found = Roles.flatMap { case (role, of) =>
      val perRun = runs.map(_.flatMap(of).map(d => d.copy(location = Locations.canonical(d.location))))
      perRun.flatten.groupBy(d => cut(d.location)._1).toList.flatMap { case (around, datasets) =>
        val places = datasets.map(_.location).distinct
        val oneARun = perRun.forall(_.map(_.location).distinct.count(places.contains) <= 1)
        if (places.size < 2 || !oneARun || typesDiffer(datasets.map(Member(0, _))) || (sameName && datasets.map(_.name).distinct.size > 1)) None
        else Some((role, around, places, joined(around, template(places.map(cut(_)._2), _ => "{number}"))))
      }
    }
    // what a job writes under a new number each run it may read back the next, wherever a read alone would not show it
    val to = found.map { case (_, around, _, general) => around -> general }.groupBy(_._1).collect { case (around, generals) if generals.map(_._2).distinct.size == 1 => around -> generals.head._2 }
    val known = to.values.toSet
    (relocated(runs) { (_, d) =>
      val at = Locations.canonical(d.location)
      to.get(cut(at)._1).filter(general => LocationPattern.matcher(general).exists(_(at))).fold(d)(l => d.copy(location = l))
    }, found.collect { case (role, _, places, general) if known(general) => noted(role, places.sorted, general, "no run has two of them, and they differ only in a number") }.sorted)
  }

  /** The columns of `schema` and their types, whatever their order. */
  private def columnTypes(schema: Schema): Set[(String, String, List[Field])] = schema.fields.map(f => (f.name, f.fieldType, f.properties)).toSet

  private val WholeNumbers = List("byte", "short", "integer", "long")

  /** The type that holds the values of each of `types`, if they are numbers that one of them, or a `double`, does. */
  private def widest(types: List[String]): Option[String] = {
    val parsed = types.map(LogicalType.parse)
    def scales = parsed.collect { case Some(LogicalType.DecimalType(_, scale)) => scale }
    def whole = parsed.collect { case Some(LogicalType.DecimalType(precision, scale)) => precision - scale }
    if (types.forall(WholeNumbers.contains)) Some(WholeNumbers(types.map(WholeNumbers.indexOf(_)).max))
    else if (types.forall(t => WholeNumbers.contains(t) || t == "float" || t == "double")) Some("double")
    else if (scales.size == types.size) Some(LogicalType.DecimalType(math.min(38, whole.max + scales.max), scales.max)).map(_.typeName)
    else None
  }

  /** `drafts`, all of one run, with a column of an input that one of them requires required by each: the run needs it. Not by one that
    * found a read without it (`combined`), and passed. */
  private def neededByRun(drafts: List[Contract]): List[Contract] = {
    val needed = drafts.flatMap(_.inputs).groupBy(d => Locations.canonical(d.location)).map { case (at, reads) => at -> neededByAny(reads) }
    drafts.map(d => d.copy(inputs = d.inputs.map(i => needed(Locations.canonical(i.location))(i))))
  }

  private def neededByAny(reads: List[Dataset]): Dataset => Dataset = {
    val columnOf = columnKey(reads.map(_.schema))
    val needed = reads.flatMap(_.schema.fields.filter(_.required).map(f => columnOf(f.name))).toSet
    read => {
      val lacking = read.description.map(d => d.drop(d.indexOfSlice(NotEveryRead))).filter(_.startsWith(NotEveryRead))
      read.copy(schema = Schema(read.schema.fields.map(f =>
        if (needed(columnOf(f.name)) && !lacking.exists(_.contains(quoted(f.name)))) f.copy(required = true) else f)))
    }
  }

  private def columnsOfOthers(runs: List[List[Contract]]): List[List[Contract]] = {
    val seen = Roles.flatMap { case (role, of) =>
      runs.flatten.flatMap(of).filter(_.schema.fields.nonEmpty).groupBy(d => Locations.canonical(d.location)).map { case (at, known) =>
        val fields = known.flatMap(_.schema.fields)
        (role, at) -> fields.map(_.name).distinct.flatMap(name => fields.find(_.name == name)).map(_.copy(required = false, nullable = true, constraints = Nil))
      }
    }.toMap
    relocated(runs)((role, d) => if (d.schema.fields.nonEmpty) d else seen.get((role, Locations.canonical(d.location))).fold(d)(f => d.copy(schema = Schema(f))))
  }

  private def oneType(runs: List[List[Contract]]): (List[List[Contract]], List[String]) = {
    val wider: Map[(String, String, String), (String, List[String])] = Roles.flatMap { case (role, of) =>
      runs.flatten.flatMap(of).flatMap(d => d.schema.fields.map(f => (role, Locations.canonical(d.location), f.name) -> f.fieldType))
        .groupBy(_._1).toList.flatMap { case (column, all) =>
          val types = all.map(_._2).distinct
          if (types.size < 2) None else widest(types).map(w => column -> (w -> types))
        }
    }.toMap
    (relocated(runs)((role, d) => d.copy(schema = Schema(d.schema.fields.map(f =>
      wider.get((role, Locations.canonical(d.location), f.name)).fold(f)(w => f.copy(fieldType = w._1)))))),
      wider.toList.map { case ((role, location, name), (type_, types)) =>
        s"column '$name' of $role '$location' is declared $type_: it is ${types.sorted.mkString(" in one and ")} in another, and is converted to what the contract declares"
      }.sorted)
  }

  /** One write (or read) of a dataset: the draft it is from, and the dataset as that draft declares it. */
  private final case class Member(draft: Int, dataset: Dataset)

  private def mergeWellFormed(runs: List[List[Contract]], id: String, version: ContractVersion, keepNames: Boolean): Either[List[MergeConflict], MergedDrafts] = {
    val drafts = runs.flatten
    val inputGroups = groupByLocation(drafts.map(_.inputs))
    val outputGroups = groupByLocation(drafts.map(_.outputs))

    def nameOf(group: (String, List[Member])) = group._1 -> (if (keepNames) group._2.head.dataset.name else baseName(group._1))

    val conflicts =
      inputGroups.filter(g => typesDiffer(g._2)).map { case (loc, of) => InputSchemaConflict(loc, distinctSchemas(of)) } ++
        outputGroups.filter(g => typesDiffer(g._2)).map { case (loc, of) => OutputSchemaConflict(loc, distinctSchemas(of)) }
    if (conflicts.nonEmpty) Left(conflicts)
    else {
      val inputNames = uniqueNames(inputGroups.map(nameOf))
      val outputNames = uniqueNames(outputGroups.map(nameOf))
      // Each draft's own input name -> the merged name of the location it stands for.
      val renamed: Vector[Map[String, String]] =
        drafts.map(draft => draft.inputs.map(input => input.name -> inputNames(Locations.canonical(input.location))).toMap).toVector
      val order = inputGroups.map(g => inputNames(g._1))
      val locations = inputGroups.map(_._1)
      // the inputs inside each input that has any, by merged name (looked for among the folders above each, not in every pair)
      val inside: Map[String, List[String]] = {
        val known = locations.toSet
        locations.flatMap { inner =>
          inner.indices.filter(i => inner(i) == '/' && i < inner.length - 1).flatMap(i => List(inner.take(i), inner.take(i + 1)))
            .filter(outer => outer != inner && known(outer)).distinct.map(outer => inputNames(outer) -> inputNames(inner))
        }.groupBy(_._1).map { case (outer, pairs) => outer -> pairs.map(_._2) }
      }

      // For each output: what it is derived from, and which of that a write to it did not read.
      val derivations = outputGroups.map { case (loc, members) =>
        val declared = members.map(m => m.dataset.derivedFrom.map(_.map(renamed(m.draft)).toSet))
        val read = members.zip(declared).map { case (m, d) => d.getOrElse(renamed(m.draft).values.toSet) }
        val all = declared.contains(None)
        val derived = if (all) order.toSet else { val named = read.reduce(_ ++ _); named ++ named.flatMap(inside.getOrElse(_, Nil)) }
        loc -> ((if (all) None else Some(order.filter(derived)), derived.filter(name => read.exists(!_(name)))))
      }.toMap
      val optionalInputs = derivations.values.flatMap(_._2).toSet
      val written = runs.map(_.flatMap(_.outputs).map(o => Locations.canonical(o.location)).toSet)

      val inputs = inputGroups.map { case (loc, members) =>
        val datasets = members.map(_.dataset)
        val (agreed, notes) = agreement(s"input '$loc'", datasets)
        val why =
          if (optionalInputs(inputNames(loc))) Some("not every write derived from it reads it")
          else inside.get(inputNames(loc)).map(_.head).map(inner => s"a read of what is in input '$inner' too counts as a read of that one")
        agreed.copy(
          name = inputNames(loc),
          description = Some(datasets.flatMap(_.description).distinct.mkString(" ")).filter(_.nonEmpty),
          required = agreed.required && why.isEmpty
        ) -> (notes ++ why.map(w => s"input '$loc' is not required: $w"))
      }
      val outputs = outputGroups.map { case (loc, members) =>
        val (agreed, notes) = agreement(s"output '$loc'", members.map(_.dataset))
        val sometimes = written.exists(!_(loc))
        agreed.copy(
          name = outputNames(loc),
          derivedFrom = derivations(loc)._1,
          required = agreed.required && !sometimes
        ) -> (notes ++ (if (sometimes) List(s"output '$loc' is not required: ${written.count(_(loc))} of ${written.size} runs wrote it") else Nil))
      }
      val locationPolicies = drafts.flatMap(_.dataLocationPolicy).distinct
      val merged = Contract(
        id = id,
        version = version,
        status = drafts.head.status,
        inputs = inputs.map(_._1),
        outputs = outputs.map(_._1),
        rules = drafts.flatMap(_.rules).distinct,
        extensions = drafts.reverse.foldLeft(Map.empty[String, Any])(_ ++ _.extensions),
        customRuleTypes = drafts.reverse.foldLeft(Map.empty[String, String])(_ ++ _.customRuleTypes),
        dataLocationPolicy = locationPolicies.headOption
      )
      val errors = ContractValidator.validate(merged).errors.map(e => InvalidResult(s"${e.path}: ${e.message}")) ++
        (if (locationPolicies.size > 1) List(InvalidResult(s"dataLocationPolicy: the drafts name different ones (${locationPolicies.mkString(", ")})")) else Nil)
      if (errors.isEmpty) Right(MergedDrafts(merged, (inputs ++ outputs).flatMap(_._2))) else Left(errors)
    }
  }

  private def malformations(draft: Contract): List[String] = {
    val inputNames = draft.inputs.map(_.name)
    val declared = inputNames.toSet
    inputNames.diff(inputNames.distinct).distinct.map(n => s"declares two inputs named '$n'") ++
      draft.outputs.flatMap { output =>
        output.derivedFrom.getOrElse(Nil).distinct.filterNot(declared).map(n =>
          s"output '${output.name}' is derivedFrom '$n', which the draft does not declare as an input"
        )
      }
  }

  /** What holds of every one of `datasets`, several reads of one location by one write, by the rules above, requiring what any of them
    * does. Its description names the columns that not every one of them has, which `neededByRun` goes by. `None` when they give a column
    * different types, or spell it in different cases: the two spellings side by side in one draft would say the engine tells them apart. */
  private[invaract] def combined(datasets: List[Dataset]): Option[Dataset] =
    if (typesDiffer(datasets.map(Member(0, _))) || spellingsDiffer(datasets.map(_.schema))) None
    else {
      val names = datasets.map(_.schema.fields.map(_.name))
      val some = names.flatten.distinct.filterNot(name => names.forall(_.contains(name)))
      val one = agreement("", datasets.map(neededByAny(datasets)))._1
      Some(one.copy(description = if (some.isEmpty) None else Some(s"$NotEveryRead${some.map(quoted).mkString(", ")}.")))
    }

  private val NotEveryRead = "Observed: not every read of it has "
  private def quoted(name: String): String = s"'$name'"

  /** Each draft's datasets, grouped by canonical location, groups (and members) in first-appearance order. */
  private def groupByLocation(drafts: List[List[Dataset]]): List[(String, List[Member])] = {
    val groups = scala.collection.mutable.LinkedHashMap.empty[String, scala.collection.mutable.ListBuffer[Member]]
    for ((datasets, draft) <- drafts.zipWithIndex; dataset <- datasets)
      groups.getOrElseUpdate(Locations.canonical(dataset.location), scala.collection.mutable.ListBuffer.empty) += Member(draft, dataset)
    groups.toList.map { case (location, members) => location -> members.toList }
  }

  private def distinctSchemas(members: List[Member]): List[Schema] = members.map(_.dataset.schema).distinct

  /** Whether two of the schemas give one column different types. */
  private def typesDiffer(members: List[Member]): Boolean = {
    val types = scala.collection.mutable.Map.empty[String, (String, List[Field])]
    val schemas = distinctSchemas(members)
    val columnOf = columnKey(schemas)
    schemas.exists(_.fields.exists { f =>
      val of = (f.fieldType, f.properties)
      types.getOrElseUpdate(columnOf(f.name), of) != of
    })
  }

  /** Whether one of `schemas` has two columns whose names differ in case alone: then to its engine they are two. */
  private[invaract] def tellsCaseApart(schemas: List[Schema]): Boolean =
    schemas.exists(s => s.fields.map(f => LogicalType.nameKey(f.name, caseSensitive = false)).toSet.size < s.fields.map(_.name).toSet.size)

  private def spellingsDiffer(schemas: List[Schema]): Boolean =
    !tellsCaseApart(schemas) && tellsCaseApart(List(Schema(schemas.flatMap(_.fields))))

  /** What a column of `schemas` is known by: two names with one key may be one column. */
  private[contract] def columnKey(schemas: List[Schema]): String => String = {
    val caseSensitive = tellsCaseApart(schemas)
    LogicalType.nameKey(_, caseSensitive)
  }

  /** What `datasets`, every use of one location, all agree on, with a note for each thing they do not. `called` names it in the notes;
    * what one does not say is not declared: its engine could not tell, or it is a merged draft whose writes differed in it. */
  private def agreement(called: String, datasets: List[Dataset]): (Dataset, List[String]) = {
    val first = datasets.head
    val notes = List.newBuilder[String]

    /** The one value the datasets that have one give, if they do not differ. */
    def same[A](what: String, values: List[A])(shown: A => String): Option[A] = values.distinct match {
      case List(value) => Some(value)
      case Nil         => None
      case several     => notes += s"$called declares no $what: it differs (${several.map(shown).mkString(", ")})"; None
    }

    /** What the datasets say of something, or nothing when one of them does not say. */
    def said[A](what: String, of: Dataset => Option[A]): List[A] = {
      val values = datasets.flatMap(of(_))
      if (values.isEmpty || values.size == datasets.size) values
      else { notes += s"$called declares no $what: it is not known of every read or write of it"; Nil }
    }

    val format = same("format", said("format", _.format).map(_.toLowerCase(Locale.ROOT)))(identity).flatMap(f => datasets.flatMap(_.format).find(_.equalsIgnoreCase(f)))
    val saveMode = same("saveMode", said("saveMode", _.saveMode).map(_.toLowerCase(Locale.ROOT)))(identity).flatMap(m => datasets.flatMap(_.saveMode).find(_.equalsIgnoreCase(m)))
    val csvBlocks = said("csv", _.csv)
    val csv = sharedCsv(csvBlocks)
    val csvDropped = CsvOptions.Names.filter(name => csvBlocks.exists(_.declared.exists(_._1 == name)) && !csv.exists(_.declared.exists(_._1 == name)))
    if (csvDropped.nonEmpty) notes += s"$called declares no csv ${csvDropped.mkString(", ")}: not every read or write of it uses the same"
    val catalog = same("catalog", said("catalog", _.catalog))(c => c.table.getOrElse("a catalog"))
    val datasetType = same("type", datasets.flatMap(_.datasetType))(_.name)

    // An overwrite's mode is only compared with partition keys declared, and leaving it out would say `static`: writes that differ in
    // either are left both undeclared.
    val keys = datasets.map(_.partitionKeys).distinct
    val modes = datasets.filter(_.saveMode.forall(_.equalsIgnoreCase(SaveModes.Overwrite))).map(_.effectivePartitionOverwriteMode).distinct
    val partitioned = keys.size == 1 && modes.size < 2
    if (!partitioned)
      notes += (if (keys.size > 1) s"$called declares no partition keys: they differ (${keys.map(k => if (k.isEmpty) "none" else k.mkString(", ")).mkString("; ")})"
                else s"$called declares no partition keys: it is overwritten in both partition modes (${modes.mkString(", ")})")

    val (schema, schemaNotes) = sharedSchema(called, datasets.map(_.schema), partitioned)
    val agreed = first.copy(
      format = format, saveMode = saveMode, csv = csv, catalog = catalog, datasetType = datasetType, schema = schema,
      partitionOverwriteMode =
        if (!partitioned) None else datasets.find(d => modes.contains(d.effectivePartitionOverwriteMode)).getOrElse(first).partitionOverwriteMode,
      required = datasets.forall(_.required)
    )
    (agreed, notes.result() ++ schemaNotes)
  }

  /** The options every one of `all` declares, with the same value. One a CSV block does not declare was left to the engine, which is a
    * value of its own. */
  private def sharedCsv(all: List[CsvOptions]): Option[CsvOptions] = {
    def option[A](of: CsvOptions => Option[A]): Option[A] = all.map(of).distinct match {
      case List(value) => value
      case _           => None
    }
    val shared = CsvOptions(option(_.delimiter), option(_.header), option(_.encoding), option(_.quote), option(_.escape), option(_.nullValue),
      option(_.dateFormat), option(_.timestampFormat))
    if (shared.declared.isEmpty) None else Some(shared)
  }

  /** The columns of `schemas` with what holds of each in all of them (their types agree: `typesDiffer`). A schema that declares no
    * columns does not govern them, so neither can the one that holds of it. */
  private def sharedSchema(called: String, schemas: List[Schema], partitioned: Boolean): (Schema, List[String]) =
    if (schemas.exists(_.fields.isEmpty))
      (Schema(Nil), if (schemas.exists(_.fields.nonEmpty)) List(s"$called declares no columns: the columns of some of its reads or writes are not known") else Nil)
    else {
      val fields = scala.collection.mutable.LinkedHashMap.empty[String, scala.collection.mutable.ListBuffer[Field]]
      schemas.foreach(_.fields.foreach(f => fields.getOrElseUpdate(f.name, scala.collection.mutable.ListBuffer.empty) += f))
      val columnOf = columnKey(schemas)
      val columns = fields.toList.groupBy(f => columnOf(f._1)).map { case (key, same) => key -> same.flatMap(_._2) }
      val shared = fields.toList.map { case (name, ofThisName) =>
        val found = columns(columnOf(name))
        ofThisName.head.copy(
          required = ofThisName.size == schemas.size && ofThisName.forall(_.required),
          // a row one of the others wrote has no value there
          nullable = found.size < schemas.size || found.exists(_.nullable),
          constraints = ofThisName.head.constraints.filter(c => found.forall(_.constraints.contains(c))),
          sensitivityTags = found.flatMap(_.sensitivityTags).toSet,
          partitioned = partitioned && ofThisName.head.partitioned,
          partitionKeyPosition = if (partitioned) ofThisName.head.partitionKeyPosition else None
        )
      }
      val some = fields.toList.collect { case (name, found) if found.size < schemas.size => name }
      (Schema(shared), if (some.isEmpty) Nil else List(s"$called does not require ${some.mkString("'", "', '", "'")}: not every read or write of it has ${if (some.size == 1) "it" else "them"}"))
    }

  /** A name per location: the one given with it, with `_2`, `_3`, ... on a clash, in the order given. */
  private def uniqueNames(locations: List[(String, String)]): Map[String, String] = {
    val taken = scala.collection.mutable.Set.empty[String]
    val next = scala.collection.mutable.Map.empty[String, Int]
    locations.map { case (loc, base) =>
      val name = Iterator.from(next.getOrElse(base, 1)).map { n =>
        next(base) = n + 1
        if (n == 1) base else s"${base}_$n"
      }.find(!taken(_)).get
      taken += name
      loc -> name
    }.toMap
  }

  /** What is left of a folder's name once what changes from run to run is taken out: nothing of `dt={yyyy-MM-dd}` or `{yyyy}`, `orders`
    * of `orders_{yyyyMMdd}`. */
  private def lasting(segment: String): String =
    if (!LocationPattern.isPattern(segment)) segment
    else if (segment.indexOf('=') > 0) ""
    else LocationPattern.withoutPlaceholders(segment)

  private def baseName(location: String): String = {
    val segment =
      if (location.contains('/')) {
        val names = location.split('/').filter(_.nonEmpty).toList.reverse
        val candidates = if (names.exists(LocationPattern.isPattern)) names.map(lasting) else names.take(1)
        // the last folder that names the dataset rather than one day of it
        candidates.map(_.replaceAll("""\.[A-Za-z0-9]+$""", "")).find(sanitized(_).nonEmpty).getOrElse("")
      } else location.split('.').filter(_.nonEmpty).lastOption.map(lasting).getOrElse("") // a catalog identifier: catalog.schema.table
    val name = sanitized(segment)
    if (name.isEmpty) "dataset" else name
  }

  private def sanitized(text: String): String = text.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "_").stripPrefix("_").stripSuffix("_")
}
