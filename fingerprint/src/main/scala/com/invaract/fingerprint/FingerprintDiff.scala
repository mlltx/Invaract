// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import java.util.Locale

/** One difference between two runs, where it is and what it was and became, written as code (`ManifestPrinter`).
  * `before` is `None` for something added, `after` for something removed; `tag` is the canonical tag of the node it
  * is reported at, when both sides have it (`VersionChanges` reads it). */
final case class Edit(where: List[String], before: Option[String], after: Option[String], tag: Option[String] = None) {
  def place: String = where.mkString(" > ")
}

/** How one output column differs between two runs. */
sealed abstract class ColumnChangeKind(val label: String)
object ColumnChangeKind {
  /** Its values are computed differently (`combined` moved). */
  case object ValueChanged extends ColumnChangeKind("its values are computed differently")
  /** It reads other columns, or reads them another way, with the same expression (`lineage` moved, `expression` not). */
  case object DependenciesChanged extends ColumnChangeKind("it reads other columns")
  /** The code of a function it calls was edited; nothing else about it changed (`code` moved, `combined` not). */
  case object FunctionEdited extends ColumnChangeKind("a function it calls was edited")
  case object Added extends ColumnChangeKind("it is new")
  case object Removed extends ColumnChangeKind("it is gone")
  /** It is computed exactly as a column of the other run that has another name. */
  case object Renamed extends ColumnChangeKind("it was renamed")
}

final case class ColumnChange(column: String, kind: ColumnChangeKind, edits: List[Edit], renamedFrom: Option[String] = None)

/** A function whose code identity differs: `before`/`after` `None` when it was added or removed. */
final case class FunctionChange(function: String, before: Option[String], after: Option[String], usedBy: List[String])

/** The kinds of change, most serious first (`Values`' order is the ranking): a report's `severity` is the most serious
  * it holds, which a CI step can gate on. */
sealed abstract class Severity(val label: String) {
  def rank: Int = Severity.Values.indexOf(this)
}
object Severity {
  case object Incomparable extends Severity("incomparable")
  case object ValueChanged extends Severity("column values changed")
  case object RowsChanged extends Severity("rows changed")
  case object FunctionEdited extends Severity("function code edited")
  case object DependenciesChanged extends Severity("column dependencies changed")
  case object ConfigurationChanged extends Severity("configuration changed")
  case object DatasetsChanged extends Severity("datasets changed")
  case object Rewritten extends Severity("rewritten, equivalent")
  case object Unchanged extends Severity("unchanged")
  lazy val Values: List[Severity] = List(Incomparable, ValueChanged, RowsChanged, FunctionEdited, DependenciesChanged, ConfigurationChanged,
    DatasetsChanged, Rewritten, Unchanged)
}

/** What changed between two runs of a job (docs/FINGERPRINT_CHANGE_REPORTS.md), from their fingerprints and, when both
  * carry one, their manifests: without manifests it says which levels and columns changed; with them, also where and
  * what each change is.
  *
  * @param levels each level of the fingerprint (`logic`, `equivalent`, `code`, `configuration`, `overall`) and whether
  *   it changed
  * @param rows changes to which rows there are (a filter, a join, a grouping's keys, a limit, a MERGE's condition),
  *   which apply to every column
  * @param rewritten `logic` changed and `equivalent` did not: every change is a rewrite Spark treats as the same
  * @param unplaced the levels whose hash moved where the manifests show no change: `logic` (a step of the job, such as
  *   an intermediate column only a filter reads) or `overall` (what it reads or writes, such as a table's catalog). A
  *   moved hash proves a change, so the report never reads as less than it.
  * @param notes what the report could not compare, and why
  */
final case class ChangeReport(
  beforeVersion: Int,
  afterVersion: Int,
  levels: List[(String, Boolean)],
  columns: List[ColumnChange],
  unchangedColumns: List[String],
  rows: List[Edit],
  rewritten: Boolean,
  functions: List[FunctionChange],
  unidentified: List[String],
  settingsRemoved: List[String],
  settingsAdded: List[String],
  datasets: List[Edit],
  upgrade: List[Edit],
  notes: List[String],
  literals: Option[LiteralPolicy] = None,
  detailed: Boolean = true,
  unplaced: Set[String] = Set.empty
) {
  private def levelChanged(level: String): Boolean = levels.exists { case (l, c) => l == level && c }

  /** Whether what it reads and writes changed: from the manifests' writes and the inputs, or, without manifests, from
    * `overall` moving while `logic` did not. */
  def datasetsChanged: Boolean =
    datasets.nonEmpty || unplaced("overall") || (!detailed && levelChanged("overall") && !levelChanged("logic"))

  def configurationChanged: Boolean = settingsRemoved.nonEmpty || settingsAdded.nonEmpty

  /** Whether the rows the job keeps may differ: a change found to them, or a step of the job that changed where the
    * manifests cannot place it. */
  def rowsChanged: Boolean = (rows.nonEmpty || unplaced("logic")) && !rewritten

  def comparable: Boolean = beforeVersion == afterVersion

  def changed: Boolean = levels.exists(_._2) || columns.nonEmpty || !comparable

  /** The most serious kind of change it holds. */
  def severity: Severity =
    if (!comparable && (columns.nonEmpty || rows.nonEmpty || functions.nonEmpty)) Severity.Incomparable
    else if (columns.exists(c => c.kind != ColumnChangeKind.FunctionEdited && c.kind != ColumnChangeKind.DependenciesChanged) && !rewritten) Severity.ValueChanged
    else if (rowsChanged) Severity.RowsChanged
    else if (functions.nonEmpty) Severity.FunctionEdited
    else if (columns.nonEmpty && !rewritten) Severity.DependenciesChanged
    else if (configurationChanged) Severity.ConfigurationChanged
    else if (datasetsChanged) Severity.DatasetsChanged
    else if (rewritten) Severity.Rewritten
    else Severity.Unchanged

  def toMap: Map[String, Any] = Map(
    "changed" -> changed,
    "severity" -> severity.label,
    "versions" -> Map("before" -> beforeVersion, "after" -> afterVersion),
    "levels" -> levels.toMap,
    "columns" -> columns.map(c => Map("column" -> c.column, "change" -> c.kind.label, "renamedFrom" -> c.renamedFrom.orNull,
      "edits" -> c.edits.map(editMap))),
    "unchangedColumns" -> unchangedColumns,
    "rows" -> rows.map(editMap),
    "rewritten" -> rewritten,
    "unplaced" -> unplaced.toList.sorted,
    "functions" -> functions.map(f => Map("function" -> f.function, "before" -> f.before.orNull, "after" -> f.after.orNull, "usedBy" -> f.usedBy)),
    "unidentified" -> unidentified,
    "configuration" -> Map("removed" -> settingsRemoved, "added" -> settingsAdded),
    "datasets" -> datasets.map(editMap),
    "upgrade" -> upgrade.map(editMap),
    "notes" -> notes
  )

  private def editMap(e: Edit): Map[String, Any] = Map("where" -> e.place, "before" -> e.before.orNull, "after" -> e.after.orNull)

  /** The report as a person reads it in a terminal. */
  def render(title: String = "the job"): String = {
    val sb = new StringBuilder
    def line(s: String = ""): Unit = sb.append(s).append('\n')
    val indent = "      "
    // under `all` a value is hidden only because it is next to a classified column (SensitiveColumns)
    def hiddenBecause(policy: LiteralPolicy): String = policy match {
      case LiteralPolicy.All        => "it is next to a column the contract classifies"
      case LiteralPolicy.NoLiterals => "literal policy: hidden"
      case LiteralPolicy.Numeric    => "literal policy: numeric; fingerprintManifest=all shows more, never a value next to a column the contract classifies"
    }
    def edit(e: Edit): Unit = (e.before, e.after) match {
      case (Some(b), Some(a)) if b == a =>
        line(s"$indent$b")
        line(s"$indent  a value here changed; the manifest does not show it (${hiddenBecause(literals.getOrElse(LiteralPolicy.Numeric))})")
      case (Some(b), Some(a)) => line(s"$indent$b"); line(s"$indent  -> $a")
      case (None, Some(a))    => line(s"${indent}added: $a")
      case (Some(b), None)    => line(s"${indent}removed: $b")
      case (None, None)       => ()
    }
    def where(e: Edit, column: Option[String] = None): Unit =
      if (e.where.nonEmpty && !column.contains(e.place)) line(s"$indent(in ${e.place.stripPrefix(column.fold("")(_ + " > "))})")
    def plural(n: Int, one: String) = s"$n $one${if (n == 1) "" else "s"}"
    val summary = List(
      if (columns.nonEmpty) Some(plural(columns.size, "column")) else None,
      if (rows.nonEmpty && !rewritten) Some("the rows it keeps") else None,
      if (unplaced("logic") && !rewritten) Some("a step this report cannot show") else None,
      if (functions.nonEmpty) Some(plural(functions.size, "function")) else None,
      if (configurationChanged) Some("configuration") else None,
      if (datasetsChanged) Some("datasets") else None
    ).flatten
    val headline = severity match {
      case Severity.Unchanged    => "UNCHANGED"
      case Severity.Incomparable => "CHANGED (fingerprinted by two versions of Invaract)"
      case Severity.Rewritten    => "REWRITTEN, SAME MEANING"
      case _                     => "CHANGED"
    }
    line(s"$title: $headline${if (summary.nonEmpty && severity != Severity.Rewritten) " - " + summary.mkString(", ") else ""}")
    line(if (comparable) s"  fingerprint version $beforeVersion on both sides"
         else s"  fingerprint version $beforeVersion before, $afterVersion after: Invaract was upgraded between the runs")
    if (rewritten) line("  Every change is a rewrite Spark treats as the same expression (conditions reordered, comparisons flipped).")
    if (columns.nonEmpty || rows.nonEmpty || unplaced.nonEmpty || functions.nonEmpty || configurationChanged || datasets.nonEmpty) {
      line(); line("What changed")
    }
    columns.foreach { c =>
      line(s"  - Column ${c.column}: ${c.kind.label}${c.renamedFrom.fold("")(f => s" from $f")}") // only a rename has one
      c.edits.foreach { e => edit(e); where(e, Some(s"column ${c.column}")) }
    }
    if (rows.nonEmpty) {
      line(s"  - Rows: ${if (rewritten) "rewritten, keeping the same rows" else "the job keeps different rows (this affects every column)"}")
      rows.foreach { e => edit(e); where(e) }
    }
    if (unplaced("logic"))
      line("  - A step of the job changed where this report cannot show it (an intermediate column that only a filter, " +
        "a join or a grouping reads, for instance): the rows it keeps may differ")
    functions.foreach { f =>
      line(s"  - Function ${f.function}: " + ((f.before, f.after) match {
        case (Some(b), Some(a)) => s"its code was edited\n$indent$b\n$indent  -> $a"
        case (None, _)          => "it is newly called"
        case _                  => "it is no longer called"
      }))
      if (f.usedBy.nonEmpty) line(s"${indent}used by: ${f.usedBy.mkString(", ")}")
    }
    if (configurationChanged) {
      line("  - Configuration: a setting the results depend on changed")
      settingsRemoved.foreach(s => line(s"${indent}was: $s"))
      settingsAdded.foreach(s => line(s"${indent}now: $s"))
    }
    if (datasets.nonEmpty) {
      line("  - Datasets: what it reads or writes changed (the code may be the same)")
      datasets.foreach(edit)
    }
    if (unplaced("overall"))
      line("  - Datasets: what it reads or writes changed where this report cannot show it (a table's catalog, for instance)")
    if (upgrade.nonEmpty) {
      line()
      line("Changed by the Invaract upgrade, not by the job")
      upgrade.foreach { e => edit(e); where(e) }
    }
    val same = List(
      if (unchangedColumns.isEmpty) None
      else if (unchangedColumns.size <= 5) Some(s"${if (unchangedColumns.size == 1) "column" else "columns"} ${ChangeReport.inWords(unchangedColumns)}")
      else Some(plural(unchangedColumns.size, "column")),
      // logic moved for a column, and the manifests show nothing else in it moved: the rows are the same
      if (!levelChanged("logic") || (detailed && comparable && rows.isEmpty && !unplaced("logic"))) Some("the rows it keeps") else None,
      if (!configurationChanged) Some("configuration") else None,
      if (!datasetsChanged && (detailed || !levelChanged("overall"))) Some("the datasets read and written") else None
    ).flatten
    if (same.nonEmpty) { line(); line(s"Unchanged: ${same.mkString("; ")}") }
    if (unidentified.nonEmpty) line(s"Not compared (their code is unknown, so an edit inside them would not show): ${unidentified.mkString(", ")}")
    notes.foreach(n => line(s"Note: $n"))
    sb.toString
  }
}

object ChangeReport {

  /** `a`, `a and b`, `a, b and c`: names as a sentence lists them. */
  def inWords(names: List[String]): String = names match {
    case Nil         => ""
    case List(only)  => only
    case _           => names.init.mkString(", ") + " and " + names.last
  }
}

/** Compares two fingerprints of a job (docs/FINGERPRINT_CHANGE_REPORTS.md): which levels and columns changed, and, from
  * their manifests, where and how - descending both Merkle trees together only where their hashes differ, so a job
  * that did not change costs one comparison, and one that did costs the size of the change. */
object FingerprintDiff {

  /** The maximum number of changes reported in one place (a column, the rows); past it, a note says how many more. */
  val MaxEdits = 20

  def diff(before: TransformationFingerprint, after: TransformationFingerprint): ChangeReport = diff(before, after, VersionChanges.All)

  /** The same, with what each fingerprint version changed (`VersionChanges.All`, unless a test says otherwise). */
  def diff(before: TransformationFingerprint, after: TransformationFingerprint, versions: Map[Int, VersionChanges.Change]): ChangeReport = {
    val notes = scala.collection.mutable.ListBuffer.empty[String]
    val walker = (before.manifest, after.manifest) match {
      case (Some(b), Some(a)) => Some(new Walker(b, a))
      case _ =>
        notes += "a fingerprint without a manifest (spark.invaract.fingerprintManifest) can say which levels and columns changed, not where or how"
        None
    }
    def walked(f: Walker => List[Edit]): List[Edit] = walker.fold(List.empty[Edit])(f)
    def differs(b: Option[Fingerprint], a: Option[Fingerprint]): Boolean = b.map(_.value) != a.map(_.value)
    val logicChanged = differs(before.logic, after.logic)
    val overallChanged = before.overall.value != after.overall.value
    val levels = List(
      "logic" -> logicChanged,
      "equivalent" -> differs(before.equivalent, after.equivalent),
      "code" -> differs(before.code.map(_.fingerprint), after.code.map(_.fingerprint)),
      "configuration" -> differs(before.configuration.map(_.fingerprint), after.configuration.map(_.fingerprint)),
      "overall" -> overallChanged
    )
    val rewritten = logicChanged && before.equivalent.isDefined && !differs(before.equivalent, after.equivalent)

    // -- columns
    val beforeNames = before.outputs.keySet
    val afterNames = after.outputs.keySet
    val removed = (beforeNames -- afterNames).toList.sorted
    val added = (afterNames -- beforeNames).toList.sorted
    val removedByValue = removed.map(r => before.outputs(r).combined -> r).toMap
    val renames = added.flatMap(a => removedByValue.get(after.outputs(a).combined).map(a -> _)).toMap
    def columnEdits(root: String, name: String) = capped(walked(_.edits(root, List(s"column $name"))), s"column $name", notes)
    val shared = (beforeNames intersect afterNames).toList.sorted
    val changedColumns = shared.flatMap { name =>
      val (b, a) = (before.outputs(name), after.outputs(name))
      val change =
        if (b.combined == a.combined) { if (b.code.map(_.value) != a.code.map(_.value)) Some(ColumnChangeKind.FunctionEdited -> "code") else None }
        else if (b.expression == a.expression && b.lineage != a.lineage) Some(ColumnChangeKind.DependenciesChanged -> "lineage")
        else Some(ColumnChangeKind.ValueChanged -> "expression")
      change.map { case (kind, level) => ColumnChange(name, kind, columnEdits(s"output/$name/$level", name)) }
    }
    val columnChanges = changedColumns ++
      added.map(n => renames.get(n).fold(ColumnChange(n, ColumnChangeKind.Added, Nil))(from => ColumnChange(n, ColumnChangeKind.Renamed, Nil, Some(from)))) ++
      removed.filterNot(renames.values.toSet).map(n => ColumnChange(n, ColumnChangeKind.Removed, Nil))
    val changedNames = changedColumns.map(_.column).toSet
    val unchanged = shared.filterNot(changedNames)

    // -- rows: what logic changed outside the output columns
    val rows = if (logicChanged) capped(walked(_.rowEdits), "the rows", notes) else Nil

    // -- functions
    def functionsOf(fp: TransformationFingerprint): Map[String, String] =
      fp.code.toList.flatMap(_.functions).map { f =>
        val at = f.lastIndexOf(' ')
        if (at > 0) f.take(at) -> f.drop(at + 1) else f -> ""
      }.toMap
    val (bf, af) = (functionsOf(before), functionsOf(after))
    val functions = (bf.keySet ++ af.keySet).toList.sorted.flatMap { label =>
      (bf.get(label), af.get(label)) match {
        case (Some(x), Some(y)) if x == y => None
        case (b, a) => Some(FunctionChange(label, b, a, walker.fold(List.empty[String])(_.callers(b, a))))
      }
    }
    val unidentified = (before.code.toList.flatMap(_.unidentified) ++ after.code.toList.flatMap(_.unidentified)).distinct.sorted

    // -- configuration
    val (bs, as) = (before.configuration.map(_.settings).getOrElse(Nil), after.configuration.map(_.settings).getOrElse(Nil))
    if (before.configuration.isEmpty != after.configuration.isEmpty) notes += "only one side reports the configuration its results depend on"

    // -- datasets
    def location(key: String) = key.take(math.max(0, key.lastIndexOf('#')))
    val inputs = (before.inputs.keySet -- after.inputs.keySet).toList.sorted.map(k => Edit(List("read"), Some(location(k)), None)) ++
      (after.inputs.keySet -- before.inputs.keySet).toList.sorted.map(k => Edit(List("read"), None, Some(location(k))))
    val datasets = inputs ++ walked(_.writeEdits)

    // -- an upgrade between the runs
    // An edit a version between the two explains is listed apart, as the upgrade's; a column all of whose edits it
    // explains is not listed as changed.
    val upgraded = (e: Edit) => VersionChanges.explains(before.version, after.version, e, versions)
    if (before.version != after.version)
      notes += s"fingerprint versions ${before.version} and ${after.version} fingerprint some things differently; the changes the upgrade explains are listed apart"
    val (upgradeRows, jobRows) = rows.partition(upgraded)
    val upgradeColumns = columnChanges.flatMap(_.edits.filter(upgraded))
    val jobColumns = columnChanges.flatMap { c =>
      val kept = c.edits.filterNot(upgraded)
      if (c.edits.nonEmpty && kept.isEmpty) None else Some(c.copy(edits = kept))
    }
    val jobNames = jobColumns.map(_.column).toSet
    val unchangedColumns = unchanged ++ columnChanges.map(_.column).filterNot(jobNames)

    // -- a moved hash the manifests place nowhere is still a change
    val placed = walker.isDefined && before.version == after.version
    val unplaced = Set(
      // the write's format and mode are in logic too, and are the datasets' part when they changed
      "logic" -> (placed && logicChanged && !rewritten && columnChanges.isEmpty && rows.isEmpty && datasets.isEmpty),
      "overall" -> (placed && overallChanged && !logicChanged && datasets.isEmpty)
    ).collect { case (level, true) => level }

    ChangeReport(before.version, after.version, levels, jobColumns, unchangedColumns.sorted, jobRows, rewritten, functions, unidentified,
      bs.diff(as), as.diff(bs), datasets, upgradeColumns ++ upgradeRows, notes.toList, after.manifest.map(_.literals), walker.isDefined,
      unplaced)
  }

  private def capped(edits: List[Edit], where: String, notes: scala.collection.mutable.ListBuffer[String]): List[Edit] = {
    if (edits.size > MaxEdits) notes += s"${edits.size - MaxEdits} more changes in $where are not listed"
    edits.take(MaxEdits)
  }

  /** Walks two manifests' trees together. */
  private final class Walker(before: FingerprintManifest, after: FingerprintManifest) {
    private val printBefore = new ManifestPrinter(before)
    private val printAfter = new ManifestPrinter(after)
    private type Work = scala.collection.mutable.ArrayStack[(Option[String], Option[String], List[String])]
    private type Out = scala.collection.mutable.ListBuffer[Edit]

    /** The tags whose difference is shown at the node above them, so a report shows `amount * 0.9 -> amount * 0.95`
      * rather than `0.9 -> 0.95`. */
    private val Small = Set("Literal", "ColumnReference", "ColumnRef", "Option", "Code", "Int", "Decimal", "Double", "Float", "Boolean",
      "String", "Binary", "Null", "UnrecognizedLiteralValueType")
    /** The plan nodes: each starts the place a change is named by over (`filter > condition`, not the plan's spine). */
    private val PlanTags = Set("Read", "Write", "Project", "Filter", "Join", "Aggregate", "Union", "Sort", "Limit", "Window", "Generate",
      "Expand", "UnknownPlan", "Transformation", "RowMutation")
    /** The plan nodes whose fields after the fixed ones are columns. A column that changed shows in every output
      * computed from it, which `edits` of the outputs reports; what decides the rows are the fixed fields (the input,
      * a grouping's keys, a window's partitioning). */
    private val ColumnLists = Set("Project", "Aggregate", "Window")
    /** The nodes that are no place of their own: a column's expression-and-lineage pair, a named column's value. */
    private val Transparent = Set("Combined", "NamedExpr")
    /** How a plan node is named where a change is (`filter > condition`). */
    private val Labels = Map("Aggregate" -> "grouping", "Project" -> "select", "Transformation" -> "job", "RowMutation" -> "row mutation")

    private def small(m: FingerprintManifest, h: String): Boolean = m.node(h).forall(n => n.isLeaf || n.tag.exists(Small))
    private def whole(where: List[String], b: String, a: String, tag: Option[String] = None): Edit =
      Edit(where, Some(printBefore.render(b)), Some(printAfter.render(a)), tag)

    /** Every smallest change between `root`'s trees, each with where it is, under `under`. */
    def edits(root: String, under: List[String]): List[Edit] = walk(root, under, rows = false)

    /** What changed in `logic` that decides the rows: everything but the write's own fields (the datasets' part,
      * `writeEdits`) and the columns of a plan node (`ColumnLists`). */
    def rowEdits: List[Edit] = walk("logic", Nil, rows = true)

    private def walk(root: String, under: List[String], rows: Boolean): List[Edit] = {
      val out: Out = scala.collection.mutable.ListBuffer.empty
      val work: Work = scala.collection.mutable.ArrayStack((before.roots.get(root), after.roots.get(root), under))
      // Each pair of differing nodes is compared once: a subtree shared by two parents at each of many levels (a job that
      // joins a dataset with itself again and again) is reached by exponentially many paths, and reported at the first.
      val compared = scala.collection.mutable.HashSet.empty[(String, String)]
      while (work.nonEmpty) {
        val (bh, ah, where) = work.pop()
        (bh, ah) match {
          case (Some(x), Some(y)) if x == y => ()
          case (Some(x), Some(y)) if !compared.add((x, y)) => ()
          case (None, None)                 => ()
          case (Some(x), None)              => out += Edit(where, Some(printBefore.render(x)), None)
          case (None, Some(y))              => out += Edit(where, None, Some(printAfter.render(y)))
          case (Some(x), Some(y)) =>
            (before.node(x), after.node(y)) match {
              case (Some(ManifestNode(Some(tag), bc, _)), Some(ManifestNode(Some(other), ac, _))) if tag == other =>
                val here = if (PlanTags(tag) || where.isEmpty) List(Labels.getOrElse(tag, tag.toLowerCase(Locale.ROOT))) else where
                if (TagSchema.SetLike(tag)) asSets(tag, bc, ac, here, work, out)
                else if (rows && tag == "Write") work.push((bc.lift(1), ac.lift(1), here))
                else if (rows && ColumnLists(tag)) fixedFields(tag, bc, ac, here, work)
                else if (bc.size == ac.size) byPosition(tag, x, y, bc, ac, where, here, work, out)
                else aligned(bc, ac, here, work, out)
              case _ => out += whole(where, x, y)
            }
        }
      }
      out.toList
    }

    /** A set's members: one swapped for another is compared further; otherwise each added and removed is listed. */
    private def asSets(tag: String, bc: List[String], ac: List[String], here: List[String], work: Work, out: Out): Unit = {
      val (removed, added) = (bc.diff(ac), ac.diff(bc))
      if (removed.size == 1 && added.size == 1) work.push((removed.headOption, added.headOption, here :+ TagSchema.of(tag).repeated.getOrElse(tag)))
      else {
        removed.foreach(r => out += Edit(here, Some(printBefore.render(r)), None))
        added.foreach(r => out += Edit(here, None, Some(printAfter.render(r))))
      }
    }

    private def fixedFields(tag: String, bc: List[String], ac: List[String], here: List[String], work: Work): Unit = {
      val schema = TagSchema.of(tag)
      bc.take(schema.fixed.size).zip(ac).zipWithIndex.foreach { case ((cb, ca), i) =>
        work.push((Some(cb), Some(ca), if (i == 0) here else here :+ schema.role(i)))
      }
    }

    private def byPosition(tag: String, x: String, y: String, bc: List[String], ac: List[String], where: List[String], here: List[String],
                           work: Work, out: Out): Unit = {
      val differing = bc.zip(ac).zipWithIndex.filter { case ((cb, ca), _) => cb != ca }
      // An expression shown whole when its change is not one part of it: only small parts changed, or more than one
      // part did (`a AND b` -> `b AND a` reads as that, not as four edits of its operands)
      if (!PlanTags(tag) && !Transparent(tag) &&
          (differing.size > 1 || differing.forall { case ((cb, ca), _) => small(before, cb) && small(after, ca) }))
        out += whole(where, x, y, Some(tag))
      else differing.reverse.foreach { case ((cb, ca), i) =>
        work.push((Some(cb), Some(ca), if (Transparent(tag)) here else here :+ TagSchema.of(tag).role(i)))
      }
    }

    /** A list whose length changed: its longest common run kept, the rest paired in order where both sides have one. */
    private def aligned(bc: List[String], ac: List[String], here: List[String], work: Work, out: Out): Unit = {
      val (bs, as) = (bc.toVector, ac.toVector)
      val (onlyBefore, onlyAfter) = (scala.collection.mutable.ListBuffer.empty[String], scala.collection.mutable.ListBuffer.empty[String])
      def flush(): Unit = {
        onlyBefore.toList.map(Some(_)).zipAll(onlyAfter.toList.map(Some(_)), None, None).foreach {
          case (Some(p), None) => out += Edit(here, Some(printBefore.render(p)), None)
          case (None, Some(q)) => out += Edit(here, None, Some(printAfter.render(q)))
          case (p, q)          => work.push((p, q, here))
        }
        onlyBefore.clear(); onlyAfter.clear()
      }
      var (i, j) = (0, 0)
      lcs(bs, as).foreach { c =>
        while (bs(i) != c) { onlyBefore += bs(i); i += 1 }
        while (as(j) != c) { onlyAfter += as(j); j += 1 }
        flush(); i += 1; j += 1
      }
      onlyBefore ++= bs.drop(i); onlyAfter ++= as.drop(j)
      flush()
    }

    /** What changed about the write: where, in which format, in which mode, in which catalog. From `overall`, which
      * names the datasets. */
    def writeEdits: List[Edit] = {
      def write(m: FingerprintManifest): Option[ManifestNode] = {
        val root = m.roots.get("overall").flatMap(m.node)
        val plan = root.filter(_.tag.contains("Transformation")).flatMap(_.children.headOption).flatMap(m.node).orElse(root)
        plan.filter(_.tag.contains("Write"))
      }
      (write(before), write(after)) match {
        case (Some(wb), Some(wa)) =>
          List(0 -> "write location", 2 -> "write format", 3 -> "save mode", 4 -> "write catalog").flatMap { case (i, what) =>
            val (cb, ca) = (wb.children.lift(i), wa.children.lift(i))
            if (cb == ca) None
            else Some(Edit(List(what), cb.map(printBefore.render), ca.map(printAfter.render)))
          }
        case _ => Nil
      }
    }

    /** The output columns whose code calls the function with identity `before` (in the earlier run) or `after` (in the
      * later one): read from each column's `code` tree, where a function's call carries its code identity. */
    def callers(before: Option[String], after: Option[String]): List[String] = {
      def calling(m: FingerprintManifest, identity: Option[String]): Set[String] = identity.fold(Set.empty[String]) { id =>
        m.outputColumns.filter(column => m.roots.get(s"output/$column/code").exists(root => codes(m, root).contains(id))).toSet
      }
      (calling(this.before, before) ++ calling(this.after, after)).toList.sorted
    }

    /** The code identities under `root`: the leaf of every `Code` node. */
    private def codes(m: FingerprintManifest, root: String): Set[String] = {
      val seen = scala.collection.mutable.HashSet.empty[String]
      val found = scala.collection.mutable.HashSet.empty[String]
      val stack = scala.collection.mutable.Stack(root)
      while (stack.nonEmpty) {
        val h = stack.pop()
        if (seen.add(h)) m.node(h).foreach {
          case ManifestNode(Some("Code"), children, _) => children.headOption.flatMap(m.node).flatMap(_.display).foreach(found += _)
          case n                                        => n.children.foreach(stack.push)
        }
      }
      found.toSet
    }

    /** The most cells the longest-common-subsequence table may have (`lcs`): two lists of a few thousand each. */
    private val MaxAlignment = 4000000L

    /** The longest common subsequence of two lists of hashes (the children of one node: a select's columns, a union's
      * branches). Lists too long for its table (`MaxAlignment`) keep only what they share at the start and the end. */
    private def lcs(xs: Vector[String], ys: Vector[String]): List[String] =
      if (xs.size.toLong * ys.size > MaxAlignment) {
        val prefix = xs.zip(ys).takeWhile { case (x, y) => x == y }.map(_._1)
        val rest = math.min(xs.size, ys.size) - prefix.size
        val suffix = xs.reverseIterator.zip(ys.reverseIterator).take(rest).takeWhile { case (x, y) => x == y }.map(_._1).toList.reverse
        (prefix ++ suffix).toList
      } else lcsTable(xs, ys)

    private def lcsTable(xs: Vector[String], ys: Vector[String]): List[String] = {
      val table = Array.ofDim[Int](xs.size + 1, ys.size + 1)
      for (i <- xs.indices.reverse; j <- ys.indices.reverse)
        table(i)(j) = if (xs(i) == ys(j)) table(i + 1)(j + 1) + 1 else math.max(table(i + 1)(j), table(i)(j + 1))
      val out = scala.collection.mutable.ListBuffer.empty[String]
      var (i, j) = (0, 0)
      while (i < xs.size && j < ys.size) {
        if (xs(i) == ys(j)) { out += xs(i); i += 1; j += 1 }
        else if (table(i + 1)(j) >= table(i)(j + 1)) i += 1
        else j += 1
      }
      out.toList
    }
  }
}

/** What each fingerprint version changed about how a job is fingerprinted (docs/FINGERPRINT_CHANGE_REPORTS.md,
  * "Comparing across an Invaract upgrade"): the canonical tags whose nodes it fingerprints differently. A report across
  * two versions lists a change at such a node apart, as the upgrade's, rather than the job's. Every bump of
  * `FingerprintHasher.CurrentVersion` adds its entry here, and `FingerprintDiffSpec` fails when the current version has
  * none.
  */
object VersionChanges {

  /** @param description what the version changed, as a person reads it
    * @param tags the canonical tags of the nodes it fingerprints differently: a change found at one of them, between
    *   the versions, may be the upgrade's */
  final case class Change(description: String, tags: Set[String])

  /** Version 6 is the first to publish a manifest, so it is the first a report can compare in detail: no version
    * before it is ever compared node by node. */
  val All: Map[Int, Change] = Map(
    6 -> Change("the first version whose fingerprints carry a manifest", Set.empty),
    // no tag: it moves the name in a few queries' column references, and naming the tag would put every change of a column down to it
    7 -> Change("the name of an aggregate HAVING or ORDER BY uses in a query that reads a table twice", Set.empty)
  )

  /** Whether a version after `from`, up to `to` (either way round), changed how the node `edit` is at is fingerprinted. */
  def explains(from: Int, to: Int, edit: Edit, changes: Map[Int, Change] = All): Boolean =
    ((math.min(from, to) + 1) to math.max(from, to)).exists(v => changes.get(v).exists(c => edit.tag.exists(c.tags)))
}
