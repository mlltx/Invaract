// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

sealed trait CompatibilityLevel extends Ordered[CompatibilityLevel] {
  protected def rank: Int
  def compare(that: CompatibilityLevel): Int = rank compare that.rank
}
object CompatibilityLevel {
  case object Patch extends CompatibilityLevel { protected val rank = 0 }
  case object Minor extends CompatibilityLevel { protected val rank = 1 }
  case object Breaking extends CompatibilityLevel { protected val rank = 2 }
}

/** A single detected difference between two versions of a contract. */
case class CompatibilityChange(level: CompatibilityLevel, path: String, description: String)

/** The full set of differences between two contract versions, and the
  * minimum version bump those differences require.
  */
case class CompatibilityReport(changes: List[CompatibilityChange]) {
  def requiredLevel: CompatibilityLevel =
    if (changes.isEmpty) CompatibilityLevel.Patch
    else changes.map(_.level).max

  def isBreaking: Boolean = changes.exists(_.level == CompatibilityLevel.Breaking)
  def breakingChanges: List[CompatibilityChange] = changes.filter(_.level == CompatibilityLevel.Breaking)
}

/** Compares two versions of the same contract and determines whether the
  * declared version bump matches the actual scope of change.
  *
  * Rules (mirroring docs/VERSIONING.md):
  *   - Removing a dataset, removing a field, narrowing a type, tightening
  *     nullability, or adding a new *required* field is a BREAKING change.
  *   - Adding a dataset or an optional field is a MINOR (additive) change.
  *   - Everything else (description/metadata-only changes) is a PATCH change.
  */
object ContractCompatibility {

  def diff(previous: Contract, next: Contract): CompatibilityReport = {
    val idChange =
      if (previous.id != next.id)
        List(CompatibilityChange(
          CompatibilityLevel.Breaking,
          "id",
          s"Contract id changed from '${previous.id}' to '${next.id}'"
        ))
      else Nil

    val changes = idChange ++
      diffDatasets("outputs", previous.outputs, next.outputs) ++
      diffDatasets("inputs", previous.inputs, next.inputs) ++
      diffDerivedFrom(previous, next)

    CompatibilityReport(changes)
  }

  /** Returns human-readable problems if `next.version` does not reflect the
    * scope of change relative to `previous`. An empty list means the bump
    * is consistent with (or more conservative than) the actual changes.
    */
  def verifyVersionBump(previous: Contract, next: Contract): List[String] = {
    val required = diff(previous, next).requiredLevel
    val actualBump = classifyBump(previous.version, next.version)

    if (actualBump < required) {
      val kind = required match {
        case CompatibilityLevel.Breaking => "a MAJOR"
        case CompatibilityLevel.Minor    => "at least a MINOR"
        case CompatibilityLevel.Patch    => "at least a PATCH"
      }
      List(
        s"Changes between ${previous.version} and ${next.version} require $kind version bump, " +
          s"but the declared version only reflects a ${describe(actualBump)} change"
      )
    } else {
      Nil
    }
  }

  private def describe(level: CompatibilityLevel): String = level match {
    case CompatibilityLevel.Breaking => "MAJOR"
    case CompatibilityLevel.Minor    => "MINOR"
    case CompatibilityLevel.Patch    => "PATCH"
  }

  private def classifyBump(oldV: ContractVersion, newV: ContractVersion): CompatibilityLevel = {
    if (newV.major != oldV.major) CompatibilityLevel.Breaking
    else if (newV.minor != oldV.minor) CompatibilityLevel.Minor
    else CompatibilityLevel.Patch
  }

  /** Diffs two named collections by matching entries on `name`, classifying
    * each side-only entry via `onRemoved`/`onAdded` and each matched pair via
    * `onCommon`. Shared by `diffDatasets` and `diffSchema`, which differ only
    * in what "removed", "added", and "changed" mean for a `Dataset` vs. a
    * `Field`.
    */
  private def diffByName[T](previous: List[T], next: List[T])(
    name: T => String,
    onRemoved: (String, T) => CompatibilityChange,
    onAdded: (String, T) => CompatibilityChange,
    onCommon: (String, T, T) => List[CompatibilityChange]
  ): List[CompatibilityChange] = {
    val prevByName = previous.map(t => name(t) -> t).toMap
    val nextByName = next.map(t => name(t) -> t).toMap

    val removed = (prevByName.keySet -- nextByName.keySet).toList.sorted.map(n => onRemoved(n, prevByName(n)))
    val added = (nextByName.keySet -- prevByName.keySet).toList.sorted.map(n => onAdded(n, nextByName(n)))
    val common = (prevByName.keySet intersect nextByName.keySet).toList.sorted.flatMap { n =>
      onCommon(n, prevByName(n), nextByName(n))
    }

    removed ++ added ++ common
  }

  private def diffDatasets(kind: String, previous: List[Dataset], next: List[Dataset]): List[CompatibilityChange] =
    diffByName(previous, next)(
      name = _.name,
      onRemoved = (n, _) =>
        CompatibilityChange(CompatibilityLevel.Breaking, s"$kind.$n", s"Dataset '$n' was removed"),
      onAdded = (n, _) =>
        CompatibilityChange(CompatibilityLevel.Minor, s"$kind.$n", s"Dataset '$n' was added"),
      onCommon = (n, prevDs, nextDs) => {
        val locationChange =
          if (prevDs.location != nextDs.location)
            List(CompatibilityChange(
              CompatibilityLevel.Breaking,
              s"$kind.$n.location",
              s"Location changed from '${prevDs.location}' to '${nextDs.location}'"
            ))
          else Nil

        // Dataset.description is deliberately not diffed here: it is
        // purely documentary (never checked by RuleVerifier/
        // StructuralVerifier - see Dataset's own doc), so unlike format/
        // saveMode/catalog it isn't a constraint a real write has to
        // satisfy, and adding, changing, or removing it can never turn a
        // previously-valid producer/consumer relationship invalid. Every
        // other dataset-level field diffed below is, in some direction, a
        // real constraint on what a write must look like.
        locationChange ++
          diffOptionalConstraint(s"$kind.$n.format", "format", prevDs.format, nextDs.format) ++
          diffOptionalConstraint(s"$kind.$n.saveMode", "saveMode", prevDs.saveMode, nextDs.saveMode) ++
          diffCatalog(s"$kind.$n.catalog", prevDs.catalog, nextDs.catalog) ++
          diffPartitionKeys(s"$kind.$n.schema", prevDs.partitionKeys, nextDs.partitionKeys) ++
          diffOptionalConstraint(s"$kind.$n.partitionOverwriteMode", "partitionOverwriteMode", prevDs.partitionOverwriteMode, nextDs.partitionOverwriteMode) ++
          diffCsv(s"$kind.$n.csv", prevDs.csv, nextDs.csv) ++
          diffRequired(kind, n, prevDs.required, nextDs.required) ++
          diffSchema(s"$kind.$n.schema", prevDs.schema, nextDs.schema)
      }
    )

  /** `Dataset.required`: a job that left an input unread, or an output unwritten, breaks the contract once it is required (BREAKING). An
    * output that no longer is may be missing for whoever reads it (BREAKING too); an input that no longer is asks less of the job. */
  private def diffRequired(kind: String, name: String, previous: Boolean, next: Boolean): List[CompatibilityChange] =
    if (previous == next || (kind == "inputs" && previous)) Nil
    else List(CompatibilityChange(CompatibilityLevel.Breaking, s"$kind.$name.required",
      if (next) s"Dataset '$name' is now required" else s"Dataset '$name' may now be left unwritten"))

  /** Compares the set of inputs an output is *effectively* derived from —
    * `derivedFrom` when declared, otherwise every input its own contract
    * declares (see `Dataset.derivedFrom`) — rather than the raw `Option`, so
    * spelling out the full input list where it was previously left implicit
    * (or vice versa) is correctly a non-change. Any real difference is
    * BREAKING: a newly required input turns an existing producer that never
    * read it into a `MISSING_INPUT`, and a newly excluded one turns its
    * existing read into an `UNDECLARED_INPUT` (under
    * `rejectUndeclaredInputs`) — both change what a valid write must look
    * like, the same "a new constraint a real write must match" reasoning
    * `diffOptionalConstraint` uses.
    */
  private def diffDerivedFrom(previous: Contract, next: Contract): List[CompatibilityChange] =
    for {
      prevOutput <- previous.outputs.sortBy(_.name)
      nextOutput <- next.outputs.find(_.name == prevOutput.name).toList
      // Both unset: nothing about the mapping itself changed, so any
      // difference in the effective sets could only come from an input
      // being added/removed - already classified on its own (Minor/
      // Breaking) by the inputs diff, and unchanged by this feature.
      if prevOutput.derivedFrom.isDefined || nextOutput.derivedFrom.isDefined
      prevSet = previous.inputsFor(prevOutput).map(_.name).toSet
      nextSet = next.inputsFor(nextOutput).map(_.name).toSet
      if prevSet != nextSet
    } yield {
      val added = (nextSet -- prevSet).toList.sorted
      val removed = (prevSet -- nextSet).toList.sorted
      val detail = List(
        if (added.nonEmpty) Some(s"now derived from ${added.map(n => s"'$n'").mkString(", ")}") else None,
        if (removed.nonEmpty) Some(s"no longer derived from ${removed.map(n => s"'$n'").mkString(", ")}") else None
      ).flatten.mkString("; ")
      CompatibilityChange(CompatibilityLevel.Breaking, s"outputs.${prevOutput.name}.derivedFrom", s"Output's input lineage changed: $detail")
    }

  /** `format`/`saveMode` are both "declaring this at all is a new
    * constraint a real write must match" fields (`StructuralVerifier`
    * only compares them when BOTH the contract and the actual write have
    * a value - see its own "unknown information" doc) - so they follow
    * the same asymmetric-tightening-only philosophy `diffSchema`'s own
    * required/nullable checks already use: newly declaring one, or
    * changing its value, can turn an existing valid producer's write
    * invalid (BREAKING); *removing* the declaration only loosens what's
    * checked, so it isn't flagged (a PATCH, the same as a field going
    * from required to optional going unflagged today).
    */
  private def diffOptionalConstraint(path: String, fieldName: String, previous: Option[String], next: Option[String]): List[CompatibilityChange] =
    (previous, next) match {
      case (None, Some(v)) =>
        List(CompatibilityChange(CompatibilityLevel.Breaking, path, s"'$fieldName' is now required to be '$v'"))
      case (Some(p), Some(n)) if p != n =>
        List(CompatibilityChange(CompatibilityLevel.Breaking, path, s"'$fieldName' changed from '$p' to '$n'"))
      case _ => Nil
    }

  /** Each CSV option follows `diffOptionalConstraint`'s philosophy: declaring one, or changing it, can turn a valid read or
    * write invalid (BREAKING); dropping one only loosens what is checked. */
  private def diffCsv(path: String, previous: Option[CsvOptions], next: Option[CsvOptions]): List[CompatibilityChange] = {
    val before = previous.fold(Map.empty[String, String])(_.declared.toMap)
    val after = next.fold(Map.empty[String, String])(_.declared.toMap)
    CsvOptions.Names.flatMap(name => diffOptionalConstraint(s"$path.$name", name, before.get(name), after.get(name)))
  }

  /** The partition keys, in order, follow `diffOptionalConstraint`'s philosophy: a write is checked against them only when
    * some are declared, so declaring them, or changing them or their order, can turn a valid write invalid (BREAKING);
    * declaring none any more only loosens what is checked. */
  private def diffPartitionKeys(path: String, previous: List[String], next: List[String]): List[CompatibilityChange] =
    if (next.isEmpty || previous == next) Nil
    else if (previous.isEmpty) List(CompatibilityChange(CompatibilityLevel.Breaking, path, s"the dataset is now required to be partitioned by ${next.mkString(", ")}"))
    else List(CompatibilityChange(CompatibilityLevel.Breaking, path, s"the partition keys changed from ${previous.mkString(", ")} to ${next.mkString(", ")}"))

  /** Same tightening-only philosophy as `diffOptionalConstraint`, applied
    * to the whole `catalog` block rather than a single scalar - see
    * docs/CONTRACT_MODEL.md's "Version Compatibility" section for the
    * worked examples this mirrors.
    */
  private def diffCatalog(path: String, previous: Option[CatalogRequirement], next: Option[CatalogRequirement]): List[CompatibilityChange] = {
    def isEnforcing(req: CatalogRequirement): Boolean = req.required

    (previous.filter(isEnforcing), next.filter(isEnforcing)) match {
      case (None, Some(_)) =>
        List(CompatibilityChange(CompatibilityLevel.Breaking, path, "Catalog registration is now required"))
      case (Some(p), Some(n)) if p != n =>
        val fields = List(
          if (p.technology != n.technology) Some("technology") else None,
          if (p.catalogName != n.catalogName) Some("catalogName") else None,
          if (p.location != n.location) Some("location") else None,
          if (p.namespace != n.namespace) Some("namespace") else None,
          if (p.table != n.table) Some("table") else None
        ).flatten
        List(CompatibilityChange(
          CompatibilityLevel.Breaking,
          path,
          s"Catalog requirement changed (${fields.mkString(", ")}); an existing write that satisfied the old requirement may no longer satisfy the new one"
        ))
      case _ => Nil
    }
  }

  private def diffSchema(path: String, previous: Schema, next: Schema): List[CompatibilityChange] =
    diffByName(previous.fields, next.fields)(
      name = _.name,
      onRemoved = (n, _) =>
        CompatibilityChange(CompatibilityLevel.Breaking, s"$path.$n", s"Field '$n' was removed"),
      onAdded = (n, field) =>
        if (field.required)
          CompatibilityChange(
            CompatibilityLevel.Breaking,
            s"$path.$n",
            s"Required field '$n' was added without a default; existing producers will fail validation"
          )
        else
          CompatibilityChange(CompatibilityLevel.Minor, s"$path.$n", s"Optional field '$n' was added"),
      onCommon = (n, prevField, nextField) => {
        val typeChange =
          if (prevField.fieldType != nextField.fieldType)
            List(CompatibilityChange(
              CompatibilityLevel.Breaking,
              s"$path.$n.type",
              s"Type changed from '${prevField.fieldType}' to '${nextField.fieldType}'"
            ))
          else Nil

        val requiredChange =
          if (!prevField.required && nextField.required)
            List(CompatibilityChange(
              CompatibilityLevel.Breaking,
              s"$path.$n.required",
              s"Field '$n' changed from optional to required"
            ))
          else Nil

        val nullableChange =
          if (prevField.nullable && !nextField.nullable)
            List(CompatibilityChange(
              CompatibilityLevel.Breaking,
              s"$path.$n.nullable",
              s"Field '$n' changed from nullable to non-nullable"
            ))
          else Nil

        // Only recurse when at least one side actually declares nested fields;
        // two leaf fields would otherwise pay for an empty diff every time.
        val nestedChange =
          if (prevField.properties.nonEmpty || nextField.properties.nonEmpty)
            diffSchema(s"$path.$n", Schema(prevField.properties), Schema(nextField.properties))
          else Nil

        typeChange ++ requiredChange ++ nullableChange ++ nestedChange
      }
    )
}
