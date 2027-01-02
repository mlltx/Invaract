// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractDraftMerger, ContractVersion, CsvText, Dataset, Field, LocationPattern, LogicalSchema, LogicalType, Schema}
import com.invaract.ir.{Lineage, Plan}


/** Builds a starting-point `Contract` from a real write's
  * actually-observed inputs/outputs — the inverse of what
  * `StructuralVerifier` does with an existing contract. Used by
  * `ContractEnforcementRule.dryRun` (ROADMAP.md's "dry-run mode"): rather
  * than verifying a transformation against a contract the caller supplies,
  * dry-run mode has no contract to check against at all, and instead
  * infers what one covering this exact write would look like, so a user
  * exploring a transformation for the first time has something concrete to
  * copy, edit, and turn into a real contract — see docs-site's "Dry-run
  * mode" guide.
  *
  * Deliberately narrow: this infers structure (locations, formats, save
  * mode, field names/types/nullability), never business rules — there is
  * no way to observe "this MERGE must always match on customer_id" from a
  * single execution the way `RuleType`'s rule vocabulary expresses it, so
  * `rules` is always empty in an inferred contract. A user is expected to
  * add rules by hand once they know what they want enforced.
  *
  * A draft is the contract the same job is enforced with next, tomorrow's run included. So it says where the data is, not where one
  * run's was: a date, a UUID or a run's number in a location is drafted as a placeholder (`LocationPattern.generalize`). Two reads
  * of one location (two days' folders, or one table read twice) are one input, declared as what holds of both.
  */
/** The facts about one write `ContractInference` infers a contract's output
  * from — the engine-neutral slice of an adapter's own write description
  * (for Spark, `WriteCommandInfo`).
  *
  * @param outputName what the job itself calls the dataset it writes, and `inputNames` what it calls the one read at each location,
  *   where its engine reads and writes by name: the contract's datasets are then called that
  */
private[invaract] case class InferredWrite(
    location: String,
    format: Option[String],
    saveMode: Option[String],
    outputSchema: LogicalSchema,
    partitioning: Option[WritePartitioning] = None,
    formatOptions: Map[String, Map[String, String]] = Map.empty,
    inputFormats: Map[String, String] = Map.empty,
    outputName: Option[String] = None,
    inputNames: Map[String, String] = Map.empty
)

private[invaract] object ContractInference {

  /** A freshly inferred contract is never something the writer intended to
    * ship as-is — `id`/`version`/`status` are placeholders a user is
    * expected to replace once they've reviewed the inferred inputs/outputs,
    * not a real identity Invaract invented on their behalf.
    */
  val InferredId = "inferred_contract"
  val InferredVersion: ContractVersion = ContractVersion(0, 1, 0)
  val InferredStatus = "draft"

  /** @param write what the engine adapter recognized the write as — see `InferredWrite`.
    * @param inputSchemas every recognized read this write's plan depends on
    *   (location, schema) — the same collection
    *   `ContractEnforcementRule.verifyOrThrow` gathers via `collectInputSchemas`,
    *   reused here rather than re-derived so dry-run mode and real
    *   enforcement can never disagree about what counts as an input.
    * @param plan the write's translated `ir.Plan` (`ContractEnforcementRule.inferOrIgnore`
    *   runs the exact same `SparkPlanAdapter.translate` real enforcement
    *   does), used only to observe each input's usage (see
    *   `observedUsageDescription`'s own doc) — never to assert a declared
    *   `Dataset.datasetType`, which stays `None` for every inferred
    *   dataset regardless of what's observed (see this object's own doc
    *   section 8 of the Input/Output Types spec: an inferred contract
    *   represents observed implementation behavior, not proof of a
    *   semantic role).
    */
  /** The CSV options a read or write was made with, as a draft declares them: none when it reported none, and without any a contract
    * cannot declare (`CsvText.declarable`). */
  private[invaract] def csvOf(options: Option[Map[String, String]]): Option[com.invaract.contract.CsvOptions] =
    options.map(_.filter { case (name, _) => CsvOptionsChecker.Names.contains(name) }).filter(_.nonEmpty).map { o =>
      def character(name: String) = o.get(name).map(c => if (CsvText.isNone(c)) "" else c)
      CsvText.declarable(com.invaract.contract.CsvOptions(
        delimiter = o.get("delimiter"), header = o.get("header").map(_.trim.equalsIgnoreCase("true")), encoding = o.get("encoding"),
        quote = character("quote"), escape = character("escape"), nullValue = o.get("nullValue"), dateFormat = o.get("dateFormat"),
        timestampFormat = o.get("timestampFormat")
      ))
    }.filter(_.declared.nonEmpty)

  /** `reads` with one dataset for each location, in order of first appearance, as one run's location or as every run's (`general`).
    * Reads that give a column different types can only be told apart by where exactly they read; when even that is one place, no
    * columns are declared for it. */
  private def onePerLocation(reads: List[Dataset]): List[Dataset] = {
    def grouped(datasets: List[Dataset], by: Dataset => String): List[List[Dataset]] =
      datasets.map(by).distinct.map { location => datasets.filter(by(_) == location) }
    grouped(reads, d => LocationPattern.generalize(d.location)).flatMap { found =>
      ContractDraftMerger.combined(found) match {
        case Some(one) => List(one.copy(location = LocationPattern.generalize(one.location), description = described(found :+ one)))
        case None =>
          grouped(found, _.location).map { same =>
            val one = ContractDraftMerger.combined(same).getOrElse(same.head.copy(schema = Schema(Nil)))
            one.copy(description = described(same :+ one))
          }
      }
    }
  }

  private def described(reads: List[Dataset]): Option[String] =
    Some(reads.flatMap(_.description).distinct.mkString(" ")).filter(_.nonEmpty)

  def infer(write: InferredWrite, inputSchemas: List[(String, LogicalSchema)], plan: Plan): Contract = infer(write, inputSchemas, plan, plan)

  /** `infer`, with the plan that says in full how the write uses its inputs, where that is not `plan`: a `MERGE`'s clauses. */
  def infer(write: InferredWrite, inputSchemas: List[(String, LogicalSchema)], plan: Plan, usage: Plan): Contract = {
    val locationOf = PlanRuleVerifier.locationResolver(plan)
    val outputContributingQualifiers = Lineage.trace(plan).flatMap(_.sources).flatMap(_.qualifier).toSet.map(locationOf)
    val conditionReferencedQualifiers = PlanRuleVerifier.collectConditionReferences(plan).flatMap(_.qualifier).map(locationOf)
    val use = new ColumnUse(usage, inputSchemas, write.outputSchema)
    val reads = inputSchemas.map { case (location, schema) =>
      val normalizedLocation = normalizeLocation(location)
      val declared = schemaOf(schema)
      Dataset(
        name = write.inputNames.getOrElse(location, ""),
        location = normalizedLocation,
        format = write.inputFormats.get(location), // the format the read used, where the adapter reports it
        schema = declared.copy(fields = declared.fields.map(f => f.copy(required = use.needs(location, f.name)))),
        description = observedUsageDescription(normalizedLocation, outputContributingQualifiers, conditionReferencedQualifiers),
        csv = csvOf(write.formatOptions.get(location))
      )
    }
    val inputsRead = onePerLocation(reads)
    val inputs = inputsRead.zipWithIndex.map { case (input, index) =>
      // two places the job calls by one name are two inputs, and a contract has one of each name
      if (input.name.nonEmpty && !inputsRead.take(index).exists(_.name == input.name)) input else input.copy(name = inputName(index, inputsRead.size))
    }
    // the partition keys the write used, in its order; a dynamic overwrite is said, a static one is the default
    val keys = write.partitioning.map(_.columns).getOrElse(Nil)
    val schema = schemaOf(write.outputSchema)
    val output = Dataset(
      name = write.outputName.getOrElse("output"),
      location = LocationPattern.generalize(normalizeLocation(write.location)),
      format = write.format,
      schema = schema.copy(fields = schema.fields.map { f =>
        val position = keys.indexOf(f.name)
        if (position < 0) f else f.copy(partitioned = true, partitionKeyPosition = Some(position + 1))
      }),
      saveMode = write.saveMode,
      csv = csvOf(write.formatOptions.get(write.location)),
      partitionOverwriteMode = write.partitioning.filter(p => keys.nonEmpty && p.overwriteMode.equalsIgnoreCase(com.invaract.contract.PartitionOverwriteModes.Dynamic))
        .map(_ => com.invaract.contract.PartitionOverwriteModes.Dynamic),
      // Every input this write was observed reading - stated explicitly, so
      // that when this draft is merged into a multi-output contract each
      // output keeps naming only the inputs that feed it (see
      // Dataset.derivedFrom), instead of silently becoming "all inputs".
      derivedFrom = Some(inputs.map(_.name))
    )
    Contract(
      id = InferredId,
      version = InferredVersion,
      status = InferredStatus,
      inputs = inputs,
      outputs = List(output),
      rules = Nil,
      extensions = Map.empty
    )
  }

  private def inputName(index: Int, total: Int): String =
    if (total <= 1) "input" else s"input_${index + 1}"

  /** A human-readable note on what this input was actually seen doing in
    * the transformation — the type-aware half of dry-run generation (see
    * docs/CONTRACT_MODEL.md's "Input and Output Types" section, "Dry-run
    * contract generation"). Deliberately reuses `Dataset.description`
    * (already documentary-only, never checked by any verifier) instead of
    * inventing new structure for it, and deliberately stops short of
    * setting `Dataset.datasetType`: dry-run analysis can establish that an
    * object was *read and used to filter*, but "cannot necessarily
    * establish that the object is organisationally defined as a CONTROL"
    * (the spec's own example) — the distinction between what the
    * implementation demonstrates and what a contract declares must be
    * retained, so this only ever writes an observation for a human to
    * review, never a proven classification.
    *
    * Matching against `outputContributingQualifiers`/`conditionReferencedQualifiers`
    * reuses `StructuralVerifier.matchesAny` — the same
    * `RoleConsistencyVerifier` also calls for the identical "does this
    * location match any observed qualifier" question — rather than a
    * second, independent copy of it: a `ColumnRef.qualifier` is either a
    * `Read`'s alias or its dataset's raw (un-normalized) location (see
    * `ir.Lineage.resolveInScopeT`'s `Read` case), so matching against this
    * already-normalized `location` needs the same normalization-aware
    * comparison, not a bare string `==`.
    */
  private def observedUsageDescription(
      location: String,
      outputContributingQualifiers: Set[String],
      conditionReferencedQualifiers: Set[String]
  ): Option[String] = {
    if (StructuralVerifier.matchesAny(location, outputContributingQualifiers))
      Some("Observed: contributes to at least one produced output column.")
    else if (StructuralVerifier.matchesAny(location, conditionReferencedQualifiers))
      Some(
        "Observed: referenced only in a Filter/Join condition; never observed contributing to a produced output " +
          "column. Review whether this input's role is CONTROL rather than DATA_ASSET/SOURCE."
      )
    else
      None
  }

  /** Delegates to `StructuralVerifier.normalizeLocation` rather than
    * stripping `"file:"` independently here — see that method's own doc
    * for why the two must share one definition, not two copies that could
    * silently drift apart.
    */
  private def normalizeLocation(location: String): String = StructuralVerifier.normalizeLocation(location)

  /** What a person reading the draft of this write should know it does not say: each column that had no value in this run, so nobody can
    * tell its type. Declaring the `null` an engine that takes types from values calls it would refuse the first run that has a value.
    * Spark's `void` is not one: it is the type the job's code gives the column (`lit(null)`), every run. */
  def unknownColumns(write: InferredWrite, inputSchemas: List[(String, LogicalSchema)]): List[String] = {
    def of(role: String, location: String, schema: LogicalSchema) = schema.fields.filterNot(f => isKnown(f.dataType)) match {
      case Nil     => Nil
      case unknown => List(untyped(role, LocationPattern.generalize(normalizeLocation(location)), unknown.map(f => s"'${f.name}'")))
    }
    (inputSchemas.flatMap { case (location, schema) => of("input", location, schema) } ++ of("output", write.location, write.outputSchema)).distinct
  }

  private val NoValue = "with no value in a run, its type is not known"
  private def untyped(role: String, location: String, columns: List[String]): String = s"$role '$location' does not declare ${columns.mkString(", ")}: $NoValue"
  private val Untyped = s"(?s)(input|output) '(.*)' does not declare ('.*'): $NoValue".r

  /** `notes` without what `contract` does declare, of the columns `unknownColumns` said a draft does not: another write or run had a value. */
  private[verification] def stillUnknown(notes: List[String], contract: Contract): List[String] = notes.flatMap {
    case note @ Untyped(role, location, columns) =>
      val declared = (if (role == "input") contract.inputs else contract.outputs)
        .filter(d => d.location == location || LocationPattern.matcher(d.location).exists(_(location))).flatMap(_.schema.fields.map(f => s"'${f.name}'")).toSet
      columns.split("(?<='), (?=')").toList.filterNot(declared) match {
        case Nil  => None
        case left => Some(untyped(role, location, left))
      }
    case note => Some(note)
  }

  /** Whether `t` is a type a value can have, all through. */
  private def isKnown(t: LogicalType): Boolean = t match {
    case LogicalType.OtherType(name, _)  => !name.equalsIgnoreCase("null")
    case LogicalType.ArrayType(element)  => isKnown(element)
    case LogicalType.MapType(key, value) => isKnown(key) && isKnown(value)
    case LogicalType.StructType(fields)  => fields.forall(f => isKnown(f.dataType))
    case _                               => true
  }

  /** A column whose type this run could not tell is left out (`unknownColumns`).
    *
    * `required = true` for every field: unlike a hand-authored contract
    * (where "required" expresses intent the author holds independently of
    * any one run), every field here was genuinely present in the schema
    * this write actually produced/consumed. An input then requires only the
    * columns the write needs (`ColumnUse`). `nullable` instead reflects the
    * engine's own tracked nullability exactly (`LogicalField.nullable`), since that one *is*
    * something the engine already knows precisely, not a guess.
    */
  private def schemaOf(schema: LogicalSchema): Schema =
    Schema(schema.fields.filter(f => isKnown(f.dataType)).map { field =>
      Field(
        name = field.name,
        fieldType = field.dataType.typeName,
        required = true,
        nullable = field.nullable
      )
    })
}
