// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.util.Locale

sealed trait ValidationSeverity
object ValidationSeverity {
  case object Error extends ValidationSeverity
  case object Warning extends ValidationSeverity
}

case class ValidationIssue(severity: ValidationSeverity, path: String, message: String) {
  override def toString: String = s"[$severity] $path: $message"
}

case class ValidationResult(issues: List[ValidationIssue]) {
  def errors: List[ValidationIssue] = issues.filter(_.severity == ValidationSeverity.Error)
  def warnings: List[ValidationIssue] = issues.filter(_.severity == ValidationSeverity.Warning)
  def isValid: Boolean = errors.isEmpty
}

/** Validates that a parsed [[Contract]] is structurally sound.
  *
  * This is distinct from parsing: `ContractParser` fails fast on documents
  * it cannot interpret at all (missing required YAML keys). `ContractValidator`
  * runs on an already-parsed `Contract` and reports every issue it can find
  * in one pass (duplicate fields, contradictory flags, unknown types) rather
  * than stopping at the first problem.
  */
object ContractValidator {
  private val IdPattern = """^[a-zA-Z][a-zA-Z0-9_.-]*$""".r

  private val KnownTypes = Set(
    "string", "integer", "long", "short", "byte", "double", "float", "decimal",
    "boolean", "date", "timestamp", "timestamp_ntz", "binary", "time", "json", "geography", "interval",
    "struct", "array", "map"
  )

  /** A spelling of a known type the type parser accepts (`int`, `bigint`, `real`, `dec(10,2)`, as DESCRIBE TABLE prints
    * them); an unknown word parses too, as an `OtherType`, and is not one. */
  private def isTypeAlias(fieldType: String): Boolean =
    LogicalType.parse(fieldType.trim).exists {
      case _: LogicalType.OtherType => false
      case _                        => true
    }

  /** The type's own keyword, lower-cased, ignoring any parameters: `decimal(10,2)`
    * is a `decimal`, `array<struct<a:int>>` is an `array`. Parameterized and
    * nested types are written in Spark's DDL syntax and compared structurally by
    * `spark-adapter`'s `StructuralVerifier`; here only the keyword is checked.
    */
  private def baseType(fieldType: String): String = {
    val trimmed = fieldType.trim.toLowerCase(Locale.ROOT)
    val end = trimmed.indexWhere(c => c == '<' || c == '(')
    if (end < 0) trimmed else trimmed.substring(0, end).trim
  }

  def validate(contract: Contract): ValidationResult = {
    val issues = List.newBuilder[ValidationIssue]

    if (contract.id.trim.isEmpty) {
      issues += ValidationIssue(ValidationSeverity.Error, "id", "Contract id must not be empty")
    } else if (IdPattern.findFirstIn(contract.id).isEmpty) {
      issues += ValidationIssue(
        ValidationSeverity.Warning,
        "id",
        s"Contract id '${contract.id}' should start with a letter and contain only " +
          "alphanumerics, '.', '_', '-'"
      )
    }

    if (contract.outputs.isEmpty) {
      issues += ValidationIssue(
        ValidationSeverity.Error,
        "outputs",
        "Contract must declare at least one output dataset"
      )
    }

    val namedInputs = contract.inputs.zipWithIndex.map { case (d, i) => (s"inputs[$i]", d) }
    val namedOutputs = contract.outputs.zipWithIndex.map { case (d, i) => (s"outputs[$i]", d) }

    namedInputs.foreach { case (path, dataset) => issues ++= validateDataset(path, dataset) }
    namedOutputs.foreach { case (path, dataset) =>
      issues ++= validateDataset(path, dataset)
      // SOURCE means "data entering this contract's pipeline that this
      // contract does not claim responsibility for producing" - declaring
      // one as this same contract's own output contradicts that role by
      // definition (see docs/CONTRACT_MODEL.md's "Input and Output Types"
      // section: "a contract... does not define the SOURCE as an output
      // produced by that contract"). A Warning, not an Error: nothing in
      // this module or StructuralVerifier is actually broken by it, the
      // same "structurally fine, semantically questionable" treatment the
      // required-but-nullable Field check below already gets.
      if (dataset.datasetType.contains(DatasetType.Source)) {
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          s"$path.type",
          s"Output dataset '${dataset.name}' is declared SOURCE, but a SOURCE represents data entering the " +
            "pipeline from outside this contract's own responsibility - it should not be declared as this " +
            "contract's own output. Did you mean DATA_ASSET or CONTROL?"
        )
      }
    }

    val duplicateInputs = duplicateNames(contract.inputs.map(_.name))
    duplicateInputs.foreach { name =>
      issues += ValidationIssue(ValidationSeverity.Error, "inputs", s"Duplicate input dataset name '$name'")
    }

    val duplicateOutputs = duplicateNames(contract.outputs.map(_.name))
    duplicateOutputs.foreach { name =>
      issues += ValidationIssue(ValidationSeverity.Error, "outputs", s"Duplicate output dataset name '$name'")
    }

    // A Warning, not an Error: `spark-adapter`'s StructuralVerifier matches
    // a plan's actual write against whichever declared output shares its
    // location (see its "Multi-output contracts" doc), so two outputs
    // declaring the same location are ambiguous - StructuralVerifier picks
    // whichever comes first rather than rejecting the contract outright,
    // and this warns the author rather than silently accepting it.
    val duplicateOutputLocations = duplicateNames(contract.outputs.map(_.location))
    duplicateOutputLocations.foreach { location =>
      issues += ValidationIssue(
        ValidationSeverity.Warning,
        "outputs",
        s"Multiple outputs declare the same location '$location'; verification will match whichever is declared first"
      )
    }

    issues ++= validateDerivedFrom(contract)

    contract.rules.zipWithIndex.foreach { case (rule, idx) =>
      if (rule.ruleType.trim.isEmpty) {
        issues += ValidationIssue(ValidationSeverity.Error, s"rules[$idx]", "Rule type must not be empty")
      } else if (RuleType.All.contains(rule.ruleType) && rule.interpret.isEmpty) {
        issues += ValidationIssue(
          ValidationSeverity.Error,
          s"rules[$idx]",
          s"Rule type '${rule.ruleType}' has malformed or missing properties for its shape" + ruleHint(rule.ruleType)
        )
      }
      // Deliberately no "unrecognized ruleType has no customRuleTypes
      // entry" Warning here, unlike OrgPolicyValidator's identical-shaped
      // check for customPolicyTypes: unlike org policy's seven-type closed
      // set, a contract's own `rules:` is documented (see this file's own
      // class doc, and docs/CONTRACT_MODEL.md's "Interpreted rules"
      // section) as routinely carrying rule types Invaract doesn't
      // interpret at all - `compatibility` (versioning mode) is a real,
      // pervasive example, present in essentially every demo/fixture
      // contract in this repo without ever being a mistake. Flagging that
      // as "will never be evaluated" would be a false positive against
      // this module's own established, intentional design - confirmed
      // directly: adding that check broke a real "well-formed contract,
      // no warnings" test over a `compatibility` rule, not a hypothetical.
    }

    // Only this module's own shape can be checked here: an empty
    // ruleType/class name, or a ruleType colliding with a built-in
    // RuleType (dead - RuleVerifier's own built-in lookup always wins,
    // see spark-adapter's RuleVerifier for why). Whether a named class
    // actually resolves needs CustomRuleVerifierFactory, which lives in
    // spark-adapter - this module has no Spark dependency to reach it
    // with, so that check happens there instead, the same moment
    // spark-adapter's ContractEnforcementRule already runs this
    // validator (see Contract.customRuleTypes's own doc).
    contract.customRuleTypes.toList.sortBy(_._1).foreach { case (ruleType, className) =>
      val path = s"customRuleTypes.$ruleType"
      if (ruleType.trim.isEmpty) {
        issues += ValidationIssue(ValidationSeverity.Error, "customRuleTypes", "A customRuleTypes key must not be empty")
      } else if (RuleType.All.contains(ruleType)) {
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          path,
          s"customRuleTypes entry for '$ruleType' is dead - it's already a built-in RuleType, which always takes precedence"
        )
      }
      if (className.trim.isEmpty) {
        issues += ValidationIssue(ValidationSeverity.Error, path, "A customRuleTypes class name must not be empty")
      }
    }

    ValidationResult(issues.result())
  }

  /** Checks the output-to-input mapping (`Dataset.derivedFrom`): a name that
    * matches no declared input is an Error - it can never be satisfied, and
    * silently dropping it would quietly turn "this output needs X" into
    * "this output needs nothing", the opposite of what a typo'd name almost
    * certainly meant.
    */
  private def validateDerivedFrom(contract: Contract): List[ValidationIssue] = {
    val inputNames = contract.inputs.map(_.name)
    for {
      (output, idx) <- contract.outputs.zipWithIndex
      name          <- output.derivedFrom.getOrElse(Nil).filterNot(inputNames.contains).distinct
    } yield ValidationIssue(
      ValidationSeverity.Error,
      s"outputs[$idx].derivedFrom",
      s"Output '${output.name}' is derivedFrom '$name', which is not a declared input " +
        s"(declared inputs: ${if (inputNames.isEmpty) "none" else inputNames.mkString(", ")})"
    )
  }

  /** A warning (never an error - these vocabularies are open) when `value` is set and outside `all`: only an adapter
    * reporting exactly that string can match it. `consequence`, when non-empty, is appended after the common reason.
    */
  private def nonCanonicalWarning(
      path: String,
      label: String,
      value: Option[String],
      plural: String,
      all: Set[String],
      isCanonical: String => Boolean,
      consequence: String
  ): List[ValidationIssue] =
    value.filterNot(isCanonical).toList.map { v =>
      ValidationIssue(
        ValidationSeverity.Warning,
        path,
        s"$label '$v' is not one of the canonical $plural (${all.toList.sorted.mkString(", ")}); " +
          "it can only match an adapter that reports exactly this string" + (if (consequence.isEmpty) "" else s", $consequence") +
          "." + Suggestions.didYouMean(v, all)
      )
    }

  private def validateDataset(path: String, dataset: Dataset): List[ValidationIssue] = {
    val issues = List.newBuilder[ValidationIssue]

    if (dataset.name.trim.isEmpty) {
      issues += ValidationIssue(ValidationSeverity.Error, s"$path.name", "Dataset name must not be empty")
    }

    if (dataset.location.trim.isEmpty) {
      issues += ValidationIssue(ValidationSeverity.Error, s"$path.location", "Dataset location must not be empty")
    }

    dataset.catalog.foreach { catalog =>
      val declaresIdentity =
        catalog.technology.isDefined || catalog.catalogName.isDefined || catalog.location.isDefined ||
          catalog.namespace.nonEmpty || catalog.table.isDefined
      if (!catalog.required && declaresIdentity) {
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          s"$path.catalog",
          "catalog.required is false but an expected catalog identity is declared; it will not be " +
            "checked against anything until 'required' is set to true"
        )
      }
    }

    issues ++= nonCanonicalWarning(s"$path.saveMode", "saveMode", dataset.saveMode, "write modes", SaveModes.All, SaveModes.isCanonical,
      "so the same contract may fail on another engine")
    issues ++= nonCanonicalWarning(s"$path.format", "format", dataset.format, "formats", Formats.All, Formats.isCanonical,
      "so the same contract may fail on another engine")
    issues ++= nonCanonicalWarning(s"$path.catalog.technology", "catalog technology", dataset.catalog.flatMap(_.technology), "technologies",
      CatalogTechnologies.All, CatalogTechnologies.isCanonical, "")

    // A dataset may declare no columns (its content is not governed, so its columns are not checked). That is allowed, and
    // said out loud, so a schema left out by mistake is never silent.
    if (dataset.schema.fields.isEmpty) {
      issues += ValidationIssue(ValidationSeverity.Warning, s"$path.schema", "Declares no fields, so this dataset's columns are not checked")
    }

    duplicateNames(dataset.schema.fields.map(_.name)).foreach { name =>
      issues += ValidationIssue(ValidationSeverity.Error, s"$path.schema", s"Duplicate field name '$name'")
    }

    val topLevelFieldsByName: Map[String, Field] = dataset.schema.fields.map(f => f.name -> f).toMap
    dataset.schema.fields.foreach { field =>
      issues ++= validateField(s"$path.schema.${field.name}", field, Some(topLevelFieldsByName - field.name))
    }

    issues ++= validatePartitioning(path, dataset)
    dataset.csv.foreach(csv => issues ++= validateCsv(s"$path.csv", dataset.format, csv))

    issues.result()
  }

  /** A dataset's `csv:` options: one character for a quote or an escape (and a delimiter that is not empty), a character set
    * the JVM knows, and date and timestamp patterns `DateTimeFormatter` accepts. On a dataset whose format is not CSV they have
    * no effect, which is worth a warning. */
  private def validateCsv(path: String, format: Option[String], csv: CsvOptions): List[ValidationIssue] = {
    val issues = List.newBuilder[ValidationIssue]
    format.filterNot(_.trim.equalsIgnoreCase("csv")).foreach { f =>
      issues += ValidationIssue(ValidationSeverity.Warning, path, s"Declares CSV options on a dataset whose format is '$f', where they have no effect")
    }
    csv.delimiter.foreach { d =>
      if (d.isEmpty) issues += ValidationIssue(ValidationSeverity.Error, s"$path.delimiter", "A delimiter cannot be empty")
      else if (CsvText.character(d).isEmpty)
        issues += ValidationIssue(ValidationSeverity.Warning, s"$path.delimiter",
          s"A delimiter of more than one character ('$d') is read by Spark but not by every engine (the Python package takes one)")
    }
    List("quote" -> csv.quote, "escape" -> csv.escape).foreach { case (name, value) =>
      value.filter(v => CsvText.character(v).isEmpty).foreach { v =>
        issues += ValidationIssue(ValidationSeverity.Error, s"$path.$name", s"A $name is one character, not '$v'")
      }
    }
    csv.encoding.filterNot(CsvText.knownEncoding).foreach { e =>
      issues += ValidationIssue(ValidationSeverity.Error, s"$path.encoding", s"Unknown encoding '$e' (a character set name: UTF-8, ISO-8859-1, windows-1252, ...)")
    }
    List("dateFormat" -> csv.dateFormat, "timestampFormat" -> csv.timestampFormat).foreach { case (name, value) =>
      value.flatMap(CsvText.patternError).foreach { why =>
        issues += ValidationIssue(ValidationSeverity.Error, s"$path.$name", s"Not a date-time pattern Spark reads ($why)")
      }
    }
    issues.result()
  }

  /** A dataset's partition keys (`Field.partitioned`) and `partitionOverwriteMode`: a key is a top-level scalar field (its
    * values name folders), each position is used once and counts from 1, not every field can be a key (there would be no
    * data left in the files), and the overwrite mode is one of the two Spark names. */
  private def validatePartitioning(path: String, dataset: Dataset): List[ValidationIssue] = {
    val issues = List.newBuilder[ValidationIssue]
    def nested(prefix: String, fields: List[Field]): Unit = fields.foreach { f =>
      if (f.partitioned) issues += ValidationIssue(ValidationSeverity.Error, s"$prefix.${f.name}", "Only a top-level field can be a partition key")
      nested(s"$prefix.${f.name}", f.properties)
    }
    dataset.schema.fields.foreach(f => nested(s"$path.schema.${f.name}", f.properties))

    val keys = dataset.schema.fields.filter(_.partitioned)
    keys.foreach { f =>
      val base = baseType(f.fieldType)
      if (f.isStruct || base == "array" || base == "map" || base == "struct")
        issues += ValidationIssue(ValidationSeverity.Error, s"$path.schema.${f.name}", s"A partition key must be a scalar field, not '${f.fieldType}'")
      f.partitionKeyPosition.filter(_ < 1).foreach { p =>
        issues += ValidationIssue(ValidationSeverity.Error, s"$path.schema.${f.name}.partitionKeyPosition", s"A partition key's position counts from 1, not $p")
      }
    }
    dataset.schema.fields.filter(f => !f.partitioned && f.partitionKeyPosition.isDefined).foreach { f =>
      issues += ValidationIssue(ValidationSeverity.Warning, s"$path.schema.${f.name}.partitionKeyPosition",
        "Has a partitionKeyPosition but is not 'partitioned: true', so it is not a partition key")
    }
    keys.flatMap(_.partitionKeyPosition).groupBy(identity).collect { case (p, ps) if ps.size > 1 => p }.toList.sorted.foreach { p =>
      issues += ValidationIssue(ValidationSeverity.Error, s"$path.schema", s"More than one partition key has position $p")
    }
    if (keys.nonEmpty && keys.size == dataset.schema.fields.size)
      issues += ValidationIssue(ValidationSeverity.Error, s"$path.schema", "Every field is a partition key, which leaves no data in the files")
    dataset.partitionOverwriteMode.foreach { mode =>
      if (!PartitionOverwriteModes.All.contains(mode.trim.toLowerCase(Locale.ROOT)))
        issues += ValidationIssue(ValidationSeverity.Error, s"$path.partitionOverwriteMode",
          s"Unknown partitionOverwriteMode '$mode' (expected one of ${PartitionOverwriteModes.All.toList.sorted.mkString(", ")})")
      else if (keys.isEmpty)
        issues += ValidationIssue(ValidationSeverity.Warning, s"$path.partitionOverwriteMode", "Declares a partitionOverwriteMode but no partition keys, so it has no effect")
    }
    issues.result()
  }

  /** `siblingFields`: the other top-level fields of this same dataset,
    * keyed by name, available for a `fieldRange` constraint to reference —
    * `None` for a nested field (recursed into via `field.properties`
    * below), since cross-field comparison is only ever resolved by
    * `StaticDataQualityVerifier` for a top-level output field (see
    * `validateFieldRange`'s own doc).
    */
  private def validateField(path: String, field: Field, siblingFields: Option[Map[String, Field]]): List[ValidationIssue] = {
    val issues = List.newBuilder[ValidationIssue]

    if (field.name.trim.isEmpty) {
      issues += ValidationIssue(ValidationSeverity.Error, path, "Field name must not be empty")
    }

    if (field.fieldType.trim.isEmpty) {
      issues += ValidationIssue(ValidationSeverity.Error, path, "Field type must not be empty")
    } else if (!field.isStruct && !KnownTypes.contains(baseType(field.fieldType)) && !isTypeAlias(field.fieldType)) {
      issues += ValidationIssue(
        ValidationSeverity.Warning,
        path,
        s"Unrecognized field type '${field.fieldType}'.${Suggestions.didYouMean(baseType(field.fieldType), KnownTypes)} " +
          s"Known types: ${KnownTypes.toList.sorted.mkString(", ")}"
      )
    }

    // `required` (the column is there) and `nullable` (its values may be null) are independent: a dry run drafts
    // `required: true, nullable: true` for file data, so both together are not worth a warning.

    duplicateNames(field.properties.map(_.name)).foreach { name =>
      issues += ValidationIssue(ValidationSeverity.Error, path, s"Duplicate nested field name '$name'")
    }

    field.properties.foreach { nested =>
      issues ++= validateField(s"$path.${nested.name}", nested, None)
    }

    field.constraints.zipWithIndex.foreach { case (constraint, idx) =>
      issues ++= validateFieldConstraint(s"$path.constraints[$idx]", field, constraint, siblingFields)
    }

    issues.result()
  }

  /** Mirrors `validate`'s own `rules`-malformed-properties check, scoped to
    * one field's `constraints` — see
    * docs/STATIC_DATA_QUALITY_VERIFICATION.md §5.
    */
  private def validateFieldConstraint(path: String, field: Field, constraint: FieldConstraint, siblingFields: Option[Map[String, Field]]): List[ValidationIssue] = {
    val issues = List.newBuilder[ValidationIssue]

    if (constraint.constraintType.trim.isEmpty) {
      issues += ValidationIssue(ValidationSeverity.Error, path, "Constraint type must not be empty")
    } else if (FieldConstraintType.All.contains(constraint.constraintType) && constraint.interpret.isEmpty) {
      issues += ValidationIssue(
        ValidationSeverity.Error,
        path,
        s"Constraint type '${constraint.constraintType}' has malformed or missing properties for its shape" + fieldConstraintHint(constraint.constraintType)
      )
    }
    // A type nothing here interprets is allowed (a team's own notes, another tool's checks), but never silently: whoever reads the
    // contract would take it for enforced. One a letter or two from a real type is that type, misspelt.
    if (constraint.constraintType.trim.nonEmpty && !FieldConstraintType.All.contains(constraint.constraintType)) {
      val meant = Suggestions.closest(constraint.constraintType, FieldConstraintType.All)
      issues += ValidationIssue(
        if (meant.isDefined) ValidationSeverity.Error else ValidationSeverity.Warning,
        path,
        s"Unrecognized constraint type '${constraint.constraintType}'.${Suggestions.didYouMean(constraint.constraintType, FieldConstraintType.All)} " +
          s"Invaract does not check it: it checks ${FieldConstraintType.All.toList.sorted.mkString(", ")}"
      )
    }

    (constraint.constraintType, constraint.interpret) match {
      case (FieldConstraintType.Equals, Some(InterpretedFieldConstraint.Equals(_, literalType))) if !typesCompatible(field.fieldType, literalType) =>
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          path,
          s"constraint declares a value of type '$literalType' but the field's own declared type is '${field.fieldType}'"
        )
      case (FieldConstraintType.OneOf, Some(InterpretedFieldConstraint.OneOf(_, literalType))) if !typesCompatible(field.fieldType, literalType) =>
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          path,
          s"constraint declares values of type '$literalType' but the field's own declared type is '${field.fieldType}'"
        )
      case (FieldConstraintType.NoneOf, Some(InterpretedFieldConstraint.NoneOf(_, literalType))) if !typesCompatible(field.fieldType, literalType) =>
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          path,
          s"constraint declares values of type '$literalType' but the field's own declared type is '${field.fieldType}'"
        )
      case (FieldConstraintType.Range, Some(InterpretedFieldConstraint.DateRange(_, _, _, _))) if !isDate(field.fieldType) =>
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          path,
          s"a range of dates is declared but the field's own declared type is '${field.fieldType}', not 'date'" +
            (if (LogicalType.parse(field.fieldType).exists(t => t == LogicalType.TimestampType || t == LogicalType.TimestampNtzType)) ": which day a timestamp is in depends on the time zone" else "")
        )
      case (FieldConstraintType.Range, Some(InterpretedFieldConstraint.Range(_, _, _, _))) if isDate(field.fieldType) =>
        issues += ValidationIssue(ValidationSeverity.Warning, path, "a range of numbers is declared but the field's own declared type is 'date': write each bound as a date, such as 2024-01-31")
      case (FieldConstraintType.Pattern, Some(_)) if field.fieldType.toLowerCase(Locale.ROOT) != "string" =>
        issues += ValidationIssue(ValidationSeverity.Warning, path, s"a pattern constraint is declared but the field's own declared type is '${field.fieldType}', not 'string'")
      case (FieldConstraintType.Unique, Some(InterpretedFieldConstraint.Unique(others))) =>
        siblingFields match {
          case None =>
            issues += ValidationIssue(ValidationSeverity.Warning, path, "a unique constraint on a nested field is never checked: only a top-level field can be unique")
          case Some(known) =>
            others.filterNot(name => name == field.name || known.contains(name)).foreach(name =>
              issues += ValidationIssue(ValidationSeverity.Warning, path, s"unique constraint references field '$name', which does not exist in this dataset's schema"))
            if (others.contains(field.name)) issues += ValidationIssue(ValidationSeverity.Warning, path, s"unique constraint references its own field '${field.name}': 'with' names the others")
        }
      case (FieldConstraintType.Length, Some(InterpretedFieldConstraint.Length(_, _, _))) if field.fieldType.toLowerCase(Locale.ROOT) != "string" =>
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          path,
          s"a length constraint is declared but the field's own declared type is '${field.fieldType}', not 'string'"
        )
      case (FieldConstraintType.FieldRange, Some(fr @ InterpretedFieldConstraint.FieldRange(_, _, _, _))) =>
        issues ++= validateFieldRange(path, field, fr, siblingFields)
      case _ => ()
    }

    issues.result()
  }

  /** `fieldRange`'s own checks beyond "well-formed shape" (already covered
    * above by the generic malformed-properties check): the constrained
    * field's own declared type should be a number, a date or a timestamp
    * (a bound between two texts is proven only by a condition of the job's
    * that compares them, and is not checked on the rows — see
    * docs/STATIC_DATA_QUALITY_VERIFICATION.md), each referenced field
    * must actually exist as a *sibling* (same dataset, same nesting level)
    * and must itself be one too, and a field referencing itself is
    * degenerate (never a meaningful comparison). `siblingFields = None`
    * (a nested field) can't be resolved at all — see this constraint's own
    * doc for why cross-field comparison is scoped to top-level fields.
    * Every issue here is a Warning, not an Error: exactly like `Length` on
    * a non-string field, none of these make the contract structurally
    * invalid — `StaticDataQualityVerifier` degrades safely to
    * `NotStaticallyVerifiable` for all of them, never a crash or a false
    * guarantee.
    */
  private def validateFieldRange(
    path: String,
    field: Field,
    fr: InterpretedFieldConstraint.FieldRange,
    siblingFields: Option[Map[String, Field]]
  ): List[ValidationIssue] = {
    val issues = List.newBuilder[ValidationIssue]

    if (comparedAs(field.fieldType).isEmpty) {
      issues += ValidationIssue(
        ValidationSeverity.Warning,
        path,
        s"a fieldRange constraint is declared but the field's own declared type is '${field.fieldType}', not a number or a date$OnlyByCondition"
      )
    }

    val referencedNames = List(fr.gte, fr.gt, fr.lte, fr.lt).flatten
    siblingFields match {
      case None =>
        issues += ValidationIssue(
          ValidationSeverity.Warning,
          path,
          "a fieldRange constraint on a nested field is never resolved by static verification (always NotStaticallyVerifiable) - " +
            "cross-field comparison only supports top-level output fields"
        )
      case Some(bySiblingName) =>
        referencedNames.foreach { name =>
          if (name == field.name) {
            issues += ValidationIssue(ValidationSeverity.Warning, path, s"fieldRange constraint references its own field '$name' - this is never a meaningful comparison")
          } else
            bySiblingName.get(name) match {
              case None =>
                issues += ValidationIssue(ValidationSeverity.Warning, path, s"fieldRange constraint references field '$name', which does not exist in this dataset's schema")
              case Some(other) if comparedAs(other.fieldType).isEmpty || comparedAs(field.fieldType).exists(k => !comparedAs(other.fieldType).contains(k)) =>
                issues += ValidationIssue(
                  ValidationSeverity.Warning,
                  path,
                  s"fieldRange constraint references field '$name' of type '${other.fieldType}', not one to compare with '${field.fieldType}'$OnlyByCondition"
                )
              case _ => ()
            }
        }
    }

    issues.result()
  }

  private val OnlyByCondition =
    ": it is proven only where the job's own filter or join compares the two fields, and is not checked on the data at run time"

  private val NumericFieldTypes = Set("integer", "long", "short", "byte", "double", "float", "decimal")

  /** Whichever way the type is written: `decimal(10,2)` and `bigint` are numbers too. */
  private def isNumeric(fieldType: String): Boolean =
    NumericFieldTypes.contains(fieldType.toLowerCase(Locale.ROOT)) || LogicalType.parse(fieldType).exists {
      case LogicalType.ByteType | LogicalType.ShortType | LogicalType.IntegerType | LogicalType.LongType => true
      case LogicalType.FloatType | LogicalType.DoubleType | LogicalType.DecimalType(_, _)                => true
      case _                                                                                            => false
    }

  private def isDate(fieldType: String): Boolean = LogicalType.parse(fieldType).exists(t => t == LogicalType.DateType)

  /** What a `fieldRange` compares fields of the type as, each only with its own kind: numbers, dates, timestamps. */
  private def comparedAs(fieldType: String): Option[String] =
    if (isNumeric(fieldType)) Some("number")
    else LogicalType.parse(fieldType).collect { case t @ (LogicalType.DateType | LogicalType.TimestampType | LogicalType.TimestampNtzType) => t.toString }

  /** Loose on purpose: only flags a clear mismatch (a numeric constraint
    * value against a declared string field, or vice versa) rather than
    * requiring an exact type match (an `integer` constraint value against a
    * `long` field is not itself a mistake worth warning about).
    */
  private def typesCompatible(declaredFieldType: String, constraintLiteralType: String): Boolean = {
    val declaredNumeric = isNumeric(declaredFieldType)
    val literalNumeric = NumericFieldTypes.contains(constraintLiteralType.toLowerCase(Locale.ROOT))
    declaredNumeric == literalNumeric
  }

  private def fieldConstraintHint(constraintType: String): String = constraintType match {
    case FieldConstraintType.Equals => " (expected a 'value' property)"
    case FieldConstraintType.OneOf  => " (expected a non-empty 'values' list)"
    case FieldConstraintType.NoneOf => " (expected a non-empty 'values' list)"
    case FieldConstraintType.Range  => " (expected at least one of gte/gt/lte/lt, all numbers or all dates such as 2024-01-31, and not both gte+gt or both lte+lt)"
    case FieldConstraintType.Pattern => " (expected a 'regex' property holding a valid regular expression)"
    case FieldConstraintType.Unique => " (expected no property, or 'with', a list of the other fields of the key)"
    case FieldConstraintType.Length => " (expected 'exact', or at least one of 'min'/'max' with min <= max, and not 'exact' combined with 'min'/'max')"
    case FieldConstraintType.FieldRange => " (expected at least one of gte/gt/lte/lt naming another field in the same schema, and not both gte+gt or both lte+lt)"
    case _                           => ""
  }

  private def ruleHint(ruleType: String): String = ruleType match {
    case RuleType.MergeCondition        => " (expected a non-empty 'columns' list of column names)"
    case RuleType.AllowedUpdateColumns  => " (expected a non-empty 'columns' list of column names)"
    case RuleType.RequiredGroupBy       => " (expected a non-empty 'columns' list of column names)"
    case RuleType.RequiredJoinColumns   => " (expected a non-empty 'columns' list of column names)"
    case RuleType.RequiredFilterColumns => " (expected a non-empty 'columns' list of column names)"
    case _                              => ""
  }

  private def duplicateNames(names: List[String]): Set[String] =
    names.groupBy(identity).collect { case (name, occurrences) if occurrences.size > 1 => name }.toSet
}
