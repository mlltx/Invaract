// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

import java.io.File

class ContractValidatorTest extends AnyFunSuite {

  private def fixture(name: String): File =
    new File(s"src/test/resources/fixtures/$name")

  test("validate should accept a well-formed contract with no errors or warnings") {
    val contract = ContractParser.parseFile(fixture("customer_orders_v1.yaml"))
    val result = ContractValidator.validate(contract)

    assert(result.isValid)
    assert(result.errors.isEmpty)
    assert(result.warnings.isEmpty)
  }

  test("validate should error when the contract has no outputs") {
    val contract = ContractParser.parseFile(fixture("invalid_no_outputs.yaml"))
    val result = ContractValidator.validate(contract)

    assert(!result.isValid)
    assert(result.errors.exists(_.path == "outputs"))
  }

  test("validate should error on duplicate field names within a schema") {
    val contract = ContractParser.parseFile(fixture("warnings_field_issues.yaml"))
    val result = ContractValidator.validate(contract)

    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("Duplicate field name 'customer_id'")))
  }

  test("a field both required and nullable is not warned about: the column is there, and its values may be null") {
    val contract = ContractParser.parseFile(fixture("warnings_field_issues.yaml"))
    val result = ContractValidator.validate(contract)

    assert(contract.outputs.exists(_.schema.fields.exists(f => f.required && f.nullable)), "the fixture has such a field")
    assert(!result.warnings.exists(_.message.contains("nullable")))
  }

  test("validate should warn on an unrecognized field type") {
    val contract = ContractParser.parseFile(fixture("warnings_field_issues.yaml"))
    val result = ContractValidator.validate(contract)

    assert(result.warnings.exists(_.message.contains("Unrecognized field type 'variant'")))
  }

  test("parameterized and nested types are recognized by their keyword, not warned about") {
    def warnings(fieldType: String) = {
      val contract = Contract(
        id = "typed",
        version = ContractVersion(1, 0, 0),
        status = "active",
        inputs = Nil,
        outputs = List(Dataset("out", "gold.out", None, Schema(List(Field("f", fieldType))))),
        rules = Nil,
        extensions = Map.empty
      )
      ContractValidator.validate(contract).warnings.filter(_.message.contains("Unrecognized field type"))
    }
    List("decimal(10,2)", "DECIMAL( 12 , 4 )", "array<int>", "map<string,array<long>>", "struct<a:int,b:string>", "Array<String>", "  array<int>  ")
      .foreach(t => assert(warnings(t).isEmpty, s"'$t' should be recognized"))
    // the aliases the type parser accepts, at the top level too (what DESCRIBE TABLE prints):
    List("int", "bigint", "smallint", "tinyint", "real", "dec(10,2)", "numeric", " INT ")
      .foreach(t => assert(warnings(t).isEmpty, s"'$t' should be recognized"))
    // a genuinely unknown keyword is still flagged, parameters or not:
    assert(warnings("variant").size == 1)
    assert(warnings("variant<int>").size == 1)
    assert(warnings("vector(3)").size == 1)
    assert(warnings("variant<int>").head.message.contains("Unrecognized field type 'variant<int>'"))
  }

  test("validate should accept, with a warning, a dataset that declares no fields") {
    val contract = Contract(
      id = "empty_schema",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, Schema(Nil))),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "a dataset may declare no columns")
    assert(result.warnings.map(i => (i.path, i.message)) == List(("outputs[0].schema", "Declares no fields, so this dataset's columns are not checked")))
  }

  test("validate should error on duplicate output dataset names") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "dup_outputs",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out_a", None, schema), Dataset("out", "gold.out_b", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.errors.exists(_.message.contains("Duplicate output dataset name 'out'")))
  }

  test("validate should warn when an output dataset declares type SOURCE") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "source_output",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema, datasetType = Some(DatasetType.Source))),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid) // a Warning, not an Error - this doesn't make the contract structurally invalid
    assert(result.warnings.exists(w => w.path == "outputs[0].type" && w.message.contains("SOURCE")))
  }

  test("validate should not warn when an output declares DATA_ASSET or CONTROL, or no type at all") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    def contractWith(datasetType: Option[DatasetType]) = Contract(
      id = "not_source_output",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema, datasetType = datasetType)),
      rules = Nil,
      extensions = Map.empty
    )

    List(Some(DatasetType.DataAsset), Some(DatasetType.Control), None).foreach { dt =>
      val warnings = ContractValidator.validate(contractWith(dt)).warnings
      assert(!warnings.exists(_.message.contains("SOURCE")), s"unexpected SOURCE warning for $dt")
    }
  }

  test("validate should not warn when an INPUT dataset declares type SOURCE") {
    // SOURCE is exactly the expected role for an input - the warning is
    // specific to a contract declaring SOURCE as its own *output*.
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "source_input",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = List(Dataset("in", "bronze.in", None, schema, datasetType = Some(DatasetType.Source))),
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    assert(ContractValidator.validate(contract).warnings.isEmpty)
  }

  test("validate should warn (not error) when two distinctly-named outputs declare the same location") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "dup_output_locations",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out_a", "gold.shared_location", None, schema), Dataset("out_b", "gold.shared_location", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, s"expected no errors, got: ${result.errors}")
    assert(result.warnings.exists(_.message.contains("Multiple outputs declare the same location 'gold.shared_location'")))
  }

  test("validate should not warn when a multi-output contract's outputs all declare distinct locations") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "distinct_outputs",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out_a", "gold.a", None, schema), Dataset("out_b", "gold.b", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("validate should error when a merge_condition rule has no 'columns' list") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "bad_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule(RuleType.MergeCondition, Map.empty)),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("merge_condition")))
  }

  test("validate should error when an allowed_update_columns rule has an empty 'columns' list") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "bad_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule(RuleType.AllowedUpdateColumns, Map("columns" -> new java.util.ArrayList[String]()))),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("allowed_update_columns")))
  }

  test("validate should accept a well-formed forbid_unconditional_delete rule with no properties") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "good_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule(RuleType.ForbidUnconditionalDelete, Map.empty)),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
  }

  test("validate should error when a required_group_by rule has no 'columns' list") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "bad_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule(RuleType.RequiredGroupBy, Map.empty)),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("required_group_by")))
  }

  test("validate should error when a required_join_columns rule has an empty 'columns' list") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "bad_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule(RuleType.RequiredJoinColumns, Map("columns" -> new java.util.ArrayList[String]()))),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("required_join_columns")))
  }

  test("validate should error when a required_filter_columns rule has no 'columns' list") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "bad_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule(RuleType.RequiredFilterColumns, Map.empty)),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("required_filter_columns")))
  }

  test("validate should accept a well-formed forbid_cross_join rule with no properties") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "good_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule(RuleType.ForbidCrossJoin, Map.empty)),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
  }

  // -- Field.constraints (static data-quality) -----------------------------

  test("validate should error when an equals field constraint has no 'value' property") {
    val schema = Schema(List(Field("currency", "string", constraints = List(FieldConstraint(FieldConstraintType.Equals, Map.empty)))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("equals")))
  }

  test("validate should error when a range field constraint declares no bound at all") {
    val schema = Schema(List(Field("amount", "double", constraints = List(FieldConstraint(FieldConstraintType.Range, Map.empty)))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("range")))
  }

  test("validate should accept a well-formed oneOf field constraint matching the field's declared type") {
    val schema = Schema(List(Field("status", "string", constraints = List(FieldConstraint(FieldConstraintType.OneOf, Map("values" -> java.util.Arrays.asList("ACTIVE", "INACTIVE")))))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("validate should warn when a constraint's value type doesn't match the field's own declared type") {
    val schema = Schema(List(Field("amount", "double", constraints = List(FieldConstraint(FieldConstraintType.Equals, Map("value" -> "not-a-number"))))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "a type mismatch is a Warning, not an Error")
    assert(result.warnings.exists(_.message.contains("declared type")))
  }

  test("validate should error when a length field constraint declares no bound at all") {
    val schema = Schema(List(Field("identifier", "string", constraints = List(FieldConstraint(FieldConstraintType.Length, Map.empty)))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("length")))
  }

  test("validate should accept a well-formed length field constraint on a string field, with no warning") {
    val schema = Schema(List(Field("identifier", "string", constraints = List(FieldConstraint(FieldConstraintType.Length, Map("exact" -> 10))))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("validate should warn when a length constraint is declared on a non-string field") {
    val schema = Schema(List(Field("amount", "double", constraints = List(FieldConstraint(FieldConstraintType.Length, Map("exact" -> 10))))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "a type mismatch is a Warning, not an Error")
    assert(result.warnings.exists(_.message.contains("not 'string'")))
  }

  test("validate should accept a well-formed fieldRange constraint referencing an existing numeric sibling, with no warning") {
    val schema = Schema(List(
      Field("start_date", "long"),
      Field("end_date", "long", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "start_date"))))
    ))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("validate should error when a fieldRange field constraint declares no bound at all") {
    val schema = Schema(List(Field("end_date", "long", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map.empty)))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(!result.isValid)
    assert(result.errors.exists(_.message.contains("fieldRange")))
  }

  test("validate should warn when a fieldRange constraint is declared on a non-numeric field") {
    val schema = Schema(List(
      Field("start_date", "long"),
      Field("label", "string", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "start_date"))))
    ))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "a type mismatch is a Warning, not an Error")
    assert(result.warnings.exists(_.message.contains("'string', not a number or a date")))
  }

  test("validate should warn when a fieldRange constraint references its own field") {
    val schema = Schema(List(Field("amount", "long", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "amount"))))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "a self-reference is a Warning, not an Error")
    assert(result.warnings.exists(_.message.contains("references its own field")))
  }

  test("validate should warn when a fieldRange constraint references a field that doesn't exist in the schema") {
    val schema = Schema(List(Field("end_date", "long", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "start_date"))))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "a missing reference is a Warning, not an Error")
    assert(result.warnings.exists(_.message.contains("does not exist in this dataset's schema")))
  }

  test("validate should warn when a fieldRange constraint references an existing but non-numeric sibling field") {
    val schema = Schema(List(
      Field("label", "string"),
      Field("amount", "long", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "label"))))
    ))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "a referenced-type mismatch is a Warning, not an Error")
    assert(result.warnings.exists(w => w.message.contains("field 'label' of type 'string', not one to compare with 'long'")))
  }

  test("validate should warn when a fieldRange constraint is declared on a nested field") {
    val nested = Field("end_date", "long", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "start_date"))))
    val schema = Schema(List(Field("period", "struct", properties = List(nested))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "an unresolvable-nested-field is a Warning, not an Error")
    assert(result.warnings.exists(_.message.contains("nested field is never resolved")))
  }

  test("validate should report both a self-reference and a missing-reference warning when a single fieldRange constraint has both") {
    val schema = Schema(List(Field("amount", "long", constraints = List(FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "amount", "lte" -> "missing_field"))))))
    val contract = Contract(
      id = "dq_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.warnings.exists(_.message.contains("references its own field")))
    assert(result.warnings.exists(_.message.contains("does not exist in this dataset's schema")))
  }

  test("validate should not flag an unrecognized rule type as malformed") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "custom_rule",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = List(ContractRule("compatibility", Map("mode" -> "backward"))),
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
  }

  // -- customRuleTypes -----------------------------------------------------

  private def customRuleContract(customRuleTypes: Map[String, String]): Contract = {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    Contract(
      id = "custom_rule_types",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty,
      customRuleTypes = customRuleTypes
    )
  }

  test("a well-formed customRuleTypes entry produces no issues") {
    val result = ContractValidator.validate(customRuleContract(Map("forbid_full_table_scan" -> "com.acme.governance.ForbidFullTableScan")))
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("a customRuleTypes entry with an empty key is an Error") {
    val result = ContractValidator.validate(customRuleContract(Map("" -> "com.acme.governance.SomeVerifier")))
    assert(result.errors.exists(_.message.contains("key must not be empty")))
  }

  test("a customRuleTypes entry with an empty class name is an Error") {
    val result = ContractValidator.validate(customRuleContract(Map("forbid_full_table_scan" -> "")))
    assert(result.errors.exists(e => e.path == "customRuleTypes.forbid_full_table_scan" && e.message.contains("class name must not be empty")))
  }

  test("a customRuleTypes entry colliding with a built-in RuleType is a Warning, not an Error") {
    val result = ContractValidator.validate(customRuleContract(Map(RuleType.MergeCondition -> "com.acme.governance.SomeVerifier")))
    assert(result.isValid)
    assert(result.warnings.exists(w => w.path == s"customRuleTypes.${RuleType.MergeCondition}" && w.message.contains("dead")))
  }

  test("validate should recurse into nested struct fields") {
    val nested = Field("zip", "unknown_type", required = false, nullable = true)
    val struct = Field("address", "struct", required = false, nullable = true, properties = List(nested))
    val schema = Schema(List(struct))
    val contract = Contract(
      id = "nested_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", None, schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.warnings.exists(_.path.endsWith("address.zip")))
  }

  test("validate should accept a dataset with no catalog block at all, unaffected") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "no_catalog",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(Dataset("out", "gold.out", Some("parquet"), schema)),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("validate should accept catalog.required=true with a fully-specified identity, no warnings") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "required_catalog",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(
        Dataset(
          "out",
          "/data/sales",
          Some("parquet"),
          schema,
          catalog = Some(CatalogRequirement(required = true, technology = Some("hive"), table = Some("sales")))
        )
      ),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("validate should warn when catalog.required=false but an identity is still declared") {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    val contract = Contract(
      id = "meaningless_catalog",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = Nil,
      outputs = List(
        Dataset(
          "out",
          "gold.out",
          None,
          schema,
          catalog = Some(CatalogRequirement(required = false, technology = Some("hive")))
        )
      ),
      rules = Nil,
      extensions = Map.empty
    )

    val result = ContractValidator.validate(contract)
    assert(result.isValid, "this is a warning, not an error")
    assert(result.warnings.exists(_.message.contains("will not be checked")))
  }

  // --- Dataset.derivedFrom (output -> input lineage) ---------------------------

  private def lineageContract(
    inputNames: List[String],
    outputs: List[(String, Option[List[String]])]
  ): Contract = {
    val schema = Schema(List(Field("id", "string", required = true, nullable = false)))
    Contract(
      id = "lineage",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = inputNames.map(n => Dataset(n, s"bronze.$n", None, schema)),
      outputs = outputs.map { case (n, df) => Dataset(n, s"gold.$n", None, schema, derivedFrom = df) },
      rules = Nil,
      extensions = Map.empty
    )
  }

  test("validate accepts a fully-mapped multi-output contract with no issues") {
    val result = ContractValidator.validate(
      lineageContract(List("a", "b", "c"), List("o1" -> Some(List("a", "b")), "o2" -> Some(List("c"))))
    )
    assert(result.issues.isEmpty, result.issues.toString)
  }

  test("validate rejects a derivedFrom naming an input the contract doesn't declare, naming the declared ones") {
    val result = ContractValidator.validate(lineageContract(List("a", "b"), List("o1" -> Some(List("a", "typo")))))
    assert(!result.isValid)
    val error = result.errors.find(_.path == "outputs[0].derivedFrom").get
    assert(error.message.contains("'typo'"))
    assert(error.message.contains("a, b"))
  }

  test("validate reports an unknown derivedFrom name once, even if listed twice") {
    val result = ContractValidator.validate(lineageContract(List("a"), List("o1" -> Some(List("typo", "typo", "a")))))
    assert(result.errors.count(_.path == "outputs[0].derivedFrom") == 1)
  }

  test("validate says 'none' for declared inputs when an output is derivedFrom something but the contract declares no inputs") {
    val result = ContractValidator.validate(lineageContract(Nil, List("o1" -> Some(List("a")))))
    assert(result.errors.exists(_.message.contains("declared inputs: none")))
  }

  // -- Constraint types and the types they are declared on -------------------

  private def issuesOf(fields: Field*): List[ValidationIssue] =
    ContractValidator.validate(Contract("c", ContractVersion(1, 0, 0), "active", Nil, List(Dataset("out", "gold.out", Some("parquet"), Schema(fields.toList))), Nil, Map.empty)).issues
  private def of(kind: String, properties: (String, Any)*) = FieldConstraint(kind, properties.toMap)

  test("validate refuses a constraint type that is a misspelling of a real one, which nothing would check") {
    List("oneof" -> "oneOf", "one_of" -> "oneOf", "Range" -> "range", "lenght" -> "length", "equal" -> "equals", "fieldrange" -> "fieldRange").foreach { case (written, meant) =>
      val issues = issuesOf(Field("status", "string", constraints = List(of(written, "values" -> java.util.Arrays.asList("A")))))
      assert(issues.map(_.severity) == List(ValidationSeverity.Error), written)
      assert(issues.head.message.contains(s"Did you mean '$meant'?") && issues.head.path.endsWith("constraints[0]"), issues)
    }
  }

  test("validate warns of a constraint type nothing checks, and says which are") {
    val issues = issuesOf(Field("status", "string", constraints = List(of("freshness", "within" -> "1d"))))
    assert(issues.map(_.severity) == List(ValidationSeverity.Warning))
    assert(issues.head.message == "Unrecognized constraint type 'freshness'. Invaract does not check it: it checks equals, fieldRange, length, noneOf, oneOf, pattern, range, unique")
  }

  test("validate knows a number whichever way its type is written") {
    List("decimal(10,2)", "int", "bigint", "smallint", "tinyint", "long", "float", "double", "decimal").foreach { fieldType =>
      val bound = Field("low", fieldType)
      assert(issuesOf(bound, Field("high", fieldType, constraints = List(of("fieldRange", "gte" -> "low"), of("equals", "value" -> 5)))).isEmpty, fieldType)
    }
    List("date", "timestamp").foreach { fieldType =>
      assert(issuesOf(Field("low", fieldType), Field("high", fieldType, constraints = List(of("fieldRange", "gte" -> "low")))).isEmpty, fieldType)
    }
    List("string", "boolean").foreach { fieldType =>
      val issues = issuesOf(Field("low", fieldType), Field("high", fieldType, constraints = List(of("fieldRange", "gte" -> "low"))))
      assert(issues.map(_.severity) == List(ValidationSeverity.Warning, ValidationSeverity.Warning), fieldType)
      assert(issues.forall(_.message.contains("only where the job's own filter or join compares the two fields")), issues)
    }
  }

  test("validate warns of a fieldRange between two fields whose values are not compared with each other") {
    List("long" -> "date", "date" -> "long", "date" -> "timestamp", "timestamp" -> "date").foreach { case (low, high) =>
      val issues = issuesOf(Field("low", low), Field("high", high, constraints = List(of("fieldRange", "gte" -> "low"))))
      assert(issues.map(_.severity) == List(ValidationSeverity.Warning), s"$low, $high")
      assert(issues.head.message.contains(s"field 'low' of type '$low', not one to compare with '$high'"), issues)
    }
    assert(issuesOf(Field("low", "int"), Field("high", "decimal(10,2)", constraints = List(of("fieldRange", "gte" -> "low")))).isEmpty, "numbers of any two types are")
  }

  private def onlyWarning(issues: List[ValidationIssue], saying: String): Unit = {
    assert(issues.map(_.severity) == List(ValidationSeverity.Warning), issues)
    assert(issues.head.message.contains(saying), issues)
  }
  private def onlyError(issues: List[ValidationIssue], saying: String): Unit = {
    assert(issues.map(_.severity) == List(ValidationSeverity.Error), issues)
    assert(issues.head.message.contains(saying), issues)
  }

  test("validate: a range of dates is of a date field, and a date field's range is of dates") {
    def ranged(fieldType: String, bound: Any) = issuesOf(Field("day", fieldType, constraints = List(of("range", "gte" -> bound))))
    assert(ranged("date", "2024-01-01").isEmpty)
    onlyWarning(ranged("string", "2024-01-01"), "a range of dates is declared but the field's own declared type is 'string', not 'date'")
    assert(!ranged("string", "2024-01-01").head.message.contains("time zone"))
    onlyWarning(ranged("timestamp", "2024-01-01"), "which day a timestamp is in depends on the time zone")
    onlyWarning(ranged("date", 20240101), "write each bound as a date, such as 2024-01-31")
    assert(ranged("long", 20240101).isEmpty)
    onlyError(ranged("date", "2024-13-01"), "all numbers or all dates such as 2024-01-31")
  }

  test("validate: noneOf's values are of the field's type, and there is one") {
    def without(fieldType: String, values: Any*) = issuesOf(Field("status", fieldType, constraints = List(of("noneOf", "values" -> java.util.Arrays.asList(values: _*)))))
    assert(without("string", "UNKNOWN", "N/A").isEmpty)
    onlyWarning(without("long", "UNKNOWN"), "constraint declares values of type 'string' but the field's own declared type is 'long'")
    onlyError(without("string"), "expected a non-empty 'values' list")
  }

  test("validate: a pattern is a valid regular expression, of a text field") {
    def matching(fieldType: String, regex: String) = issuesOf(Field("code", fieldType, constraints = List(of("pattern", "regex" -> regex))))
    assert(matching("string", "^[A-Z]{2}$").isEmpty && matching("String", "^[A-Z]{2}$").isEmpty)
    onlyWarning(matching("long", "^[0-9]+$"), "a pattern constraint is declared but the field's own declared type is 'long', not 'string'")
    onlyError(matching("string", "^[A-Z{2}$"), "expected a 'regex' property holding a valid regular expression")
  }

  test("validate: unique is of a top-level field, with other fields the output has") {
    val line = Field("line_no", "integer")
    def unique(properties: (String, Any)*) = Field("order_id", "string", constraints = List(of("unique", properties: _*)))
    def names(n: String*) = "with" -> java.util.Arrays.asList(n: _*)
    assert(issuesOf(unique()).isEmpty && issuesOf(line, unique(names("line_no"))).isEmpty)
    onlyWarning(issuesOf(unique(names("line_no"))), "references field 'line_no', which does not exist in this dataset's schema")
    onlyWarning(issuesOf(line, unique(names("line_no", "order_id"))), "references its own field 'order_id'")
    onlyWarning(issuesOf(Field("address", "struct", properties = List(unique()))), "only a top-level field can be unique")
    onlyError(issuesOf(line, unique("with" -> "line_no")), "'with', a list of the other fields of the key")
  }
}
