// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

import java.io.File

class ContractParserTest extends AnyFunSuite {

  private def fixture(name: String): File =
    new File(s"src/test/resources/fixtures/$name")

  test("parseFile should parse a valid contract into the object model") {
    val contract = ContractParser.parseFile(fixture("customer_orders_v1.yaml"))

    assert(contract.id == "customer_orders")
    assert(contract.version == ContractVersion(1, 0, 0))
    assert(contract.status == "active")

    assert(contract.inputs.size == 1)
    assert(contract.outputs.size == 1)

    val orders = contract.input("orders").get
    assert(orders.location == "raw.orders")
    assert(orders.format.contains("table"))
    assert(orders.schema.fields.map(_.name) == List("order_id", "customer_id", "amount"))

    val output = contract.output("customer_orders").get
    assert(output.location == "gold.customer_orders")
    assert(output.saveMode.contains("overwrite"))
    assert(output.schema.field("total_orders").exists(_.fieldType == "integer"))
  }

  test("parseFile should treat saveMode as optional, defaulting to None when absent") {
    val contract = ContractParser.parseFile(fixture("customer_orders_v1.yaml"))
    val orders = contract.input("orders").get

    assert(orders.saveMode.isEmpty)
  }

  test("parseFile should capture field nullability and required flags") {
    val contract = ContractParser.parseFile(fixture("customer_orders_v1.yaml"))
    val customerId = contract.output("customer_orders").get.schema.field("customer_id").get

    assert(customerId.required)
    assert(!customerId.nullable)
  }

  test("parseFile should capture declared rules") {
    val contract = ContractParser.parseFile(fixture("customer_orders_v1.yaml"))

    assert(contract.rules.size == 1)
    assert(contract.rules.head.ruleType == "compatibility")
    assert(contract.rules.head.properties.get("mode").contains("backward"))
  }

  test("parseFile should capture declared extensions") {
    val contract = ContractParser.parseFile(fixture("customer_orders_v1.yaml"))

    assert(contract.extensions.get("owner").contains("data-platform-team"))
  }

  test("parse should accept an equivalent YAML string") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    assert(contract.id == "minimal_contract")
    assert(contract.outputs.size == 1)
  }

  test("parse should default status to 'active' when omitted") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    assert(ContractParser.parse(yaml).status == "active")
  }

  test("parse should default nullable to the inverse of required when omitted") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: required_field
        |          type: string
        |          required: true
        |        - name: optional_field
        |          type: string
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    val schema = contract.output("out").get.schema

    assert(!schema.field("required_field").get.nullable)
    assert(schema.field("optional_field").get.nullable)
  }

  test("parse should support nested struct fields via 'properties'") {
    val yaml =
      """id: nested_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: address
        |          type: struct
        |          properties:
        |            - name: city
        |              type: string
        |            - name: zip
        |              type: string
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    val address = contract.output("out").get.schema.field("address").get

    assert(address.isStruct)
    assert(address.properties.map(_.name) == List("city", "zip"))
  }

  test("parse should preserve unrecognized top-level keys as extensions") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |domain: sales
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    assert(contract.extensions.get("domain").contains("sales"))
  }

  test("parse should parse customRuleTypes as a ruleType -> class name map, not leak into extensions") {
    val yaml =
      """id: custom_rule_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |customRuleTypes:
        |  forbid_full_table_scan: com.acme.governance.ForbidFullTableScan
        |  require_partition_pruning: com.acme.governance.RequirePartitionPruning
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    assert(
      contract.customRuleTypes == Map(
        "forbid_full_table_scan" -> "com.acme.governance.ForbidFullTableScan",
        "require_partition_pruning" -> "com.acme.governance.RequirePartitionPruning"
      )
    )
    assert(!contract.extensions.contains("customRuleTypes"))
  }

  test("parse should default customRuleTypes to empty when absent") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    assert(ContractParser.parse(yaml).customRuleTypes.isEmpty)
  }

  test("write should round-trip customRuleTypes") {
    val original = ContractParser.parse(
      """id: custom_rule_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |customRuleTypes:
        |  forbid_full_table_scan: com.acme.governance.ForbidFullTableScan
        |""".stripMargin
    )
    val roundTripped = ContractParser.parse(ContractParser.write(original))
    assert(roundTripped.customRuleTypes == original.customRuleTypes)
  }

  test("write should omit customRuleTypes entirely for a contract that declares none") {
    val original = ContractParser.parse(
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    )
    assert(!ContractParser.write(original).contains("customRuleTypes"))
  }

  test("parse should decode a well-formed merge_condition rule via interpret") {
    val yaml =
      """id: dml_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |rules:
        |  - type: merge_condition
        |    columns: [customer_id, order_id]
        |  - type: forbid_unconditional_delete
        |  - type: allowed_update_columns
        |    columns: [status, updated_at]
        |""".stripMargin

    val rules = ContractParser.parse(yaml).rules
    assert(rules.size == 3)
    assert(rules(0).interpret.contains(InterpretedRule.MergeCondition(List("customer_id", "order_id"))))
    assert(rules(1).interpret.contains(InterpretedRule.ForbidUnconditionalDelete))
    assert(rules(2).interpret.contains(InterpretedRule.AllowedUpdateColumns(List("status", "updated_at"))))
  }

  test("parse should decode a well-formed plan-shape rule (required_group_by/forbid_cross_join/required_join_columns/required_filter_columns) via interpret") {
    val yaml =
      """id: plan_shape_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |rules:
        |  - type: required_group_by
        |    columns: [customer_id]
        |  - type: forbid_cross_join
        |  - type: required_join_columns
        |    columns: [order_id]
        |  - type: required_filter_columns
        |    columns: [is_deleted]
        |""".stripMargin

    val rules = ContractParser.parse(yaml).rules
    assert(rules.size == 4)
    assert(rules(0).interpret.contains(InterpretedRule.RequiredGroupBy(List("customer_id"))))
    assert(rules(1).interpret.contains(InterpretedRule.ForbidCrossJoin))
    assert(rules(2).interpret.contains(InterpretedRule.RequiredJoinColumns(List("order_id"))))
    assert(rules(3).interpret.contains(InterpretedRule.RequiredFilterColumns(List("is_deleted"))))
  }

  test("interpret should be None for a plan-shape rule type with malformed properties") {
    val yaml =
      """id: plan_shape_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |rules:
        |  - type: required_group_by
        |  - type: required_join_columns
        |    columns: []
        |  - type: required_filter_columns
        |    columns: []
        |""".stripMargin

    val rules = ContractParser.parse(yaml).rules
    assert(rules(0).interpret.isEmpty)
    assert(rules(1).interpret.isEmpty)
    assert(rules(2).interpret.isEmpty)
  }

  test("interpret should be None for a known rule type with malformed properties") {
    val yaml =
      """id: dml_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |rules:
        |  - type: merge_condition
        |  - type: allowed_update_columns
        |    columns: []
        |""".stripMargin

    val rules = ContractParser.parse(yaml).rules
    assert(rules(0).interpret.isEmpty)
    assert(rules(1).interpret.isEmpty)
  }

  test("interpret should be None for an unrecognized rule type") {
    val yaml =
      """id: dml_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |rules:
        |  - type: compatibility
        |    mode: backward
        |""".stripMargin

    assert(ContractParser.parse(yaml).rules.head.interpret.isEmpty)
  }

  test("a dataset with no schema declares no columns, and is written back without one") {
    val yaml =
      """id: dead_letters
        |version: "1.0.0"
        |outputs:
        |  - name: rejected
        |    location: out/rejected
        |    format: text
        |  - name: report
        |    location: out/report
        |    schema:
        |      fields:
        |        - { name: id, type: long }
        |""".stripMargin
    val c = ContractParser.parse(yaml)
    assert(c.outputs.map(_.schema.fields.map(_.name)) == List(Nil, List("id")))
    val written = ContractParser.write(c)
    assert(written.split("\n").count(_.trim == "schema:") == 1, "only the dataset with columns has a schema")
    assert(ContractParser.parse(written) == c)
    assert(ContractParser.parse(yaml.replace("    format: text\n", "    format: text\n    schema:\n      fields: []\n")).outputs.head.schema == Schema(Nil),
      "an empty field list says the same")
  }

  test("parseFile should raise ContractParseException for a missing file") {
    val ex = intercept[ContractParseException] {
      ContractParser.parseFile(fixture("does_not_exist.yaml"))
    }
    assert(ex.getMessage.contains("not found"))
    assert(ex.getMessage.endsWith("If a Spark job runs in cluster mode, ship the file with --files and name it by its file name."))
  }

  test("parseFile should raise ContractParseException when 'id' is missing") {
    val ex = intercept[ContractParseException] {
      ContractParser.parseFile(fixture("invalid_missing_id.yaml"))
    }
    assert(ex.getMessage.contains("id"))
  }

  test("parse should raise ContractParseException for an invalid version string") {
    val yaml =
      """id: bad_version
        |version: "not-a-version"
        |outputs: []
        |""".stripMargin

    val ex = intercept[ContractParseException] {
      ContractParser.parse(yaml)
    }
    assert(ex.getMessage.contains("Invalid contract version"))
  }

  test("parse should raise ContractParseException when a dataset is missing 'location'") {
    val yaml =
      """id: missing_location
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val ex = intercept[ContractParseException] {
      ContractParser.parse(yaml)
    }
    assert(ex.getMessage.contains("location"))
  }

  // write() is the inverse of parse/parseFile - these lock in the round
  // trip a caller like ContractEnforcementRule.dryRun depends on: a
  // Contract built programmatically (or parsed from a real file) must
  // come back byte-for-byte equal after write() then parse(), covering
  // every shape parseContract itself decodes (nested struct fields,
  // interpreted rules, extensions, saveMode, optional format).

  test("write should round-trip a full contract parsed from a real fixture") {
    val original = ContractParser.parseFile(fixture("customer_orders_v1.yaml"))
    val roundTripped = ContractParser.parse(ContractParser.write(original))

    assert(roundTripped == original)
  }

  test("write should round-trip a contract with nested struct fields, rules, and extensions") {
    val yaml =
      """id: nested_contract
        |version: "2.3.1"
        |status: draft
        |inputs:
        |  - name: in
        |    location: raw.in
        |    format: table
        |    schema:
        |      fields:
        |        - name: address
        |          type: struct
        |          required: true
        |          nullable: false
        |          properties:
        |            - name: city
        |              type: string
        |            - name: zip
        |              type: string
        |outputs:
        |  - name: out
        |    location: gold.out
        |    saveMode: overwrite
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |          required: true
        |rules:
        |  - type: merge_condition
        |    columns: [customer_id, order_id]
        |  - type: forbid_unconditional_delete
        |extensions:
        |  owner: data-platform-team
        |  domain: sales
        |""".stripMargin

    val original = ContractParser.parse(yaml)
    val roundTripped = ContractParser.parse(ContractParser.write(original))

    assert(roundTripped == original)
  }

  test("parse should default sensitivityTags to an empty set when omitted") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    assert(ContractParser.parse(yaml).output("out").get.schema.field("id").get.sensitivityTags.isEmpty)
  }

  test("parse should capture a field's declared sensitivityTags, deduplicated") {
    val yaml =
      """id: pii_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: ssn
        |          type: string
        |          sensitivityTags: [pii, restricted, pii]
        |        - name: id
        |          type: string
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    assert(contract.output("out").get.schema.field("ssn").get.sensitivityTags == Set("pii", "restricted"))
    assert(contract.output("out").get.schema.field("id").get.sensitivityTags.isEmpty)
  }

  test("parse should raise ContractParseException when sensitivityTags is not a list of strings") {
    val notAList =
      """id: bad_tags
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: ssn
        |          type: string
        |          sensitivityTags: pii
        |""".stripMargin

    val ex1 = intercept[ContractParseException] { ContractParser.parse(notAList) }
    assert(ex1.getMessage.contains("sensitivityTags"))

    val wrongElementType =
      """id: bad_tags
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: ssn
        |          type: string
        |          sensitivityTags: [pii, 42]
        |""".stripMargin

    val ex2 = intercept[ContractParseException] { ContractParser.parse(wrongElementType) }
    assert(ex2.getMessage.contains("sensitivityTags"))
  }

  test("write should round-trip a field's sensitivityTags") {
    val yaml =
      """id: pii_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: ssn
        |          type: string
        |          sensitivityTags: [restricted, pii, financial]
        |""".stripMargin

    val original = ContractParser.parse(yaml)
    val roundTripped = ContractParser.parse(ContractParser.write(original))
    assert(roundTripped == original)
    assert(roundTripped.output("out").get.schema.field("ssn").get.sensitivityTags == Set("restricted", "pii", "financial"))
  }

  test("write should omit sensitivityTags entirely for a field that declares none") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val written = ContractParser.write(ContractParser.parse(yaml))
    assert(!written.contains("sensitivityTags"))
  }

  test("write should omit empty inputs/rules/extensions rather than emitting empty collections") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    val written = ContractParser.write(contract)

    assert(!written.contains("inputs"))
    assert(!written.contains("rules"))
    assert(!written.contains("extensions"))
    assert(ContractParser.parse(written) == contract)
  }

  // -- catalog: an output (or input) can declare format with no catalog
  // requirement at all (unchanged, default behavior), a fully-specified
  // one, or anything in between - every sub-field beyond `required` is
  // independently optional. --

  test("parse should default catalog to None when the dataset declares format but no catalog block") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    format: parquet
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    assert(ContractParser.parse(yaml).output("out").get.catalog.isEmpty)
  }

  test("parse should capture a fully-specified catalog requirement") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    format: parquet
        |    catalog:
        |      required: true
        |      technology: hive
        |      catalogName: spark_catalog
        |      location: "thrift://metastore1.example.com:9083"
        |      namespace: [default]
        |      table: sales
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val catalog = ContractParser.parse(yaml).output("out").get.catalog.get
    assert(catalog.required)
    assert(catalog.technology.contains("hive"))
    assert(catalog.catalogName.contains("spark_catalog"))
    assert(catalog.location.contains("thrift://metastore1.example.com:9083"))
    assert(catalog.namespace == List("default"))
    assert(catalog.table.contains("sales"))
  }

  test("parse should capture catalog with only 'required' set, every identity sub-field left as None/empty") {
    val yaml =
      """id: minimal_catalog_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/out
        |    catalog:
        |      required: true
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val catalog = ContractParser.parse(yaml).output("out").get.catalog.get
    assert(catalog.required)
    assert(catalog.technology.isEmpty)
    assert(catalog.catalogName.isEmpty)
    assert(catalog.location.isEmpty)
    assert(catalog.namespace.isEmpty)
    assert(catalog.table.isEmpty)
  }

  test("parse should apply catalog independently on an input dataset too") {
    val yaml =
      """id: two_dataset_contract
        |version: "1.0.0"
        |inputs:
        |  - name: in
        |    location: /data/in
        |    catalog:
        |      required: true
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |outputs:
        |  - name: out
        |    location: /data/out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val contract = ContractParser.parse(yaml)
    assert(contract.input("in").get.catalog.exists(c => c.required && c.technology.contains("hive")))
    assert(contract.output("out").get.catalog.isEmpty)
  }

  test("parse should raise ContractParseException when a catalog block omits 'required'") {
    val yaml =
      """id: bad_catalog
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/out
        |    catalog:
        |      technology: hive
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val ex = intercept[ContractParseException] { ContractParser.parse(yaml) }
    assert(ex.getMessage.contains("required"))
    assert(ex.getMessage.contains("catalog"))
  }

  test("write should round-trip a fully-specified catalog requirement") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    format: parquet
        |    catalog:
        |      required: true
        |      technology: hive
        |      catalogName: spark_catalog
        |      location: "thrift://metastore1.example.com:9083"
        |      namespace: [default, region_eu]
        |      table: sales
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val original = ContractParser.parse(yaml)
    val roundTripped = ContractParser.parse(ContractParser.write(original))
    assert(roundTripped == original)
    assert(roundTripped.output("out").get.catalog == original.output("out").get.catalog)
  }

  test("write should omit the catalog key entirely for a dataset that declares none") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val written = ContractParser.write(ContractParser.parse(yaml))
    assert(!written.contains("catalog"))
  }

  test("parse should capture a dataset's declared description") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    description: "Daily sales fact table."
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    val contract = ContractParser.parse(yaml)
    assert(contract.output("out").get.description.contains("Daily sales fact table."))
  }

  test("write should round-trip a dataset's description") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    description: "Daily sales fact table."
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val original = ContractParser.parse(yaml)
    val roundTripped = ContractParser.parse(ContractParser.write(original))
    assert(roundTripped == original)
    assert(roundTripped.output("out").get.description == original.output("out").get.description)
  }

  test("write should omit the description key entirely for a dataset that declares none") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val written = ContractParser.write(ContractParser.parse(yaml))
    assert(!written.contains("description"))
  }

  // --- Dataset.datasetType (DATA_ASSET/SOURCE/CONTROL) ------------------------

  test("parse should capture a dataset's declared type") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |inputs:
        |  - name: processing_calendar
        |    location: /data/calendar
        |    type: CONTROL
        |    schema:
        |      fields:
        |        - name: as_of_date
        |          type: date
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    type: DATA_ASSET
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    val contract = ContractParser.parse(yaml)
    assert(contract.input("processing_calendar").get.datasetType.contains(DatasetType.Control))
    assert(contract.output("out").get.datasetType.contains(DatasetType.DataAsset))
  }

  test("parse should accept a dataset type case-insensitively") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    type: data_asset
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    assert(ContractParser.parse(yaml).output("out").get.datasetType.contains(DatasetType.DataAsset))
  }

  test("parse should reject an unrecognized dataset type") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    type: NOT_A_REAL_TYPE
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    val ex = intercept[ContractParseException](ContractParser.parse(yaml))
    assert(ex.getMessage.contains("NOT_A_REAL_TYPE"))
  }

  test("parse should treat dataset type as optional, defaulting to None when absent") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    assert(ContractParser.parse(yaml).output("out").get.datasetType.isEmpty)
  }

  test("write should round-trip a dataset's declared type") {
    val yaml =
      """id: sales_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: /data/sales
        |    type: CONTROL
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val original = ContractParser.parse(yaml)
    val roundTripped = ContractParser.parse(ContractParser.write(original))
    assert(roundTripped == original)
    assert(roundTripped.output("out").get.datasetType.contains(DatasetType.Control))
  }

  test("write should omit the type key entirely for a dataset that declares none") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val written = ContractParser.write(ContractParser.parse(yaml))
    // Exactly one "type:" line should appear at all - the field's own
    // "type: string" - since the dataset itself declares no type. Matching
    // on the line's own key (not a raw substring of the whole document)
    // distinguishes the dataset-level "type:" this test is about from the
    // field-level one, regardless of the YAML writer's chosen indentation.
    val typeLines = written.linesIterator.count(_.trim.startsWith("type:"))
    assert(typeLines == 1, s"expected exactly one 'type:' line (the field's), got:\n$written")
    assert(written.contains("type: string"))
  }

  // --- Field.constraints (static data-quality) --------------------------------

  test("parse should decode a well-formed equals/oneOf/range field constraint via interpret") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: currency
        |          type: string
        |          constraints:
        |            - type: equals
        |              value: GBP
        |        - name: status
        |          type: string
        |          constraints:
        |            - type: oneOf
        |              values: [ACTIVE, INACTIVE]
        |        - name: amount
        |          type: double
        |          constraints:
        |            - type: range
        |              gte: 0
        |""".stripMargin

    val fields = ContractParser.parse(yaml).outputs.head.schema.fields
    assert(fields(0).constraints.head.interpret.contains(InterpretedFieldConstraint.Equals("GBP", "string")))
    assert(fields(1).constraints.head.interpret.contains(InterpretedFieldConstraint.OneOf(Set("ACTIVE", "INACTIVE"), "string")))
    assert(fields(2).constraints.head.interpret.contains(InterpretedFieldConstraint.Range(gte = Some(BigDecimal(0)), gt = None, lte = None, lt = None)))
  }

  /** The one constraint of a field declared with `constraint`, as YAML writes it. */
  private def interpreted(constraint: String): Option[InterpretedFieldConstraint] =
    ContractParser.parse(
      s"""id: c
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: gold.out
         |    schema:
         |      fields:
         |        - name: f
         |          type: string
         |          constraints:
         |            - $constraint
         |""".stripMargin
    ).outputs.head.schema.fields.head.constraints.head.interpret

  test("interpret: a range of dates, quoted or not, and never of dates and numbers together") {
    def day(s: String) = Some(java.time.LocalDate.parse(s))
    assert(interpreted("{ type: range, gte: 2024-01-01, lt: 2025-01-01 }").contains(InterpretedFieldConstraint.DateRange(day("2024-01-01"), None, None, day("2025-01-01"))))
    assert(interpreted("{ type: range, gt: '2023-12-31', lte: '2024-12-31' }").contains(InterpretedFieldConstraint.DateRange(None, day("2023-12-31"), day("2024-12-31"), None)))
    List("{ type: range, gte: 2024-01-01, gt: 2024-01-02 }", "{ type: range, lte: 2024-01-01, lt: 2024-01-02 }", "{ type: range, gte: 2024-01-01, lt: 5 }",
      "{ type: range, gte: '2024-02-30' }", "{ type: range, gte: 2024-01-01T10:00:00Z }", "{ type: range, gte: '2024-1-1' }", "{ type: range, gte: 2024-01-01, until: 2025-01-01 }")
      .foreach(written => assert(interpreted(written).isEmpty, written))
  }

  test("interpret: a date listed without quotes is the same rule as one with them") {
    import InterpretedFieldConstraint._
    assert(interpreted("{ type: equals, value: 1900-01-01 }").contains(Equals("1900-01-01", "string")))
    assert(interpreted("{ type: oneOf, values: [1900-01-01, '2024-02-29'] }").contains(OneOf(Set("1900-01-01", "2024-02-29"), "string")))
    assert(interpreted("{ type: noneOf, values: [1900-01-01] }").contains(NoneOf(Set("1900-01-01"), "string")))
    assert(interpreted("{ type: equals, value: 2024-01-01T10:00:00Z }").exists { case Equals(_: java.util.Date, _) => true; case _ => false }, "a moment is no day")
  }

  test("interpret: noneOf, pattern and unique, and each written wrong") {
    assert(interpreted("{ type: noneOf, values: [UNKNOWN, 'N/A'] }").contains(InterpretedFieldConstraint.NoneOf(Set("UNKNOWN", "N/A"), "string")))
    assert(interpreted("{ type: pattern, regex: '^[A-Z]{2}$' }").contains(InterpretedFieldConstraint.Pattern("^[A-Z]{2}$")))
    assert(interpreted("{ type: unique }").contains(InterpretedFieldConstraint.Unique(Nil)))
    assert(interpreted("{ type: unique, with: [line_no, day, line_no] }").contains(InterpretedFieldConstraint.Unique(List("line_no", "day"))))
    List("{ type: noneOf, values: [] }", "{ type: noneOf }", "{ type: noneOf, values: [A], except: B }", "{ type: pattern }", "{ type: pattern, regex: '' }", "{ type: pattern, regex: '[' }",
      "{ type: pattern, regex: 5 }", "{ type: pattern, regex: 'A', flags: i }", "{ type: unique, with: [] }", "{ type: unique, with: line_no }", "{ type: unique, with: [[a]] }", "{ type: unique, per: day }")
      .foreach(written => assert(interpreted(written).isEmpty, written))
  }

  test("interpret should be None for a field constraint with malformed properties") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: currency
        |          type: string
        |          constraints:
        |            - type: equals
        |        - name: status
        |          type: string
        |          constraints:
        |            - type: oneOf
        |              values: []
        |        - name: amount
        |          type: double
        |          constraints:
        |            - type: range
        |""".stripMargin

    val fields = ContractParser.parse(yaml).outputs.head.schema.fields
    fields.foreach(f => assert(f.constraints.head.interpret.isEmpty, s"expected malformed for ${f.name}"))
  }

  test("interpret should be None for a range constraint declaring both gte and gt") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: amount
        |          type: double
        |          constraints:
        |            - type: range
        |              gte: 0
        |              gt: 0
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("parse should decode a well-formed length field constraint (exact, and min/max) via interpret") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: identifier
        |          type: string
        |          constraints:
        |            - type: length
        |              exact: 10
        |        - name: name
        |          type: string
        |          constraints:
        |            - type: length
        |              min: 1
        |              max: 50
        |""".stripMargin

    val fields = ContractParser.parse(yaml).outputs.head.schema.fields
    assert(fields(0).constraints.head.interpret.contains(InterpretedFieldConstraint.Length(Some(10), None, None)))
    assert(fields(1).constraints.head.interpret.contains(InterpretedFieldConstraint.Length(None, Some(1), Some(50))))
  }

  test("interpret should be None for a length constraint with no bound at all") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: identifier
        |          type: string
        |          constraints:
        |            - type: length
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should be None for a length constraint declaring both exact and min/max") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: identifier
        |          type: string
        |          constraints:
        |            - type: length
        |              exact: 10
        |              min: 1
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should be None for a length constraint whose min exceeds its max") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: identifier
        |          type: string
        |          constraints:
        |            - type: length
        |              min: 50
        |              max: 1
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should accept a length constraint whose min exactly equals its max (a single-length range, not rejected as empty)") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: identifier
        |          type: string
        |          constraints:
        |            - type: length
        |              min: 10
        |              max: 10
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.contains(InterpretedFieldConstraint.Length(None, Some(10), Some(10))))
  }

  test("interpret should be None for a length constraint with a negative or non-integer bound") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: negative
        |          type: string
        |          constraints:
        |            - type: length
        |              exact: -1
        |        - name: fractional
        |          type: string
        |          constraints:
        |            - type: length
        |              exact: 1.5
        |""".stripMargin

    val fields = ContractParser.parse(yaml).outputs.head.schema.fields
    fields.foreach(f => assert(f.constraints.head.interpret.isEmpty, s"expected malformed for ${f.name}"))
  }

  test("parse should decode a well-formed fieldRange field constraint (single and multiple bounds) via interpret") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: end_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |              gte: start_date
        |        - name: price
        |          type: double
        |          constraints:
        |            - type: fieldRange
        |              gte: min_price
        |              lte: max_price
        |""".stripMargin

    val fields = ContractParser.parse(yaml).outputs.head.schema.fields
    assert(fields(0).constraints.head.interpret.contains(InterpretedFieldConstraint.FieldRange(Some("start_date"), None, None, None)))
    assert(fields(1).constraints.head.interpret.contains(InterpretedFieldConstraint.FieldRange(Some("min_price"), None, Some("max_price"), None)))
  }

  test("interpret should trim whitespace around a fieldRange bound's referenced field name") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: end_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |              gte: " start_date "
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.contains(InterpretedFieldConstraint.FieldRange(Some("start_date"), None, None, None)))
  }

  test("interpret should be None for a fieldRange constraint with no bound at all") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: end_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should be None for a fieldRange constraint declaring both gte and gt") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: end_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |              gte: start_date
        |              gt: start_date
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should be None for a fieldRange constraint declaring both lte and lt") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: start_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |              lte: end_date
        |              lt: end_date
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should be None for a fieldRange constraint whose bound is not a string") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: end_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |              gte: 5
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should be None for a fieldRange constraint whose bound is a blank/whitespace-only field name") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: end_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |              gte: "   "
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("interpret should be None for a fieldRange constraint with an unrecognized property key") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: end_date
        |          type: long
        |          constraints:
        |            - type: fieldRange
        |              gte: start_date
        |              field: start_date
        |""".stripMargin

    assert(ContractParser.parse(yaml).outputs.head.schema.fields.head.constraints.head.interpret.isEmpty)
  }

  test("write should round-trip a field's constraints") {
    val yaml =
      """id: dq_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: currency
        |          type: string
        |          constraints:
        |            - type: equals
        |              value: GBP
        |""".stripMargin

    val original = ContractParser.parse(yaml)
    val roundTripped = ContractParser.parse(ContractParser.write(original))
    assert(roundTripped == original)
  }

  test("write should omit the constraints key entirely for a field that declares none") {
    val yaml =
      """id: minimal_contract
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin

    val written = ContractParser.write(ContractParser.parse(yaml))
    assert(!written.contains("constraints"))
  }

  // --- Dataset.derivedFrom (output -> input lineage) ---------------------------

  test("derivedFrom is None on every dataset that doesn't declare it") {
    val contract = ContractParser.parseFile(new java.io.File("src/test/resources/fixtures/customer_orders_v1.yaml"))
    assert(contract.inputs.forall(_.derivedFrom.isEmpty))
    assert(contract.outputs.forall(_.derivedFrom.isEmpty))
  }

  test("derivedFrom parses as an ordered list of input names, in both flow and block YAML list syntax") {
    val contract = ContractParser.parseFile(new java.io.File("src/test/resources/fixtures/output_derived_from.yaml"))
    assert(contract.output("orders_summary").get.derivedFrom.contains(List("orders", "customers")))
    assert(contract.output("audit_log").get.derivedFrom.contains(List("events")))
  }

  test("an explicit empty derivedFrom list parses as Some(Nil), distinct from an absent key") {
    val yaml =
      """id: c
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    derivedFrom: []
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    assert(ContractParser.parse(yaml).output("out").get.derivedFrom.contains(Nil))
  }

  test("a derivedFrom that isn't a list of strings is a parse error") {
    val notAList =
      """id: c
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: gold.out
        |    derivedFrom: orders
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    intercept[ContractParseException](ContractParser.parse(notAList))

    val nonStringItem = notAList.replace("derivedFrom: orders", "derivedFrom: [{a: b}]")
    intercept[ContractParseException](ContractParser.parse(nonStringItem))
  }

  test("write/parse round-trips derivedFrom, including an explicit empty list, and omits it when unset") {
    val original = ContractParser.parseFile(new java.io.File("src/test/resources/fixtures/output_derived_from.yaml"))
    assert(ContractParser.parse(ContractParser.write(original)) == original)

    val emptyList = original.copy(outputs = original.outputs.map(_.copy(derivedFrom = Some(Nil))))
    val emptyRoundTripped = ContractParser.parse(ContractParser.write(emptyList))
    assert(emptyRoundTripped.outputs.forall(_.derivedFrom.contains(Nil)))

    val unset = original.copy(outputs = original.outputs.map(_.copy(derivedFrom = None)))
    assert(!ContractParser.write(unset).contains("derivedFrom"))
  }

  test("write never writes a credential a URL in the contract carries: a draft is shown to people, logged and committed") {
    val original = ContractParser.parse(
      """id: with_credentials
        |version: "1.0.0"
        |inputs:
        |  - name: raw
        |    location: s3a://AKIA123:s3cr3t@bucket/raw
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |outputs:
        |  - name: out
        |    location: https://acct.blob.core.windows.net/c/out?sv=1&sig=abc
        |    schema:
        |      fields:
        |        - name: id
        |          type: string
        |""".stripMargin
    )
    val written = ContractParser.write(original)
    assert(!written.contains("s3cr3t") && !written.contains("AKIA123") && !written.contains("sig=abc"), written)
    val back = ContractParser.parse(written)
    assert(back.inputs.map(_.location) == List("s3a://bucket/raw"))
    assert(back.outputs.map(_.location) == List("https://acct.blob.core.windows.net/c/out?sv=1"))
  }
}
