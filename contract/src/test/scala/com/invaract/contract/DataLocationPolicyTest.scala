// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

/** A contract's `dataLocationPolicy` and the organizational policy's `dataLocationPolicies`: how each is read, and what is
  * refused rather than read as a policy that restricts nothing. */
class DataLocationPolicyTest extends AnyFunSuite {

  private def contract(top: String): Contract = ContractParser.parse(
    s"""id: orders
       |version: "1.0.0"
       |$top
       |outputs: [ { name: out, location: out/path, schema: { fields: [ { name: id, type: long } ] } } ]
       |""".stripMargin
  )

  private def entry(
      id: String = "uk", version: String = "1", hosting: String = "[CLOUD]", jurisdictions: String = "[UK]",
      regions: String = "[europe-west2]", more: String = ""
  ): String = s"  - { id: $id, version: $version, hostingEnvironments: $hosting, jurisdictions: $jurisdictions, processingRegions: $regions$more }\n"

  private def policy(entries: String*): OrgPolicy =
    OrgPolicyParser.parse("version: \"1.0\"\ndataLocationPolicies:\n" + entries.mkString)

  private def contractRefusal(top: String): String = intercept[ContractParseException](contract(top)).getMessage
  private def policyRefusal(e: String): String = intercept[OrgPolicyParseException](policy(e)).getMessage

  test("a contract names a policy by id and exact version, and keeps it when written back") {
    val parsed = contract("dataLocationPolicy: uk-cloud-restricted@12")
    assert(parsed.dataLocationPolicy.contains(DataLocationPolicyRef("uk-cloud-restricted", 12)))
    assert(parsed.extensions.isEmpty)
    val written = ContractParser.write(parsed)
    assert(written.contains("dataLocationPolicy: uk-cloud-restricted@12"))
    assert(ContractParser.parse(written) == parsed)
    assert(contract("").dataLocationPolicy.isEmpty)
    assert(!ContractParser.write(contract("")).contains("dataLocationPolicy"))
  }

  test("a reference that names no exact version, or is empty, is refused") {
    List("uk", "uk@latest", "uk@0", "uk@01", "uk@1.0", "'@1'", "uk@", "uk@1234567890", "'a b@1'", "''", "").foreach { ref =>
      val message = contractRefusal(s"dataLocationPolicy: $ref")
      assert(message.startsWith("'dataLocationPolicy' must be '<id>@<version>'"), ref)
    }
  }

  test("a policy put where it would not be read is refused, not kept as an extension") {
    List("data_location_policy: uk@1", "DataLocationPolicy: uk@1", "dataLocationPolicies: [uk@1]", "extensions: { dataLocationPolicy: uk@1 }").foreach { top =>
      assert(contractRefusal(top).contains("would restrict nothing: write it as a top-level 'dataLocationPolicy: <id>@<version>'"), top)
    }
    assert(contract("dataLocation: somewhere").extensions.keySet == Set("dataLocation"), "another key is still an extension")
  }

  test("a policy entry is read whole; a document without any has none") {
    assert(
      policy(entry(version = "2", hosting = "[CLOUD, on_premises]", jurisdictions = "[' UK ']", more = ", description: d")).dataLocationPolicies ==
        List(DataLocationPolicy("uk", 2, List("CLOUD", "on_premises"), List("UK"), List("europe-west2"), Some("d")))
    )
    assert(policy(entry()).dataLocationPolicies.head.description.isEmpty)
    assert(policy(entry()).dataLocationPolicies.head.ref.toString == "uk@1")
    assert(OrgPolicyParser.parse("version: \"1.0\"").dataLocationPolicies.isEmpty)
  }

  test("an entry that leaves something open, or restricts something Invaract does not check, is refused") {
    assert(policyRefusal(entry(more = ", cloudProviders: [aws]")).contains("Unknown key(s) cloudProviders (known: id, version, description,"))
    assert(policyRefusal(entry(hosting = "[CLUOD]")).contains("Unknown hosting environment 'CLUOD' (known: CLOUD, ON_PREMISES) in orgPolicy.dataLocationPolicies[0]"))
    assert(policyRefusal(entry(jurisdictions = "[]")).contains("Missing or empty required field 'jurisdictions'"))
    assert(policyRefusal(entry(regions = "[]")).contains("Missing or empty required field 'processingRegions'"))
    assert(policyRefusal(entry(hosting = "[]")).contains("Missing or empty required field 'hostingEnvironments'"))
    assert(policyRefusal(entry(regions = "['  ']")).contains("Blank value in 'processingRegions'"))
    assert(policyRefusal(entry(jurisdictions = "[NO]")).contains("Expected a list of strings"), "YAML reads NO as false")
    List("0", "1.5", "latest").foreach(v => assert(policyRefusal(entry(version = v)).contains(s"'version' must be a whole number from 1, not '$v'"), v))
    assert(policyRefusal(entry(id = "'u k'")).contains("'id' must be letters, digits"))
  }

  test("permits: trimmed and ignoring case, and otherwise exactly; no value is a wildcard") {
    import DataLocationPolicy.permits
    assert(permits(List("DE", "UK"), " uk "))
    assert(permits(List(" Uk"), "UK"))
    assert(!permits(List("europe-west2"), "europe-west"))
    assert(!permits(List("europe-west"), "europe-west2"))
    assert(!permits(List("*"), "UK"))
    assert(!permits(Nil, "UK"))
  }

  test("one version defined twice is an error, in one document or across layers, even when they agree") {
    val twice = OrgPolicyValidator.validate(policy(entry(), entry())).errors
    assert(twice.map(_.message) == List("Data location policy 'uk@1' is defined more than once - which one a contract means is ambiguous"))
    assert(OrgPolicyValidator.validate(policy(entry(), entry(version = "2"), entry(id = "de"))).isValid)

    val across = OrgPolicyValidator.validateLayers(List("a" -> policy(entry()), "b" -> policy(entry())))
    assert(across.errors.map(_.path) == List("layers"))
    assert(OrgPolicyValidator.validateLayers(List("a" -> policy(entry()), "b" -> policy(entry(version = "2")))).isValid)
    assert(OrgPolicyValidator.validateLayers(List("a" -> policy(entry(), entry()))).errors.map(_.path) == List("a: dataLocationPolicies"), "reported once")
  }

  test("merging drafts keeps the policy they name, and refuses to choose between two") {
    def draft(ref: String, name: String) = contract(if (ref.isEmpty) "" else s"dataLocationPolicy: $ref").copy(id = name)
    def merged(drafts: Contract*) = ContractDraftMerger.merge(drafts.toList, "m", ContractVersion(1, 0, 0))
    assert(merged(draft("", "a"), draft("uk@1", "b"), draft("uk@1", "c")).right.map(_.dataLocationPolicy) == Right(Some(DataLocationPolicyRef("uk", 1))))
    assert(merged(draft("uk@1", "a"), draft("uk@2", "b")) ==
      Left(List(MergeConflict.InvalidResult("dataLocationPolicy: the drafts name different ones (uk@1, uk@2)"))))
  }
}
