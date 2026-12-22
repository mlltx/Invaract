package com.invaract.contract

import java.util.Locale

import org.scalatest.funsuite.AnyFunSuite

/** What a contract means does not depend on the machine's language. Under a Turkish default locale `"I".toLowerCase` is
  * `ı` (no dot), so a comparison that lowercases with the default locale stops recognising any word with an `I` in it.
  */
class LocaleIndependenceTest extends AnyFunSuite {

  private def inTurkish[A](body: => A): A = {
    val before = Locale.getDefault
    Locale.setDefault(new Locale("tr", "TR"))
    try {
      assert("I".toLowerCase != "i", "the default locale in force is not one that shows the difference")
      body
    } finally Locale.setDefault(before)
  }

  test("a location's signature is removed whatever the machine's language") {
    val (azure, aws) = inTurkish {
      (Locations.withoutCredentials("https://account.blob.core.windows.net/c/x?SIG=abc123&sv=1"),
        Locations.scrub("could not read https://bucket.s3.amazonaws.com/x?X-AMZ-SIGNATURE=abc123"))
    }
    assert(azure == "https://account.blob.core.windows.net/c/x?sv=1")
    assert(aws == "could not read https://bucket.s3.amazonaws.com/x")
  }

  test("a location's scheme has one spelling whatever the machine's language") {
    assert(inTurkish(Locations.canonical("FILESYSTEM://host/x")) == "filesystem://host/x")
  }

  test("type, format and save mode names are recognised in any case whatever the machine's language") {
    inTurkish {
      assert(Formats.isCanonical("ICEBERG"))
      assert(SaveModes.isCanonical("IGNORE"))
    }
  }

  test("a contract with uppercase type names is valid whatever the machine's language") {
    val yaml =
      """id: orders
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: data/out
        |    format: parquet
        |    schema:
        |      fields:
        |        - name: id
        |          type: INTEGER
        |          constraints:
        |            - type: range
        |              gte: 1
        |        - name: note
        |          type: STRING
        |""".stripMargin
    val contract = ContractParser.parse(yaml)
    val result = inTurkish(ContractValidator.validate(contract))
    assert(result.issues.isEmpty, result)
  }
}
