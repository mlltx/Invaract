package com.invaract.verification.openlineage

import java.util.Locale

import org.scalatest.funsuite.AnyFunSuite

/** In Turkish, lower-casing "I" gives a dotless "ı", so a name lower-cased in the machine's own language is not the name
  * another tool, or the same job on another machine, uses. What is published must not depend on it. */
class LocaleIndependenceSpec extends AnyFunSuite {

  private def inTurkish[A](body: => A): A = {
    val before = Locale.getDefault
    Locale.setDefault(new Locale("tr", "TR"))
    try body
    finally Locale.setDefault(before)
  }

  test("a table's format has one spelling whatever the machine's language") {
    assert(inTurkish(OpenLineageMapper.fileFormat("ICEBERG")) == "iceberg")
    assert(inTurkish(OpenLineageMapper.storageLayer("ICEBERG")) == "iceberg")
  }

  test("a dataset's scheme has one spelling whatever the machine's language") {
    def name(location: String) = OpenLineageNaming.dataset(location)
    val here = name("FILE:///data/orders")
    assert(inTurkish(name("FILE:///data/orders")) == here)
    assert(here == name("file:///data/orders"))
  }
}
