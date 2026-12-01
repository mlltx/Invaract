// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

class NameIndexSpec extends AnyFunSuite {

  private def index(names: String*) = new NameIndex[String](names.toList, identity)

  /** The rule as it was written before the index: a scan of every name, per reference. */
  private def scanned(name: String, names: List[String]): Option[String] =
    if (names.contains(name)) Some(name)
    else names.filter(_.equalsIgnoreCase(name)).distinct match {
      case only :: Nil => Some(only)
      case _           => None
    }

  test("the same name, when a column has it") {
    assert(index("amount", "id").matching("amount") == Some("amount"))
    assert(index("amount", "AMOUNT").matching("AMOUNT") == Some("AMOUNT"), "the exact name wins over one equal ignoring case")
    assert(index("amount", "AMOUNT").matching("amount") == Some("amount"))
  }

  test("else the one name equal to it ignoring case; none when two are, or none is") {
    assert(index("amount", "id").matching("AMOUNT") == Some("amount"))
    assert(index("amount", "AMOUNT").matching("Amount") == None, "two names equal to it ignoring case: neither is meant")
    assert(index("amount", "amount").matching("AMOUNT") == Some("amount"), "one name, twice, is one name")
    assert(index("amount").matching("amounts") == None)
    assert(index().matching("amount") == None)
  }

  test("named: the first column of the name a reference means") {
    val columns = List(NamedExpr("v", Literal(1, "integer")), NamedExpr("V", Literal(2, "integer")), NamedExpr("v", Literal(3, "integer")), NamedExpr("w", Literal(4, "integer")))
    val byName = NameIndex.of(columns)
    assert(byName.named("v") == Some(columns.head), "the first of two columns named v")
    assert(byName.named("V") == Some(columns(1)))
    assert(byName.named("W") == Some(columns(3)))
    assert(byName.named("x") == None)
    assert(byName.named("v ").isEmpty)
    assert(byName.exactly("v") == Some(columns.head), "exactly: the first of the name")
    assert(byName.exactly("W") == None, "exactly: no other case")
    assert(byName.exactly("V") == Some(columns(1)))
  }

  test("fold: case folded a code point at a time, so it keeps every name equalsIgnoreCase would accept") {
    assert(NameIndex.fold("AmOuNt") == "amount")
    assert(NameIndex.fold("İ") == NameIndex.fold("i"), "dotted capital I folds with i, as equalsIgnoreCase holds them equal")
    assert("İ".equalsIgnoreCase("i"))
    assert(NameIndex.fold("𐐀") == "𐐨", "a supplementary letter (Deseret) by its code point, not its surrogates")
    assert(NameIndex.fold("") == "")
    assert(index("i").matching("İ") == Some("i"))
  }

  test("answers exactly as a scan of every name does, over names made of case-tricky characters") {
    // ASCII letters, dotted and dotless i, sharp s and its capital, and a supplementary letter in both cases
    val alphabet = Vector("a", "A", "i", "I", "İ", "ı", "ß", "ẞ", "𐐀", "𐐨")
    val names = alphabet ++ (for (x <- alphabet; y <- alphabet) yield x + y)
    val random = new scala.util.Random(42)
    var compared = 0
    for (_ <- 1 to 400) {
      val list = List.fill(random.nextInt(6))(names(random.nextInt(names.size)))
      val byName = new NameIndex[String](list, identity)
      for (name <- names) {
        assert(byName.matching(name) == scanned(name, list), s"$name in $list")
        compared += 1
      }
    }
    assert(compared == 400 * names.size)
  }
}
