// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** Constants spelled one way, and what a cast does to them and to what is known of a column. */
class ConstantValuesSpec extends AnyFunSuite {
  private def n(v: String) = BigDecimal(v)
  private def range(gte: Any = null, gt: Any = null, lte: Any = null, lt: Any = null) = {
    def b(v: Any) = Option(v).map(x => BigDecimal(x.toString))
    Property.Range(b(gte), b(gt), b(lte), b(lt))
  }

  test("canonical: one spelling for the same value, whichever parser it came from") {
    val five = List[Any](5, 5L, 5.0, 5.0f, new java.math.BigDecimal("5.00"), BigDecimal(5)).map(ConstantValues.canonical)
    assert(five.toSet == Set[Any](BigDecimal(5)))
    assert(ConstantValues.canonical("5") == "5" && ConstantValues.canonical(true) == true)
    assert(ConstantValues.canonical(new java.util.Date(1706659200000L)) == "2024-01-31")
    assert(ConstantValues.canonical(Double.NaN).asInstanceOf[Double].isNaN, "no number is not turned into one")
  }

  test("ofLiteral: numbers, text, booleans and dates; no other type has a value to compare") {
    assert(ConstantValues.ofLiteral("5.50", "decimal").contains(n("5.5")))
    assert(ConstantValues.ofLiteral("x", "string").contains("x") && ConstantValues.ofLiteral(5, "string").isEmpty)
    assert(ConstantValues.ofLiteral(false, "boolean").contains(false) && ConstantValues.ofLiteral("false", "boolean").isEmpty)
    assert(ConstantValues.ofLiteral(19753, "date").contains("2024-01-31") && ConstantValues.ofLiteral("2024-01-31", "date").isEmpty)
    assert(ConstantValues.ofLiteral(1706659200000000L, "timestamp").isEmpty)
  }

  test("of: a constant through what an engine puts on one, and nothing that is not one") {
    val zero = Literal(0, "integer")
    assert(ConstantValues.of(Cast(zero, "double", Some("int"))).contains(n("0")))
    assert(ConstantValues.of(Arithmetic("NEGATE", List(Literal(5, "integer")))).contains(n("-5")))
    assert(ConstantValues.of(Arithmetic("NEGATE", List(Literal("x", "string")))).isEmpty)
    assert(ConstantValues.of(Alias("a", Literal("x", "string"))).contains("x"))
    assert(ConstantValues.of(Literal(null, "integer")).isEmpty && ConstantValues.of(ColumnReference(ColumnRef("a"))).isEmpty)
  }

  test("lengthOf counts characters, not the two halves some take") {
    assert(ConstantValues.lengthOf("aé😀") == 3)
    assert(ConstantValues.lengthOf("") == 0)
  }

  test("convert: what a cast gives, or nothing where it is null or not known") {
    def to(v: Any, t: String) = ValueCasts.convert(v, t)
    assert(to(n("2.9"), "int").contains(n("2")) && to(n("-2.9"), "int").contains(n("-2")), "toward zero")
    assert(to(n("127"), "tinyint").contains(n("127")) && to(n("128"), "tinyint").isEmpty)
    assert(to(n("32767"), "smallint").contains(n("32767")) && to(n("32768"), "smallint").isEmpty)
    assert(to(n("2147483647"), "int").isDefined && to(n("2147483648"), "int").isEmpty && to(n("2147483648"), "bigint").isDefined)
    assert(to(n("9223372036854775808"), "bigint").isEmpty)
    assert(to(n("1.005"), "decimal(10,2)").contains(n("1.01")), "half up")
    assert(to(n("99.99"), "decimal(4,2)").contains(n("99.99")) && to(n("99.995"), "decimal(4,2)").isEmpty, "rounded out of the type")
    assert(to(n("0.1"), "double").contains(n("0.1")) && to(n("0.1"), "float").contains(n("0.1")))
    assert(to("7", "int").contains(n("7")) && to(" 7.5 ", "double").contains(n("7.5")) && to("x", "int").isEmpty && to("", "int").isEmpty)
    assert(to("x", "string").contains("x") && to("2024-01-31", "date").contains("2024-01-31") && to("2024-02-31", "date").isEmpty && to("today", "date").isEmpty)
    assert(to(true, "boolean").contains(true) && to(true, "string").isEmpty && to(n("1"), "string").isEmpty)
  }

  test("a cast keeps every value only to a type that has them all") {
    val keeps = List("int" -> "bigint", "tinyint" -> "int", "int" -> "int", "int" -> "double", "smallint" -> "float", "int" -> "decimal(10,0)", "int" -> "decimal(12,2)",
      "decimal(10,2)" -> "decimal(12,2)", "decimal(10,2)" -> "decimal(12,4)", "decimal(15,2)" -> "double", "string" -> "string", "STRING" -> "string")
    val not = List("bigint" -> "int", "bigint" -> "double", "int" -> "float", "int" -> "decimal(10,2)", "int" -> "decimal(9,0)", "decimal(10,2)" -> "decimal(10,1)",
      "decimal(10,2)" -> "decimal(10,3)", "decimal(16,2)" -> "double", "double" -> "float", "float" -> "double", "double" -> "int", "string" -> "int", "int" -> "string")
    keeps.foreach { case (a, b) => assert(ValueCasts.keepsValues(Some(a), b), s"$a to $b") }
    not.foreach { case (a, b) => assert(!ValueCasts.keepsValues(Some(a), b), s"$a to $b") }
    assert(!ValueCasts.keepsValues(None, "int"))
  }

  test("a cast of a value that is not null can be null when it parses text or the type is too small") {
    val proven = ColumnPropertyState(notNull = NullabilityFact.Proven)
    def after(source: String, target: String) = ValueCasts.cast(proven, Some(source), target).notNull
    List("int" -> "bigint", "bigint" -> "int", "double" -> "int", "decimal(10,2)" -> "double", "int" -> "string", "date" -> "string", "date" -> "timestamp",
      "timestamp" -> "date", "decimal(10,2)" -> "decimal(12,2)", "int" -> "decimal(10,0)").foreach { case (a, b) => assert(after(a, b) == NullabilityFact.Proven, s"$a to $b") }
    List("string" -> "int", "string" -> "date", "string" -> "boolean", "double" -> "decimal(10,2)", "int" -> "decimal(4,0)", "decimal(12,2)" -> "decimal(10,2)",
      "string" -> "timestamp", "date" -> "int").foreach { case (a, b) => assert(after(a, b) == NullabilityFact.Unknown, s"$a to $b") }
    assert(ValueCasts.cast(ColumnPropertyState.Unknown, Some("int"), "bigint").notNull == NullabilityFact.Unknown)
    assert(ValueCasts.cast(ColumnPropertyState(notNull = NullabilityFact.Refuted), Some("string"), "int").notNull == NullabilityFact.Refuted, "null is null whatever its type")
  }

  test("a constant through a cast stays one, and is not null when the cast can make it") {
    val seven = ColumnPropertyState(notNull = NullabilityFact.Proven, equalsConstant = Some(Property.EqualsConstant("7", "string")), written = Set("7"))
    val cast = ValueCasts.cast(seven, Some("string"), "int")
    assert(cast.notNull == NullabilityFact.Proven && cast.values.contains(Set(n("7"))) && cast.written == Set(n("7")) && cast.range.contains(range(gte = 7, lte = 7)))
    val mixed = ColumnPropertyState(notNull = NullabilityFact.Proven, oneOf = Some(Property.OneOf(Set("7", "x"), "string")))
    assert(ValueCasts.cast(mixed, Some("string"), "int") == ColumnPropertyState.Unknown, "one of them fails")
  }

  test("a range through a cast: kept by a type that has every value, and where the type has the bounds themselves") {
    def through(r: Property.Range, source: String, target: String) = ValueCasts.cast(ColumnPropertyState(range = Some(r)), Some(source), target).range
    assert(through(range(gt = 0), "int", "bigint").contains(range(gt = 0)))
    assert(through(range(gt = 0, lte = "10.5"), "double", "decimal(10,2)").contains(range(gte = 0, lte = "10.5")), "0.001 is rounded to 0")
    assert(through(range(gte = "0.005"), "double", "decimal(10,2)").isEmpty, "0.005 is not one of its values")
    assert(through(range(gte = "0.5", lte = 3), "decimal(20,2)", "double").contains(range(lte = 3)))
    assert(through(range(gte = 0, lte = "16777217"), "int", "float").contains(range(gte = 0)) && through(range(lte = "16777216"), "int", "float").isDefined)
    assert(through(range(lte = "9007199254740992"), "bigint", "double").isDefined && through(range(lte = "9007199254740993"), "bigint", "double").isEmpty)
    assert(through(range(gte = "-1.5", lte = "2.5"), "double", "int").contains(range(gte = -1, lte = 2)))
    assert(through(range(gte = 0), "bigint", "int").isEmpty, "a larger one wraps round to a negative")
    assert(through(range(gte = 0, lte = 128), "int", "tinyint").isEmpty && through(range(gte = 0, lte = 127), "int", "tinyint").contains(range(gte = 0, lte = 127)))
    assert(through(range(gte = 0), "string", "int").isEmpty && through(range(gte = 0), "int", "string").isEmpty)
    assert(ValueCasts.cast(ColumnPropertyState(range = Some(range(gte = 0))), None, "bigint").range.isEmpty)
  }

  test("a cast that keeps every value keeps what is known of them; any other drops lengths and values ruled out") {
    val known = ColumnPropertyState(length = Some(Property.Length(max = Some(3))), excluded = Set(n("1")), unsupported = true)
    assert(ValueCasts.cast(known, Some("int"), "bigint") == known)
    assert(ValueCasts.cast(known, Some("bigint"), "int") == ColumnPropertyState(unsupported = true))
  }

  test("the edge of each type: the last number of digits it has, and one more") {
    def keeps(a: String, b: String) = ValueCasts.keepsValues(Some(a), b)
    assert(keeps("int", "decimal(10,0)") && !keeps("int", "decimal(9,0)") && keeps("smallint", "decimal(5,0)") && !keeps("smallint", "decimal(4,0)"))
    assert(keeps("decimal(15,2)", "double") && !keeps("decimal(16,2)", "double") && keeps("decimal(6,2)", "float") && !keeps("decimal(7,2)", "float"))
    assert(keeps("decimal(4,1)", "decimal(9,3)") && !keeps("decimal(9,3)", "decimal(9,2)") && keeps("tinyint", "smallint") && !keeps("smallint", "tinyint"))
  }

  test("the day an ISO date is; of an expression, only where it is a date") {
    assert(ConstantValues.dayOf("1970-01-02").contains(BigDecimal(1)) && ConstantValues.dayOf("1969-12-31").contains(BigDecimal(-1)))
    List("2024-02-30", "2024-1-1", "2024-01-01 ", "x", "2024-01-01T00:00:00").foreach(t => assert(ConstantValues.dayOf(t).isEmpty, t))
    val text = Literal("1970-01-02", "string")
    assert(ConstantValues.dayIn(Literal(1, "date")).contains(BigDecimal(1)) && ConstantValues.dayIn(Alias("d", Cast(text, "DATE", Some("string")))).contains(BigDecimal(1)))
    assert(ConstantValues.dayIn(text).isEmpty && ConstantValues.dayIn(Cast(text, "string", Some("string"))).isEmpty && ConstantValues.dayIn(ColumnReference(ColumnRef("d"))).isEmpty)
  }

  test("a pattern matches any part of a text, and what is no pattern matches nothing") {
    assert(TextPatterns.matches("b", "abc") && !TextPatterns.matches("^b", "abc") && TextPatterns.matches("^a.c$", "abc") && !TextPatterns.matches("[", "["))
    assert(!TextPatterns.matches("^(a|b)*$", "ab" * 200000 + "c"))
    (0 to 1100).foreach(i => assert(TextPatterns.matches(s"^$i$$", i.toString)))
  }

  test("the days of a day interval are a number; of an interval that is no constant, or held otherwise, nothing is known") {
    def days(e: Expr) = ConstantValues.of(Function("EXTRACTANSIINTERVALDAYS", List(e)))
    assert(days(Literal(30L * 86400000000L, "interval day")).contains(BigDecimal(30)) && days(Literal(-86400000000L, "interval day")).contains(BigDecimal(-1)))
    assert(days(ColumnReference(ColumnRef("i"))).isEmpty && days(Literal("30", "string")).isEmpty)
  }
}
