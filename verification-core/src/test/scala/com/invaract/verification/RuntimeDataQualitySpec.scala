// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{ContractParser, Dataset}
import com.invaract.contract.InterpretedFieldConstraint.{DateRange, Equals, FieldRange, Length, NoneOf, OneOf, Pattern, Range, Unique}
import java.time.{Instant, LocalDate}

import org.scalatest.funsuite.AnyFunSuite

class RuntimeDataQualitySpec extends AnyFunSuite {

  private def output(fields: String): Dataset =
    ContractParser.parse(
      s"""id: rdq
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: out/report
         |    schema:
         |      fields:
         |$fields
         |""".stripMargin
    ).outputs.head

  private def range(gte: Option[BigDecimal] = None, gt: Option[BigDecimal] = None, lte: Option[BigDecimal] = None, lt: Option[BigDecimal] = None) =
    DataCheck("v", Range(gte, gt, lte, lt))

  private def fails(check: DataCheck, value: Any): Boolean = check.fails(Map("v" -> value))

  // --- checks ----------------------------------------------------------------------------------

  test("checks: every interpretable constraint of every top-level field, in field order then declaration order") {
    val checks = RuntimeDataQuality.checks(output(
      """        - name: total
        |          type: long
        |          constraints:
        |            - type: range
        |              gte: 0
        |            - type: oneOf
        |              values: [1, 2]
        |        - name: plain
        |          type: long
        |        - name: code
        |          type: string
        |          constraints:
        |            - type: length
        |              exact: 3
        |            - type: myOwnCheck
        |              anything: 1""".stripMargin))
    assert(checks.map(c => c.field -> c.describe) == List("total" -> "range gte 0", "total" -> "oneOf [1, 2]", "code" -> "length exact 3"))
  }

  test("checks: a constraint on a field nested in a struct is not among them, and no constraints give none") {
    val nested = output(
      """        - name: address
        |          type: struct
        |          properties:
        |            - name: zip
        |              type: string
        |              constraints:
        |                - type: length
        |                  exact: 5""".stripMargin)
    assert(RuntimeDataQuality.checks(nested).isEmpty)
    assert(RuntimeDataQuality.checks(output("        - name: id\n          type: long")).isEmpty)
  }

  // --- what each check means -------------------------------------------------------------------

  test("a null or missing value never fails any check") {
    val all = List(
      DataCheck("v", Equals(1, "integer")), DataCheck("v", OneOf(Set("a"), "string")), range(gte = Some(0)),
      DataCheck("v", Length(Some(1), None, None)), DataCheck("v", FieldRange(Some("w"), None, None, None))
    )
    all.foreach { c =>
      assert(!c.fails(Map("v" -> null, "w" -> 1)), c)
      assert(!c.fails(Map("w" -> 1)), c)
    }
  }

  test("equals and oneOf compare numbers by value whatever their type, anything else by equality") {
    val one = DataCheck("v", Equals(1, "integer"))
    assert(!fails(one, 1) && !fails(one, 1L) && !fails(one, 1.0) && !fails(one, BigDecimal(1)) && !fails(one, new java.math.BigDecimal("1.00")))
    assert(fails(one, 2) && fails(one, "1") && fails(one, 0.5))
    val text = DataCheck("v", Equals("EU", "string"))
    assert(!fails(text, "EU") && fails(text, "eu"))
    val flag = DataCheck("v", Equals(true, "boolean"))
    assert(!fails(flag, true) && fails(flag, false))
    val some = DataCheck("v", OneOf(Set(1, 3), "integer"))
    assert(!fails(some, 1L) && !fails(some, 3) && fails(some, 2) && fails(some, "1"))
  }

  test("range: each bound holds at and inside its edge, and only there") {
    assert(!fails(range(gte = Some(0)), 0) && !fails(range(gte = Some(0)), 1) && fails(range(gte = Some(0)), -1))
    assert(fails(range(gt = Some(0)), 0) && !fails(range(gt = Some(0)), 1) && fails(range(gt = Some(0)), -1))
    assert(!fails(range(lte = Some(10)), 10) && !fails(range(lte = Some(10)), 9) && fails(range(lte = Some(10)), 11))
    assert(fails(range(lt = Some(10)), 10) && !fails(range(lt = Some(10)), 9) && fails(range(lt = Some(10)), 11))
    val both = range(gte = Some(0), lt = Some(10))
    assert(!fails(both, 0) && !fails(both, 9.5) && fails(both, -0.5) && fails(both, 10))
    assert(!fails(range(gte = Some(BigDecimal("0.5"))), 0.5f) && fails(range(gte = Some(BigDecimal("0.5"))), 0.25))
  }

  test("range: a value that is not a number fails it") {
    assert(fails(range(gte = Some(0)), "5"))
    assert(fails(range(gte = Some(0)), true))
  }

  test("length: counts characters, not bytes, and each bound holds at its edge") {
    val exact = DataCheck("v", Length(Some(3), None, None))
    assert(!fails(exact, "abc") && fails(exact, "ab") && fails(exact, "abcd"))
    assert(!fails(exact, "éü😀"), "three characters, more bytes and UTF-16 units")
    val min = DataCheck("v", Length(None, Some(2), None))
    assert(!fails(min, "ab") && !fails(min, "abc") && fails(min, "a"))
    val max = DataCheck("v", Length(None, None, Some(2)))
    assert(!fails(max, "ab") && !fails(max, "a") && fails(max, "abc"))
    assert(fails(exact, 12) && !fails(exact, 123), "a non-string value is measured as its text")
  }

  test("fieldRange: compares with the other field of the same row; a null or missing other field passes") {
    val atLeastStart = DataCheck("end", FieldRange(Some("start"), None, None, None))
    assert(!atLeastStart.fails(Map("end" -> 5, "start" -> 5)))
    assert(!atLeastStart.fails(Map("end" -> 6, "start" -> 5L)))
    assert(atLeastStart.fails(Map("end" -> 4, "start" -> 5)))
    assert(!atLeastStart.fails(Map("end" -> 4, "start" -> null)))
    assert(!atLeastStart.fails(Map("end" -> 4)))
    val after = DataCheck("end", FieldRange(None, Some("start"), None, None))
    assert(after.fails(Map("end" -> 5, "start" -> 5)) && !after.fails(Map("end" -> 6, "start" -> 5)))
    val atMost = DataCheck("price", FieldRange(None, None, Some("list"), None))
    assert(!atMost.fails(Map("price" -> 5, "list" -> 5)) && atMost.fails(Map("price" -> 6, "list" -> 5)))
    val below = DataCheck("price", FieldRange(None, None, None, Some("list")))
    assert(below.fails(Map("price" -> 5, "list" -> 5)) && !below.fails(Map("price" -> 4, "list" -> 5)))
    val between = DataCheck("v", FieldRange(Some("lo"), None, Some("hi"), None))
    assert(!between.fails(Map("v" -> 3, "lo" -> 1, "hi" -> 3)) && between.fails(Map("v" -> 4, "lo" -> 1, "hi" -> 3)))
    assert(!between.fails(Map("v" -> 4, "lo" -> 1, "hi" -> null)), "one null bound is enough to pass")
    assert(atLeastStart.fails(Map("end" -> "x", "start" -> 5)), "a value that is not a number fails it")
  }

  test("fieldRange: two dates, and two instants, are compared as they are; two of different kinds are not") {
    val after = DataCheck("end", FieldRange(None, Some("start"), None, None))
    def broken(end: Any, start: Any) = after.fails(Map("end" -> end, "start" -> start))
    val (day, next) = (LocalDate.of(2024, 2, 28), LocalDate.of(2024, 2, 29))
    assert(!broken(next, day) && broken(day, day) && broken(day, next) && broken(java.sql.Date.valueOf("2024-02-28"), next) && !broken(java.sql.Date.valueOf("2024-02-29"), day))
    val t = Instant.parse("2024-01-01T00:00:00.000000001Z")
    assert(!broken(t.plusNanos(1), t) && broken(t, t) && broken(t, t.plusNanos(1)) && broken(t, t.plusSeconds(1)) && broken(java.sql.Timestamp.from(t), t) && !broken(java.sql.Timestamp.from(t.plusNanos(1)), t))
    val local = java.time.LocalDateTime.of(2024, 1, 1, 12, 0)
    assert(!broken(local.plusNanos(1), local) && broken(local, local) && broken(local, local.plusNanos(1)) && !broken(local, t) && !broken(t, local.minusYears(1)))
    assert(!broken(day, t) && !broken(5, next) && !broken(next, 5), "nothing says which of a day and an instant is first")
  }

  test("equals, oneOf and noneOf compare a date with the text a contract writes it as") {
    val (day, other) = (LocalDate.of(1900, 1, 1), LocalDate.of(2024, 1, 31))
    for (d <- List[Any](day, java.sql.Date.valueOf(day))) {
      assert(!fails(DataCheck("v", Equals("1900-01-01", "string")), d) && fails(DataCheck("v", Equals("1900-01-02", "string")), d))
      assert(!fails(DataCheck("v", OneOf(Set("1900-01-01", "x"), "string")), d) && fails(DataCheck("v", NoneOf(Set("1900-01-01"), "string")), d))
    }
    assert(fails(DataCheck("v", OneOf(Set("1900-01-01"), "string")), other) && !fails(DataCheck("v", NoneOf(Set("1900-01-01", "never", 5), "string")), other))
  }

  test("noneOf: fails on each of its values, numbers by value") {
    val rule = DataCheck("v", NoneOf(Set(0, 9), "integer"))
    assert(fails(rule, 0L) && fails(rule, 9.0) && !fails(rule, 1) && !fails(rule, "0"))
    val text = DataCheck("v", NoneOf(Set("N/A"), "string"))
    assert(fails(text, "N/A") && !fails(text, "n/a") && !fails(text, "") && !text.fails(Map("v" -> null)))
  }

  test("pattern: looks for the expression anywhere in the text, as Spark's rlike does") {
    val rule = DataCheck("v", Pattern("[0-9]{2}"))
    assert(!fails(rule, "a12b") && fails(rule, "a1b2") && !fails(rule, 123) && !rule.fails(Map("v" -> null)))
    assert(fails(DataCheck("v", Pattern("^[0-9]{2}$")), "a12b"))
  }

  test("range of dates: each bound at its day, and what is not a date fails it") {
    val day = LocalDate.of(2024, 1, 31)
    def bound(r: DateRange) = List(-1, 0, 1).map(n => fails(DataCheck("v", r), day.plusDays(n.toLong)))
    assert(bound(DateRange(Some(day), None, None, None)) == List(true, false, false) && bound(DateRange(None, Some(day), None, None)) == List(true, true, false))
    assert(bound(DateRange(None, None, Some(day), None)) == List(false, false, true) && bound(DateRange(None, None, None, Some(day))) == List(false, true, true))
    val from = DataCheck("v", DateRange(Some(day), None, None, None))
    assert(!fails(from, java.sql.Date.valueOf("2024-01-31")) && fails(from, java.sql.Date.valueOf("2024-01-30")) && fails(from, "2024-02-01") && !from.fails(Map("v" -> null)))
  }

  test("unique: a row whose value an earlier one has; over several fields, all of them; a null is like no other") {
    def failing(rule: Unique, rows: Map[String, Any]*) = { val List(r) = RuntimeDataQuality.evaluate(List(DataCheck("v", rule)), rows); (r.failed, r.examples) }
    def v(values: Any*) = values.map(x => Map[String, Any]("v" -> x))
    assert(failing(Unique(Nil), v(1, 2, 1, 1, 3, 2): _*) == ((3L, List("1", "2"))) && failing(Unique(Nil), v(1, 2, 3): _*) == ((0L, Nil)))
    assert(failing(Unique(Nil), v(1, 1L, BigDecimal("1.0"), new java.math.BigDecimal("1.00")): _*)._1 == 3 && failing(Unique(Nil), v("1", 1): _*)._1 == 0)
    assert(failing(Unique(Nil), v(null, null) :+ Map.empty[String, Any] :+ Map.empty[String, Any]: _*)._1 == 0)
    def pair(a: Any, b: Any) = Map[String, Any]("v" -> a, "w" -> b)
    assert(failing(Unique(List("w")), pair(1, 1), pair(1, 2), pair(2, 1)) == ((0L, Nil)) && failing(Unique(List("w")), pair(1, 1), pair(1, 2), pair(1, 2)) == ((1L, List("1"))))
    assert(failing(Unique(List("w")), pair(1, null), pair(1, null), pair(null, 1), pair(1, null))._1 == 0 && failing(Unique(List("w")), pair(1, 2), pair(2, 1))._1 == 0)
    assert(!DataCheck("v", Unique(Nil)).fails(Map("v" -> 1)), "no row breaks it alone")
  }

  // --- how a check is described and sent -------------------------------------------------------

  test("describe spells each constraint as the contract does") {
    assert(DataCheck("v", Equals("EU", "string")).describe == "equals 'EU'")
    assert(DataCheck("v", Equals(7, "integer")).describe == "equals 7")
    assert(DataCheck("v", OneOf(Set("b", "a"), "string")).describe == "oneOf ['a', 'b']")
    assert(range(gte = Some(0), gt = None, lte = None, lt = Some(10)).describe == "range gte 0, lt 10")
    assert(range(gt = Some(1), lte = Some(2)).describe == "range gt 1, lte 2")
    assert(DataCheck("v", Length(None, Some(1), Some(5))).describe == "length min 1, max 5")
    assert(DataCheck("v", Length(Some(3), None, None)).describe == "length exact 3")
    assert(DataCheck("v", FieldRange(Some("a"), None, None, Some("b"))).describe == "fieldRange gte a, lt b")
    assert(DataCheck("v", FieldRange(None, Some("a"), Some("b"), None)).describe == "fieldRange gt a, lte b")
    assert(DataCheck("v", NoneOf(Set("b", "a"), "string")).describe == "noneOf ['a', 'b']" && DataCheck("v", Pattern("^a$")).describe == "pattern '^a$'")
    assert(DataCheck("v", DateRange(Some(LocalDate.of(2024, 1, 1)), None, None, Some(LocalDate.of(2025, 1, 1)))).describe == "range gte 2024-01-01, lt 2025-01-01")
    assert(DataCheck("v", Unique(Nil)).describe == "unique" && DataCheck("v", Unique(List("a", "b"))).describe == "unique with a, b")
  }

  test("toMap gives the field, the contract's constraint type and its properties, and nothing else") {
    assert(DataCheck("v", Equals("EU", "string")).toMap == Map("field" -> "v", "type" -> "equals", "value" -> "EU"))
    assert(DataCheck("v", OneOf(Set(3, 1), "integer")).toMap == Map("field" -> "v", "type" -> "oneOf", "values" -> List(1, 3)))
    assert(range(gte = Some(0), lt = Some(10)).toMap == Map("field" -> "v", "type" -> "range", "gte" -> BigDecimal(0), "lt" -> BigDecimal(10)))
    assert(range(gt = Some(1), lte = Some(2)).toMap == Map("field" -> "v", "type" -> "range", "gt" -> BigDecimal(1), "lte" -> BigDecimal(2)))
    assert(DataCheck("v", Length(Some(3), None, None)).toMap == Map("field" -> "v", "type" -> "length", "exact" -> 3))
    assert(DataCheck("v", Length(None, Some(1), Some(5))).toMap == Map("field" -> "v", "type" -> "length", "min" -> 1, "max" -> 5))
    assert(DataCheck("v", FieldRange(Some("a"), None, None, Some("b"))).toMap == Map("field" -> "v", "type" -> "fieldRange", "gte" -> "a", "lt" -> "b"))
    assert(DataCheck("v", FieldRange(None, Some("a"), Some("b"), None)).toMap == Map("field" -> "v", "type" -> "fieldRange", "gt" -> "a", "lte" -> "b"))
    assert(DataCheck("v", NoneOf(Set(3, 1), "integer")).toMap == Map("field" -> "v", "type" -> "noneOf", "values" -> List(1, 3)))
    assert(DataCheck("v", Pattern("^a$")).toMap == Map("field" -> "v", "type" -> "pattern", "regex" -> "^a$"))
    assert(DataCheck("v", DateRange(None, Some(LocalDate.of(2024, 1, 1)), Some(LocalDate.of(2025, 1, 1)), None)).toMap == Map("field" -> "v", "type" -> "range", "gt" -> "2024-01-01", "lte" -> "2025-01-01"))
    assert(DataCheck("v", Unique(Nil)).toMap == Map("field" -> "v", "type" -> "unique") && DataCheck("v", Unique(List("a"))).toMap == Map("field" -> "v", "type" -> "unique", "with" -> List("a")))
  }

  // --- evaluate and violations -----------------------------------------------------------------

  test("evaluate: one result per check, in order, counting failing rows and keeping up to five distinct example values") {
    val nonNegative = range(gte = Some(0))
    val small = range(lt = Some(100))
    val rows = List(-1, -2, -1, -3, -4, -5, -6, 5, 7).map(v => Map[String, Any]("v" -> v))
    val List(first, second) = RuntimeDataQuality.evaluate(List(nonNegative, small), rows)
    assert(first == DataCheckResult(nonNegative, 7, List("-1", "-2", "-3", "-4", "-5")))
    assert(second == DataCheckResult(small, 0, Nil))
    assert(RuntimeDataQuality.evaluate(List(nonNegative), Nil) == List(DataCheckResult(nonNegative, 0, Nil)))
    assert(RuntimeDataQuality.evaluate(Nil, rows).isEmpty)
  }

  test("violations: one per check with a failing row, saying how many and showing the examples") {
    val nonNegative = range(gte = Some(0))
    val small = range(lt = Some(100))
    val violations = RuntimeDataQuality.violations(
      List(DataCheckResult(nonNegative, 2, List("-1", "-5")), DataCheckResult(small, 0, Nil), DataCheckResult(small, 1, Nil)),
      Some("out/report")
    )
    assert(violations.map(_.violationType) == List.fill(2)(ViolationType.RuntimeDataQualityViolation))
    val List(first, second) = violations
    assert(first.column.contains("v") && first.location.contains("out/report"))
    assert(first.expected.contains("range gte 0"))
    assert(first.actual.contains("2 row(s), for example -1, -5"))
    assert(first.message == "output field 'v' must meet its declared constraint (range gte 0), but this write breaks it in 2 row(s), for example -1, -5")
    assert(second.message.endsWith("breaks it in 1 row(s)"))
    assert(second.actual.contains("1 row(s)"))
    assert(RuntimeDataQuality.violations(Nil, None).isEmpty)
  }
}
