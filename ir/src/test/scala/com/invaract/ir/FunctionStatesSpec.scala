// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** What is known of a function's value, from what is known of its arguments. */
class FunctionStatesSpec extends AnyFunSuite {
  private type State = ColumnPropertyState
  private def range(gte: Any = null, gt: Any = null, lte: Any = null, lt: Any = null) = {
    def b(v: Any) = Option(v).map(x => BigDecimal(x.toString))
    Property.Range(b(gte), b(gt), b(lte), b(lt))
  }
  private val any = ColumnReference(ColumnRef("a"))
  private val unknown = ColumnPropertyState.Unknown
  private val notNull = ColumnPropertyState(notNull = NullabilityFact.Proven)
  private val nullState = ColumnPropertyState(notNull = NullabilityFact.Refuted)
  private def within(r: Property.Range, base: State = unknown): State = base.copy(range = Some(r))
  private def texts(vs: String*): State = ColumnPropertyState(oneOf = Some(Property.OneOf(vs.toSet, "string")))
  private def long(exact: Option[Int] = None, min: Option[Int] = None, max: Option[Int] = None): State = ColumnPropertyState(length = Some(Property.Length(exact, min, max)))
  private def fn(name: String, states: State*): State = FunctionStates.of(name, states.toList.map(_ => any), states.toList)
  private def withArgs(name: String, x: State, constants: Any*): State = {
    val literals = constants.toList.map(c => Literal(c, if (c.isInstanceOf[String]) "string" else "integer"))
    FunctionStates.of(name, any :: literals, x :: literals.map(_ => notNull))
  }

  test("a function not known here gives no fact, not even that it is not null") {
    assert(fn("TO_DATE", notNull) == unknown)
    assert(fn("ELEMENT_AT", notNull, notNull) == unknown)
    assert(fn("TO_DATE", ColumnPropertyState.Unsupported) == ColumnPropertyState.Unsupported)
  }

  test("a strict function is null only with a null argument; some are never null") {
    assert(fn("CONCAT", notNull, notNull).notNull == NullabilityFact.Proven && fn("CONCAT", notNull, unknown).notNull == NullabilityFact.Unknown)
    List("REPLACE", "YEAR", "DATE_ADD", "LIKE", "IN", "UPPER", "TRIM", "LENGTH", "ABS", "MD5").foreach { f =>
      assert(fn(f, notNull).notNull == NullabilityFact.Proven, f)
      assert(fn(f, unknown).notNull == NullabilityFact.Unknown, f)
    }
    List("ISNULL", "ISNOTNULL").foreach(f => assert(fn(f, unknown).notNull == NullabilityFact.Proven, f))
    assert(fn("CURRENT_DATE").notNull == NullabilityFact.Proven && fn("UUID").notNull == NullabilityFact.Proven)
  }

  test("a function written as another is that other; with its own arguments it is not known") {
    assert(fn("NVL", within(range(gte = 0), notNull)) == within(range(gte = 0), notNull))
    assert(fn("NULLIF", notNull, notNull) == unknown)
  }

  test("COALESCE: what is true of every argument up to the first that is never null") {
    val (small, zero, big) = (within(range(gte = 0, lte = 9)), within(range(gte = 0, lte = 0), notNull), within(range(gte = 50)))
    assert(fn("COALESCE", small, zero) == within(range(gte = 0, lte = 9), notNull))
    assert(fn("COALESCE", small, big) == within(range(gte = 0)))
    assert(fn("COALESCE", zero, big) == zero, "the second is never reached")
    assert(fn("COALESCE", small, zero, big) == within(range(gte = 0, lte = 9), notNull))
    assert(fn("COALESCE", nullState, small) == small && fn("COALESCE", nullState, nullState).notNull == NullabilityFact.Refuted)
  }

  test("GREATEST and LEAST leave nulls out, so only an argument never null sets a floor or a ceiling by itself") {
    val zero = within(range(gte = 0, lte = 0), notNull)
    val hundred = within(range(gte = 100, lte = 100), notNull)
    assert(fn("GREATEST", unknown, zero) == within(range(gte = 0), notNull))
    assert(fn("LEAST", unknown, hundred) == within(range(lte = 100), notNull))
    assert(fn("LEAST", within(range(gte = 0), notNull), hundred) == within(range(gte = 0, lte = 100), notNull))
    assert(fn("GREATEST", unknown, zero.orNull) == unknown, "the 0 may be left out, for a value that is less")
    assert(fn("GREATEST", within(range(gte = 5)), within(range(gte = 3))) == within(range(gte = 3)))
    assert(fn("GREATEST", within(range(gte = 5, lte = 6)), within(range(gte = 3, lte = 9), notNull)) == within(range(gte = 3, lte = 9), notNull))
    assert(fn("GREATEST", unknown, unknown) == unknown && fn("LEAST", unknown, ColumnPropertyState.Unsupported) == ColumnPropertyState.Unsupported)
  }

  test("ABS, CEIL, FLOOR and ROUND move the bounds as they move the values") {
    def of(f: String, r: Property.Range) = fn(f, within(r)).range
    assert(fn("ABS", unknown).range.contains(range(gte = 0)))
    assert(of("ABS", range(gt = 2, lte = 3)).contains(range(gt = 2, lte = 3)) && of("ABS", range(gte = -3, lte = -2)).contains(range(gte = 2, lte = 3)))
    assert(of("ABS", range(gte = -3, lte = 2)).contains(range(gte = 0, lte = 3)) && of("ABS", range(gte = -3)).contains(range(gte = 0)))
    assert(of("ABS", range(lte = 0)).contains(range(gte = 0)))
    assert(of("CEIL", range(gt = "0.2", lte = "1.2")).contains(range(gte = 1, lte = 2)) && of("FLOOR", range(gte = "0.2", lt = "1.2")).contains(range(gte = 0, lte = 1)))
    assert(fn("CEIL", unknown).range.isEmpty)
    assert(of("ROUND", range(gt = 0, lte = "1.5")).contains(range(gte = 0)))
    assert(withArgs("ROUND", within(range(gte = "0.25", lte = "1.5")), 1).range.contains(range(lte = "1.5")))
    assert(withArgs("ROUND", within(range(gte = 4)), -1).range.isEmpty, "4 is rounded to 0")
    assert(withArgs("ROUND", within(range(gte = 4)), 0).range.contains(range(gte = 4)))
  }

  test("the length of a text, as a number and through what changes the text") {
    assert(fn("LENGTH", long(min = Some(2), max = Some(5))).range.contains(range(gte = 2, lte = 5)))
    assert(fn("LENGTH", unknown).range.isEmpty)
    assert(fn("UPPER", long(exact = Some(2))).length.contains(Property.Length(min = Some(2))), "upper-case ß is SS")
    assert(fn("LOWER", long(max = Some(2))).length.isEmpty)
    assert(fn("TRIM", long(min = Some(2), max = Some(5))).length.contains(Property.Length(max = Some(5))))
    assert(fn("LTRIM", long(min = Some(2))).length.isEmpty)
    assert(fn("CONCAT", long(exact = Some(2)), long(min = Some(1), max = Some(3))).length.contains(Property.Length(min = Some(3), max = Some(5))))
    assert(fn("CONCAT", long(exact = Some(2)), unknown).length.isEmpty)
  }

  test("SUBSTRING, LPAD and RPAD have at most, or exactly, the length they are given") {
    assert(withArgs("SUBSTRING", unknown, 1, 4).length.contains(Property.Length(max = Some(4))))
    assert(withArgs("SUBSTRING", long(max = Some(3)), 1, 4).length.contains(Property.Length(max = Some(3))))
    assert(withArgs("SUBSTRING", unknown, 1, -1).length.contains(Property.Length(max = Some(0))))
    assert(withArgs("SUBSTRING", long(exact = Some(3)), 2).length.contains(Property.Length(max = Some(3))), "from a position on")
    assert(withArgs("LPAD", unknown, 10, "0").length.contains(Property.Length(exact = Some(10))) && withArgs("RPAD", unknown, 10).length.contains(Property.Length(exact = Some(10))))
    assert(withArgs("LPAD", unknown, 10, "").length.contains(Property.Length(max = Some(10))), "nothing to pad with")
    assert(FunctionStates.of("LPAD", List(any, any, any), List(unknown, unknown, unknown)) == unknown)
  }

  test("a hash has the length of its kind") {
    assert(fn("MD5", unknown).length.contains(Property.Length(exact = Some(32))) && fn("SHA1", unknown).length.contains(Property.Length(exact = Some(40))))
    val sizes = List(0 -> 64, 224 -> 56, 256 -> 64, 384 -> 96, 512 -> 128)
    sizes.foreach { case (bits, n) => assert(withArgs("SHA2", notNull, bits) == notNull.copy(length = Some(Property.Length(exact = Some(n))))) }
    assert(withArgs("SHA2", notNull, 5) == unknown, "null for a size that is none")
  }

  test("known texts are followed through a change of case and a trim, while they are plain ASCII") {
    val state = texts("active", "old").copy(written = Set("old"), notNull = NullabilityFact.Proven)
    val upper = fn("UPPER", state)
    assert(upper.values.contains(Set("ACTIVE", "OLD")) && upper.written == Set("OLD") && upper.notNull == NullabilityFact.Proven)
    assert(fn("LOWER", texts("OLD")).values.contains(Set("old")) && fn("TRIM", texts("  a b ")).values.contains(Set("a b")))
    assert(fn("UPPER", texts("ß")).values.isEmpty && fn("UPPER", texts("a").copy(written = Set("ß"))).values.isEmpty)
    assert(fn("UPPER", ColumnPropertyState(oneOf = Some(Property.OneOf(Set(1), "integer")))).values.isEmpty)
  }

  test("a row's number in a window is at least 1; another row's value is not reasoned about") {
    List("ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE").foreach(f => assert(fn(f) == within(range(gte = 1), notNull), f))
    List("LAG", "LEAD", "NTH_VALUE").foreach(f => assert(fn(f, notNull) == ColumnPropertyState.Unsupported, f))
  }

  test("TRY_CAST is null where the cast would fail") {
    def tried(source: String, target: String) = FunctionStates.of("TRY_CAST", List(Cast(any, target, Some(source))), List(notNull)).notNull
    assert(tried("int", "bigint") == NullabilityFact.Proven && tried("bigint", "int") == NullabilityFact.Unknown)
    assert(FunctionStates.of("TRY_CAST", List(any), List(notNull)).notNull == NullabilityFact.Unknown)
  }

  test("aggregates: of a group, which has a row, and of the whole input, which may have none") {
    def agg(f: String, x: State, grouped: Boolean = true) = FunctionStates.aggregate(f, x, grouped)
    val amount = within(range(gte = 2, lte = 9), notNull).copy(written = Set(BigDecimal(2)))
    assert(agg("COUNT", notNull) == within(range(gte = 1), notNull) && agg("COUNT", unknown) == within(range(gte = 0), notNull))
    assert(agg("COUNT", notNull, grouped = false) == within(range(gte = 0), notNull) && agg("COUNT_IF", unknown) == within(range(gte = 0), notNull))
    List("MIN", "MAX", "FIRST", "FIRST[ignoreNulls=true]", "ANY_VALUE").foreach { f =>
      assert(agg(f, amount) == within(range(gte = 2, lte = 9), notNull), f)
      assert(agg(f, amount, grouped = false) == within(range(gte = 2, lte = 9)), f)
    }
    assert(agg("AVG", within(range(gt = 2, lt = 9), notNull)) == within(range(gte = 2, lte = 9), notNull))
    assert(agg("SUM", amount) == within(range(gte = 2), notNull) && agg("SUM", amount, grouped = false) == within(range(gte = 2)))
    assert(agg("SUM", within(range(gte = -1, lte = 9))) == unknown && agg("SUM", within(range(gte = -9, lt = 0))) == within(range(lt = 0)))
    assert(agg("SUM", within(range(gt = 0))) == within(range(gt = 0)) && agg("SUM", within(range(lte = 0))) == within(range(lte = 0)))
    assert(agg("STDDEV", amount) == ColumnPropertyState.Unsupported)
  }

  test("text with any character beyond ASCII is not followed, nor a list with one such text") {
    assert(fn("UPPER", texts("aß")).values.isEmpty && fn("UPPER", texts("a", "ß")).values.isEmpty && fn("UPPER", texts("a\u007f")).values.isDefined && fn("UPPER", texts("a\u0080")).values.isEmpty)
  }

  test("a sum keeps each kind of bound on the side of zero where adding cannot cross it") {
    def sum(r: Property.Range) = FunctionStates.aggregate("SUM", within(r), grouped = true).range
    List(range(gte = 0), range(gte = 3), range(gt = 0), range(gt = 3), range(lte = 0), range(lte = -3), range(lt = 0), range(lt = -3)).foreach(r => assert(sum(r).contains(r), r))
    List(range(gte = -1), range(gt = -1), range(lte = 1), range(lt = 1)).foreach(r => assert(sum(r).isEmpty, r))
  }

  test("GREATEST of several that are never null is at least the largest floor; ABS of what straddles zero is not its bounds") {
    assert(fn("GREATEST", within(range(gte = 5), notNull), within(range(gte = 3), notNull)).range.contains(range(gte = 5)))
    assert(fn("LEAST", within(range(lte = 5), notNull), within(range(lte = 3), notNull)).range.contains(range(lte = 3)))
    assert(fn("ABS", within(range(gte = 0, lte = 4))).range.contains(range(gte = 0, lte = 4)) && fn("ABS", within(range(gte = -4, lte = 0))).range.contains(range(gte = 0, lte = 4)))
  }

  test("SUBSTRING from a position takes no count from it, and a pad that is no constant may be empty") {
    assert(withArgs("SUBSTRING", unknown, 2).length.isEmpty)
    assert(FunctionStates.of("LPAD", List(any, Literal(5, "integer"), any), List(unknown, notNull, unknown)).length.contains(Property.Length(max = Some(5))))
  }
}
