// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import java.nio.file.{Files, Paths}

import com.invaract.ir
import com.invaract.sparkadapter.PythonPickles._
import org.apache.spark.api.python.TestPythonFunctions
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, PythonUDF}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project}
import org.apache.spark.sql.types.IntegerType
import org.scalatest.funsuite.AnyFunSuite

/** A Python function's code identity from the bytes PySpark pickles it as (`PythonPickles`, `CodeIdentity.ofPython`):
  * the pickles are cloudpickle 2.2.1's (the version PySpark 3.5 vendors) under Python 3.10 and 3.11, written by
  * `src/test/resources/python-code-identity/generate.py`. */
class PythonPicklesSpec extends AnyFunSuite {

  private def pickle(name: String): Array[Byte] =
    Files.readAllBytes(Paths.get(getClass.getResource(s"/python-code-identity/$name.pickle").toURI))

  private def canon(name: String): Array[Byte] = PythonPickles.canonical(pickle(name)).fold(e => fail(s"$name: $e"), identity)

  private def same(a: String, b: String): Boolean = java.util.Arrays.equals(canon(a), canon(b))

  Seq("py310", "py311").foreach { v =>
    test(s"$v: the same function in another file, further down, under another path, is the same; its bytes are not") {
      assert(!java.util.Arrays.equals(pickle(s"double-$v"), pickle(s"double_moved-$v")))
      assert(same(s"double-$v", s"double_moved-$v"))
    }

    test(s"$v: a body, a global it uses, a helper it calls, a default: each change is another identity") {
      assert(!same(s"double-$v", s"triple-$v"))
      assert(!same(s"double-$v", s"lambda-$v"))
      assert(!same(s"helper_1-$v", s"helper_2-$v"))
      assert(!same(s"rate_12-$v", s"rate_13-$v"))
      assert(!same(s"default_1-$v", s"default_2-$v"))
    }

    test(s"$v: a class defined in the driver script, pickled by two processes, is the same despite its tracking id") {
      assert(!java.util.Arrays.equals(pickle(s"class_tracked-run1-$v"), pickle(s"class_tracked-run2-$v")))
      assert(same(s"class_tracked-run1-$v", s"class_tracked-run2-$v"))
    }

    test(s"$v: a function pickled by reference to a module is not identified") {
      val reason = PythonPickles.canonical(pickle(s"by_reference-$v")).left.getOrElse(fail("identified"))
      assert(reason.contains("by reference to posixpath.join"), reason)
    }
  }

  test("Python's bytecode is specific to its version: the same function under 3.10 and 3.11 differs") {
    assert(!same("double-py310", "double-py311"))
  }

  test("a function PySpark broadcast because it was large is not identified") {
    // PROTO 4, GLOBAL pyspark.broadcast _from_id, BININT1 1, TUPLE1, REDUCE, STOP: what PySpark pickles in its place
    val bytes = Array[Byte](0x80.toByte, 4) ++ "cpyspark.broadcast\n_from_id\n".getBytes("UTF-8") ++ Array[Byte]('K', 1, 0x85.toByte, 'R', '.')
    val reason = PythonPickles.canonical(bytes).left.getOrElse(fail("identified"))
    assert(reason.contains("broadcast"), reason)
  }

  test("what is not a pickle this reader understands is not identified, never an exception") {
    Seq(
      Array.emptyByteArray -> "ends before STOP",
      Array[Byte]('N') -> "ends before STOP",
      Array[Byte]('X', 10, 0, 0, 0, 'a') -> "truncated",
      Array[Byte]('P') -> "unsupported pickle opcode 0x50",
      Array[Byte]('N', 'N', '.') -> "more than one value",
      Array[Byte]('0', '.') -> "underflow",
      Array[Byte]('t', '.') -> "no mark",
      Array[Byte]('h', 3, '.') -> "unknown memo key",
      Array[Byte]('N', 'a', '.') -> "underflow",
      Array[Byte]('N', 'N', 'a', '.') -> "append to a value",
      Array[Byte]('N', 'N', 'N', 's', '.') -> "set an item",
      Array[Byte]('N', 'N', 'b', '.') -> "BUILD on a value",
      Array[Byte]('K', 1, 'K', 2, 0x93.toByte, '.') -> "STACK_GLOBAL of a non-string"
    ).foreach { case (bytes, expected) =>
      val reason = PythonPickles.canonical(bytes).left.getOrElse(fail(s"identified: ${bytes.toList}"))
      assert(reason.contains(expected), s"${bytes.toList}: $reason")
    }
  }

  // --- the pickle machine, on one value of every kind under every protocol -------------------------------------------

  private def items(protocol: Int): Vector[Value] = PythonPickles.read(pickle(s"values-p$protocol")) match {
    case t: PTuple => t.items
    case other     => fail(s"not a tuple: $other")
  }

  private def isCallOf(v: Value, name: String): Boolean = v match {
    case c: PCall => c.callable == PGlobal("builtins", name) || c.callable == PGlobal("__builtin__", name) ||
      c.callable == PGlobal("_codecs", name)
    case _ => false
  }

  (0 to 5).foreach { protocol =>
    test(s"protocol $protocol: every kind of value is read") {
      val v = items(protocol)
      assert(v.size == 21)
      assert(v.take(5) == Vector(PInt(1), PInt(300), PInt(70000), PInt(-5), PInt(BigInt(2).pow(70))))
      assert(v(5) == PFloat(java.lang.Double.doubleToLongBits(1.5)))
      assert(v(6) == PStr("s"))
      assert(v(7) == PStr("ü"))
      assert(v(8) == PBytes("b".getBytes.toSeq) || isCallOf(v(8), "encode"), v(8))
      assert(v(9).asInstanceOf[PList].items == Seq(PInt(1), PInt(2)))
      assert(v(10).asInstanceOf[PDict].items == Seq(PStr("k") -> PInt(2)))
      assert(v.slice(11, 14) == Vector(PBool(true), PBool(false), PNone))
      v(14) match {
        case s: PSet  => assert(!s.frozen && s.items == Seq(PInt(3)))
        case other    => assert(isCallOf(other, "set"), other)
      }
      v(15) match {
        case s: PSet  => assert(s.frozen && s.items == Seq(PInt(4)))
        case other    => assert(isCallOf(other, "frozenset"), other)
      }
      assert(v(16) == PBytes("x".getBytes.toSeq) || isCallOf(v(16), "bytearray"), v(16))
      v(17) match {
        case c: PCall => assert(c.after.exists(_._1 == "state"), "its __dict__, by BUILD")
        case other    => fail(s"Point(7): $other")
      }
      assert(v(18) eq v(19), "one list memoised and fetched again is one value")
      assert(v(20).asInstanceOf[PTuple].items.isEmpty)
      assert(PythonPickles.canonical(pickle(s"values-p$protocol")).isRight)
      assert(java.util.Arrays.equals(PythonPickles.write(PythonPickles.read(pickle(s"values-p$protocol"))),
        PythonPickles.write(PythonPickles.read(pickle(s"values-p$protocol")))), "deterministic")
    }
  }

  /** A pickle written opcode by opcode, for the ones no Python 3 pickler writes for these values. */
  private final class Bytes {
    private val out = new java.io.ByteArrayOutputStream
    def op(c: Int): Bytes = { out.write(c); this }
    def raw(b: Array[Byte]): Bytes = { out.write(b); this }
    def u32(n: Int): Bytes = raw(java.nio.ByteBuffer.allocate(4).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(n).array())
    def u64(n: Long): Bytes = raw(java.nio.ByteBuffer.allocate(8).order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(n).array())
    def line(s: String): Bytes = raw((s + "\n").getBytes("UTF-8"))
    def result: Array[Byte] = out.toByteArray
  }

  test("the opcodes Python 3 rarely writes are read too") {
    val pickle = new Bytes()
      .op('(')                                                     // MARK: the tuple of everything below
      .op('S').line("'old'")                                       // STRING
      .op('T').u32(2).raw("ab".getBytes)                           // BINSTRING
      .op('U').op(1).raw("c".getBytes)                             // SHORT_BINSTRING
      .op('B').u32(3).raw("def".getBytes)                          // BINBYTES
      .op(0x8e).u64(1).raw("g".getBytes)                           // BINBYTES8
      .op(0x8d).u64(1).raw("h".getBytes)                           // BINUNICODE8
      .op(0x8b).u32(2).raw(Array[Byte](0x00, 0x01))                // LONG4: 256
      .op(0x8a).op(0)                                              // LONG1 of no bytes: 0
      .op('I').line("42")                                          // INT
      .op('N').op('r').u32(300)                                    // NONE, LONG_BINPUT 300
      .op('j').u32(300)                                            // LONG_BINGET 300
      .op('N').op('2')                                             // DUP
      .op('(').op('N').op('1')                                     // MARK, NONE, POP_MARK: nothing left
      .op('(').op('K').op(5).op('i').line("mod").line("Cls")       // INST mod.Cls(5)
      .op('(').op('c').line("mod").line("Other").op('K').op(6).op('o') // OBJ mod.Other(6)
      .op('c').line("mod").line("Kw").op(')').op('}').op(0x92)     // NEWOBJ_EX mod.Kw(*(), **{})
      .op('t').op('.')
      .result
    val v = PythonPickles.read(pickle).asInstanceOf[PTuple].items
    assert(v.take(10) == Vector(PStr("'old'"), PBytes("ab".getBytes.toSeq), PBytes("c".getBytes.toSeq), PBytes("def".getBytes.toSeq),
      PBytes("g".getBytes.toSeq), PStr("h"), PInt(256), PInt(0), PInt(42), PNone))
    assert(v.slice(10, 13) == Vector(PNone, PNone, PNone), "fetched by its 4-byte memo key; duplicated")
    val inst = v(13).asInstanceOf[PCall]
    assert(inst.callable == PGlobal("mod", "Cls") && inst.args.asInstanceOf[PTuple].items == Vector(PInt(5)))
    val obj = v(14).asInstanceOf[PCall]
    assert(obj.callable == PGlobal("mod", "Other") && obj.args.asInstanceOf[PTuple].items == Vector(PInt(6)))
    val kw = v(15).asInstanceOf[PCall]
    assert(kw.callable == PGlobal("mod", "Kw") && kw.kwargs.exists(_.isInstanceOf[PDict]))
    assert(v.size == 16)
    assert(PythonPickles.canonical(pickle).isRight)
    val textual = new Bytes().op('(').op('N').op('p').line("7").op('g').line("7").op('l').op('.').result // PUT, GET by text key
    assert(PythonPickles.read(textual).asInstanceOf[PList].items == Seq(PNone, PNone))
    assert(PythonPickles.canonical(new Bytes().op('(').op('.').result).isRight, "a lone mark is a value, written as one")
    assert(PythonPickles.read(new Bytes().op('L').line("12L").op('.').result) == PInt(12), "a LONG's L suffix")
    assert(PythonPickles.read(new Bytes().op('F').line("2.5").op('.').result) == PFloat(java.lang.Double.doubleToLongBits(2.5)))
    assert(PythonPickles.read(new Bytes().op('V').line("v").op('.').result) == PStr("v"))
    assert(PythonPickles.read(new Bytes().op('I').line("01").op('.').result) == PBool(true))
  }

  test("a value that holds itself is read and searched once") {
    // EMPTY_LIST, BINPUT 0, MARK, BINGET 0, APPENDS: a list that contains itself
    val cyclic = new Bytes().op(']').op('q').op(0).op('(').op('h').op(0).op('e').op('.').result
    val list = PythonPickles.read(cyclic).asInstanceOf[PList]
    assert(list.items.head eq list)
    assert(PythonPickles.canonical(cyclic).isRight)
  }

  test("a negative length is a truncated pickle") {
    val reason = PythonPickles.canonical(new Bytes().op(0x8e).u64(-1L).op('.').result).left.getOrElse(fail("read"))
    assert(reason.contains("truncated"), reason)
  }

  test("booleans and frozen sets are written apart from their opposites") {
    assert(written(PBool(true)) != written(PBool(false)))
    val set = new PSet(frozen = false); set.items += PInt(1)
    val frozen = new PSet(frozen = true); frozen.items += PInt(1)
    assert(written(set) != written(frozen))
  }

  test("only cloudpickle's own builtin type CodeType, called with its name, is a code object") {
    val args = (0 until 16).map(i => PInt(i): Value)
    val moved = (0 until 16).map(i => if (i == 12) PInt(99) else PInt(i): Value)
    def same(callable: Value) = written(codeCall(callable, args)) == written(codeCall(callable, moved))
    assert(!same(new PCall(PGlobal("cloudpickle", "_builtin_type"), PStr("CodeType"))), "its name not in a tuple")
    assert(!same(codeCall(PGlobal("cloudpickle", "other"), Seq(PStr("CodeType")))), "another callable")
    assert(same(codeCall(PGlobal("cloudpickle", "_builtin_type"), Seq(PStr("CodeType")))))
    val tracked = Seq(PStr("0123456789abcdef0123456789abcdef"))
    val other = Seq(PStr("fedcba9876543210fedcba9876543210"))
    val nested = codeCall(PGlobal("m", "_make_skeleton_class"), Nil)
    assert(written(codeCall(nested, tracked)) != written(codeCall(nested, other)), "a call whose callable is not a global is not tracked")
  }

  test("a broadcast is found wherever it is held: in a list, a dict, a set, a call's state") {
    val broadcast = new PCall(PGlobal("pyspark.broadcast", "_from_id"), new PTuple(Vector(PInt(1))))
    def tuple(v: Value) = new PTuple(Vector(new PCall(PGlobal("m", "f"), new PTuple(Vector.empty)), v))
    val list = new PList; list.items += broadcast
    val dict = new PDict; dict.items += ((PStr("k"): Value) -> broadcast)
    val set = new PSet(frozen = false); set.items += broadcast
    val withState = new PCall(PGlobal("m", "g"), new PTuple(Vector.empty)); withState.after += (("state", broadcast))
    Seq(list, dict, set, withState).foreach { v =>
      assert(PythonPickles.write(tuple(v)).nonEmpty)
      assert(PythonPickles.canonical(pickleOf(tuple(v))).left.exists(_.contains("broadcast")), v)
    }
    assert(PythonPickles.canonical(pickleOf(tuple(PStr("x")))).isRight)
  }

  /** A pickle that reads back as `v`, for the trees this spec builds: tuples, lists, dicts, sets, calls, globals, ints
    * and strings. */
  private def pickleOf(v: Value): Array[Byte] = {
    val b = new Bytes().op(0x80).op(4)
    def go(x: Value): Unit = x match {
      case PInt(i) => b.op('I').line(i.toString)
      case PStr(s) => b.op(0x8c).op(s.getBytes("UTF-8").length).raw(s.getBytes("UTF-8"))
      case PGlobal(m, n) => b.op('c').line(m).line(n)
      case t: PTuple => b.op('('); t.items.foreach(go); b.op('t')
      case l: PList => b.op(']'); if (l.items.nonEmpty) { b.op('('); l.items.foreach(go); b.op('e') }
      case d: PDict => b.op('}'); if (d.items.nonEmpty) { b.op('('); d.items.foreach { case (k, x) => go(k); go(x) }; b.op('u') }
      case s: PSet => b.op(0x8f); if (s.items.nonEmpty) { b.op('('); s.items.foreach(go); b.op(0x90) }
      case c: PCall => go(c.callable); go(c.args); b.op('R'); c.after.foreach { case (_, st) => go(st); b.op('b') }
      case other => fail(s"not written by this spec: $other")
    }
    go(v)
    b.op('.').result
  }

  test("a call made for what it does to its first argument is kept with it (cloudpickle's function state)") {
    // f = make(); setstate(f, state) - the second call's result popped
    val withEffect = new Bytes().op(0x80).op(4)
      .op('c').line("cloudpickle").line("_make_function").op(')').op('R').op('q').op(0)
      .op('c').line("cloudpickle").line("_function_setstate").op('h').op(0).op('K').op(7).op(0x86).op('R').op('0')
      .op('.').result
    val f = PythonPickles.read(withEffect).asInstanceOf[PCall]
    assert(f.after.map(_._1) == Seq("effect"))
    val other = new Bytes().op(0x80).op(4)
      .op('c').line("cloudpickle").line("_make_function").op(')').op('R').op('q').op(0)
      .op('c').line("cloudpickle").line("_function_setstate").op('h').op(0).op('K').op(8).op(0x86).op('R').op('0')
      .op('.').result
    assert(!java.util.Arrays.equals(PythonPickles.canonical(withEffect).toOption.get, PythonPickles.canonical(other).toOption.get), "the state set counts")
    val dropped = new Bytes().op('N').op('K').op(1).op(0x85).op('c').line("m").line("g").op(0x86).op('0').op('.').result
    assert(PythonPickles.read(dropped) == PNone, "a popped value that is not a call, or a call on nothing, changes nothing")
    val onNothing = new Bytes().op('N').op('c').line("m").line("g").op(')').op('R').op('0').op('.').result
    assert(PythonPickles.read(onNothing) == PNone)
    val onData = new Bytes().op('N').op('c').line("m").line("g").op('K').op(1).op(0x85).op('R').op('0').op('.').result
    assert(PythonPickles.read(onData) == PNone)
  }

  // --- the canonical form -------------------------------------------------------------------------------------------

  private def written(v: Value): List[Byte] = PythonPickles.write(v).toList

  test("a namespace's __file__, __path__, __qualname__ and __doc__ entries do not count; any other does") {
    def dict(entries: (String, Value)*) = { val d = new PDict; d.items ++= entries.map { case (k, x) => (PStr(k): Value) -> x }; d }
    val bare = dict("__name__" -> PStr("__main__"))
    assert(written(bare) == written(dict("__name__" -> PStr("__main__"), "__file__" -> PStr("/a.py"), "__path__" -> PNone,
      "__qualname__" -> PStr("x.f"), "__doc__" -> PStr("doc"))))
    assert(written(bare) != written(dict("__name__" -> PStr("__main__"), "__module__" -> PStr("m"))))
    val intKey = new PDict; intKey.items += ((PInt(1): Value) -> PNone)
    assert(written(intKey) != written(new PDict), "a key that is not a string is kept")
  }

  private def codeCall(callable: Value, args: Seq[Value]) = new PCall(callable, new PTuple(args.toVector))
  private val builtinCode = codeCall(PGlobal("cloudpickle.cloudpickle", "_builtin_type"), Seq(PStr("CodeType")))

  test("a code object's place - file, first line, line table, qualified name - does not count, by its layout") {
    def code16(file: String, line: Int, table: String, name: String = "f") =
      codeCall(builtinCode, (0 until 10).map(i => PInt(i)) ++ Seq(PStr(file), PStr(name), PInt(line), PBytes(table.getBytes.toSeq), new PTuple(Vector.empty), new PTuple(Vector.empty)))
    assert(written(code16("/a.py", 1, "xx")) == written(code16("/b/c.py", 40, "yy")))
    assert(written(code16("/a.py", 1, "xx")) != written(code16("/a.py", 1, "xx", name = "g")), "its name counts")
    def code18(file: String, qualname: String, line: Int, table: String, exceptions: String = "") =
      codeCall(builtinCode, (0 until 10).map(i => PInt(i)) ++ Seq(PStr(file), PStr("f"), PStr(qualname), PInt(line), PBytes(table.getBytes.toSeq),
        PBytes(exceptions.getBytes.toSeq), new PTuple(Vector.empty), new PTuple(Vector.empty)))
    assert(written(code18("/a.py", "f", 1, "xx")) == written(code18("/b.py", "outer.<locals>.f", 9, "yy")))
    assert(written(code18("/a.py", "f", 1, "xx")) != written(code18("/a.py", "f", 1, "xx", exceptions = "e")), "its exception table counts")
    val other = codeCall(builtinCode, (0 until 17).map(i => PInt(i)))
    assert(scala.util.Try(PythonPickles.write(other)).isFailure, "an unknown layout is not guessed at")
    Seq(PGlobal("types", "CodeType"), PGlobal("builtins", "code")).foreach { g =>
      assert(written(codeCall(g, (0 until 16).map(i => PInt(i)))) == written(codeCall(g, (0 until 16).map(i => if (i == 12) PInt(99) else PInt(i)))))
    }
    val notCode = codeCall(PGlobal("m", "g"), (0 until 16).map(i => PInt(i)))
    assert(written(notCode) != written(codeCall(PGlobal("m", "g"), (0 until 16).map(i => if (i == 12) PInt(99) else PInt(i)))), "any other call keeps every argument")
    val otherBuiltin = codeCall(codeCall(PGlobal("cloudpickle", "_builtin_type"), Seq(PStr("FunctionType"))), (0 until 16).map(i => PInt(i)))
    assert(written(otherBuiltin) != written(codeCall(codeCall(PGlobal("cloudpickle", "_builtin_type"), Seq(PStr("FunctionType"))), (0 until 16).map(i => if (i == 12) PInt(99) else PInt(i)))))
  }

  test("a class's tracking id does not count; cloudpickle's module counts the same whichever copy pickled it") {
    def skeleton(module: String, id: String) = codeCall(PGlobal(module, "_make_skeleton_class"), Seq(PStr("Scale"), PStr(id), PInt(1)))
    assert(written(skeleton("cloudpickle.cloudpickle", "0123456789abcdef0123456789abcdef")) ==
      written(skeleton("pyspark.cloudpickle.cloudpickle_fast", "fedcba9876543210fedcba9876543210")))
    assert(written(skeleton("cloudpickle.cloudpickle", "0123456789abcdef0123456789abcdef")) != written(skeleton("cloudpickle.cloudpickle", "not-an-id")))
    assert(written(codeCall(PGlobal("m", "_make_function"), Seq(PStr("0123456789abcdef0123456789abcdef")))) !=
      written(codeCall(PGlobal("m", "_make_function"), Seq(PStr("fedcba9876543210fedcba9876543210")))), "only a tracked class's id")
    assert(written(PGlobal("pyspark.cloudpickle", "f")) == written(PGlobal("cloudpickle", "f")))
    assert(written(PGlobal("cloudpickle.cloudpickle_fast", "f")) == written(PGlobal("cloudpickle", "f")))
    assert(written(PGlobal("pyspark.cloudpickle.cloudpickle.compat", "f")) == written(PGlobal("cloudpickle", "f")))
    assert(written(PGlobal("mymodule", "f")) != written(PGlobal("cloudpickle", "f")))
    def lookup(id: String) = codeCall(PGlobal("cloudpickle", "_lookup_class_or_track"), Seq(PStr(id)))
    assert(written(lookup("0123456789abcdef0123456789abcdef")) == written(lookup("fedcba9876543210fedcba9876543210")))
    assert(written(new PCall(PGlobal("cloudpickle", "_make_skeleton_class"), PNone)) != written(new PCall(PGlobal("cloudpickle", "_make_skeleton_class"), PInt(1))),
      "a tracked call whose arguments are not a tuple keeps them")
    assert(written(new PCall(builtinCode, PNone)) != written(new PCall(builtinCode, PInt(1))), "a code object whose arguments are not a tuple keeps them")
  }

  // --- through PySpark's own expression --------------------------------------------------------------------------------

  private def pythonUdf(name: String, version: String = "3.11", evalType: Int = 100): PythonUDF = {
    val function = TestPythonFunctions.of(pickle(name), version)
    val x = AttributeReference("x", IntegerType)()
    PythonUDF("f", function, IntegerType, Seq(x), evalType, udfDeterministic = true)
  }

  test("a PythonUDF's identity: its code, Python version and evaluation type; none for one pickled by reference") {
    val double = CodeIdentity.ofUdf(pythonUdf("double-py311"))
    assert(double.exists(_.startsWith("python:")) && double.get.length == 7 + 64)
    assert(double == CodeIdentity.ofUdf(pythonUdf("double_moved-py311")))
    assert(double != CodeIdentity.ofUdf(pythonUdf("triple-py311")))
    assert(double != CodeIdentity.ofUdf(pythonUdf("double-py311", version = "3.12")))
    assert(double != CodeIdentity.ofUdf(pythonUdf("double-py311", evalType = 200)), "a pandas UDF of the same function")
    assert(CodeIdentity.ofUdf(pythonUdf("by_reference-py311")).isEmpty)
    assert(CodeIdentity.ofUdf(pythonUdf("double-py311", version = null)).exists(_.startsWith("python:")), "no version reported")
    assert(CodeIdentity.ofUdf(pythonUdf("double-py311", version = null)) != double)
  }

  test("the canonical forms of real pickles are the pinned ones: how a function is read is part of the fingerprint's rules") {
    val actual = Seq("double-py310", "double-py311", "class_tracked-run1-py311").map(n => n -> CodeIdentity.sha256Hex(canon(n))).toMap
    assert(actual == Map(
      "double-py310" -> "ac7824ddfb0456e8ee087962e8080148116af95ca73c659b16815729a61274eb",
      "double-py311" -> "bfdd75f4ec6f99e7d533d7db3c7c52e9a45510cb82f7796d741dcc27b4512457",
      "class_tracked-run1-py311" -> "bfc950ace791b7ba7f8fd87703ce8d2756471e8c4dfa79a3058147978c6120e2"),
      "how a function is read changed: bump FingerprintHasher.CurrentVersion and pin " + actual)
  }

  test("a Python UDF in a plan carries its identity when code identities are asked for") {
    val udf = pythonUdf("double-py311")
    val relation = LocalRelation(udf.children.map(_.asInstanceOf[AttributeReference]))
    val plan = Project(Seq(org.apache.spark.sql.catalyst.expressions.Alias(udf, "v")()), relation)
    def codes(identities: Boolean) = SparkPlanAdapter.translate(plan, Nil, identities).plan match {
      case ir.Project(_, List(ir.NamedExpr("v", u: ir.UDF))) => u.code
      case other                                               => fail(other.toString)
    }
    assert(codes(identities = true) == CodeIdentity.ofUdf(udf))
    assert(codes(identities = false).isEmpty)
  }

  test("fuzzed pickles: cut short anywhere, or with any bytes changed, read to an identity or none, never an exception") {
    val random = new scala.util.Random(20261211L)
    val real = Seq("lambda-py311", "rate_12-py311", "helper_1-py311", "triple-py310", "values-p0", "values-p2", "values-p5").map(pickle)
    real.foreach { bytes =>
      val cuts = Seq.fill(60)(random.nextInt(bytes.length)).map(n => bytes.take(n))
      val flips = Seq.fill(120) {
        val b = bytes.clone()
        (1 to 1 + random.nextInt(3)).foreach(_ => b(random.nextInt(b.length)) = random.nextInt(256).toByte)
        b
      }
      (cuts ++ flips).foreach { b =>
        val started = System.nanoTime()
        PythonPickles.canonical(b) // Left or Right; an exception here fails the test
        assert((System.nanoTime() - started) / 1e9 < 2)
      }
    }
  }

  test("a pickle whose length fields claim more than it holds is refused, not allocated") {
    // BINUNICODE8 and BINBYTES8 claiming 2^62 bytes, LONG4 claiming 2^31
    Seq(Array[Byte](0x80.toByte, 4, 0x8d.toByte) ++ Array.fill[Byte](7)(0) ++ Array[Byte](0x40),
      Array[Byte](0x80.toByte, 4, 0x8e.toByte) ++ Array.fill[Byte](7)(0) ++ Array[Byte](0x40),
      Array[Byte](0x80.toByte, 2, 0x8b.toByte, 0, 0, 0, 0x80.toByte)).foreach { b =>
      assert(PythonPickles.canonical(b).isLeft)
    }
  }
}
