// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import java.nio.{ByteBuffer, ByteOrder}
import java.nio.charset.StandardCharsets

import scala.collection.mutable
import scala.util.Try

/** The canonical form of a pickled Python function, for its code identity (`CodeIdentity.ofPython`,
  * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 18).
  *
  * PySpark sends its workers a Python UDF (and a pandas function) as cloudpickle's bytes of `(function, return type)`.
  * Those bytes are the same for the same code run the same way, but they also hold what has nothing to do with what the
  * function does: the absolute path of the file it was defined in (a directory per application on YARN or Kubernetes),
  * the line it starts on and its line table, its qualified name and docstring, and, for a class defined in the driver
  * script, a random id cloudpickle tracks it by. Hashing the bytes as they are would report a change on every run.
  *
  * This reads the pickle without running it: a small pickle machine that builds a tree of what each opcode would make
  * (a call is a node of its callable and its arguments, a global its module and name) instead of the objects. The tree
  * is then written out with those parts left out: a code object's `co_filename`, `co_firstlineno`, line table and
  * `co_qualname` (recognised by its arguments' layout: 16 for Python 3.8 to 3.10, 18 for 3.11 and later); a namespace's
  * `__file__`, `__path__`, `__qualname__` and `__doc__` entries; a tracking id. What is left is the function's bytecode,
  * its constants, the names it uses, its defaults and closure, and the values of the globals it uses - what it does.
  *
  * The same function in another file, at another line, under another script path, or in another run, has the same
  * canonical form; a function whose body, constants, defaults or captured globals changed has another. Python's
  * bytecode is specific to its version, so a Python upgrade changes it. `Left` (unidentified) when the function is not
  * in the bytes at all: pickled by reference to an importable module (its code is in that module's file, not here), or
  * broadcast by PySpark because it was large; and for a pickle this reader does not understand.
  */
private[sparkadapter] object PythonPickles {

  sealed trait Value
  case object PNone extends Value
  final case class PBool(b: Boolean) extends Value
  final case class PInt(i: BigInt) extends Value
  final case class PFloat(bits: Long) extends Value
  final case class PStr(s: String) extends Value
  final case class PBytes(b: Seq[Byte]) extends Value
  final case class PGlobal(module: String, name: String) extends Value
  // Compound values are mutable, as the objects they stand for are (a list appended to after it is memoised), and
  // compared by identity.
  final class PTuple(val items: Vector[Value]) extends Value
  final class PList(val items: mutable.ArrayBuffer[Value] = mutable.ArrayBuffer.empty) extends Value
  final class PDict(val items: mutable.ArrayBuffer[(Value, Value)] = mutable.ArrayBuffer.empty) extends Value
  final class PSet(val frozen: Boolean, val items: mutable.ArrayBuffer[Value] = mutable.ArrayBuffer.empty) extends Value
  /** `callable(*args)`, then any state `BUILD` gave it and items `APPENDS`/`SETITEMS` added to it, in order. */
  final class PCall(val callable: Value, val args: Value, val kwargs: Option[Value] = None) extends Value {
    val after: mutable.ArrayBuffer[(String, Value)] = mutable.ArrayBuffer.empty
  }
  private case object Mark extends Value

  final class Unreadable(message: String) extends Exception(message)

  /** The canonical bytes of `pickle`, or why there are none. */
  def canonical(pickle: Array[Byte]): Either[String, Array[Byte]] =
    Try(read(pickle)).toEither.left.map(e => Option(e.getMessage).getOrElse(e.getClass.getSimpleName)).flatMap { root =>
      notIdentifiable(root).toLeft(()).flatMap(_ => Try(write(root)).toEither.left.map(e => Option(e.getMessage).getOrElse(e.getClass.getSimpleName)))
    }

  /** Why the function in `root` cannot be identified from its bytes, if it cannot. */
  private def notIdentifiable(root: Value): Option[String] = {
    val function = root match {
      case t: PTuple if t.items.nonEmpty => t.items.head
      case other                         => other
    }
    if (mentions(root, _.module == "pyspark.broadcast"))
      Some("PySpark broadcast the function because it was large; its code is not in the plan")
    else function match {
      case PGlobal(module, name) => Some(s"pickled by reference to $module.$name; its code is in that module's file, not in the plan")
      case _                     => None
    }
  }

  private def mentions(v: Value, p: PGlobal => Boolean): Boolean = {
    val seen = new java.util.IdentityHashMap[Value, java.lang.Boolean]
    val stack = mutable.Stack[Value](v)
    var found = false
    while (stack.nonEmpty && !found) {
      val next = stack.pop()
      if (!seen.containsKey(next)) {
        seen.put(next, true)
        next match {
          case g: PGlobal => found = p(g)
          case t: PTuple  => stack.pushAll(t.items)
          case l: PList   => stack.pushAll(l.items)
          case d: PDict   => d.items.foreach { case (k, x) => stack.push(k); stack.push(x) }
          case s: PSet    => stack.pushAll(s.items)
          case c: PCall   => stack.push(c.callable); stack.push(c.args); c.kwargs.foreach(stack.push); c.after.foreach(a => stack.push(a._2))
          case _          => ()
        }
      }
    }
    found
  }

  // -- the pickle machine ----------------------------------------------------------------------------------------

  private[sparkadapter] def read(pickle: Array[Byte]): Value = {
    val in = ByteBuffer.wrap(pickle).order(ByteOrder.LITTLE_ENDIAN)
    val stack = mutable.ArrayBuffer.empty[Value]
    val memo = mutable.HashMap.empty[Long, Value]
    def u8(): Int = in.get() & 0xff
    def u16(): Int = in.getShort() & 0xffff
    def u32(): Long = in.getInt() & 0xffffffffL
    def bytes(n: Long): Array[Byte] = {
      if (n < 0 || n > in.remaining) throw new Unreadable("truncated pickle")
      val b = new Array[Byte](n.toInt); in.get(b); b
    }
    def line(): String = {
      val sb = new StringBuilder
      var c = u8()
      while (c != '\n') { sb.append(c.toChar); c = u8() }
      sb.toString
    }
    def utf8(b: Array[Byte]) = new String(b, StandardCharsets.UTF_8)
    def push(v: Value): Unit = stack += v
    def pop(): Value = { if (stack.isEmpty) throw new Unreadable("stack underflow"); stack.remove(stack.size - 1) }
    def top: Value = { if (stack.isEmpty) throw new Unreadable("stack underflow"); stack.last }
    def popMark(): Vector[Value] = {
      val at = stack.lastIndexOf(Mark)
      if (at < 0) throw new Unreadable("no mark")
      val items = stack.slice(at + 1, stack.size).toVector
      stack.remove(at, stack.size - at)
      items
    }
    def littleEndianInt(b: Array[Byte]): BigInt =
      if (b.isEmpty) BigInt(0) else BigInt(b.reverse) // two's complement, little-endian
    def addItems(target: Value, items: Seq[Value]): Unit = target match {
      case l: PList => l.items ++= items
      case s: PSet  => s.items ++= items
      case c: PCall => items.foreach(i => c.after += (("append", i)))
      case _        => throw new Unreadable("append to a value that holds no items")
    }
    def setItems(target: Value, items: Seq[Value]): Unit = {
      val pairs = items.grouped(2).map(p => (p(0), p(1))).toSeq
      target match {
        case d: PDict => d.items ++= pairs
        case c: PCall => pairs.foreach { case (k, v) => c.after += (("setitem", new PTuple(Vector(k, v)))) }
        case _        => throw new Unreadable("set an item of a value that holds none")
      }
    }

    var done = false
    while (!done) {
      if (!in.hasRemaining) throw new Unreadable("pickle ends before STOP")
      u8() match {
        case 0x80 => u8()                                  // PROTO
        case 0x95 => in.getLong()                          // FRAME
        case '.'  => done = true                           // STOP
        case '('  => push(Mark)                            // MARK
        case '0'  =>                                       // POP
          // A call whose result is dropped is made for what it does to its first argument: cloudpickle sets a
          // function's state (its globals, defaults, closure) so, `_function_setstate(func, state)`. Kept with it.
          pop() match {
            case effect: PCall => effect.args match {
              case t: PTuple if t.items.nonEmpty => t.items.head match {
                case target: PCall => target.after += (("effect", effect))
                case _             => ()
              }
              case _ => ()
            }
            case _ => ()
          }
        case '1'  => popMark()                             // POP_MARK
        case '2'  => push(top)                             // DUP
        case 'N'  => push(PNone)
        case 0x88 => push(PBool(true))
        case 0x89 => push(PBool(false))
        case 'J'  => push(PInt(BigInt(in.getInt())))
        case 'K'  => push(PInt(BigInt(u8())))
        case 'M'  => push(PInt(BigInt(u16())))
        case 0x8a => push(PInt(littleEndianInt(bytes(u8().toLong))))   // LONG1
        case 0x8b => push(PInt(littleEndianInt(bytes(u32()))))         // LONG4
        case 'I'  => line() match {                                    // INT
          case "01" => push(PBool(true))
          case "00" => push(PBool(false))
          case s    => push(PInt(BigInt(s.trim)))
        }
        case 'L'  => push(PInt(BigInt(line().stripSuffix("L"))))       // LONG
        case 'G'  => push(PFloat(ByteBuffer.wrap(bytes(8)).getLong()))      // BINFLOAT, big-endian
        case 'F'  => push(PFloat(java.lang.Double.doubleToLongBits(line().toDouble)))
        case 'X'  => push(PStr(utf8(bytes(u32()))))                    // BINUNICODE
        case 0x8c => push(PStr(utf8(bytes(u8().toLong))))             // SHORT_BINUNICODE
        case 0x8d => push(PStr(utf8(bytes(in.getLong()))))            // BINUNICODE8
        case 'V'  => push(PStr(line()))                                // UNICODE (raw-unicode-escaped; kept as read)
        case 'S'  => push(PStr(line()))                                // STRING (repr; kept as read)
        case 'T'  => push(PBytes(bytes(u32()).toSeq))                  // BINSTRING
        case 'U'  => push(PBytes(bytes(u8().toLong).toSeq))            // SHORT_BINSTRING
        case 'B'  => push(PBytes(bytes(u32()).toSeq))                  // BINBYTES
        case 'C'  => push(PBytes(bytes(u8().toLong).toSeq))            // SHORT_BINBYTES
        case 0x8e => push(PBytes(bytes(in.getLong()).toSeq))           // BINBYTES8
        case 0x96 => push(PBytes(bytes(in.getLong()).toSeq))           // BYTEARRAY8
        case ')'  => push(new PTuple(Vector.empty))
        case 't'  => push(new PTuple(popMark()))
        case 0x85 => val a = pop(); push(new PTuple(Vector(a)))
        case 0x86 => val b = pop(); val a = pop(); push(new PTuple(Vector(a, b)))
        case 0x87 => val c = pop(); val b = pop(); val a = pop(); push(new PTuple(Vector(a, b, c)))
        case ']'  => push(new PList)
        case 'l'  => val l = new PList; l.items ++= popMark(); push(l)
        case 'a'  => val v = pop(); addItems(top, Seq(v))
        case 'e'  => val items = popMark(); addItems(top, items)
        case '}'  => push(new PDict)
        case 'd'  => val d = new PDict; setItems(d, popMark()); push(d)
        case 's'  => val v = pop(); val k = pop(); setItems(top, Seq(k, v))
        case 'u'  => val items = popMark(); setItems(top, items)
        case 0x8f => push(new PSet(frozen = false))
        case 0x90 => val items = popMark(); addItems(top, items)       // ADDITEMS
        case 0x91 => val s = new PSet(frozen = true); s.items ++= popMark(); push(s)
        case 'c'  => val module = line(); val name = line(); push(PGlobal(module, name))   // GLOBAL
        case 0x93 =>                                                   // STACK_GLOBAL
          (pop(), pop()) match {
            case (PStr(name), PStr(module)) => push(PGlobal(module, name))
            case _                          => throw new Unreadable("STACK_GLOBAL of a non-string")
          }
        case 'R'  => val args = pop(); val callable = pop(); push(new PCall(callable, args))           // REDUCE
        case 0x81 => val args = pop(); val cls = pop(); push(new PCall(cls, args))                    // NEWOBJ
        case 0x92 => val kwargs = pop(); val args = pop(); val cls = pop(); push(new PCall(cls, args, Some(kwargs)))
        case 'o'  => val items = popMark(); push(new PCall(items.head, new PTuple(items.tail)))       // OBJ
        case 'i'  => val module = line(); val name = line(); push(new PCall(PGlobal(module, name), new PTuple(popMark())))
        case 'b'  =>                                                   // BUILD
          val state = pop()
          top match {
            case c: PCall => c.after += (("state", state))
            case _        => throw new Unreadable("BUILD on a value that is not an object")
          }
        case 0x94 => memo(memo.size.toLong) = top                      // MEMOIZE
        case 'p'  => memo(line().toLong) = top                         // PUT
        case 'q'  => memo(u8().toLong) = top                           // BINPUT
        case 'r'  => memo(u32()) = top                                 // LONG_BINPUT
        case 'g'  => push(memo.getOrElse(line().toLong, throw new Unreadable("unknown memo key")))
        case 'h'  => push(memo.getOrElse(u8().toLong, throw new Unreadable("unknown memo key")))
        case 'j'  => push(memo.getOrElse(u32(), throw new Unreadable("unknown memo key")))
        case op   => throw new Unreadable(f"unsupported pickle opcode 0x$op%02x")
      }
    }
    if (stack.size != 1) throw new Unreadable("pickle leaves more than one value")
    stack.head
  }

  // -- the canonical form --------------------------------------------------------------------------------------------

  /** The keys of a namespace (a function's state, its base globals, a class's dict) that do not change what it does. */
  private val CosmeticKeys = Set("__file__", "__path__", "__qualname__", "__doc__")

  /** In a code object's arguments, the ones that say where it is and not what it does, by the layout's length. */
  private def cosmeticCodeArguments(count: Int): Option[Set[Int]] = count match {
    case 16 => Some(Set(10, 12, 13))      // 3.8-3.10: co_filename, co_firstlineno, co_lnotab / co_linetable
    case 18 => Some(Set(10, 12, 13, 14))  // 3.11+: co_filename, co_qualname, co_firstlineno, co_linetable
    case _  => None
  }

  private def isCodeType(callable: Value): Boolean = callable match {
    case c: PCall => c.callable match {
      case PGlobal(_, "_builtin_type") => c.args match {
        case t: PTuple => t.items == Vector(PStr("CodeType"))
        case _         => false
      }
      case _ => false
    }
    case PGlobal("types", "CodeType") | PGlobal("builtins", "code") => true
    case _ => false
  }

  private def isTracked(callable: Value): Boolean = callable match {
    case PGlobal(_, name) => name.startsWith("_make_skeleton") || name == "_lookup_class_or_track"
    case _                => false
  }

  private val TrackerId = "[0-9a-f]{32}".r

  /** cloudpickle's module, whichever copy pickled it (PySpark's own, the package, its `_fast` variant). */
  private def module(m: String): String =
    if (m.endsWith("cloudpickle") || m.endsWith("cloudpickle_fast") || m.contains("cloudpickle.cloudpickle")) "cloudpickle" else m

  private[sparkadapter] def write(root: Value): Array[Byte] = {
    val out = new CodeIdentity.Tokens
    val seen = new java.util.IdentityHashMap[Value, Integer]
    // An explicit work list: a pickle's tree can be as deep as the function's nesting and its constants.
    val work = mutable.Stack[Either[String, Value]](Right(root))
    def first(v: Value): Boolean = {
      val at = seen.get(v)
      if (at != null) { out.token("ref"); out.int(at); false } else { seen.put(v, seen.size); true }
    }
    def pushAll(items: Seq[Either[String, Value]]): Unit = items.reverseIterator.foreach(work.push)
    while (work.nonEmpty) work.pop() match {
      case Left(token) => out.token(token)
      case Right(v) => v match {
        case PNone       => out.token("None")
        case PBool(b)    => out.token(if (b) "True" else "False")
        case PInt(i)     => out.token("int"); out.token(i.toString)
        case PFloat(f)   => out.token("float"); out.token(f.toString)
        case PStr(s)     => out.token("str"); out.token(s)
        case PBytes(b)   => out.token("bytes"); out.bytes(b.toArray)
        case PGlobal(m, n) => out.token("global"); out.token(module(m)); out.token(n)
        case Mark        => out.token("mark")
        case t: PTuple   => if (first(t)) { out.token("tuple"); out.int(t.items.size); pushAll(t.items.map(Right(_))) }
        case l: PList    => if (first(l)) { out.token("list"); out.int(l.items.size); pushAll(l.items.map(Right(_)).toSeq) }
        case s: PSet     => if (first(s)) { out.token(if (s.frozen) "frozenset" else "set"); out.int(s.items.size); pushAll(s.items.map(Right(_)).toSeq) }
        case d: PDict    =>
          if (first(d)) {
            val kept = d.items.filterNot { case (k, _) => k match { case PStr(key) => CosmeticKeys(key); case _ => false } }
            out.token("dict"); out.int(kept.size)
            pushAll(kept.flatMap { case (k, x) => Seq(Right(k), Right(x)) }.toSeq)
          }
        case c: PCall    =>
          if (first(c)) {
            out.token("call")
            val args: Value =
              if (isCodeType(c.callable)) c.args match {
                case t: PTuple =>
                  val drop = cosmeticCodeArguments(t.items.size).getOrElse(throw new Unreadable(s"a code object of ${t.items.size} arguments"))
                  new PTuple(t.items.zipWithIndex.collect { case (a, i) if !drop(i) => a })
                case other => other
              }
              else if (isTracked(c.callable)) c.args match {
                case t: PTuple => new PTuple(t.items.map { case PStr(TrackerId()) => PStr("<tracker>"); case other => other })
                case other     => other
              }
              else c.args
            pushAll(Seq(Right(c.callable), Right(args)) ++ c.kwargs.map(Right(_)).toSeq ++
              Seq(Left("after"), Left(c.after.size.toString)) ++ c.after.flatMap { case (kind, x) => Seq(Left(kind), Right(x)) })
          }
      }
    }
    out.result
  }
}
