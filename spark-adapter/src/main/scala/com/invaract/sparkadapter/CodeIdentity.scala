// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import java.io.{ByteArrayOutputStream, DataOutputStream}
import java.lang.invoke.SerializedLambda
import java.lang.reflect.Modifier
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Expression, PythonUDF, ScalaUDF}
import org.apache.xbean.asm9.{ClassReader, Handle, Type}
import org.apache.xbean.asm9.tree._

/** The identity of a function's code, for the fingerprint's code level (`ir.UDF.code`,
  * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 18): a hash of what the function does, the same for the same code
  * whatever the session, machine, class it was compiled into or line it sits on, and another when its body was edited.
  *
  * '''A JVM function''' (a Scala or Java UDF, a typed Dataset operation's function) is identified by its bytecode,
  * read as Spark's own `ClosureCleaner` reads it (Spark's shaded ASM):
  *  - a serializable lambda by the method that implements it (`SerializedLambda`) and the values it captured; any
  *    other function object by its class's code and the values of its fields;
  *  - bytecode without debug information (line numbers, local variable names) or the names a compiler numbers by
  *    position (`$anonfun$new$2`, `lambda$main$0`), the class it was compiled into written `<self>`, and a REPL's or
  *    notebook's line classes (`$line14`) without their number;
  *  - a call into the application's own code followed (its code is part of the identity, so an edit inside a helper
  *    the function calls moves it), a call into a library (the JDK, Scala, Spark, Hadoop, ...) by name only, to a
  *    bound (`MaxMethods`); a virtual call is followed to the method its owner declares, not the one dispatch picks;
  *  - a captured value by value when it is data (a number, a string, a collection, tuple or case class of them, another
  *    function), to a depth past which only its kind counts; any other object by its class's code, not its fields'
  *    values (which may be a session, a logger, a time).
  *
  * The identities `CodeIdentitySpec` pins are part of the fingerprint's rules: a change to how a function is read that
  * moves one is a new `FingerprintHasher.CurrentVersion`, as a change to the canonical form is.
  *
  * A lambda Spark itself wraps around the user's function (a Java `UDF1` registered through `spark.udf`, `flatMap`'s
  * `mapPartitions`) is transparent: its own code is Spark's, so only what it captured counts, and a Spark upgrade does
  * not move the identity. A different compiler may compile the same source to other bytecode, so a toolchain upgrade
  * can move it (as `FingerprintHasher.CurrentVersion` can).
  *
  * '''A Python function''' (`PythonUDF`, a pandas function) is identified by the structure of the bytes PySpark
  * pickled it as (`PythonPickles`), with the Python version and evaluation type.
  *
  * '''A Hive UDF''' by its class's code.
  *
  * `None` whenever the code cannot be read (a class whose bytes its loader does not serve, a Python function pickled by
  * reference or broadcast), or reading it would cost the job more than a check may (`MaxValues` captured values, a
  * lazy collection whose size is not known, functions nested more than `MaxNesting` deep): the fingerprint lists such a
  * function as unidentified rather than hash a guess. Never throws, a stack overflow included: this runs inside the
  * job's write check, which a report must never fail.
  */
private[sparkadapter] object CodeIdentity {

  /** The most methods one identity follows: past it, calls are named only, the same way on every run. */
  val MaxMethods = 400

  /** The most captured values one identity reads (each element of a captured collection is one). A function that
    * captures more - a lookup table of a million entries - is unidentified rather than read on the driver at every
    * check; a change inside it could not be told from the same table anyway without reading all of it. */
  val MaxValues = 100000

  /** The deepest a function captured by a function (captured by a function, ...) is followed: a chain of composed
    * functions deeper than this is unidentified, rather than read by a recursion as deep as the chain. */
  val MaxNesting = 64

  /** `f`, or `None` when it throws, a stack overflow included (a `Try` lets that through). */
  private def safely[A](f: => Option[A]): Option[A] =
    try f
    catch {
      case scala.util.control.NonFatal(_) | _: StackOverflowError => None
    }

  /** Classes whose code is not the application's: a call into one is identified by its name. */
  private val LibraryPrefixes = Seq(
    "java/", "javax/", "jdk/", "sun/", "com/sun/", "scala/", "org/apache/spark/", "org/apache/hadoop/", "org/apache/commons/",
    "org/slf4j/", "org/apache/log4j/", "org/apache/logging/", "com/fasterxml/", "io/netty/", "com/google/", "org/json4s/",
    "org/apache/arrow/", "org/apache/parquet/", "org/apache/xbean/", "org/apache/hive/", "org/apache/orc/", "org/apache/avro/",
    "io/delta/", "org/apache/iceberg/", "py4j/", "org/codehaus/", "net/razorvine/", "kotlin/"
  )

  private[sparkadapter] def isLibrary(internalName: String): Boolean =
    internalName.startsWith("[") || LibraryPrefixes.exists(internalName.startsWith)

  /** The identity of the function behind a UDF expression: a Scala/Java UDF's, a Python UDF's or a Hive UDF's. */
  def ofUdf(e: Expression): Option[String] = safely(e match {
    case s: ScalaUDF  => ofJvmFunction(s.function)
    case p: PythonUDF => ofPython(p)
    case other if other.getClass.getSimpleName.startsWith("Hive") => ofHiveUdf(other)
    case _ => None
  })

  /** A JVM function object's identity, `jvm:<sha-256>`. */
  def ofJvmFunction(f: AnyRef): Option[String] =
    safely(new JvmWalk(f.getClass.getClassLoader).identity(f)).map(bytes => "jvm:" + sha256Hex(bytes))

  /** A Python function's identity, `python:<sha-256>`, from the pickled command PySpark sends its workers. */
  def ofPython(udf: PythonUDF): Option[String] = safely {
    val command = udf.func.command.toArray
    PythonPickles.canonical(command).toOption.map { canonical =>
      val out = new Tokens
      out.token("python")
      out.token(Option(udf.func.pythonVer).getOrElse(""))
      out.token(udf.evalType.toString)
      out.bytes(canonical)
      "python:" + sha256Hex(out.result)
    }
  }

  /** A Hive UDF's identity: its class's code (`HiveFunctionWrapper.functionClassName`), read reflectively since
    * spark-hive is not this module's dependency. */
  private def ofHiveUdf(e: Expression): Option[String] = Try {
    val wrapper = e.getClass.getMethod("funcWrapper").invoke(e)
    val className = wrapper.getClass.getMethod("functionClassName").invoke(wrapper).asInstanceOf[String]
    ofClass(className.replace('.', '/'), Option(Thread.currentThread.getContextClassLoader).getOrElse(e.getClass.getClassLoader))
  }.toOption.flatten

  /** A class's identity, `jvm:<sha-256>`: its code, as `loader` serves it, and the application code it calls. */
  def ofClass(internalName: String, loader: ClassLoader): Option[String] =
    safely(new JvmWalk(loader).identityOfClass(internalName)).map(bytes => "jvm:" + sha256Hex(bytes))

  private[sparkadapter] def sha256Hex(bytes: Array[Byte]): String =
    java.security.MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 0xff}%02x").mkString

  /** An unambiguous byte stream: each token length-prefixed. */
  private[sparkadapter] final class Tokens {
    private val buffer = new ByteArrayOutputStream
    private val out = new DataOutputStream(buffer)
    def token(s: String): Unit = bytes(s.getBytes(StandardCharsets.UTF_8))
    def bytes(b: Array[Byte]): Unit = { out.writeInt(b.length); out.write(b) }
    def int(i: Int): Unit = token(i.toString)
    def result: Array[Byte] = { out.flush(); buffer.toByteArray }
  }

  /** One identity's walk: what it has read and emitted, so a class is read once and a method emitted once (a second
    * call to it is a reference by its order). */
  private final class JvmWalk(loader: ClassLoader) {
    private var out = new Tokens
    private val classes = mutable.HashMap.empty[String, Option[ClassNode]]
    // The loader of each class whose object the walk met: its bytes are read through it, not the walk's (an object
    // captured from a plugin's or a notebook's loader).
    private val loaders = mutable.HashMap.empty[String, ClassLoader]
    private def met(c: Class[_]): String = {
      val internalName = c.getName.replace('.', '/')
      Option(c.getClassLoader).foreach(l => loaders.getOrElseUpdate(internalName, l))
      internalName
    }
    private val emitted = mutable.HashMap.empty[(String, String, String), Int]
    // Methods given an index and not yet written, in that order: written after what referred to them, so a long chain
    // of calls is a loop, not a recursion as deep as the chain.
    private val pending = mutable.Queue.empty[(String, String, String, Boolean, String)]
    private val objects = new java.util.IdentityHashMap[AnyRef, Integer]
    private var failed = false
    private var values = 0
    private var nesting = 0

    def identity(f: AnyRef): Option[Array[Byte]] = {
      function(f)
      drain()
      if (failed) None else Some(out.result)
    }

    def identityOfClass(internalName: String): Option[Array[Byte]] = {
      out.token("class")
      classCode(internalName, required = true)
      drain()
      if (failed) None else Some(out.result)
    }

    /** Writes each method referred to, in the order they were first referred to, until none is left. */
    private def drain(): Unit = while (pending.nonEmpty) {
      val (owner, name, desc, required, self) = pending.dequeue()
      out.token("method"); out.int(emitted((owner, name, desc)))
      out.token(if (isAnonymous(name)) "<anon>" else name)
      out.token(normalizeDescriptor(desc, self))
      findMethod(owner, name, desc) match {
        case None =>
          if (required) failed = true
          out.token("not-found")
        case Some((_, None)) => out.token("no-code") // abstract or native: declared, with no code to read
        case Some((declaringOwner, Some(m))) =>
          out.int(m.access & (org.apache.xbean.asm9.Opcodes.ACC_STATIC | org.apache.xbean.asm9.Opcodes.ACC_SYNCHRONIZED))
          instructions(m, if (declaringOwner == owner) self else declaringOwner)
      }
    }

    private def classNode(internalName: String): Option[ClassNode] = classes.getOrElseUpdate(internalName, Try {
      val from = loaders.getOrElse(internalName, Option(loader).getOrElse(ClassLoader.getSystemClassLoader))
      Option(from.getResourceAsStream(internalName + ".class")).map { stream =>
        try {
          val node = new ClassNode
          new ClassReader(stream).accept(node, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES)
          node
        } finally stream.close()
      }
    }.toOption.flatten)

    /** A REPL's or notebook's line class (`$line14/$read$$iw`) without its number, which counts the session's cells. */
    private def stable(name: String): String = name.replaceAll("\\$line\\d+", "\\$line")

    private def isAnonymous(name: String): Boolean = name.contains("$anonfun$") || name.startsWith("lambda$")

    // -- function objects and values -------------------------------------------------------------------------------

    // Only a lambda the compiler generated is asked: on any other class `writeReplace` is the application's own code,
    // which reading an identity must not run (Spark's ClosureCleaner asks the same classes).
    private def serializedLambda(f: AnyRef): Option[SerializedLambda] = Try {
      if (!f.getClass.isSynthetic) throw new NoSuchMethodException("not a generated lambda")
      val m = f.getClass.getDeclaredMethod("writeReplace")
      m.setAccessible(true)
      m.invoke(f)
    }.toOption.collect { case sl: SerializedLambda => sl }

    private def isFunctionObject(v: AnyRef): Boolean = v match {
      case _: scala.Function0[_] | _: scala.Function1[_, _] | _: scala.Function2[_, _, _] | _: scala.Function3[_, _, _, _] => true
      case _ =>
        allInterfaces(v.getClass).exists { i =>
          val n = i.getName
          n.startsWith("scala.Function") || n.startsWith("org.apache.spark.api.java.function.") ||
            n.startsWith("org.apache.spark.sql.api.java.UDF") || n.startsWith("java.util.function.")
        }
    }

    private def allInterfaces(c: Class[_]): Seq[Class[_]] =
      Iterator.iterate[Class[_]](c)(_.getSuperclass).takeWhile(_ != null).flatMap { k =>
        k.getInterfaces.toSeq.flatMap(i => i +: allInterfaces(i))
      }.toSeq

    /** A function: a serializable lambda by its implementation and captures, any other by its class and fields. */
    private def function(f: AnyRef): Unit =
      if (backReference(f)) ()
      else if (nesting >= MaxNesting) failed = true
      else {
        nesting += 1
        try functionBody(f) finally nesting -= 1
      }

    private def functionBody(f: AnyRef): Unit =
      serializedLambda(f) match {
        case Some(sl) =>
          val implClass = sl.getImplClass
          if (isLibrary(implClass)) {
            // Spark's (or Scala's) own wrapper: only what it wraps counts.
            out.token("wrapper")
            out.token(sl.getFunctionalInterfaceClass)
          } else {
            out.token("lambda")
            out.int(sl.getImplMethodKind)
            method(implClass, sl.getImplMethodName, sl.getImplMethodSignature, required = true, self = implClass)
          }
          out.int(sl.getCapturedArgCount)
          (0 until sl.getCapturedArgCount).foreach(i => value(sl.getCapturedArg(i), depth = 1))
        case None =>
          val internalName = met(f.getClass)
          if (isLibrary(internalName)) {
            out.token("library-function")
            out.token(stable(internalName))
          } else {
            out.token("function-object")
            classCode(internalName, required = true)
          }
          fields(f, depth = 1)
      }

    /** An object seen before in this walk is a reference to the first time, by its order (a cycle ends there). */
    private def backReference(v: AnyRef): Boolean = {
      val seen = objects.get(v)
      if (seen != null) { out.token("seen"); out.int(seen); true }
      else { objects.put(v, objects.size); false }
    }

    private def fields(o: AnyRef, depth: Int): Unit = {
      val declared = Iterator.iterate[Class[_]](o.getClass)(_.getSuperclass).takeWhile(c => c != null && c != classOf[Object])
        .flatMap(_.getDeclaredFields).filterNot(f => Modifier.isStatic(f.getModifiers) || Modifier.isTransient(f.getModifiers))
        .toList.sortBy(f => (f.getDeclaringClass.getName, f.getName))
      out.int(declared.size)
      declared.foreach { field =>
        out.token(field.getName)
        Try { field.setAccessible(true); field.get(o) }.toOption match {
          case Some(v) => value(v, depth)
          case None    => out.token("unreadable")
        }
      }
    }

    private val MaxDepth = 6

    /** A captured value: data by value, a function by its code, anything else by its class's code. */
    private def value(v: Any, depth: Int): Unit = {
      values += 1
      if (values > MaxValues) failed = true
      if (!failed) valueOf(v, depth)
    }

    /** Whether `n` more values are within `MaxValues`: a collection too large for it is not walked at all. */
    private def fits(n: Int): Boolean = {
      if (values.toLong + n > MaxValues) failed = true
      !failed
    }

    private def valueOf(v: Any, depth: Int): Unit = v match {
      case null                    => out.token("null")
      case s: String               => out.token("string"); out.token(s)
      case n: java.lang.Number     => out.token(n.getClass.getName); out.token(n.toString)
      case b: java.lang.Boolean    => out.token("boolean"); out.token(b.toString)
      case c: java.lang.Character  => out.token("char"); out.token(c.toString)
      case u: scala.runtime.BoxedUnit => out.token("unit")
      case c: Class[_]             => out.token("class-ref"); out.token(stable(c.getName))
      case e: java.lang.Enum[_]    => out.token("enum"); out.token(e.getDeclaringClass.getName); out.token(e.name)
      case _ if depth > MaxDepth   => out.token("deep"); out.token(stable(v.getClass.getName))
      case a: AnyRef if a.getClass.isArray && !fits(java.lang.reflect.Array.getLength(a)) => ()
      case a: AnyRef if a.getClass.isArray =>
        val length = java.lang.reflect.Array.getLength(a)
        out.token("array"); out.token(a.getClass.getComponentType.getName); out.int(length)
        (0 until length).foreach(i => value(java.lang.reflect.Array.get(a, i), depth + 1))
      case o: Option[_] => out.token("option"); o.foreach(value(_, depth + 1)); if (o.isEmpty) out.token("none")
      case m: scala.collection.Map[_, _] => if (fits(m.size)) unordered("map", m.toSeq.map { case (k, x) => (k, x) }, depth)
      case s: scala.collection.Set[_]    => if (fits(s.size)) unordered("set", s.toSeq, depth)
      // a lazy sequence (a Stream not yet read to its end) may be infinite: never forced, and the function is unidentified
      case s: scala.collection.Seq[_] if !s.hasDefiniteSize => failed = true
      case s: scala.collection.Seq[_]    => if (fits(s.size)) { out.token("seq"); out.int(s.size); s.foreach(value(_, depth + 1)) }
      case m: java.util.Map[_, _]        => if (fits(m.size)) unordered("map", m.asScala.toSeq.map { case (k, x) => (k, x) }, depth)
      case s: java.util.Set[_]           => if (fits(s.size)) unordered("set", s.asScala.toSeq, depth)
      case l: java.util.List[_]          => if (fits(l.size)) { out.token("seq"); out.int(l.size); l.asScala.foreach(value(_, depth + 1)) }
      case f: AnyRef if isFunctionObject(f) => out.token("function"); function(f)
      // A tuple or a case class (the application's, or a library's such as a captured schema): data, by value, to the
      // depth bound (a field that is not data counts by its class).
      case p: Product =>
        out.token("product"); out.token(stable(p.getClass.getName)); out.int(p.productArity)
        p.productIterator.foreach(value(_, depth + 1))
      case o: AnyRef =>
        // Not data and not a function: what its class is and how it is built, never its state (a session, a logger, a
        // start time). The methods of it a function calls are followed from the function's own code.
        val internalName = met(o.getClass)
        out.token("object")
        if (isLibrary(internalName)) out.token(stable(internalName))
        else if (!backReference(o)) classCode(internalName, required = false, constructorsOnly = true)
    }

    /** A map or set: its entries' identities, sorted, so their order in memory does not count. */
    private def unordered(kind: String, entries: Seq[Any], depth: Int): Unit = {
      val saved = out
      val encoded = entries.map { e =>
        out = new Tokens
        value(e, depth + 1)
        sha256Hex(out.result)
      }.sorted
      out = saved
      out.token(kind); out.int(encoded.size); encoded.foreach(out.token)
    }

    // -- bytecode --------------------------------------------------------------------------------------------------

    /** A class's code: what it extends, its fields' declarations, and every method's code, in name order (or only its
      * constructors', `constructorsOnly`). */
    private def classCode(internalName: String, required: Boolean, constructorsOnly: Boolean = false): Unit = classNode(internalName) match {
      case None =>
        if (required) failed = true
        out.token("unread-class"); out.token(stable(internalName))
      case Some(node) =>
        out.token(stableOwner(node.superName, internalName))
        out.token(node.interfaces.asScala.map(stable).sorted.mkString(","))
        val declaredFields = node.fields.asScala.toList.filterNot(f => (f.access & org.apache.xbean.asm9.Opcodes.ACC_SYNTHETIC) != 0)
          .map(f => s"${f.name}:${normalizeDescriptor(f.desc, internalName)}:${f.access & org.apache.xbean.asm9.Opcodes.ACC_STATIC}").sorted
        out.token(declaredFields.mkString(","))
        val methods = node.methods.asScala.toList.filter(m => !constructorsOnly || m.name == "<init>")
          .sortBy(m => (if (isAnonymous(m.name)) "" else m.name, normalizeDescriptor(m.desc, internalName)))
        out.int(methods.size)
        methods.foreach(m => method(internalName, m.name, m.desc, required, internalName))
    }

    private def stableOwner(owner: String, self: String): String =
      if (owner == null) "" else if (owner == self) "<self>" else stable(owner)

    /** A descriptor with the class compiled into written `<self>` (a lambda's `$outer` parameter names it). */
    private def normalizeDescriptor(desc: String, self: String): String =
      stable(desc.replace("L" + self + ";", "L<self>;"))

    /** A reference to one method's code, by its index: the code itself is written once per walk (`drain`). A method
      * of `self`'s class the compiler named by position is written without its name. Past `MaxMethods`, a method is
      * named only. */
    private def method(owner: String, name: String, desc: String, required: Boolean, self: String): Unit = {
      val key = (owner, name, desc)
      emitted.get(key) match {
        case Some(index) => out.token("method-ref"); out.int(index)
        case None if emitted.size >= MaxMethods =>
          out.token("budget"); out.token(signature(owner, name, desc, self))
        case None =>
          emitted(key) = emitted.size
          pending.enqueue((owner, name, desc, required, self))
          out.token("method-ref"); out.int(emitted(key))
      }
    }

    private def signature(owner: String, name: String, desc: String, self: String): String =
      s"${stableOwner(owner, self)}.${if (isAnonymous(name)) "<anon>" else name}${normalizeDescriptor(desc, self)}"

    /** The method `owner` declares, or inherits from its nearest superclass that declares it; with that class, and its
      * code (`None` for an abstract or native method). `None` when no class read declares it. */
    private def findMethod(owner: String, name: String, desc: String): Option[(String, Option[MethodNode])] = {
      var current = owner
      var depth = 0
      while (current != null && depth < 16) {
        val node = classNode(current)
        node.flatMap(_.methods.asScala.find(m => m.name == name && m.desc == desc)) match {
          case Some(m) => return Some((current, Option(m).filter(_.instructions.size > 0)))
          case None    => current = node.map(_.superName).orNull
        }
        depth += 1
      }
      None
    }

    private def instructions(m: MethodNode, self: String): Unit = {
      val labels = new java.util.IdentityHashMap[LabelNode, Integer]
      def label(l: LabelNode): String = {
        val existing = labels.get(l)
        if (existing != null) s"L$existing" else { labels.put(l, labels.size); s"L${labels.size - 1}" }
      }
      def owner(o: String) = stableOwner(o, self)
      def desc(d: String) = normalizeDescriptor(d, self)
      m.instructions.iterator.asScala.foreach {
        case l: LabelNode => out.token(label(l))
        case _: LineNumberNode | _: FrameNode => ()
        case i: InsnNode => out.int(i.getOpcode)
        case i: IntInsnNode => out.int(i.getOpcode); out.int(i.operand)
        case i: VarInsnNode => out.int(i.getOpcode); out.int(i.`var`)
        case i: TypeInsnNode => out.int(i.getOpcode); out.token(owner(i.desc))
        case i: FieldInsnNode => out.int(i.getOpcode); out.token(owner(i.owner)); out.token(i.name); out.token(desc(i.desc))
        case i: MethodInsnNode =>
          out.int(i.getOpcode)
          call(i.owner, i.name, i.desc, self)
        case i: InvokeDynamicInsnNode =>
          out.int(i.getOpcode); out.token(i.name); out.token(desc(i.desc))
          handle(i.bsm, self)
          i.bsmArgs.foreach(constant(_, self))
        case i: JumpInsnNode => out.int(i.getOpcode); out.token(label(i.label))
        case i: LdcInsnNode => out.int(i.getOpcode); constant(i.cst, self)
        case i: IincInsnNode => out.int(i.getOpcode); out.int(i.`var`); out.int(i.incr)
        case i: TableSwitchInsnNode =>
          out.int(i.getOpcode); out.int(i.min); out.int(i.max); out.token(label(i.dflt)); i.labels.asScala.foreach(l => out.token(label(l)))
        case i: LookupSwitchInsnNode =>
          out.int(i.getOpcode); out.token(label(i.dflt))
          i.keys.asScala.zip(i.labels.asScala).foreach { case (k, l) => out.int(k.intValue); out.token(label(l)) }
        case i: MultiANewArrayInsnNode => out.int(i.getOpcode); out.token(desc(i.desc)); out.int(i.dims)
        case other => out.token(other.getClass.getSimpleName); out.int(other.getOpcode)
      }
      m.tryCatchBlocks.asScala.foreach { t =>
        out.token("try"); out.token(label(t.start)); out.token(label(t.end)); out.token(label(t.handler))
        out.token(Option(t.`type`).map(owner).getOrElse("finally"))
      }
    }

    /** A call: into the application's code, followed (its code is part of the identity); into a library, its name. */
    private def call(owner: String, name: String, desc: String, self: String): Unit =
      if (isLibrary(owner)) out.token(signature(owner, name, desc, self))
      else {
        out.token(if (owner == self) "<self>" else stable(owner))
        method(owner, name, desc, required = false, self = if (owner == self) self else owner)
      }

    private def handle(h: Handle, self: String): Unit = {
      out.int(h.getTag)
      if (isLibrary(h.getOwner)) out.token(signature(h.getOwner, h.getName, h.getDesc, self))
      else {
        out.token(if (h.getOwner == self) "<self>" else stable(h.getOwner))
        method(h.getOwner, h.getName, h.getDesc, required = false, self = if (h.getOwner == self) self else h.getOwner)
      }
    }

    private def constant(c: Any, self: String): Unit = c match {
      case h: Handle => out.token("handle"); handle(h, self)
      case t: Type   => out.token("type"); out.token(normalizeDescriptor(t.getDescriptor, self))
      case s: String => out.token("string"); out.token(s)
      case null      => out.token("null")
      case other     => out.token(other.getClass.getSimpleName); out.token(other.toString)
    }
  }
}
