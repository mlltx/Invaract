// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.fingerprint.{TransformationFingerprint, TransformationFingerprinter}
import com.invaract.ir
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.IntegerType
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** A case class captured by a function: data, so its values count. */
final case class CodeIdentityRates(rate: Double)

/** A function object with a field it carries and a cache it does not (transient). */
final class CodeIdentityTransient(k: Int) extends UDF1[Int, Int] {
  @transient var cache: Int = 0
  override def call(x: Int): Int = x * k
}

/** Stands for Spark's Hive UDF expressions (`HiveSimpleUDF`, `HiveGenericUDF`), which name their class through a
  * function wrapper; `CodeIdentity` reads both reflectively. */
final case class CodeIdentityHiveWrapper(functionClassName: String)
final case class HiveTestUdf(funcWrapper: CodeIdentityHiveWrapper) extends org.apache.spark.sql.catalyst.expressions.LeafExpression
    with org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback {
  override def nullable: Boolean = true
  override def dataType: org.apache.spark.sql.types.DataType = org.apache.spark.sql.types.IntegerType
  override def eval(input: org.apache.spark.sql.catalyst.InternalRow): Any = null
}

/** An object captured by a function that is not data: its class's code counts, never its state. */
final class CodeIdentityHolder(var n: Int) extends Serializable { def get: Int = n }

/** A function object whose own `writeReplace` has a side effect: reading an identity must never run it. */
final class CodeIdentitySneaky extends (Int => Int) with Serializable {
  override def apply(x: Int): Int = x + 1
  private def writeReplace(): AnyRef = { CodeIdentitySneaky.calls += 1; this }
}
object CodeIdentitySneaky { @volatile var calls = 0 }

/** The identity of a function's code (`CodeIdentity`, docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 18): the same for
  * the same code however it got there, another when what it does changed - on real Scala functions, Spark's own
  * wrappers and real jobs, and on classes written with ASM for what source cannot give a test. */
class CodeIdentitySpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[1]").appName("CodeIdentitySpec")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()

  private def id(f: AnyRef): String = CodeIdentity.ofJvmFunction(f).getOrElse(fail(s"no identity for $f"))

  // --- Scala functions ------------------------------------------------------------------------------------------------

  test("the same source written twice, compiled into two methods on other lines, is the same code; another body is not") {
    val a = (x: Int) => x * 2
    val b = (x: Int) => x * 2
    val c = (x: Int) => x * 3
    assert(id(a).startsWith("jvm:") && id(a).length == 4 + 64)
    assert(id(a) == id(b))
    assert(id(a) != id(c))
    assert(id(a) == id(a), "deterministic")
  }

  private def times(k: Int): Int => Int = (x: Int) => x * k
  private def scaled(rates: CodeIdentityRates): Int => Double = (x: Int) => x * rates.rate
  private def holding(h: CodeIdentityHolder): Int => Int = (x: Int) => x + h.get
  private def capturing(v: Any): Int => Int = (x: Int) => if (v == null) x else x + 1

  test("a captured number counts by value") {
    assert(id(times(3)) == id(times(3)))
    assert(id(times(3)) != id(times(4)))
  }

  test("captured data counts by value: strings, options, sequences, tuples, case classes, arrays, boxed values") {
    def same(a: Any, b: Any) = assert(id(capturing(a)) == id(capturing(b)), s"$a vs $b")
    def differ(a: Any, b: Any) = assert(id(capturing(a)) != id(capturing(b)), s"$a vs $b")
    same("eur", "eur"); differ("eur", "usd")
    same(Some(1), Some(1)); differ(Some(1), Some(2)); differ(Some(1), None); same(None, None)
    same(Seq(1, 2), Seq(1, 2)); differ(Seq(1, 2), Seq(2, 1))
    same((1, "a"), (1, "a")); differ((1, "a"), (1, "b"))
    same(Array(1, 2), Array(1, 2)); differ(Array(1, 2), Array(1, 3)); differ(Array(1, 2), Array(1L, 2L))
    differ(true, false); differ('a', 'b'); differ(1, 1L); differ(1.5, 2.5); same(BigDecimal("1.20"), BigDecimal("1.20"))
    differ(classOf[String], classOf[Integer]); differ(java.util.concurrent.TimeUnit.SECONDS, java.util.concurrent.TimeUnit.DAYS)
    same(java.util.Arrays.asList(1, 2), java.util.Arrays.asList(1, 2)); differ(java.util.Arrays.asList(1, 2), java.util.Arrays.asList(1, 3))
    differ(null, "x"); differ((), null)
    assert(id(scaled(CodeIdentityRates(1.2))) == id(scaled(CodeIdentityRates(1.2))))
    assert(id(scaled(CodeIdentityRates(1.2))) != id(scaled(CodeIdentityRates(1.3))))
  }

  test("a captured map or set counts by its entries, whatever order they were put in") {
    val m1 = scala.collection.mutable.LinkedHashMap("a" -> 1, "b" -> 2)
    val m2 = scala.collection.mutable.LinkedHashMap("b" -> 2, "a" -> 1)
    assert(id(capturing(m1)) == id(capturing(m2)))
    assert(id(capturing(m1)) != id(capturing(scala.collection.mutable.LinkedHashMap("a" -> 1, "b" -> 3))))
    val j1 = new java.util.LinkedHashMap[String, Int](); j1.put("a", 1); j1.put("b", 2)
    val j2 = new java.util.LinkedHashMap[String, Int](); j2.put("b", 2); j2.put("a", 1)
    assert(id(capturing(j1)) == id(capturing(j2)))
    assert(id(capturing(j1)) == id(capturing(m1)), "a Java map and a Scala one with the same entries are the same data")
    assert(id(capturing(Set(1, 2, 3))) == id(capturing(Set(3, 2, 1))))
    assert(id(capturing(Set(1, 2))) != id(capturing(Set(1, 3))))
    val js1 = new java.util.LinkedHashSet[Int](); js1.add(1); js1.add(2)
    val js2 = new java.util.LinkedHashSet[Int](); js2.add(2); js2.add(1)
    assert(id(capturing(js1)) == id(capturing(js2)))
  }

  test("a captured object that is not data counts by its class's code, never its state") {
    assert(id(holding(new CodeIdentityHolder(1))) == id(holding(new CodeIdentityHolder(2))), "state is not code")
    assert(id(capturing(new java.util.Random(1))) == id(capturing(new java.util.Random(2))), "a library object counts by its name")
    assert(id(capturing(new java.util.Random(1))) != id(capturing(new Object)), "another library class")
    assert(id(capturing(new CodeIdentityHolder(1))) != id(capturing(new java.util.Random(1))))
  }

  test("a function that captures another counts it by its code") {
    val inc = (x: Int) => x + 1
    val dec = (x: Int) => x - 1
    def after(g: Int => Int): Int => Int = (x: Int) => g(x) * 2
    assert(id(after(inc)) == id(after((x: Int) => x + 1)))
    assert(id(after(inc)) != id(after(dec)))
    assert(id(inc.andThen(dec)) != id(dec.andThen(inc)), "Scala's own wrapper is transparent: the order of what it wraps counts")
  }

  test("data counts by value, shared or not; a value that contains itself ends at the depth bound") {
    val shared = Seq(1, 2)
    assert(id(capturing((shared, shared))) == id(capturing((Seq(1, 2), Seq(1, 2)))))
    val selfRef = new java.util.ArrayList[Any](); selfRef.add(selfRef)
    assert(CodeIdentity.ofJvmFunction(capturing(selfRef)).isDefined)
    val inc = (x: Int) => x + 1
    assert(id(capturing((inc, inc))) == id(capturing((inc, inc))), "a function seen twice is a reference the second time")
    assert(id(capturing((inc, inc))) != id(capturing((inc, (x: Int) => x + 1))))
  }

  test("a function object that is not a lambda (a Java UDF1) counts by its class's code and fields") {
    val a = new UDF1[Int, Int] { override def call(x: Int): Int = x * 2 }
    val b = new UDF1[Int, Int] { override def call(x: Int): Int = x * 2 }
    val c = new UDF1[Int, Int] { override def call(x: Int): Int = x * 3 }
    assert(id(a) == id(b), "two anonymous classes with the same body")
    assert(id(a) != id(c))
    class Scaler(k: Int) extends UDF1[Int, Int] { override def call(x: Int): Int = x * k }
    assert(id(new Scaler(2)) == id(new Scaler(2)))
    assert(id(new Scaler(2)) != id(new Scaler(3)), "its field, captured data")
  }

  test("a library's function object counts by its name; null has no identity") {
    val conforms: AnyRef = implicitly[Int =:= Int]
    assert(id(conforms) == id(implicitly[String =:= String]))
    assert(id(conforms) != id((x: Int) => x))
    assert(CodeIdentity.ofJvmFunction(null).isEmpty)
  }

  test("the depth a captured value is read to is bounded, the same way each time") {
    def nest(n: Int): Any = if (n == 0) 1 else Seq(nest(n - 1))
    def nestWith(n: Int, leaf: Int): Any = if (n == 0) leaf else Seq(nestWith(n - 1, leaf))
    assert(id(capturing(nest(20))) == id(capturing(nest(20))))
    assert(id(capturing(nestWith(3, 1))) != id(capturing(nestWith(3, 2))), "within the bound a value counts")
    assert(id(capturing(nestWith(20, 1))) == id(capturing(nestWith(20, 2))), "past it, only its kind does")
  }

  // --- generated classes ----------------------------------------------------------------------------------------------

  import GeneratedBytecode._

  private def classId(loader: ClassLoader, name: String) = CodeIdentity.ofClass(name, loader)

  test("an edit inside a helper the function calls moves its identity; a moved line does not") {
    def loader(factor: Int, line: Int) = new Serving(Map("gen/Udf" -> caller("gen/Udf", "gen/Helper"), "gen/Helper" -> helper("gen/Helper", factor, line)))
    val two = classId(loader(2, 10), "gen/Udf")
    assert(two.isDefined)
    assert(two == classId(loader(2, 99), "gen/Udf"), "line numbers are debug information")
    assert(two != classId(loader(3, 10), "gen/Udf"), "the helper's body changed")
  }

  test("a library call counts by its name, not its code") {
    val abs = new Serving(Map("gen/Udf" -> caller("gen/Udf", "gen/Helper", "abs"), "gen/Helper" -> helper("gen/Helper", 2)))
    val neg = new Serving(Map("gen/Udf" -> caller("gen/Udf", "gen/Helper", "negateExact"), "gen/Helper" -> helper("gen/Helper", 2)))
    assert(classId(abs, "gen/Udf") != classId(neg, "gen/Udf"))
  }

  test("a helper whose code cannot be read is named only; the function's own class must be readable") {
    val noHelper = new Serving(Map("gen/Udf" -> caller("gen/Udf", "gen/Helper")))
    assert(classId(noHelper, "gen/Udf").isDefined, "a called class that cannot be read is named")
    assert(classId(noHelper, "gen/Udf") != classId(new Serving(Map("gen/Udf" -> caller("gen/Udf", "gen/Helper"), "gen/Helper" -> helper("gen/Helper", 2))), "gen/Udf"))
    assert(classId(new Serving(Map.empty), "gen/Udf").isEmpty, "the function itself cannot be read: no identity")
  }

  test("a call to an inherited method follows the superclass that declares it; an abstract one has no code to follow") {
    def loader(add: Int, abstractF: Boolean = false) = new Serving(Map("gen/Child" -> subclass("gen/Child", "gen/Base"), "gen/Base" -> GeneratedBytecode.base("gen/Base", add, abstractF)))
    assert(classId(loader(1), "gen/Child").isDefined)
    assert(classId(loader(1), "gen/Child") == classId(loader(1), "gen/Child"))
    assert(classId(loader(1), "gen/Child") != classId(loader(2), "gen/Child"), "the inherited method's body")
    assert(classId(loader(1, abstractF = true), "gen/Child").isDefined)
    assert(classId(loader(1, abstractF = true), "gen/Child") != classId(loader(1), "gen/Child"))
  }

  test("a REPL's or notebook's line class counts without its cell number") {
    def loader(line: Int, factor: Int) = {
      val h = "$line" + line + "/$read$Helper"
      new Serving(Map("$line" + line + "/$read$Udf" -> caller("$line" + line + "/$read$Udf", h), h -> helper(h, factor)))
    }
    assert(classId(loader(14, 2), "$line14/$read$Udf") == classId(loader(15, 2), "$line15/$read$Udf"))
    assert(classId(loader(14, 2), "$line14/$read$Udf") != classId(loader(15, 3), "$line15/$read$Udf"))
  }

  test("a method that calls itself is followed once; every kind of instruction counts") {
    val a = classId(new Serving(Map("gen/R" -> recursive("gen/R", "a"))), "gen/R")
    assert(a.isDefined)
    assert(a == classId(new Serving(Map("gen/R" -> recursive("gen/R", "a"))), "gen/R"))
    assert(a != classId(new Serving(Map("gen/R" -> recursive("gen/R", "b"))), "gen/R"), "a constant")
  }

  test("calls are followed to MaxMethods methods: an edit past it does not count, one before it does") {
    val count = CodeIdentity.MaxMethods + 50
    def loader(edited: Int = -1, value: Int = 0) = new Serving(Map("gen/Chain" -> chain("gen/Chain", count, edited, value)))
    // a class's methods are read in name order: the first MaxMethods of them count
    val byName = (0 until count).sortBy(i => s"m$i")
    val base = classId(loader(), "gen/Chain")
    assert(base.isDefined)
    assert(base == classId(loader(byName.last, 1000), "gen/Chain"), "a method past the bound")
    assert(base == classId(loader(byName(CodeIdentity.MaxMethods), 1000), "gen/Chain"), "the first method past the bound")
    assert(base != classId(loader(byName(CodeIdentity.MaxMethods - 1), 1000), "gen/Chain"), "the last method within it")
    assert(base != classId(loader(byName.head, 1000), "gen/Chain"), "the first")
  }

  test("a method the compiler named by position counts without its name; any other method's name counts") {
    def loader(method: String) = new Serving(Map("gen/Udf" -> caller("gen/Udf", "gen/Helper", method = method), "gen/Helper" -> helper("gen/Helper", 2, method = method)))
    assert(classId(loader("lambda$main$0"), "gen/Udf") == classId(loader("lambda$run$3"), "gen/Udf"), "javac's lambda$")
    assert(classId(loader("$anonfun$new$2"), "gen/Udf") == classId(loader("$anonfun$apply$9"), "gen/Udf"), "scalac's $anonfun$")
    assert(classId(loader("double"), "gen/Udf") != classId(loader("twice"), "gen/Udf"), "a name someone chose")
  }

  test("a field the class declares counts, even unused") {
    def loader(field: Boolean) = new Serving(Map("gen/Helper" -> helper("gen/Helper", 2, field = field)))
    assert(classId(loader(field = false), "gen/Helper") != classId(loader(field = true), "gen/Helper"))
  }

  test("a transient field is not data the function carries, a static one is not its state: neither counts") {
    val a = new CodeIdentityTransient(2); a.cache = 1
    val b = new CodeIdentityTransient(2); b.cache = 99
    assert(id(a) == id(b))
    assert(id(a) != id(new CodeIdentityTransient(3)))
  }

  test("a captured library case class (a schema) counts by value") {
    import org.apache.spark.sql.types._
    assert(id(capturing(StructType(Seq(StructField("a", IntegerType))))) == id(capturing(StructType(Seq(StructField("a", IntegerType))))))
    assert(id(capturing(StructField("a", IntegerType))) != id(capturing(StructField("b", IntegerType))))
  }

  // The real lambdas pinned here are this spec's own: their identities follow the Scala compiler the build pins, so a
  // compiler upgrade that compiles them differently moves them (as section 18 says it can move any function's).
  test("the identities of generated classes and of this spec's own functions are the pinned ones: how a function is read is part of the fingerprint's rules") {
    val inc = (x: Int) => x + 1
    val dec = (x: Int) => x - 1
    val holder = new CodeIdentityHolder(1)
    val actual = Map(
      "caller" -> classId(new Serving(Map("gen/Udf" -> caller("gen/Udf", "gen/Helper"), "gen/Helper" -> helper("gen/Helper", 2))), "gen/Udf"),
      "recursive" -> classId(new Serving(Map("gen/R" -> recursive("gen/R", "a"))), "gen/R"),
      "inherited" -> classId(new Serving(Map("gen/Child" -> subclass("gen/Child", "gen/Base"), "gen/Base" -> GeneratedBytecode.base("gen/Base", 1))), "gen/Child"),
      "inherited-abstract" -> classId(new Serving(Map("gen/Child" -> subclass("gen/Child", "gen/Base"),
        "gen/Base" -> GeneratedBytecode.base("gen/Base", 1, abstractF = true))), "gen/Child"),
      "method-order" -> classId(new Serving(Map("gen/Two" -> twoMethods("gen/Two"))), "gen/Two"),
      "wrapper" -> CodeIdentity.ofJvmFunction(inc.andThen(dec)),
      "library-object" -> CodeIdentity.ofJvmFunction(implicitly[Int =:= Int]),
      "nested-lambda" -> CodeIdentity.ofJvmFunction((xs: Seq[Int]) => xs.map(_ + 1)),
      "seen-twice" -> CodeIdentity.ofJvmFunction(capturing((inc, inc))),
      "options" -> CodeIdentity.ofJvmFunction(capturing((None, Some(1)))),
      "objects" -> CodeIdentity.ofJvmFunction(capturing((holder, holder, new java.util.Random(1))))
    ).map { case (k, v) => k -> v.getOrElse("none") }
    assert(actual == Map(
      "caller" -> "jvm:bd72406ca1bcd6ffa853d835a66de7c88b0f1ec2353f3bc0b8798de304cefab4",
      "recursive" -> "jvm:3a4cbe66226f2085c209359cf7ff594c57b0f4e849a6b5722b99652f494a9e47",
      "inherited" -> "jvm:954a2be1b2b62c3a0740e78a35e94837033e6a639dc8c47eea6d2adb3b54141f",
      "inherited-abstract" -> "jvm:1b8b61d81b5cc8dfe8c15c6b116b7b60499504f699f35f5a4dd2b2b74f9a4ce9",
      "method-order" -> "jvm:5b49472516f0d2f52178e610c018919d6f75bbededef40723a6d9eb217f64efe",
      "wrapper" -> "jvm:f225f17989580e4dfc6abe0544dcaa6826ccc36025a6cffe122996608705f58d",
      "library-object" -> "jvm:6aa2260bdda2bed5328f4e06514fbf98e448db7643fcf6824ae0fd397ba77f30",
      "nested-lambda" -> "jvm:394cf37d3bea5874df8e3d95f885b7e77df1f3e3e9e2bd586b48f5fdda533678",
      "seen-twice" -> "jvm:8cabc6f606200e1e80de381c0fdcbf1092842b706fd67227c611e5b8e890f27e",
      "options" -> "jvm:2d617de4ad7726b6bc3a30334aad5eaff224bdbaa6ccf646b6cf6df6f803c88f",
      "objects" -> "jvm:d58cb1ae4ac9d7e2ff09fb6c0efad8be15a7cfb8039e223e8f90e0eed2b16d3e"),
      "how a function is read changed: bump FingerprintHasher.CurrentVersion and pin " + actual)
  }

  test("a Hive UDF counts by its class, named by its function wrapper; an unknown class has no identity") {
    assert(CodeIdentity.ofUdf(HiveTestUdf(CodeIdentityHiveWrapper("com.invaract.sparkadapter.CodeIdentityHolder"))).exists(_.startsWith("jvm:")))
    assert(CodeIdentity.ofUdf(HiveTestUdf(CodeIdentityHiveWrapper("com.invaract.sparkadapter.CodeIdentityHolder"))) !=
      CodeIdentity.ofUdf(HiveTestUdf(CodeIdentityHiveWrapper("com.invaract.sparkadapter.CodeIdentityTransient"))))
    assert(CodeIdentity.ofUdf(HiveTestUdf(CodeIdentityHiveWrapper("com.acme.NoSuchUdf"))).isEmpty)
    assert(CodeIdentity.ofClass("com/invaract/sparkadapter/CodeIdentityHolder", null).isDefined, "no loader: the system's")
  }

  test("a function whose own code cannot be read has no identity: a lambda that is not serializable") {
    val notSerializable: java.util.function.IntUnaryOperator = (x: Int) => x + 1
    assert(CodeIdentity.ofJvmFunction(notSerializable).isEmpty)
    assert(CodeIdentity.ofJvmFunction(capturing(notSerializable)).isEmpty, "captured, it is a function whose code is unknown")
  }

  test("a captured Java function object counts by its code, not as a mere object") {
    val twice = new UDF1[Int, Int] { override def call(x: Int): Int = x * 2 }
    val thrice = new UDF1[Int, Int] { override def call(x: Int): Int = x * 3 }
    assert(id(capturing(twice)) != id(capturing(thrice)))
  }

  test("a captured value's containers are read to depth six; a number counts at any depth it is reached") {
    def nestWith(n: Int, leaf: Int): Any = if (n == 0) leaf else Seq(nestWith(n - 1, leaf))
    assert(id(capturing(nestWith(6, 1))) != id(capturing(nestWith(6, 2))), "six sequences deep, the number is reached")
    assert(id(capturing(nestWith(7, 1))) == id(capturing(nestWith(7, 2))), "the seventh sequence is past the bound")
  }

  test("a captured object no loader serves the code of still counts, by its name; only its constructors count") {
    def instance(value: Int, served: Boolean) =
      new Serving(Map("gen/Plain" -> plain("gen/Plain", value)), served).loadClass("gen.Plain").getConstructor().newInstance().asInstanceOf[AnyRef]
    assert(CodeIdentity.ofJvmFunction(capturing(instance(1, served = false))).isDefined)
    assert(id(capturing(instance(1, served = true))) == id(capturing(instance(2, served = true))), "a method that is not a constructor")
    assert(id(capturing(instance(1, served = true))) != id(capturing(instance(1, served = false))), "read, or named")
  }

  test("a library's own code is never read, even when a loader serves it") {
    def loader(factor: Int) = new Serving(Map("gen/Udf" -> caller("gen/Udf", "kotlin/Helper"), "kotlin/Helper" -> helper("kotlin/Helper", factor)))
    assert(classId(loader(2), "gen/Udf") == classId(loader(3), "gen/Udf"))
    assert(CodeIdentity.ofClass("java/lang/Object", null).isDefined, "a class with no superclass")
  }

  test("which classes are a library's") {
    Seq("java/lang/Math", "scala/Predef$", "org/apache/spark/sql/Dataset", "[I", "org/apache/hadoop/fs/Path").foreach(n => assert(CodeIdentity.isLibrary(n), n))
    Seq("com/acme/Job", "gen/Udf", "$line14/$read", "com/invaract/plugin/InvaractPlugin").foreach(n => assert(!CodeIdentity.isLibrary(n), n))
  }

  // --- in real jobs ---------------------------------------------------------------------------------------------------

  private def base(s: SparkSession = spark): DataFrame = {
    import s.implicits._
    Seq((1, "a"), (2, "b")).toDF("qty", "name")
  }

  private def ints: Dataset[Int] = {
    val s = spark
    import s.implicits._
    Seq(1, 2, 3).toDS()
  }

  private def fp(df: Dataset[_]): TransformationFingerprint =
    TransformationFingerprinter.fingerprint(SparkPlanAdapter.translate(df.queryExecution.analyzed, Nil, codeIdentities = true).plan)

  private def udfs(df: Dataset[_], codeIdentities: Boolean): List[ir.UDF] = {
    def walk(e: ir.Expr): List[ir.UDF] = e match {
      case u: ir.UDF => u :: u.args.flatMap(walk)
      case other     => other.asInstanceOf[Product].productIterator.toList.flatMap {
        case x: ir.Expr => walk(x); case xs: List[_] => xs.collect { case x: ir.Expr => x }.flatMap(walk); case _ => Nil
      }
    }
    def plan(p: ir.Plan): List[ir.UDF] = (p match {
      case ir.Project(_, cols)     => cols.flatMap(c => walk(c.expr))
      case ir.Filter(_, cond)      => walk(cond)
      case ir.Aggregate(_, g, a)   => g.flatMap(walk) ++ a.flatMap(c => walk(c.expr))
      case _                       => Nil
    }) ++ p.children.flatMap(plan)
    plan(SparkPlanAdapter.translate(df.queryExecution.analyzed, Nil, codeIdentities).plan)
  }

  test("a Scala UDF carries its code's identity only when asked for (when a fingerprint is computed)") {
    val f = udf((x: Int) => x * 2)
    val job = base().select(f(col("qty")).as("v"))
    assert(udfs(job, codeIdentities = false).map(_.code) == List(None))
    val coded = udfs(job, codeIdentities = true)
    assert(coded.size == 1 && coded.head.code.exists(_.startsWith("jvm:")))
    assert(SparkPlanAdapter.translate(job.queryExecution.analyzed).plan == SparkPlanAdapter.translate(job.queryExecution.analyzed, Nil, codeIdentities = false).plan)
  }

  test("a UDF's body edited, nothing else: code moves, logic and every other fingerprint stay") {
    val a = fp(base().select(udf((x: Int) => x * 2).apply(col("qty")).as("v"), col("name")))
    val b = fp(base().select(udf((x: Int) => x * 3).apply(col("qty")).as("v"), col("name")))
    val c = fp(base().select(udf((x: Int) => x * 2).apply(col("qty")).as("v"), col("name")))
    assert(a.logic == b.logic && a.overall == b.overall && a.outputs("v").combined == b.outputs("v").combined)
    assert(a.code.get.fingerprint != b.code.get.fingerprint)
    assert(a.outputs("v").code != b.outputs("v").code)
    assert(a.outputs("name").code == b.outputs("name").code)
    assert(a.code == c.code, "the same body written again")
    assert(a.code.get.unidentified.isEmpty && a.code.get.functions.size == 1)
  }

  test("the same UDF in another session is the same code") {
    val other = spark.newSession()
    val f = udf((x: Int) => x + 7)
    assert(fp(base().select(f(col("qty")).as("v"))).code == fp(base(other).select(f(col("qty")).as("v"))).code)
  }

  test("a Java UDF registered through spark.udf: Spark's wrapper is transparent, what it wraps counts") {
    spark.udf.register("twice", new UDF1[Int, Int] { override def call(x: Int): Int = x * 2 }, IntegerType)
    val a = fp(base().selectExpr("twice(qty) as v"))
    spark.udf.register("twice", new UDF1[Int, Int] { override def call(x: Int): Int = x * 2 }, IntegerType)
    val b = fp(base().selectExpr("twice(qty) as v"))
    spark.udf.register("twice", new UDF1[Int, Int] { override def call(x: Int): Int = x * 3 }, IntegerType)
    val c = fp(base().selectExpr("twice(qty) as v"))
    assert(a.code == b.code)
    assert(a.code != c.code && a.logic == c.logic)
    assert(a.code.get.functions.exists(_.startsWith("twice (ScalaUDF) jvm:")), a.code.get.functions)
  }

  test("typed Dataset operations: map, filter, flatMap, mapPartitions, mapGroups each carry their function's code") {
    val s = spark
    import s.implicits._
    def pair(x: => Dataset[_], y: => Dataset[_], label: String): Unit = {
      val (fx, fy) = (fp(x), fp(y))
      assert(fx.logic == fy.logic, s"$label: logic")
      assert(fx.code != fy.code, s"$label: code")
      assert(fp(x).code == fx.code, s"$label: the same again")
      assert(fx.code.get.unidentified.isEmpty, s"$label: ${fx.code.get.unidentified}")
    }
    pair(ints.map(_ + 1), ints.map(_ + 2), "map")
    pair(ints.filter(_ > 1), ints.filter(_ > 2), "filter")
    pair(ints.flatMap(x => Seq(x)), ints.flatMap(x => Seq(x, x)), "flatMap")
    pair(ints.mapPartitions(_.map(_ + 1)), ints.mapPartitions(_.map(_ + 2)), "mapPartitions")
    pair(ints.groupByKey(_ % 2).mapGroups((k, vs) => k + vs.size), ints.groupByKey(_ % 2).mapGroups((k, vs) => k * vs.size), "mapGroups")
    pair(ints.groupByKey(_ % 2).mapGroups((k, vs) => k + vs.size), ints.groupByKey(_ % 3).mapGroups((k, vs) => k + vs.size), "the grouping key's function")
    val functions = fp(ints.map(_ + 1)).code.get.functions
    assert(functions.exists(_.startsWith("<anonymous> (MapElements) jvm:")), functions)
    assert(functions.contains("<anonymous> (DeserializeToObject) spark:DeserializeToObject"), functions)
    assert(functions.contains("<anonymous> (SerializeFromObject) spark:SerializeFromObject"), functions)
  }

  test("a job with no function at all: code is logic") {
    val f = fp(base().select((col("qty") * 2).as("v")))
    assert(f.code.get.fingerprint == f.logic.get && f.code.get.functions.isEmpty && f.code.get.unidentified.isEmpty)
  }

  test("ofUdf: an expression that is not a UDF has no identity") {
    assert(CodeIdentity.ofUdf(org.apache.spark.sql.catalyst.expressions.Literal(1)).isEmpty)
  }

  // -- bounds: reading an identity runs inside the job's check, which it must never fail or hold up --------------

  test("a chain of composed functions deeper than MaxNesting is unidentified, not a stack overflow; a shallow one is identified") {
    def composed(n: Int): Int => Int = (1 to n).foldLeft((x: Int) => x)((g, i) => g.andThen(_ + i))
    assert(CodeIdentity.ofJvmFunction(composed(10)).isDefined)
    assert(CodeIdentity.ofJvmFunction(composed(5000)).isEmpty)
    assert(CodeIdentity.ofJvmFunction(composed(5000)).isEmpty, "the same each time")
  }

  test("a function capturing more than MaxValues values is unidentified, without walking them; one within it is identified") {
    val small = Array.tabulate(1000)(identity)
    val large = Array.tabulate(CodeIdentity.MaxValues + 1)(identity)
    assert(CodeIdentity.ofJvmFunction((i: Int) => small(i % 10)).isDefined)
    assert(CodeIdentity.ofJvmFunction((i: Int) => large(i % 10)).isEmpty)
    val bigMap = (0 to CodeIdentity.MaxValues).map(i => i -> i).toMap
    assert(CodeIdentity.ofJvmFunction((i: Int) => bigMap(i)).isEmpty)
    val bigList = new java.util.ArrayList[Integer](java.util.Collections.nCopies(CodeIdentity.MaxValues + 1, Integer.valueOf(1)))
    assert(CodeIdentity.ofJvmFunction((i: Int) => bigList.get(i)).isEmpty)
    val bigSet = (0 to CodeIdentity.MaxValues).toSet
    assert(CodeIdentity.ofJvmFunction((i: Int) => bigSet(i)).isEmpty)
    val bigSeq = Vector.tabulate(CodeIdentity.MaxValues + 1)(identity)
    assert(CodeIdentity.ofJvmFunction((i: Int) => bigSeq(i)).isEmpty)
    val bigJavaMap = new java.util.HashMap[Integer, Integer]()
    (0 to CodeIdentity.MaxValues).foreach(i => bigJavaMap.put(i, i))
    assert(CodeIdentity.ofJvmFunction((i: Int) => bigJavaMap.get(i)).isEmpty)
    val bigJavaSet = new java.util.HashSet[Integer](bigJavaMap.keySet)
    assert(CodeIdentity.ofJvmFunction((i: Int) => bigJavaSet.contains(i)).isEmpty)
  }

  test("values are counted across the whole function: many small captures add up to the bound") {
    val half = Array.tabulate(CodeIdentity.MaxValues / 2 + 1)(identity)
    val other = Array.tabulate(CodeIdentity.MaxValues / 2 + 1)(identity)
    assert(CodeIdentity.ofJvmFunction((i: Int) => half(i)).isDefined)
    assert(CodeIdentity.ofJvmFunction((i: Int) => half(i) + other(i)).isEmpty)
  }

  test("a captured lazy sequence that may be infinite is never forced: the function is unidentified, at once") {
    val naturals = Stream.from(1)
    val started = System.nanoTime()
    assert(CodeIdentity.ofJvmFunction((i: Int) => naturals(i)).isEmpty)
    assert((System.nanoTime() - started) / 1e9 < 5)
    val forced = Stream(1, 2, 3).force
    assert(CodeIdentity.ofJvmFunction((i: Int) => forced(i)).isDefined, "a stream read to its end has a size")
  }

  test("a function object's own writeReplace is never run: only a lambda the compiler generated is asked for one") {
    CodeIdentitySneaky.calls = 0
    assert(CodeIdentity.ofJvmFunction(new CodeIdentitySneaky).isDefined)
    assert(CodeIdentitySneaky.calls == 0)
  }

  test("composed functions past MaxNesting are unidentified by the bound itself, well before a stack overflow would") {
    def composed(n: Int): Int => Int = (1 to n).foldLeft((x: Int) => x)((g, i) => g.andThen(_ + i))
    assert(CodeIdentity.ofJvmFunction(composed(200)).isEmpty)
  }

  /** Collections that say they hold `Int.MaxValue` elements: walking one would take minutes or never end, so only the
    * size check before the walk (`fits`) can answer at once. */
  private object Huge {
    val seq: IndexedSeq[Int] = new IndexedSeq[Int] { def length: Int = Int.MaxValue; def apply(i: Int): Int = 1 }
    val set: Set[Int] = new scala.collection.immutable.Set[Int] {
      def contains(e: Int): Boolean = true
      def +(e: Int): Set[Int] = this
      def -(e: Int): Set[Int] = this
      def iterator: Iterator[Int] = Iterator.continually(1)
      override def size: Int = Int.MaxValue
    }
    val map: Map[Int, Int] = new scala.collection.immutable.Map[Int, Int] {
      def get(k: Int): Option[Int] = Some(1)
      def +[V1 >: Int](kv: (Int, V1)): Map[Int, V1] = this
      def -(k: Int): Map[Int, Int] = this
      def iterator: Iterator[(Int, Int)] = Iterator.continually((1, 1))
      override def size: Int = Int.MaxValue
    }
    private def endless[A](a: A): java.util.Iterator[A] = new java.util.Iterator[A] { def hasNext = true; def next(): A = a }
    val javaList: java.util.List[Integer] = new java.util.AbstractList[Integer] {
      def get(i: Int): Integer = 1
      def size: Int = Int.MaxValue
    }
    val javaSet: java.util.Set[Integer] = new java.util.AbstractSet[Integer] {
      def iterator: java.util.Iterator[Integer] = endless(Integer.valueOf(1))
      def size: Int = Int.MaxValue
    }
    val javaMap: java.util.Map[Integer, Integer] = new java.util.AbstractMap[Integer, Integer] {
      def entrySet: java.util.Set[java.util.Map.Entry[Integer, Integer]] = new java.util.AbstractSet[java.util.Map.Entry[Integer, Integer]] {
        def iterator = endless[java.util.Map.Entry[Integer, Integer]](new java.util.AbstractMap.SimpleEntry(1, 1))
        def size: Int = Int.MaxValue
      }
    }
  }

  test("a collection too large for MaxValues is unidentified from its size alone, never walked") {
    val (seq, set, map, javaList, javaSet, javaMap) = (Huge.seq, Huge.set, Huge.map, Huge.javaList, Huge.javaSet, Huge.javaMap)
    Seq[(String, AnyRef)](
      "seq" -> ((i: Int) => seq(i)), "set" -> ((i: Int) => set(i)), "map" -> ((i: Int) => map(i)),
      "java list" -> ((i: Int) => javaList.get(i)), "java set" -> ((i: Int) => javaSet.contains(i)),
      "java map" -> ((i: Int) => javaMap.get(i))
    ).foreach { case (kind, f) =>
      val started = System.nanoTime()
      assert(CodeIdentity.ofJvmFunction(f).isEmpty, kind)
      assert((System.nanoTime() - started) / 1e9 < 5, kind)
    }
  }

  test("values no size check sees - tuples of tuples - count one by one towards MaxValues") {
    def nest(depth: Int): Any = if (depth == 0) 1 else { val n = nest(depth - 1); (n, n, n, n, n, n, n, n, n, n) }
    val within = nest(4)  // 11,111 values
    val beyond = nest(5)  // 111,111 values
    assert(CodeIdentity.ofJvmFunction((i: Int) => within.hashCode + i).isDefined)
    assert(CodeIdentity.ofJvmFunction((i: Int) => beyond.hashCode + i).isEmpty)
  }
}
