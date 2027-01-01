// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.ir
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Expression, Like, Literal => CatalystLiteral}
import org.apache.spark.sql.catalyst.expressions.aggregate.First
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class ExpressionParametersSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[1]").appName("ExpressionParametersSpec").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()

  // --- the sweep ---------------------------------------------------------------------------------------------------

  test("every parameter of every function Spark registers, beside its child expressions, is kept or left out on purpose") {
    import scala.reflect.runtime.{universe => ru}
    val mirror = ru.runtimeMirror(getClass.getClassLoader)
    val expressionTypes = List(ru.typeOf[Expression], ru.typeOf[Seq[Expression]], ru.typeOf[Option[Expression]])
    val registry = spark.sessionState.functionRegistry
    val parameters = scala.collection.mutable.Map.empty[String, Set[String]].withDefaultValue(Set.empty)
    var swept = 0
    registry.listFunction().foreach { id =>
      registry.lookupFunction(id).map(_.getClassName).filter(_ != null).foreach { className =>
        scala.util.Try {
          val ctor = mirror.classSymbol(Class.forName(className)).primaryConstructor.asMethod
          ctor.paramLists.flatten.filterNot(p => expressionTypes.exists(p.typeSignature <:< _)).map(_.name.toString)
        }.foreach { names =>
          swept += 1
          names.foreach(n => parameters(n) += className.split('.').last)
        }
      }
    }
    assert(swept > 300, s"the sweep reached only $swept functions")
    if (SparkTestClasses.onSpark4) parameters("allowDecimalPrecisionLoss") += "NumericEvalContext" // inside evalContext, which the sweep does not enter
    val undecided = parameters.keySet -- ExpressionParameters.Included.keySet -- ExpressionParameters.Excluded.keySet
    assert(undecided.isEmpty, "parameters neither kept nor left out (add each to ExpressionParameters.Included or .Excluded, with why): " +
      undecided.toList.sorted.map(n => s"$n (${parameters(n).toList.sorted.mkString(", ")})").mkString("; "))
    // the lists decide each parameter once, and name only what Spark has
    assert((ExpressionParameters.Included.keySet intersect ExpressionParameters.Excluded.keySet).isEmpty)
    val stale = (ExpressionParameters.Included.keySet ++ ExpressionParameters.Excluded.keySet) -- parameters.keySet --
      (if (SparkTestClasses.onSpark4) Nil else ExpressionParameters.ExcludedOnSpark4.keySet)
    assert(stale.isEmpty, s"listed parameters no registered function has: $stale")
  }

  // --- reading and writing one ---------------------------------------------------------------------------------------

  test("of: the included parameters in constructor order, written name=value; none for one with only excluded ones") {
    val first = First(CatalystLiteral(1), ignoreNulls = true)
    assert(ExpressionParameters.of(first) == List("ignoreNulls=true"))
    assert(ExpressionParameters.of(First(CatalystLiteral(1), ignoreNulls = false)) == List("ignoreNulls=false"))
    assert(ExpressionParameters.of(Like(CatalystLiteral("a"), CatalystLiteral("a%"), '!')) == List("escapeChar=!"))
    assert(ExpressionParameters.of(CatalystLiteral(1)) == Nil, "a literal's value and type are its own, translated as such")
    val cast = org.apache.spark.sql.catalyst.expressions.Cast(CatalystLiteral(1), IntegerType, Some("UTC"))
    assert(ExpressionParameters.of(cast) == Nil, "a cast's type and time zone are not a function parameter")
    val timestamp = org.apache.spark.sql.catalyst.expressions.ParseToTimestamp(CatalystLiteral("x"), None, org.apache.spark.sql.types.TimestampNTZType)
    assert(ExpressionParameters.of(timestamp) == List("dataType=timestamp_ntz"), "another expression's type is its parameter")
  }

  test("parameterNames: a class's constructor parameters, in order") {
    assert(ExpressionParameters.parameterNames(classOf[First]).contains(List("child", "ignoreNulls")))
    assert(ExpressionParameters.parameterNames(classOf[Like]).contains(List("left", "right", "escapeChar")))
  }

  test("of: nothing when an expression's fields do not line up with its constructor's parameters") {
    assert(ExpressionParameters.of(ExpressionParametersSpec.Lined(CatalystLiteral(1), ignoreNulls = true)) == List("ignoreNulls=true"))
    assert(ExpressionParameters.of(ExpressionParametersSpec.Shrunk(CatalystLiteral(1), ignoreNulls = true)) == Nil)
  }

  test("render: a type by its SQL name, options sorted by key, an option's value or none") {
    assert(ExpressionParameters.render(new StructType().add("a", "int")) == "struct<a:int>")
    assert(ExpressionParameters.render(Map("b" -> "2", "a" -> "1")) == "{a:1,b:2}")
    assert(ExpressionParameters.render(Map.empty[String, String]) == "{}")
    assert(ExpressionParameters.render(Some(IntegerType)) == "int")
    assert(ExpressionParameters.render(None) == "none")
    assert(ExpressionParameters.render(0.05) == "0.05" && ExpressionParameters.render(true) == "true" && ExpressionParameters.render('!') == "!")
  }

  test("attach: a function's after its arguments, an aggregate's in its name; nothing to attach, or nowhere, as it is") {
    val f = ir.Function("LAG", List(ir.Literal(1, "integer")))
    assert(ExpressionParameters.attach(f, List("ignoreNulls=true", "frame=x")) ==
      ir.Function("LAG", List(ir.Literal(1, "integer"), ir.Literal("ignoreNulls=true", "parameter"), ir.Literal("frame=x", "parameter"))))
    val a = ir.AggregateCall("FIRST", ir.Literal(1, "integer"), distinct = true)
    assert(ExpressionParameters.attach(a, List("ignoreNulls=true", "frame=x")) == ir.AggregateCall("FIRST[ignoreNulls=true,frame=x]", ir.Literal(1, "integer"), distinct = true))
    assert(ExpressionParameters.attach(f, Nil) eq f)
    assert(ExpressionParameters.attach(a, Nil) eq a)
    val other = ir.Literal(1, "integer")
    assert(ExpressionParameters.attach(other, List("x=1")) eq other)
  }

  test("a parameter reaches the translation, through a window function and an aggregate") {
    val df = spark.range(3).selectExpr("id", "cast(id as int) as v")
    val plan = SparkPlanAdapter.translate(df.selectExpr("first(v, true) over (order by id rows between 1 preceding and current row) as f",
      "lag(v, 1) ignore nulls over (order by id) as l").queryExecution.analyzed).plan
    val rendered = ir.PlanPrinter.render(plan)
    assert(rendered.contains("FIRST[ignoreNulls=true][frame=ROWS BETWEEN 1 PRECEDING AND CURRENT ROW]"), rendered)
    assert(rendered.contains("ignoreNulls=true") && rendered.contains("frame="), rendered)
  }
}

object ExpressionParametersSpec {
  import org.apache.spark.sql.catalyst.expressions.{UnaryExpression, Unevaluable}
  import org.apache.spark.sql.types.DataType

  case class Lined(child: Expression, ignoreNulls: Boolean) extends UnaryExpression with Unevaluable {
    override def dataType: DataType = IntegerType
    override protected def withNewChildInternal(newChild: Expression): Lined = copy(child = newChild)
  }

  /** Reports fewer fields than its constructor has: its fields cannot be matched to the parameters' names. */
  case class Shrunk(child: Expression, ignoreNulls: Boolean) extends UnaryExpression with Unevaluable {
    override def dataType: DataType = IntegerType
    override def productArity: Int = 1
    override protected def withNewChildInternal(newChild: Expression): Shrunk = copy(child = newChild)
  }
}
