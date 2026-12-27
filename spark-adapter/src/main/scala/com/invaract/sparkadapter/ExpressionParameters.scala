// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.ir
import org.apache.spark.sql.catalyst.expressions.{Cast, Expression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.DataType

/** What a Spark expression is written with besides its child expressions: `first(x, ignoreNulls = true)`'s
  * `ignoreNulls`, `from_json`'s schema, a `LIKE`'s escape character. `ir` has no field for them, so before they were
  * dropped, and two expressions that differ only in one fingerprinted alike (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md,
  * "Hardening review"). The translation now keeps each one a job writes (`Included`): appended to an `ir.Function`'s
  * arguments as a `parameter` literal (`ignoreNulls=true`), which no lineage or property analysis reads, or to an
  * `ir.AggregateCall`'s name (`FIRST[ignoreNulls=true]`).
  *
  * The rest are left out of the translation on purpose (`Excluded`, each with why): settings of the session (a time
  * zone, ANSI mode; `configurationOf` records these for the configuration fingerprint instead),
  * Spark's internal bookkeeping, and seeds drawn at random per run. `ExpressionParametersSpec` sweeps every function
  * Spark registers and fails on a parameter in neither list, so one a new Spark version adds is decided, not dropped.
  */
private[sparkadapter] object ExpressionParameters {

  /** The parameters a job writes, kept by the translation. */
  val Included: Map[String, String] = Map(
    "ignoreNulls" -> "first/last/any_value/lag/lead/nth_value(..., ignoreNulls): which value is taken",
    "escapeChar" -> "LIKE/ILIKE ... ESCAPE: which pattern matches",
    "schema" -> "from_json/from_csv: the type a string is parsed into",
    "options" -> "from_json/to_json/from_csv/to_csv/schema_of_*: how a string is parsed or written",
    "relativeSD" -> "approx_count_distinct(x, rsd): the estimate's accuracy",
    "reverse" -> "percentile ... WITHIN GROUP (ORDER BY ... DESC): which end is counted from",
    "seed" -> "hash/xxhash64's seed: which hash",
    "windowDuration" -> "window(ts, duration): the window's length",
    "slideDuration" -> "window(ts, duration, slide): how far windows step",
    "startTime" -> "window(ts, duration, slide, start): where windows begin",
    "dataType" -> "make_timestamp/to_timestamp/raise_error: the type made (a cast's own is its target type)"
  )

  /** The parameters left out, and why. */
  val Excluded: Map[String, String] = Map(
    "timeZoneId" -> "the session's time zone (spark.sql.session.timeZone): configuration, not the job's code",
    "failOnError" -> "ANSI mode (spark.sql.ansi.enabled); the try_ variants a job writes are other functions",
    "ansiEnabled" -> "ANSI mode (spark.sql.ansi.enabled)",
    "evalMode" -> "ANSI mode; try_add and the like are other functions, and a cast's TRY mode is TRY_CAST",
    "nullOnDivideByZero" -> "spark.sql.legacy.statisticalAggregate: configuration",
    "legacySizeOfNull" -> "spark.sql.legacy.sizeOfNull: configuration",
    "legacyNegativeIndex" -> "spark.sql.legacy.negativeIndexInArrayInsert: configuration",
    "allowNullComparisonResult" -> "spark.sql.legacy.allowNullComparisonResultInArraySort: configuration",
    "useStringTypeWhenEmpty" -> "spark.sql.legacy.createEmptyCollectionUsingStringType: configuration",
    "followThreeValuedLogic" -> "spark.sql.legacy.followThreeValuedLogicInArrayExists: configuration",
    "nullOnInvalidFormat" -> "set by Spark from the function a job calls (try_to_binary is another function)",
    "chunkBase64" -> "spark.sql.chunkBase64String.enabled: configuration",
    "mutableAggBufferOffset" -> "Spark's internal aggregation buffer layout",
    "inputAggBufferOffset" -> "Spark's internal aggregation buffer layout",
    "requiredSchema" -> "set by the optimizer's column pruning, not the job",
    "randomSeed" -> "uuid()/shuffle(): drawn at random per run",
    "hideSeed" -> "rand()/randn(): whether the seed is shown, not what it is",
    "branches" -> "CASE WHEN's branches are its child expressions, translated as such"
  ) ++ ExcludedOnSpark4

  /** Those of `Excluded` that only Spark 4's functions have. */
  private[sparkadapter] lazy val ExcludedOnSpark4: Map[String, String] = Map(
    EvalContext -> "arithmetic's evalMode and the setting below, together: each is read by its own name",
    "allowDecimalPrecisionLoss" -> "spark.sql.decimalOperations.allowPrecisionLoss: configuration, which Spark 3 applies without recording it",
    "legacyCharsets" -> "spark.sql.legacy.javaCharsets: configuration",
    "legacyErrorAction" -> "spark.sql.legacy.codingErrorAction: configuration",
    "variantAllowDuplicateKeys" -> "spark.sql.variant.allowDuplicateKeys: configuration"
  )

  private lazy val EvalContext = "evalContext"

  /** The excluded parameters a session's configuration sets: what `configurationOf` records. */
  val Configuration: Set[String] = Set("timeZoneId", "failOnError", "ansiEnabled", "evalMode", "nullOnDivideByZero",
    "legacySizeOfNull", "legacyNegativeIndex", "allowNullComparisonResult", "useStringTypeWhenEmpty",
    "followThreeValuedLogic", "chunkBase64", "legacyCharsets", "legacyErrorAction", "variantAllowDuplicateKeys")

  /** The configuration `plan`'s results depend on (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 17): each setting
    * Spark resolved into one of its expressions, subqueries' included, that changes what the expression returns,
    * `name=value` (`evalMode=ANSI`, `timeZoneId=Asia/Tokyo`). A plan with no such expression depends on none. */
  def configurationOf(plan: LogicalPlan): Set[String] =
    plan.collectWithSubqueries { case node => node.expressions.flatMap(_.collect { case e => settingsOf(e) }.flatten) }.flatten.toSet

  /** `e`'s own settings, without its children's: those of `Configuration` it was resolved with and that change its
    * result. A cast's time zone only when it needs one (to or from a timestamp: `Cast.needsTimeZone`; Spark gives every
    * cast one), and its ANSI mode only when it can fail (not a cast Spark can always make, `Cast.canUpCast`); the type an
    * empty `array()` or `map()` takes only for an empty one. An
    * evaluation mode of `TRY` is the job's code (`try_cast`, `try_add`), not its configuration. An unresolved setting
    * (`None`) is none. */
  private[sparkadapter] def settingsOf(e: Expression): List[String] =
    named(e).collect { case (n, v) if Configuration(n) && counts(e, n, v) => s"$n=${render(v)}" }

  /** `p`'s constructor parameters by name, with those of an arithmetic expression's `evalContext` in its place: Spark 4 keeps there
    * what Spark 3 has as the expression's own. */
  private def named(p: Product): List[(String, Any)] =
    parameterNames(p.getClass) match {
      case Some(ns) if ns.size == p.productArity =>
        ns.zip(p.productIterator.toList).flatMap {
          case (EvalContext, context: Product) => named(context)
          case parameter                       => List(parameter)
        }
      case _ => Nil
    }

  private def counts(e: Expression, name: String, value: Any): Boolean = (e, name, value) match {
    case (_, _, None)                    => false
    case (_, "evalMode", v) if String.valueOf(v) == "TRY" => false
    case (c: Cast, "timeZoneId", _)      => c.needsTimeZone
    case (c: Cast, "evalMode", _)        => !Cast.canUpCast(c.child.dataType, c.dataType)
    case (_, "useStringTypeWhenEmpty", _) => e.children.isEmpty // the type of an empty array() or map() only
    case _                               => true
  }

  private val mirror = scala.reflect.runtime.universe.runtimeMirror(getClass.getClassLoader)
  private val names = new java.util.concurrent.ConcurrentHashMap[Class[_], Option[List[String]]]

  /** The names of `cls`'s constructor parameters, in order: what its `productIterator` yields them in. */
  private[sparkadapter] def parameterNames(cls: Class[_]): Option[List[String]] =
    names.computeIfAbsent(cls, c => scala.util.Try {
      mirror.classSymbol(c).primaryConstructor.asMethod.paramLists.headOption.toList.flatten.map(_.name.toString)
    }.toOption)

  /** `e`'s included parameters, each `name=value`, in its constructor's order. A literal's and a cast's type are
    * translated as their own (`ir.Literal.literalType`, `ir.Cast.targetType`), not as a parameter. */
  def of(e: Expression): List[String] = e match {
    case _: org.apache.spark.sql.catalyst.expressions.Literal | _: org.apache.spark.sql.catalyst.expressions.Cast => Nil
    case _ => parameters(e)
  }

  private def parameters(e: Expression): List[String] =
    named(e).collect { case (n, v) if Included.contains(n) => s"$n=${render(v)}" }

  /** A parameter's value, written the same on every run: a type by its SQL name, options by key. */
  private[sparkadapter] def render(value: Any): String = value match {
    case t: DataType            => t.catalogString
    case m: scala.collection.Map[_, _] => m.toList.map { case (k, v) => s"$k:$v" }.sorted.mkString("{", ",", "}")
    case Some(v)                => render(v)
    case None                   => "none"
    case other                  => String.valueOf(other)
  }

  /** `translated` with `parameters` kept: an `ir.Function`'s as `parameter` literals after its arguments, an
    * `ir.AggregateCall`'s in its name; any other translation has no place for them and is returned as it is. */
  def attach(translated: ir.Expr, parameters: List[String]): ir.Expr =
    if (parameters.isEmpty) translated
    else translated match {
      case ir.Function(name, args)                  => ir.Function(name, args ++ parameters.map(ir.Literal(_, "parameter")))
      case ir.AggregateCall(function, arg, distinct) => ir.AggregateCall(parameters.mkString(s"$function[", ",", "]"), arg, distinct)
      case other                                    => other
    }
}
