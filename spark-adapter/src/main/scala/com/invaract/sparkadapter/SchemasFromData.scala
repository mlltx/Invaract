// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.LocationPattern
import com.invaract.verification.{DryRunSummary, StructuralVerifier}

import org.apache.spark.sql.catalyst.expressions.aggregate.PivotFirst
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.datasources.HadoopFsRelation
import org.apache.spark.sql.types._

import scala.util.Try

/** Where a write's columns, or their types, come from the data it was given rather than from the job's code, so that another day's run may
  * have others: a CSV read with `inferSchema`, JSON read with no schema, a pivot
  * (Spark plans one whose values the code lists the same way, so that is said too). A dry run's contract holds its job to what it saw, so a
  * person who is to promote it has to know. */
private[sparkadapter] object SchemasFromData {

  def notes(plan: LogicalPlan, write: WriteCommandInfo): List[String] = {
    val queries = List(plan, write.query)
    val files = queries.flatMap(_.collectWithSubqueries { case FilesOf(h) => h }).distinct.flatMap(h => howInferred(h).toList.flatMap { how =>
      placesOf(h).map(at => s"the columns of input '$at' and their types, which Spark works out from the files ($how); give the read a schema to fix them")
    })
    val pivots =
      if (!queries.exists(_.collectWithSubqueries { case p if p.expressions.exists(_.exists(_.isInstanceOf[PivotFirst])) => p }.nonEmpty)) Nil
      else List(s"the columns a pivot gives output '${general(write.location)}', one for each value it finds unless pivot(...) lists them")
    (files ++ pivots).distinct.map(DryRunSummary.FromData + _)
  }

  private def general(location: String): String = LocationPattern.generalize(StructuralVerifier.normalizeLocation(location))

  private def placesOf(h: HadoopFsRelation): List[String] =
    Try(h.location.rootPaths.map(_.toString).toList).getOrElse(Nil).map(root => general(ReadLocations.datasetRoot(root, isFile = false))).distinct

  private def howInferred(h: HadoopFsRelation): Option[String] = h.fileFormat.getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT) match {
    case name if name.startsWith("csv") => h.options.find { case (k, v) => k.equalsIgnoreCase("inferSchema") && v.trim.equalsIgnoreCase("true") }.map(_ => "inferSchema")
    case name if name.startsWith("json") && looksInferred(h.dataSchema) => Some("JSON, which looks read with no schema")
    case _ => None
  }

  /** Spark does not keep whether a JSON read was given a schema. One it worked out has its fields in order of name, at every level, and only
    * the types JSON has; one written by hand seldom has both. A single column says nothing either way. */
  private[sparkadapter] def looksInferred(schema: StructType): Boolean = {
    def ofJson(t: DataType): Boolean = t match {
      case StructType(fields)   => fields.map(_.name).toSeq == fields.map(_.name).toSeq.sorted && fields.forall(f => f.nullable && ofJson(f.dataType))
      case ArrayType(of, nulls) => nulls && ofJson(of)
      case LongType | DoubleType | StringType | BooleanType => true
      case _                                                => false
    }
    schema.length > 1 && ofJson(schema)
  }
}
