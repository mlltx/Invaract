package com.invaract.sparkadapter

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, MapInPandas, MapInArrow}
import org.apache.spark.sql.execution.LogicalRDD

/** What the tests build from Spark's own classes, which differs between Spark 3 and Spark 4: this is Spark 4's, and
  * `src/test/scala-spark-3` has the same members for the other. */
private[sparkadapter] object SparkTestClasses {
  val onSpark4: Boolean = true

  type FileStreamSink = org.apache.spark.sql.execution.streaming.sinks.FileStreamSink
  type MemoryStream[A] = org.apache.spark.sql.execution.streaming.runtime.MemoryStream[A]

  def memoryStream[A](id: Int, spark: SparkSession)(implicit encoder: org.apache.spark.sql.Encoder[A]): MemoryStream[A] =
    new org.apache.spark.sql.execution.streaming.runtime.MemoryStream[A](id, classic(spark))

  def logicalRdd(output: Seq[Attribute], rdd: RDD[InternalRow], spark: SparkSession): LogicalRDD =
    LogicalRDD(output, rdd)(classic(spark))

  /** A DataFrame over `plan`, with `like`'s columns. */
  def dataFrame(plan: LogicalPlan, like: DataFrame): DataFrame =
    new org.apache.spark.sql.classic.Dataset[org.apache.spark.sql.Row](classic(like.sparkSession), plan, like.encoder)

  def mapInPandas(function: Expression, output: Seq[Attribute], child: LogicalPlan): LogicalPlan =
    MapInPandas(function, output, child, isBarrier = false, profile = None)

  def mapInArrow(function: Expression, output: Seq[Attribute], child: LogicalPlan): LogicalPlan =
    MapInArrow(function, output, child, isBarrier = false, profile = None)

  private def classic(spark: SparkSession): org.apache.spark.sql.classic.SparkSession = spark.asInstanceOf[org.apache.spark.sql.classic.SparkSession]
}
