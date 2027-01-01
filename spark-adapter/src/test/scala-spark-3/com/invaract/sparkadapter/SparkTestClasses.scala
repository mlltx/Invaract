package com.invaract.sparkadapter

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, MapInPandas, PythonMapInArrow}
import org.apache.spark.sql.execution.LogicalRDD

/** What the tests build from Spark's own classes, which differs between Spark 3 and Spark 4: this is Spark 3's, and
  * `src/test/scala-spark-4` has the same members for the other. */
private[sparkadapter] object SparkTestClasses {
  val onSpark4: Boolean = false

  type FileStreamSink = org.apache.spark.sql.execution.streaming.FileStreamSink
  type MemoryStream[A] = org.apache.spark.sql.execution.streaming.MemoryStream[A]

  def memoryStream[A](id: Int, spark: SparkSession)(implicit encoder: org.apache.spark.sql.Encoder[A]): MemoryStream[A] =
    new org.apache.spark.sql.execution.streaming.MemoryStream[A](id, spark.sqlContext)

  def logicalRdd(output: Seq[Attribute], rdd: RDD[InternalRow], spark: SparkSession): LogicalRDD =
    LogicalRDD(output, rdd)(spark)

  /** A DataFrame over `plan`, with `like`'s columns. */
  def dataFrame(plan: LogicalPlan, like: DataFrame): DataFrame =
    new org.apache.spark.sql.Dataset[org.apache.spark.sql.Row](like.sparkSession, plan, like.encoder)

  def mapInPandas(function: Expression, output: Seq[Attribute], child: LogicalPlan): LogicalPlan =
    MapInPandas(function, output, child, isBarrier = false)

  def mapInArrow(function: Expression, output: Seq[Attribute], child: LogicalPlan): LogicalPlan =
    PythonMapInArrow(function, output, child, isBarrier = false)
}
