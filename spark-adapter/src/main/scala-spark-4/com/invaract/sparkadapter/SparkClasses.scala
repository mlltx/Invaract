package com.invaract.sparkadapter

/** The Spark classes this module reads that have another name or package on Spark 3 than on Spark 4: these are Spark 4's, and
  * `src/main/scala-spark-3` has the same names for the other. Only names belong here; what is done with them is in the shared source.
  */
private[sparkadapter] object SparkClasses {
  /** What this Spark line's keys in `supported-versions.properties` start with. */
  val VerifiedKeys = "spark4."

  /** A streaming read through the V1 API, as a query plans it. */
  type StreamingRelation = org.apache.spark.sql.execution.streaming.runtime.StreamingRelation

  /** What `DataStreamWriter.start` returns, around the query itself. */
  type StreamingQueryWrapper = org.apache.spark.sql.execution.streaming.runtime.StreamingQueryWrapper

  /** A streaming read through the V2 API, once a micro-batch has its `stream`. */
  type MicroBatchRelation = org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2ScanRelation

  /** PySpark's `DataFrame.mapInArrow`. */
  type MapInArrow = org.apache.spark.sql.catalyst.plans.logical.MapInArrow

  /** `ALTER TABLE ... ALTER COLUMN`. */
  type AlterColumn = org.apache.spark.sql.catalyst.plans.logical.AlterColumns
}
