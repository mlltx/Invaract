package com.invaract.sparkadapter

import org.apache.spark.scheduler.SparkListenerEvent
import org.apache.spark.sql.SparkSession

/** Spark 3.5 has Spark Connect too, but Invaract is tested with it on Spark 4 only: here every client is part of the server's job. */
private[sparkadapter] object ConnectClients {
  def find(session: SparkSession): Option[ConnectClient] = None
  def closed(event: SparkListenerEvent): Option[(String, String)] = None
}
