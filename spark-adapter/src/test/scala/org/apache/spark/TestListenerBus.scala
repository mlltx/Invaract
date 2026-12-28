// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package org.apache.spark

/** The bus Spark hands events to its listeners by, which is private to Spark, hence this package. */
object TestListenerBus {
  def post(sc: SparkContext, event: org.apache.spark.scheduler.SparkListenerEvent): Unit = sc.listenerBus.post(event)

  /** Waits until Spark has handed every event so far to its listeners, which it does on threads of its own: a stream's last
    * progress reaches a `StreamingQueryListener` after the stream has ended, and never one removed before that. */
  def drain(sc: SparkContext): Unit = sc.listenerBus.waitUntilEmpty()

  /** The names of the classes of what listens to `sc`. */
  def listening(sc: SparkContext): Seq[String] = sc.listenerBus.listeners.toArray.toSeq.map(_.getClass.getSimpleName)
}
