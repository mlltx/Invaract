// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package org.apache.spark

/** Waits until Spark has handed every event so far to its listeners, which it does on threads of its own: a stream's last
  * progress reaches a `StreamingQueryListener` after the stream has ended, and never one removed before that. The bus is
  * private to Spark, hence this package. */
object TestListenerBus {
  def drain(sc: SparkContext): Unit = sc.listenerBus.waitUntilEmpty()
}
