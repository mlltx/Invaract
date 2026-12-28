// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package org.apache.spark

/** Waits until Spark has handed every event so far to its listeners. The bus is private to Spark, hence this package. */
object CrossCheckListenerBus {
  def drain(sc: SparkContext): Unit = sc.listenerBus.waitUntilEmpty()
}
