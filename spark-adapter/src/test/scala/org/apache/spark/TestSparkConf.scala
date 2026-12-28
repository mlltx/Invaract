// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package org.apache.spark

/** Changes what a running application says of itself: a test cannot start one on YARN. */
object TestSparkConf {
  def set(sc: SparkContext, key: String, value: String): Unit = sc.conf.set(key, value)
}
