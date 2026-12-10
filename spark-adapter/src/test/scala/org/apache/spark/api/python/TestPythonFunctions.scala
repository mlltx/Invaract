// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package org.apache.spark.api.python

/** A `PythonFunction` as PySpark builds one, for tests outside Spark's package: `SimplePythonFunction` is private to
  * Spark, so `PythonPicklesSpec` builds its Python UDFs through this. */
object TestPythonFunctions {
  def of(command: Array[Byte], pythonVer: String): PythonFunction =
    SimplePythonFunction(command.toSeq, new java.util.HashMap[String, String](), new java.util.ArrayList[String](),
      "/usr/bin/python3", pythonVer, new java.util.ArrayList(), null)
}
