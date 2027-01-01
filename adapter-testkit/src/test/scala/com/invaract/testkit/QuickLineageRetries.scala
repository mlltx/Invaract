// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import org.scalatest.{BeforeAndAfterAll, Suite}

import java.nio.file.{Files, Path}

/** For a suite that runs every scenario many times over: the reference adapter retries an unreachable OpenLineage endpoint as
  * often as ever, without the second or two of pauses. `ReferenceConformanceSpec` runs the scenario with the real ones. */
trait QuickLineageRetries extends BeforeAndAfterAll { this: Suite =>
  private var config: Path = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    config = Files.createTempFile("openlineage-", ".properties")
    Files.write(config, "retry.initialBackoffMs=1\n".getBytes("UTF-8"))
    ReferenceAdapter.lineageConfig = Some(config.toString)
  }

  override protected def afterAll(): Unit = {
    ReferenceAdapter.lineageConfig = None
    Files.delete(config)
    super.afterAll()
  }
}
