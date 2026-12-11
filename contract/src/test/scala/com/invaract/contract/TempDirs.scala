// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.nio.file.{Files, Path}
import java.util.Comparator

import org.scalatest.{BeforeAndAfterAll, Suite}

/** Temporary directories a suite deletes when it ends: `tempDir()` makes one under the suite's own root, and the root
  * goes, with everything under it, after the suite's last test. This module's tests run in sbt's own JVM, where the
  * forked modules' `target/test-tmp` cannot reach, so they clean up after themselves instead. */
trait TempDirs extends BeforeAndAfterAll { this: Suite =>

  private lazy val root: Path = Files.createTempDirectory(getClass.getSimpleName)

  protected def tempDir(): Path = Files.createTempDirectory(root, "t")

  override protected def afterAll(): Unit =
    try super.afterAll()
    finally if (Files.exists(root)) {
      val paths = Files.walk(root)
      try paths.sorted(Comparator.reverseOrder[Path]()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
}
