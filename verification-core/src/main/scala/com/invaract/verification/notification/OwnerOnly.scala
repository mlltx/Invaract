// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import java.nio.file.{FileAlreadyExistsException, Files, Path}
import java.nio.file.attribute.PosixFilePermissions

/** Event files are created readable and writable by their owner alone: an event names the datasets a job reads and
  * writes, its violations, and, with a manifest, the literals of its code. A file that already exists keeps the
  * permissions it has (someone chose them); a file system with no POSIX permissions (Windows) gives its own defaults. */
private[verification] object OwnerOnly {

  private val Permissions = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))

  /** Creates `file`, empty and owner-only, unless it exists. */
  def create(file: Path): Unit =
    if (!Files.exists(file))
      try Files.createFile(file, Permissions)
      catch {
        case _: FileAlreadyExistsException    => () // another writer created it first
        case _: UnsupportedOperationException => () // no POSIX permissions here: the writer creates it as it would
      }
}
