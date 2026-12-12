// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import java.nio.channels.FileChannel
import java.nio.file.{Path, StandardOpenOption}
import java.nio.file.attribute.PosixFilePermissions

import scala.collection.JavaConverters._

/** Event files are created readable and writable by their owner alone: an event names the datasets a job reads and
  * writes, its violations, and, with a manifest, the literals of its code. A file that already exists keeps the
  * permissions it has (someone chose them); a file system with no POSIX permissions (Windows) gives its own defaults. */
private[verification] object OwnerOnly {

  private val Permissions = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))

  private val Append = Set[java.nio.file.OpenOption](StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND).asJava

  /** `file` opened to append to, created owner-only if it is not there: one call, so no other writer sees it first. */
  def append(file: Path): FileChannel =
    try FileChannel.open(file, Append, Permissions)
    catch { case _: UnsupportedOperationException => FileChannel.open(file, Append) } // no POSIX permissions here

  /** `bytes` appended to `file` (`append`). */
  def append(file: Path, bytes: Array[Byte]): Unit = {
    val channel = append(file)
    try {
      val buffer = java.nio.ByteBuffer.wrap(bytes)
      while (buffer.hasRemaining) channel.write(buffer)
    } finally channel.close()
  }
}
