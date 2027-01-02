// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.io.{FilterReader, InputStream, Reader, StringReader}

import org.yaml.snakeyaml.reader.UnicodeReader

/** What SnakeYAML is given to read. It reads 1024 characters at a time, and when the last of them is the first half of a character made
  * of two (an emoji, a rarer Chinese character) it reads one more into a buffer that has no room for it: an
  * `IndexOutOfBoundsException` that depends on nothing but where in the document the character is. A reader that never fills the
  * buffer leaves it the room. */
private[invaract] object YamlText {

  def reader(text: String): Reader = new Roomy(new StringReader(text))

  /** In the encoding the stream's byte order mark says, UTF-8 without one, as SnakeYAML reads a stream itself. */
  def reader(stream: InputStream): Reader = new Roomy(new UnicodeReader(stream))

  private final class Roomy(from: Reader) extends FilterReader(from) {
    override def read(buffer: Array[Char], offset: Int, length: Int): Int =
      super.read(buffer, offset, if (length > 1) length - 1 else length)
  }
}
