// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.nio.charset.Charset
import java.time.format.DateTimeFormatter

import scala.util.Try

/** How a `CsvOptions` value is read: the text a contract writes for a character (`\t` for a tab, as YAML's plain text and
  * Spark's options both write it), a character set name, and a date-time pattern. Shared by the validator, and by every engine
  * that compares a read's or write's options with the declared ones. */
object CsvText {

  /** The one character `text` stands for (`\t` is a tab), or `None` when it is not one character. */
  def character(text: String): Option[Char] =
    text match {
      case "\\t" => Some('\t')
      case one if one.length == 1 => Some(one.charAt(0))
      case _ => None
    }

  /** Whether a quote or an escape written as `text` means there is none: Spark turns either off with an empty option, and with the
    * null character, which is what it makes of an empty one. */
  def isNone(text: String): Boolean = text.isEmpty || text == "\u0000"

  /** Whether two values of an option that is a character (a delimiter, a quote, an escape) say the same: `\t` is a tab, and the two
    * ways of writing none are one. */
  def sameCharacter(a: String, b: String): Boolean =
    a == b || (isNone(a) && isNone(b)) || character(a).exists(c => character(b).contains(c))

  /** `csv` with only the options a contract can declare (`ContractValidator`): an engine can be given one that it cannot, such as a
    * date pattern in the syntax Spark's legacy parser reads. A dry run leaves those out of its draft. */
  def declarable(csv: CsvOptions): CsvOptions =
    csv.copy(
      delimiter = csv.delimiter.filter(_.nonEmpty),
      encoding = csv.encoding.filter(knownEncoding),
      quote = csv.quote.filter(q => isNone(q) || character(q).isDefined),
      escape = csv.escape.filter(e => isNone(e) || character(e).isDefined),
      dateFormat = csv.dateFormat.filter(patternError(_).isEmpty),
      timestampFormat = csv.timestampFormat.filter(patternError(_).isEmpty)
    )

  /** Whether `name` is a character set the JVM knows, by any of its names (`UTF-8`, `utf8`, `latin1`). */
  def knownEncoding(name: String): Boolean = Try(Charset.isSupported(name.trim)).getOrElse(false)

  /** A character set's canonical name (`latin1` is `ISO-8859-1`), or the name as written when the JVM does not know it. */
  def canonicalEncoding(name: String): String = Try(Charset.forName(name.trim).name).getOrElse(name.trim)

  /** Why `pattern` is not a `DateTimeFormatter` pattern, or `None` when it is one. */
  def patternError(pattern: String): Option[String] =
    Try(DateTimeFormatter.ofPattern(pattern)).failed.toOption.map(e => Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
}
