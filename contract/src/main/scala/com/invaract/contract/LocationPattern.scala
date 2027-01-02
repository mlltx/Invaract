// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.util.regex.{Matcher, Pattern}

/** A declared location with a part that changes from run to run: `s3://lake/landing/{yyyy-MM-dd}`, `/out/dt={yyyyMMdd}`,
  * `/exports/{uuid}/orders`. It names the same dataset every day, where the location of one run names that day's folder alone,
  * which tomorrow's run would not match.
  *
  * A placeholder stands for text inside one folder's name, never a `/`:
  *
  *   - a date or time, written as Java's `DateTimeFormatter` writes it from `yyyy`, `MM`, `M`, `dd`, `d`, `HH`, `H`, `mm`, `ss` and
  *     `SSS`, with `-`, `_`, `.`, `:` or nothing between them: `{yyyy-MM-dd}`, `{yyyyMMddHHmmss}`, or one part a folder,
  *     `{yyyy}/{MM}/{dd}`. It matches text of that shape whose numbers are a month, a day, an hour, not any digits;
  *   - `{uuid}`, a UUID; `{number}`, one or more digits; `{any}`, one or more characters of any kind.
  *
  * Anything else in braces is ordinary text (`ContractValidator` warns of it, as it is more likely a misspelling).
  *
  * `generalize` is the other direction, for a dry run: the location one run used, with the parts that say which run it was replaced
  * by the placeholder for them. */
object LocationPattern {

  private val Uuid = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"

  private val Named: Map[String, String] = Map("uuid" -> Uuid, "number" -> "[0-9]+", "any" -> "[^/]+")

  private val Year = "[12][0-9]{3}"
  private val Month = "(?:0[1-9]|1[0-2])"
  private val Day = "(?:0[1-9]|[12][0-9]|3[01])"
  private val Hour = "(?:[01][0-9]|2[0-3])"
  private val Sixty = "[0-5][0-9]"

  /** Each part of a date a placeholder can be made of, and the text it stands for. */
  private val DateParts: Map[String, String] = Map(
    "yyyy" -> Year, "MM" -> Month, "M" -> "(?:1[0-2]|[1-9])", "dd" -> Day, "d" -> "(?:[12][0-9]|3[01]|[1-9])",
    "HH" -> Hour, "H" -> "(?:1[0-9]|2[0-3]|[0-9])", "mm" -> Sixty, "ss" -> Sixty, "SSS" -> "[0-9]{3}"
  )

  private val Placeholder = Pattern.compile("\\{([^{}/]*)\\}")
  private val DatePart = Pattern.compile("([yMdHmsS])\\1*|[-_.:]")

  /** The regular expression `inner`, what a placeholder holds between its braces, stands for. */
  private def expressionOf(inner: String): Option[String] = Named.get(inner).orElse {
    val parts = DatePart.matcher(inner)
    val out = new StringBuilder
    var at = 0
    var dates = 0
    while (at < inner.length && parts.find(at) && parts.start == at) {
      val part = parts.group
      DateParts.get(part) match {
        case Some(expression)                                  => out.append(expression); dates += 1
        case None if !Character.isLetter(part.charAt(0)) => out.append(Pattern.quote(part))
        case None                                              => return None
      }
      at = parts.end
    }
    if (at == inner.length && dates > 0) Some(out.toString) else None
  }

  /** What each pair of braces in `location` holds, in order, with whether it is a placeholder. */
  private def braces(location: String): List[(String, Boolean)] =
    if (location.indexOf('{') < 0) Nil
    else {
      val m = Placeholder.matcher(location)
      Iterator.continually(m.find()).takeWhile(identity).map(_ => m.group(1) -> expressionOf(m.group(1)).isDefined).toList
    }

  /** Whether `location` has a placeholder in it. */
  def isPattern(location: String): Boolean = braces(location).exists(_._2)

  /** What `location` has in braces that is not a placeholder, as written. */
  def unknownPlaceholders(location: String): List[String] = braces(location).collect { case (inner, false) => s"{$inner}" }.distinct

  /** What tells whether a location an engine reported is the one `declared` describes, both in canonical form
    * (`Locations.canonical`): `None` when `declared` has no placeholder, and is compared as it is. The same rule otherwise: the whole
    * location, or, for a relative `declared`, its last folders. */
  def matcher(declared: String): Option[String => Boolean] =
    if (!isPattern(declared)) None
    else {
      val compiled = Pattern.compile((if (declared.startsWith("/")) "" else "(?:.*/)?") + expression(declared), Pattern.DOTALL)
      Some(actual => actual == declared || compiled.matcher(actual).matches())
    }

  private def expression(declared: String): String = {
    val m = Placeholder.matcher(declared)
    val out = new StringBuilder
    var at = 0
    while (m.find()) {
      out.append(Pattern.quote(declared.substring(at, m.start)))
      out.append(expressionOf(m.group(1)).getOrElse(Pattern.quote(m.group)))
      at = m.end
    }
    out.append(Pattern.quote(declared.substring(at))).toString
  }

  // ---- from one run's location to every run's

  /** A date, or a date and time, not inside a longer number. The separators are the same throughout the date, and throughout the time. */
  private val Dated = Pattern.compile(
    s"(?<![0-9])(?<y>(?:19|20)[0-9]{2})(?:(?<ds>[-_.])(?<m>$Month)\\k<ds>(?<d>$Day)|(?<m2>$Month)(?<d2>$Day))" +
      s"(?:(?<sep>[T _-]|%20)?(?<h>$Hour)(?:(?<ts>[:_.-]|%3A)?(?<mi>$Sixty)(?:\\k<ts>(?<s>$Sixty)|(?<s2>$Sixty))?)?)?(?<f>[.,][0-9]{3,9})?(?![0-9])"
  )
  private val AnyUuid = Pattern.compile(s"(?<![0-9a-fA-F-])$Uuid(?![0-9a-fA-F-])")
  /** A number so long it can only be a run's: a time in seconds or milliseconds, a run id; with the counter that follows it, if one does
    * (`application_1767225600000_0042`). It stands on its own between separators: one inside a name is more likely part of it. */
  private val LongNumber = Pattern.compile("(?<![0-9A-Za-z])[0-9]{10,}(?![0-9A-Za-z])")
  private val Counter = Pattern.compile("(?<=\\})([-_])[0-9]{4,}(?![0-9A-Za-z])")

  private val WholeYear = "(?:19|20)[0-9]{2}".r
  private val WholeMonth = s"$Month".r
  private val WholeDay = s"$Day".r
  private val WholeHour = s"$Hour".r
  private val YearAndMonth = s"(?:19|20)[0-9]{2}([-_.]?)$Month".r

  /** A partition folder's name for a part of a date, and the placeholder for its value, padded with a zero or not. */
  private def partOf(name: String): Option[(String, String)] = name.toLowerCase(java.util.Locale.ROOT) match {
    case "year" | "yyyy" | "yr" | "y"     => Some("yyyy" -> "yyyy")
    case "month" | "mm" | "mon" | "m"     => Some("MM" -> "M")
    case "day" | "dd" | "d"               => Some("dd" -> "d")
    case "hour" | "hh" | "hr" | "h"       => Some("HH" -> "H")
    case "minute" | "min"                  => Some("mm" -> "mm")
    case _                                  => None
  }

  private val Authority = """^([A-Za-z][A-Za-z0-9+.:-]*://[^/]*/?)(.*)$""".r

  /** `location`, in canonical form, as every run of the job would name it: dates, times, UUIDs and long numbers in its folders'
    * names become placeholders. A location with nothing of the kind is returned as it is. What precedes the first folder (a URL's
    * bucket or host) is left alone: it does not change from run to run. */
  def generalize(location: String): String = {
    val (prefix, path) = location match {
      case Authority(authority, rest) => (authority, rest)
      case _                          => ("", location)
    }
    val general = prefix + folders(path.split("/", -1).toList, previous = "").mkString("/")
    if (matcher(general).forall(_(location))) general else location // never a location its own run does not match
  }

  /** `text` with its placeholders taken out, the punctuation before each and a timestamp's `T` and `Z` going with them: what is left of a
    * name once what changes from run to run is gone (`orders` of `orders_{yyyyMMdd}T{HHmmss}Z`). */
  def withoutPlaceholders(text: String): String = Placeholders.replaceAllIn(text, "")

  private val Placeholders = """[^A-Za-z0-9{}]*\{[^{}]*\}(?:T?\{[^{}]*\})*(?:Z(?![A-Za-z0-9]))?""".r

  /** `segments`, each generalised; `previous` is the placeholder the one before became when it was a part of a date on its own, so that
    * `2026/12/31` is a year, a month and a day, and a lone `12` stays what it is. */
  private def folders(segments: List[String], previous: String): List[String] = segments match {
    case Nil => Nil
    case segment :: rest =>
      val (as, part) = (previous, segment) match {
        case ("yyyy", WholeMonth())    => ("{MM}", "MM")
        case ("MM", WholeDay())        => ("{dd}", "dd")
        case ("dd", WholeHour())       => ("{HH}", "HH")
        case (_, WholeYear())          => ("{yyyy}", "yyyy")
        case _                         =>
          val general = folder(segment)
          (general, if (general.endsWith("dd}")) "dd" else "")
      }
      as :: folders(rest, part)
  }

  private def folder(segment: String): String = {
    val eq = segment.indexOf('=')
    if (eq > 0 && eq < segment.length - 1) segment.substring(0, eq + 1) + valueOf(segment.substring(0, eq), segment.substring(eq + 1))
    else if (isYearAndMonth(segment)) yearAndMonth(segment)
    else text(segment)
  }

  private def valueOf(name: String, value: String): String =
    partOf(name) match {
      case Some((padded, _)) if expressionOf(padded).exists(value.matches) => s"{$padded}"
      case Some((_, bare)) if expressionOf(bare).exists(value.matches)        => s"{$bare}"
      case _ if isYearAndMonth(value)                                          => yearAndMonth(value)
      case _                                                                   => text(value)
    }

  private def isYearAndMonth(text: String): Boolean = YearAndMonth.pattern.matcher(text).matches()
  private def yearAndMonth(text: String): String = if (text.length == 6) "{yyyyMM}" else s"{yyyy${text.charAt(4)}MM}"

  private def text(s: String): String =
    if (!s.exists(c => c >= '0' && c <= '9')) s
    else {
      val dated = replace(Dated, s)(dateOf)
      val named = replace(AnyUuid, dated)(_ => "{uuid}")
      replace(Counter, replace(LongNumber, named)(_ => "{number}"))(m => m.group(1) + "{number}")
    }

  private def dateOf(m: Matcher): String = {
    val day = if (m.group("ds") == null) "yyyyMMdd" else s"yyyy${m.group("ds")}MM${m.group("ds")}dd"
    val between = m.group("ts")
    // a percent-encoded colon is not a separator a placeholder can hold, so each part of the time gets its own
    def joined(parts: String*): String =
      if (between == null) parts.mkString else if (between == "%3A") parts.mkString("}%3A{") else parts.mkString(between)
    val seconds = m.group("s") != null || m.group("s2") != null
    val time =
      if (m.group("h") == null) ""
      else if (m.group("mi") == null) "HH"
      else if (seconds) joined("HH", "mm", "ss")
      else joined("HH", "mm")
    val separator = Option(m.group("sep")).getOrElse("")
    val fraction = Option(m.group("f")).fold("")(f => s"${f.charAt(0)}{number}")
    (if (time.isEmpty) s"{$day}" else if (separator.isEmpty && between == null) s"{$day$time}" else s"{$day}$separator{$time}") + fraction
  }

  private def replace(pattern: Pattern, in: String)(as: Matcher => String): String = {
    val m = pattern.matcher(in)
    val out = new StringBuffer
    while (m.find()) m.appendReplacement(out, Matcher.quoteReplacement(as(m)))
    m.appendTail(out).toString
  }
}
