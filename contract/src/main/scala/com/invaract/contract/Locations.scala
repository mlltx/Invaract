// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.util.Locale

/** The one canonical form of a dataset location, used wherever two locations are compared: a contract's declared location
  * against the one an engine reports (`verification-core`'s `LocationMatching`), two contracts' locations against each other
  * (`CrossContractValidator`), and a location against an organizational policy.
  *
  * Writing the same place two ways must not change whether it matches, so the form:
  *   - turns `\` into `/` (a contract written on Windows) and trims surrounding space;
  *   - drops a `file:` scheme, which a local-file engine adds to a plain path (`file:/data/x`, `file:///data/x` are `/data/x`);
  *   - lower-cases a URL scheme and folds the spellings of one store into one (`s3a://`, `s3n://` are `s3://`; `abfss://`
  *     is `abfs://`; `wasbs://` is `wasb://`): they name the same objects, through a different client;
  *   - drops empty and `.` segments, so a repeated `/`, a trailing `/` and a leading `./` change nothing;
  *   - drops the credentials a location can carry (`withoutCredentials`): a JDBC URL's, any URL's `user:password@`, and
  *     the query parameters that hold a secret or a signature. They say who connects, not which place, and are never
  *     shown.
  *
  * It leaves case alone (paths and object keys are case-sensitive) and leaves `..` alone (what it climbs out of depends on
  * links the location cannot see).
  */
object Locations {

  /** A URL scheme with `//`: two or more characters, so a Windows drive (`C:`) is never taken for one. */
  private val UrlScheme = """^([A-Za-z][A-Za-z0-9+.-]+)://(.*)$""".r

  private val WindowsDrive = """^[A-Za-z]:/.*""".r

  /** Schemes that are another client's spelling of the same store. */
  private val SameStore = Map("s3a" -> "s3", "s3n" -> "s3", "abfss" -> "abfs", "wasbs" -> "wasb")

  def canonical(location: String): String = {
    val slashed = withoutCredentials(location.trim).replace('\\', '/')
    val local = if (slashed.regionMatches(true, 0, "file:", 0, 5)) slashed.substring(5) else slashed
    local match {
      case UrlScheme(scheme, rest) =>
        val lower = scheme.toLowerCase(Locale.ROOT)
        s"${SameStore.getOrElse(lower, lower)}://${segments(rest)}"
      case _ => (if (local.startsWith("/")) "/" else "") + segments(local)
    }
  }

  /** A JDBC location (`jdbc:<connection URL>/<table>`) without the credentials its URL can carry, so a location never
    * shows a password and a contract names a table without one: a URL's `user:password@`, an Oracle thin URL's
    * `user/password@`, and a `user`, `username`, `password` or `pwd` property, in a URL's query (`?user=a&ssl=true`) or
    * among its `;` properties (`;user=a;password=b`), whatever their case. The rest is kept as written. Any other
    * location is returned as it is.
    */
  def withoutJdbcCredentials(location: String): String =
    if (!location.regionMatches(true, 0, "jdbc:", 0, 5)) location
    else {
      val withoutUser = OracleCredentials.replaceAllIn(UserInfo.replaceAllIn(location, "//"), m => scala.util.matching.Regex.quoteReplacement(m.group(1)) + "@")
      val withoutProperties = CredentialProperty.replaceAllIn(withoutUser, m => if (m.group(1) == "?") "?" else "")
      DanglingQuery.replaceAllIn(withoutProperties.replace("?&", "?"), "")
    }

  /** `location` without any credential it can carry, so that nothing Invaract publishes - an event, an exception
    * message, a fingerprint's dataset names, its manifest, an OpenLineage event - ever shows one: a JDBC URL's
    * (`withoutJdbcCredentials`); any other URL's `user:password@` (`s3a://key:secret@bucket/x`,
    * `https://user:token@host/x`; not an Azure `abfs://` or `wasb://` URL's, where it is the container); and the query parameters that carry a secret or a signature, whatever their case (a
    * pre-signed S3 or GCS URL's `X-Amz-Signature`, `X-Amz-Credential`, `X-Amz-Security-Token`, `X-Goog-Signature`,
    * `X-Goog-Credential`; an Azure SAS's `sig`; a `token`, `access_token`, `password`, `pwd`, `secret`, `api_key` or `key`).
    * The rest is kept as written: what it names, and the parameters that only say which version or range. */
  def withoutCredentials(location: String): String =
    if (location.regionMatches(true, 0, "jdbc:", 0, 5)) withoutJdbcCredentials(location)
    else location match {
      case UrlScheme(scheme, rest) =>
        val authority =
          if (rest.indexOf('@') < 0 || NotUserInfo(scheme.toLowerCase(Locale.ROOT)) || MaskedUserInfo.findPrefixOf(rest).isDefined) rest
          else UrlUserInfo.replaceFirstIn(rest, "")
        s"$scheme://${withoutSecretParameters(authority)}"
      case _ => location
    }

  /** Schemes where what precedes the `@` is not a credential: an Azure storage URL's container
    * (`abfss://container@account...`), and a registry contract reference's id (`registry://<id>@<version>`). */
  private val NotUserInfo = Set("abfs", "abfss", "wasb", "wasbs", "registry")

  /** `text` with every URL in it (`scheme://...` or `jdbc:...`, up to a space, a quote or an angle bracket) passed
    * through `withoutCredentials`: for what is not one location but mentions some, such as a violation's message. */
  def scrub(text: String): String =
    if (text.indexOf("://") < 0 && text.indexOf("jdbc:") < 0 && text.indexOf("JDBC:") < 0) text
    else EmbeddedUrl.replaceAllIn(text, m => scala.util.matching.Regex.quoteReplacement(withoutCredentials(m.matched)))

  /** `user:***@`: a password already masked (as the Python package publishes a connection string), which says who
    * connects and nothing secret. */
  private val MaskedUserInfo = """^[^/@?#:]*:\*\*\*@""".r

  /** A URL's `user[:password]@`: what precedes the first `@` before any `/`, `?` or `#`. */
  private val UrlUserInfo = "^[^/@?#]*@".r

  private val EmbeddedUrl = """(?i)jdbc:[a-z0-9]+:[^\s"'<>]+|[a-z][a-z0-9+.\-]+://[^\s"'<>]+""".r

  /** Query parameters whose value is a secret or a signature. */
  private val SecretParameters = Set(
    "x-amz-signature", "x-amz-credential", "x-amz-security-token", "x-goog-signature", "x-goog-credential", "sig",
    "signature", "token", "access_token", "accesstoken", "sas", "password", "passwd", "pwd", "secret", "client_secret",
    "api_key", "apikey", "key"
  )

  /** `rest` (what follows `scheme://`) without its secret query parameters; a `?` with none left goes too. */
  private def withoutSecretParameters(rest: String): String = {
    // the query is between the first `?` and the `#`; a `?` after the `#` is the fragment's
    val fragment = rest.indexOf('#') match { case -1 => rest.length; case at => at }
    val query = rest.indexOf('?')
    if (query < 0 || query > fragment) rest
    else {
      val kept = rest.substring(query + 1, fragment).split('&').filterNot(p => SecretParameters(p.takeWhile(_ != '=').toLowerCase(Locale.ROOT)))
      rest.substring(0, query) + (if (kept.isEmpty) "" else kept.mkString("?", "&", "")) + rest.substring(fragment)
    }
  }

  /** `//user:password@` (or `//user@`) before a host. */
  private val UserInfo = "//[^/@?;]*@".r

  /** An Oracle thin URL's `user/password@`: what lies between the driver type and the `@`. A password with characters
    * the URL gives a meaning to is written in double quotes (`scott/"p@ss-word"@`), and is taken whole; one with an
    * unclosed quote is still taken to the `@`. */
  private val OracleCredentials = "(?i)(jdbc:oracle:[a-z0-9]+:)[^@/]+/(?:\"[^\"]*\"|[^@]*)@".r

  /** A credential property with its separator; its value runs to the next separator, or to the table (the last `/`). */
  private val CredentialProperty = "(?i)([?&;])(?:user|username|password|pwd)=[^&;]*?(?=[&;]|/[^/]*$|$)".r

  /** A `?` with nothing left after it. */
  private val DanglingQuery = "\\?(?=/[^/]*$|$)".r

  private def segments(path: String): String = path.split('/').filter(s => s.nonEmpty && s != ".").mkString("/")

  /** Whether `location` names one place on its own - a URL (`s3://bucket/orders`), a path from the root (`/data/orders`), or a
    * Windows drive path (`C:/data/orders`) - rather than a relative one (`orders`, `sales/orders`), which matches any location
    * ending in it. A `ref://` reference counts as a URL; it is resolved to a real location before it is compared. */
  def isAbsolute(location: String): Boolean = {
    val c = canonical(location)
    c.startsWith("/") || UrlScheme.pattern.matcher(c).matches() || WindowsDrive.pattern.matcher(c).matches()
  }
}
