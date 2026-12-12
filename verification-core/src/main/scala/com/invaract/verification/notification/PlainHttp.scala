// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import java.util.Locale

/** Whether a sink may send credentials to a URL: not over plain `http://` to another machine, where anyone on the
  * network path reads them, unless whoever configured it says the connection is protected another way
  * (`allowPlainHttpCredentials=true`: a service mesh's TLS, a tunnel). `https://`, and `http://` to this machine
  * (`localhost`, `127.0.0.0/8`, `::1`: a local agent or proxy), are always allowed. */
private[verification] object PlainHttp {

  /** The property that allows credentials over plain http, in each sink's own properties. */
  val AllowKey = "allowPlainHttpCredentials"

  /** Whether a header carries a credential, by its name: `Authorization` and `Cookie`, and any whose name speaks of a
    * token, a key, a secret, a password, a signature or a session (`X-Api-Key`, `X-Auth-Token`). */
  def credentialHeader(name: String): Boolean = {
    val n = name.toLowerCase(Locale.ROOT)
    Set("authorization", "proxy-authorization", "cookie")(n) ||
      List("token", "key", "secret", "password", "passwd", "signature", "session", "auth").exists(n.contains)
  }

  /** Whether `host` (as a URL gives it, an IPv6 address in brackets or not) is this machine, from its text alone: no
    * name is looked up. */
  def loopback(host: String): Boolean = {
    val h = host.toLowerCase(Locale.ROOT).stripPrefix("[").stripSuffix("]")
    val parts = h.split('.').toList
    h == "localhost" || h.endsWith(".localhost") || h == "::1" || h == "0:0:0:0:0:0:0:1" ||
      (parts.size == 4 && parts.head == "127" && parts.forall(p => p.nonEmpty && p.length <= 3 && p.forall(_.isDigit) && p.toInt <= 255))
  }

  /** Why `owner` may not send the headers named `credentials` to `url`, if it may not: a plain `http://` URL to another
    * machine, and `allowed` not set. */
  def refusal(owner: String, url: String, credentials: Iterable[String], allowed: Boolean): Option[String] = {
    val uri = scala.util.Try(java.net.URI.create(url)).toOption
    val scheme = uri.flatMap(u => Option(u.getScheme)).map(_.toLowerCase(Locale.ROOT))
    val host = uri.flatMap(u => Option(u.getHost)).getOrElse("")
    val names = credentials.toList.distinct.sorted
    if (allowed || names.isEmpty || !scheme.contains("http") || loopback(host)) None
    else Some(
      s"$owner would send ${names.mkString(", ")} over plain http to $host, where anyone on the network path can read " +
        s"${if (names.size == 1) "it" else "them"}. Use an https:// URL, or set $AllowKey=true if the connection is " +
        "protected another way (a service mesh's TLS, a tunnel).")
  }

  /** `allowPlainHttpCredentials` as `properties` give it: true or false, anything else refused. */
  def allowed(owner: String, properties: Map[String, String]): Boolean =
    properties.get(AllowKey).map(_.trim.toLowerCase(Locale.ROOT)) match {
      case None | Some("false") => false
      case Some("true")         => true
      case Some(other)          => throw new IllegalArgumentException(s"$owner's '$AllowKey' must be true or false, not '$other'")
    }
}
