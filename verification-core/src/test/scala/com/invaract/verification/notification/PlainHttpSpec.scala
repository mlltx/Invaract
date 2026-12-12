// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermissions

import org.scalatest.funsuite.AnyFunSuite

/** Sinks never send a credential where the network can read it, and write events their owner alone can read. */
class PlainHttpSpec extends AnyFunSuite {

  test("credentialHeader: Authorization, Cookie, and any header named for a token, key, secret, password, signature or session") {
    List("Authorization", "proxy-authorization", "Cookie", "X-Api-Key", "X-Auth-Token", "X-Client-Secret", "X-Password", "X-Passwd",
      "X-Signature", "X-Session-Id", "X-Authn").foreach(h => assert(PlainHttp.credentialHeader(h), h))
    List("X-Team", "Accept-Language", "X-Request-Id", "Content-Encoding").foreach(h => assert(!PlainHttp.credentialHeader(h), h))
  }

  test("loopback: this machine by name or address, never looked up") {
    List("localhost", "LOCALHOST", "api.localhost", "127.0.0.1", "127.255.0.9", "::1", "[::1]", "0:0:0:0:0:0:0:1").foreach(h => assert(PlainHttp.loopback(h), h))
    List("example.com", "localhost.example.com", "128.0.0.1", "127.0.0", "127.0.0.1.5", "127.0.0.256", "127.0.0.1000", "127..0.1", "127.0.0.x",
      "10.0.0.1", "::2", "").foreach(h => assert(!PlainHttp.loopback(h), h))
  }

  test("refusal: plain http to another machine with a credential, and only that") {
    val why = PlainHttp.refusal("S", "http://collector.example:8080/events", List("X-Api-Key", "Authorization", "Authorization"), allowed = false)
    assert(why.contains("S would send Authorization, X-Api-Key over plain http to collector.example, where anyone on the network path can read " +
      "them. Use an https:// URL, or set allowPlainHttpCredentials=true if the connection is protected another way (a service mesh's TLS, a tunnel)."))
    assert(PlainHttp.refusal("S", "HTTP://c", List("Authorization"), allowed = false).exists(_.contains("send Authorization over plain http to c, where anyone on the network path can read it.")))
    assert(PlainHttp.refusal("S", "http://c", List("Authorization"), allowed = true).isEmpty)
    assert(PlainHttp.refusal("S", "http://c", Nil, allowed = false).isEmpty)
    assert(PlainHttp.refusal("S", "https://c", List("Authorization"), allowed = false).isEmpty)
    assert(PlainHttp.refusal("S", "http://127.0.0.1:9", List("Authorization"), allowed = false).isEmpty)
    assert(PlainHttp.refusal("S", "not a url", List("Authorization"), allowed = false).isEmpty, "the sink's own validation says what is wrong")
  }

  test("allowed: true or false, nothing else") {
    assert(!PlainHttp.allowed("S", Map.empty))
    assert(PlainHttp.allowed("S", Map("allowPlainHttpCredentials" -> " TRUE ")))
    assert(!PlainHttp.allowed("S", Map("allowPlainHttpCredentials" -> "false")))
    assert(intercept[IllegalArgumentException](PlainHttp.allowed("S", Map("allowPlainHttpCredentials" -> "1"))).getMessage ==
      "'S's allowPlainHttpCredentials' must be true or false, not '1'.")
  }

  test("the HTTP sink refuses a bearer token or a credential header over plain http at setup, and allows what is protected") {
    val sink = new HttpNotificationSink { override protected def environmentVariable(name: String) = Some("tok") }
    val refused = intercept[IllegalArgumentException](sink.configure(Map("url" -> "http://collector.example/e", "bearerTokenEnv" -> "T")))
    assert(refused.getMessage.startsWith("HttpNotificationSink would send Authorization over plain http to collector.example"))
    assert(intercept[IllegalArgumentException](sink.configure(Map("url" -> "http://c/e", "header.X-Api-Key" -> "s"))).getMessage.contains("X-Api-Key"))
    sink.configure(Map("url" -> "http://c/e", "header.X-Team" -> "data"))
    sink.configure(Map("url" -> "https://c/e", "bearerTokenEnv" -> "T"))
    sink.configure(Map("url" -> "http://localhost:9/e", "bearerTokenEnv" -> "T"))
    sink.configure(Map("url" -> "http://c/e", "bearerTokenEnv" -> "T", "allowPlainHttpCredentials" -> "true"))
  }

  private val posix = java.nio.file.FileSystems.getDefault.supportedFileAttributeViews.contains("posix")

  test("OwnerOnly: a new event file is its owner's alone; an existing one keeps its permissions") {
    assume(posix, "a file system with POSIX permissions")
    val dir = Files.createTempDirectory("owner-only")
    try {
      val created = dir.resolve("events.jsonl")
      val sink = new FileNotificationSink
      sink.configure(Map("path" -> created.toString))
      sink.publish(ContractValidationEvent("c@1", "PASSED", Nil, 1L, Map.empty))
      assert(PosixFilePermissions.toString(Files.getPosixFilePermissions(created)) == "rw-------")
      assert(Files.readAllLines(created).size == 1)
      val existing = Files.createFile(dir.resolve("shared.jsonl"), PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-r-----")))
      Files.write(existing, "x\n".getBytes)
      OwnerOnly.append(existing, "y\n".getBytes)
      assert(PosixFilePermissions.toString(Files.getPosixFilePermissions(existing)) == "rw-r-----")
      assert(new String(Files.readAllBytes(existing)) == "x\ny\n", "appended to, never emptied")
    } finally {
      Files.list(dir).forEach(f => Files.delete(f))
      Files.delete(dir)
    }
  }
}
