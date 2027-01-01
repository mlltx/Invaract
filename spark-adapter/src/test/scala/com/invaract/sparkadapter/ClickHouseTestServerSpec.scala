// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.scalatest.funsuite.AnyFunSuite

import java.io.{FileNotFoundException, IOException}
import java.net.InetSocketAddress
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicInteger

/** The download of the ClickHouse server the connector's tests run: GitHub answering 503 for a moment must not fail them. */
class ClickHouseTestServerSpec extends AnyFunSuite {

  /** Serves each of `statuses` in turn, then the last one again; `body` gets the URL, the file to fetch to and a request count. */
  private def serving(statuses: Int*)(body: (String, Path, () => Int) => Unit): Unit = {
    val requests = new AtomicInteger
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", (e: HttpExchange) => {
      val status = statuses(math.min(requests.getAndIncrement(), statuses.size - 1))
      val content = (if (status == 200) "the server" else "an error page").getBytes("UTF-8")
      e.sendResponseHeaders(status, content.length.toLong)
      e.getResponseBody.write(content)
      e.close()
    })
    server.start()
    try body(s"http://127.0.0.1:${server.getAddress.getPort}/clickhouse", Files.createTempDirectory("clickhouse-download").resolve("clickhouse"), () => requests.get)
    finally server.stop(0)
  }

  private def text(p: Path): String = new String(Files.readAllBytes(p), "UTF-8")

  private def leftovers(dest: Path): Int = dest.getParent.toFile.list().length

  test("a download the server refuses for a moment is tried again") {
    serving(503, 502, 200) { (url, dest, requests) =>
      ClickHouseTestServer.downloadTo(url, dest, List(1L, 1L))
      assert(text(dest) == "the server" && requests() == 3 && leftovers(dest) == 1)
    }
  }

  test("a server that keeps failing fails the download after the last wait, leaving nothing behind") {
    serving(503) { (url, dest, requests) =>
      assert(intercept[IOException](ClickHouseTestServer.downloadTo(url, dest, List(1L, 1L))).getMessage.contains("503"))
      assert(requests() == 3 && leftovers(dest) == 0)
    }
  }

  test("a file that is not there is not asked for twice") {
    serving(404) { (url, dest, requests) =>
      intercept[FileNotFoundException](ClickHouseTestServer.downloadTo(url, dest, List(1L, 1L)))
      assert(requests() == 1 && leftovers(dest) == 0)
    }
  }
}
