// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.scalatest.funsuite.AnyFunSuite

/** `ReadLocations`: where a file read is checked as having read. Pure; no Spark session. */
class ReadLocationsSpec extends AnyFunSuite {
  import ReadLocations._

  test("a location a declared input names is kept exactly as it is, even when a longer declared input names a part of it") {
    assert(attribute("file:/data/in/orders", Seq("in/orders")) == "file:/data/in/orders")
    assert(attribute("/data/in/orders/dt=1", Seq("in/orders", "in/orders/dt=1")) == "/data/in/orders/dt=1")
  }

  test("a location inside a declared input is reported at that input") {
    assert(attribute("/data/in/orders/dt=1/p.parquet", Seq("in/orders")) == "/data/in/orders")
    assert(attribute("file:/data/in/orders/dt=1/p.parquet", Seq("/data/in/orders")) == "/data/in/orders")
    assert(attribute("/data/in/orders/x", Seq("orders")) == "/data/in/orders")
  }

  test("the longest declared input a location lies inside wins") {
    assert(attribute("/data/in/orders/dt=1/p.parquet", Seq("orders", "in/orders/dt=1")) == "/data/in/orders/dt=1")
    assert(attribute("/data/in/orders/dt=1/p.parquet", Seq("in/orders/dt=1", "orders")) == "/data/in/orders/dt=1", "whatever the order")
  }

  test("a match is by whole segments: orders2 is not inside orders") {
    assert(attribute("/data/in/orders2/x", Seq("in/orders")) == "/data/in/orders2/x")
  }

  test("a parent of a declared input is not inside it") {
    assert(attribute("/data/in/orders", Seq("in/orders/dt=1")) == "/data/in/orders")
  }

  test("a URL keeps its scheme and bucket, and the store's other spellings count as the same store") {
    assert(attribute("s3a://b/in/orders/x", Seq("s3://b/in/orders")) == "s3://b/in/orders")
    assert(attribute("s3://b/in/orders/x", Seq("s3://b")) == "s3://b")
  }

  test("a part followed by .. is never used: what it climbs out of is not known") {
    assert(attribute("/data/in/orders/../secret/x", Seq("in/orders")) == "/data/in/orders/../secret/x")
    assert(attribute("/data/in/orders/a/../b", Seq("orders/a")) == "/data/in/orders/a/../b")
  }

  test("with no declared inputs, or none it lies inside, a location is unchanged") {
    assert(attribute("/data/in/orders/x", Nil) == "/data/in/orders/x")
    assert(attribute("/data/in/orders/x", Seq("in/customers")) == "/data/in/orders/x")
    assert(attribute("relative/a/b", Seq("a")) == "relative/a")
  }

  test("of: every root path, attributed, each once, in first-seen order") {
    assert(of(Seq("/d/orders/a", "/d/orders2", "/d/orders/b"), Seq("orders")) == List("/d/orders", "/d/orders2"))
    assert(of(Seq("/d/b", "/d/a"), Nil) == List("/d/b", "/d/a"))
    assert(of(Nil, Seq("x")) == Nil)
  }

  test("datasetsOf: several files read at once are their folder, unless they are one file on several days") {
    val files = (root: String) => root.contains(".")
    assert(ReadLocations.datasetsOf(List("file:/d/eu.csv", "file:/d/us.csv"), files) == List("/d"))
    assert(ReadLocations.datasetsOf(List("/d/r_20261230.csv", "/d/r_20261231.csv"), files) == List("/d/r_20261230.csv", "/d/r_20261231.csv"))
    assert(ReadLocations.datasetsOf(List("/d/eu.csv"), files) == List("/d/eu.csv") && ReadLocations.datasetsOf(Nil, files) == Nil)
    assert(ReadLocations.datasetsOf(List("/d/a", "/d/b"), files) == List("/d/a", "/d/b"), "folders are datasets of their own")
    assert(ReadLocations.datasetsOf(List("/d/t/dt=1/a.csv", "/d/t/dt=2/b.csv"), files) == List("/d/t"))
    assert(ReadLocations.datasetsOf(List("/x/d/eu.csv", "/x/d/us.csv"), files) == List("/x/d"), "the folder they are in, not the one above")
    assert(ReadLocations.datasetsOf(List("/x/2", "/x/3"), files) == List("/x/2", "/x/3"), "a folder is not a piece of another, whatever its name")
    assert(ReadLocations.datasetsOf(List("/a.csv", "/b.csv"), files) == List("/a.csv", "/b.csv"), "no folder to draft")
    assert(ReadLocations.datasetsOf(List("/d/a.csv", "/d/b"), files) == List("/d", "/d/b"))
  }

  test("datasetRoot: a file whose name says which dataset it is stays itself; a piece of one is its folder") {
    List("orders.csv", "orders_20261231.csv", "orders-2026-12-31.csv.gz", "orders_v2.csv", "ORDERS", "orders_123e4567-e89b-12d3-a456-426614174000.json")
      .foreach(f => assert(datasetRoot(s"/d/$f", isFile = true) == s"/d/$f"))
    List("17.json", "orders_17.csv", "orders_v2b.csv", "20261231.csv", "123e4567-e89b-12d3-a456-426614174000.json", "_.csv", "a3f9.json")
      .foreach(f => assert(datasetRoot(s"/d/$f", isFile = true) == "/d"))
    assert(datasetRoot("/d/orders/dt=1/orders.csv", isFile = true) == "/d/orders", "a file in a partition folder is a piece of the table")
    assert(datasetRoot("/orders.csv", isFile = true) == "/orders.csv" && datasetRoot("/17.csv", isFile = true) == "/17.csv", "no folder to draft")
    assert(datasetRoot("/d/orders.csv", isFile = false) == "/d/orders.csv" && datasetRoot("/", isFile = true) == "/")
  }

  test("datasetRoot: a file's folder, without trailing partition folders") {
    assert(datasetRoot("file:/d/orders/dt=1/h=2/p.parquet", isFile = true) == "/d/orders")
    assert(datasetRoot("/d/orders/dt=1", isFile = false) == "/d/orders")
    assert(datasetRoot("/d/orders/part-00000-123e4567-e89b-12d3-a456-426614174000-c000.snappy.parquet", isFile = true) == "/d/orders")
    assert(datasetRoot("/d/orders/part-a.parquet", isFile = true) == "/d/orders")
    assert(datasetRoot("/d/orders", isFile = false) == "/d/orders")
    assert(datasetRoot("/d/orders/x=1/data", isFile = false) == "/d/orders/x=1/data", "only trailing partition folders")
    assert(datasetRoot("/dt=1", isFile = false) == "/dt=1", "a location that is only a partition folder is left whole")
    assert(datasetRoot("s3://b/t/dt=1/f", isFile = true) == "s3://b/t")
    assert(datasetRoot("/d/=x", isFile = false) == "/d/=x", "a segment starting with = is no partition")
    assert(datasetRoot("/d/x=", isFile = false) == "/d/x=", "nor one ending with it")
    assert(datasetRoot("/d/t/=b=c", isFile = false) == "/d/t/=b=c", "a segment whose first = starts it has no key, whatever follows")
  }
}
