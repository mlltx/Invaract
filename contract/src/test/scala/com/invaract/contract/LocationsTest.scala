// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

class LocationsTest extends AnyFunSuite {
  import Locations.{canonical, isAbsolute}

  test("backslashes become slashes, and surrounding space goes") {
    assert(canonical("data\\orders") == "data/orders")
    assert(canonical("  /data/orders  ") == "/data/orders")
    assert(canonical("C:\\work\\out.parquet") == "C:/work/out.parquet")
  }

  test("a file: scheme is dropped, in any case and with any number of slashes after it") {
    assert(canonical("file:/data/orders") == "/data/orders")
    assert(canonical("file:///data/orders") == "/data/orders")
    assert(canonical("FILE:/data/orders") == "/data/orders")
    assert(canonical("file:data/orders") == "data/orders")
    assert(canonical("files/data") == "files/data", "only the scheme, not a path starting with the same letters")
  }

  test("a URL scheme is lower-cased and one store's spellings are folded; the authority and path are kept") {
    assert(canonical("S3A://bucket/orders") == "s3://bucket/orders")
    assert(canonical("s3n://bucket/orders") == "s3://bucket/orders")
    assert(canonical("s3://bucket/orders") == "s3://bucket/orders")
    assert(canonical("abfss://c@acct.dfs.core.windows.net/x") == "abfs://c@acct.dfs.core.windows.net/x")
    assert(canonical("wasbs://c@acct/x") == "wasb://c@acct/x")
    assert(canonical("GS://Bucket/Orders") == "gs://Bucket/Orders")
    assert(canonical("hdfs://nn:8020/data/orders") == "hdfs://nn:8020/data/orders")
  }

  test("empty and '.' segments go: repeated, trailing and leading-dot slashes change nothing; '..' and case stay") {
    assert(canonical("data//orders/") == "data/orders")
    assert(canonical("./data/./orders") == "data/orders")
    assert(canonical("/data//orders//") == "/data/orders")
    assert(canonical("s3://bucket//orders/") == "s3://bucket/orders")
    assert(canonical("/x/../orders") == "/x/../orders")
    assert(canonical("Data/Orders") == "Data/Orders")
  }

  test("degenerate locations keep their meaning: the root, empty, and a scheme with no path") {
    assert(canonical("/") == "/")
    assert(canonical("//") == "/")
    assert(canonical("") == "")
    assert(canonical("s3://") == "s3://")
    assert(canonical("file:") == "")
  }

  test("a single letter before ':' is a Windows drive, never a URL scheme") {
    assert(canonical("c://data") == "c:/data")
    assert(isAbsolute("c://data"))
  }

  test("a JDBC location leaves its URL's credentials out: user info, Oracle's user/password@, and credential properties") {
    import Locations.withoutJdbcCredentials
    assert(withoutJdbcCredentials("jdbc:postgresql://alice:s3cret@db:5432/sales/orders") == "jdbc:postgresql://db:5432/sales/orders")
    assert(withoutJdbcCredentials("jdbc:mysql://alice@db/sales/orders") == "jdbc:mysql://db/sales/orders", "a user alone")
    assert(withoutJdbcCredentials("jdbc:oracle:thin:scott/tiger@db:1521:orcl/orders") == "jdbc:oracle:thin:@db:1521:orcl/orders")
    assert(withoutJdbcCredentials("jdbc:oracle:thin:scott/\"p@ss-w/rd\"@//db:1521/svc/orders") == "jdbc:oracle:thin:@//db:1521/svc/orders",
      "a quoted password is taken whole, an @ or / in it included")
    assert(withoutJdbcCredentials("jdbc:oracle:thin:scott/\"tig-er@//db:1521/svc/orders") == "jdbc:oracle:thin:@//db:1521/svc/orders",
      "an unclosed quote still leaves no password behind")
    assert(withoutJdbcCredentials("jdbc:oracle:thin:@//db:1521/svc/orders") == "jdbc:oracle:thin:@//db:1521/svc/orders", "no credentials: as written")
    assert(withoutJdbcCredentials("jdbc:postgresql://db/sales?user=alice&password=s3cret/orders") == "jdbc:postgresql://db/sales/orders")
    assert(withoutJdbcCredentials("jdbc:postgresql://db/sales?USER=alice&ssl=true&Password=s3/cret/orders") == "jdbc:postgresql://db/sales?ssl=true/orders",
      "any case, a value holding a '/', the other properties kept")
    assert(withoutJdbcCredentials("jdbc:postgresql://db/sales?ssl=true&pwd=x/orders") == "jdbc:postgresql://db/sales?ssl=true/orders")
    assert(withoutJdbcCredentials("jdbc:sqlserver://db:1433;databaseName=sales;username=a;password=b/orders") ==
      "jdbc:sqlserver://db:1433;databaseName=sales/orders")
    assert(withoutJdbcCredentials("jdbc:derby:memory:x;create=true;user=a") == "jdbc:derby:memory:x;create=true", "no table")
    assert(withoutJdbcCredentials("jdbc:postgresql://db/sales?password=x") == "jdbc:postgresql://db/sales", "no table, nothing left after '?'")
    assert(withoutJdbcCredentials("jdbc:postgresql://db/sales?username_hint=a/orders") == "jdbc:postgresql://db/sales?username_hint=a/orders",
      "a property only named like a credential")
    assert(withoutJdbcCredentials("JDBC:h2:mem:x;USER=sa/T") == "JDBC:h2:mem:x/T", "the jdbc: prefix in any case")
    assert(withoutJdbcCredentials("s3://key:secret@bucket/orders?user=a") == "s3://key:secret@bucket/orders?user=a", "not a JDBC location: as it is")
    assert(canonical("jdbc:postgresql://alice:s3cret@db/sales?password=x/orders") == canonical("jdbc:postgresql://db/sales/orders"),
      "a contract that names the table with or without them matches the same table")
  }

  test("isAbsolute: a URL, a path from the root and a drive path name one place; anything else is relative") {
    List("/data/orders", "s3://bucket/orders", "S3A://bucket/orders", "C:\\data\\orders", "c:/data", "ref://orders",
      "file:/data/orders", "  /data  ", "hdfs://nn:8020/x", "/").foreach(l => assert(isAbsolute(l), l))
    List("orders", "sales/orders", "./orders", "file:orders", "c:data", "ab:/x", "", "gold.orders").foreach(l => assert(!isAbsolute(l), l))
  }
}
