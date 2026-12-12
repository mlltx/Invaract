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

  // -- credentials ---------------------------------------------------------------------------------------------------

  import Locations.{scrub, withoutCredentials}

  test("withoutCredentials: any URL's user and password go, a bare user (a token in the user's place) too") {
    assert(withoutCredentials("s3a://AKIA123:s3cr3t@bucket/orders") == "s3a://bucket/orders")
    assert(withoutCredentials("https://user:pass@host:8443/x/y.csv") == "https://host:8443/x/y.csv")
    assert(withoutCredentials("https://ghp_token@github.com/org/repo") == "https://github.com/org/repo")
    assert(withoutCredentials("mongodb://u:p@db1,db2/app") == "mongodb://db1,db2/app")
    // a password already masked says who connects and nothing secret, so it is left as written
    assert(withoutCredentials("postgresql://loader:***@db.internal/warehouse") == "postgresql://loader:***@db.internal/warehouse")
    assert(withoutCredentials("postgresql://loader:x***@db/w") == "postgresql://db/w", "only a password that is all mask")
  }

  test("withoutCredentials: an Azure URL keeps its container, and a registry reference its id, which are what precede their @") {
    Seq("abfss://c@acct.dfs.core.windows.net/x", "abfs://c@acct/x", "wasbs://c@acct/x", "wasb://c@acct/x", "ABFSS://c@acct/x",
      "registry://orders@1.0.0", "registry://orders@latest")
      .foreach(l => assert(withoutCredentials(l) == l, l))
  }

  test("withoutCredentials: an @ that is not before the host is kept: in a path, in a query, in a plain path") {
    Seq("s3://bucket/a@b/c", "https://host/x?email=a@b.com", "/data/a@b", "C:/data/x", "orders", "hdfs://nn:8020/data")
      .foreach(l => assert(withoutCredentials(l) == l, l))
  }

  test("withoutCredentials: a signed URL loses its signature and credential parameters, whatever their case, and keeps the rest") {
    assert(withoutCredentials("https://b.s3.amazonaws.com/k.csv?X-Amz-Algorithm=AWS4&X-Amz-Credential=AK%2F1&X-Amz-Date=20261212" +
      "&X-Amz-Security-Token=t&X-Amz-Signature=abc") == "https://b.s3.amazonaws.com/k.csv?X-Amz-Algorithm=AWS4&X-Amz-Date=20261212")
    assert(withoutCredentials("https://acct.blob.core.windows.net/c/b.parquet?sv=2020-08-04&sp=r&SIG=abc") ==
      "https://acct.blob.core.windows.net/c/b.parquet?sv=2020-08-04&sp=r")
    assert(withoutCredentials("https://storage.googleapis.com/b/o?X-Goog-Credential=c&x-goog-signature=s&alt=media") ==
      "https://storage.googleapis.com/b/o?alt=media")
    Seq("sig", "signature", "token", "access_token", "accesstoken", "sas", "password", "passwd", "pwd", "secret", "client_secret",
      "api_key", "apikey", "key", "x-amz-signature", "x-amz-credential", "x-amz-security-token", "x-goog-signature", "x-goog-credential")
      .foreach(p => assert(withoutCredentials(s"https://h/x?a=1&$p=v") == "https://h/x?a=1", p))
    assert(withoutCredentials("https://h/x?keyword=v&tokens=w") == "https://h/x?keyword=v&tokens=w", "a name that only starts like one stays")
  }

  test("withoutCredentials: a query left empty goes with its ?, a fragment stays, a parameter with no value counts by its name") {
    assert(withoutCredentials("https://h/x?token=1") == "https://h/x")
    assert(withoutCredentials("https://h/x?token=1#part") == "https://h/x#part")
    assert(withoutCredentials("https://h/x?a=1&key=2#f") == "https://h/x?a=1#f")
    assert(withoutCredentials("https://h/x?token") == "https://h/x")
    assert(withoutCredentials("https://u:p@h/x?a=1&sig=2") == "https://h/x?a=1", "both at once")
    assert(withoutCredentials("https://h/x#frag?token=1") == "https://h/x#frag?token=1", "a ? after the # is the fragment's")
  }

  test("withoutCredentials: a JDBC URL goes through its own rules") {
    assert(withoutCredentials("jdbc:postgresql://u:p@db:5432/app/orders") == Locations.withoutJdbcCredentials("jdbc:postgresql://u:p@db:5432/app/orders"))
    assert(withoutCredentials("JDBC:mysql://db/app?user=a&password=b/orders") == "JDBC:mysql://db/app/orders")
  }

  test("canonical compares a location without its credentials: it matches the same place declared without them") {
    assert(canonical("s3a://AKIA:secret@bucket/orders") == canonical("s3://bucket/orders"))
    assert(canonical("https://h/x.csv?X-Amz-Signature=a") == canonical("https://h/x.csv"))
    assert(canonical("abfss://c@acct/x") != canonical("abfss://d@acct/x"), "an Azure container still tells places apart")
  }

  test("scrub: every URL in a text loses its credentials; the text around it, and quotes, stay") {
    assert(scrub("wrote 's3a://k:s@b/x' and \"https://u:p@h/y?sig=1\", then <jdbc:postgresql://db/app?password=x/t>") ==
      "wrote 's3a://b/x' and \"https://h/y\", then <jdbc:postgresql://db/app/t>")
    assert(scrub("read jdbc:oracle:thin:scott/tiger@db:1521:orcl/orders done") == "read jdbc:oracle:thin:@db:1521:orcl/orders done",
      "a JDBC URL with no :// is found too")
    assert(scrub("JDBC:mysql://db/app?user=a/orders") == "JDBC:mysql://db/app/orders")
  }

  test("scrub: a text with no URL is returned as it is, the same string, unread") {
    val plain = "orders: 3 violations; contact ops@example.com"
    assert(scrub(plain) eq plain)
    val clean = "read s3://bucket/orders"
    assert(scrub(clean) == clean)
  }
}
