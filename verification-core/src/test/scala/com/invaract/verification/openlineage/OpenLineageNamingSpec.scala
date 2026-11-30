// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.openlineage

import com.invaract.verification.notification.CatalogInfo

import org.scalatest.funsuite.AnyFunSuite

/** Dataset names per the OpenLineage naming conventions (docs/OPENLINEAGE.md, section 2.2). */
class OpenLineageNamingSpec extends AnyFunSuite {
  private def named(location: String, catalog: Option[CatalogInfo] = None): DatasetId =
    OpenLineageNaming.dataset(location, catalog, "/work/job")

  test("local paths: namespace file, the absolute path; a relative one against the working directory") {
    assert(named("/data/out/report") == DatasetId("file", "/data/out/report"))
    assert(named("file:/data/out/report") == DatasetId("file", "/data/out/report"))
    assert(named("file:///data/out/report") == DatasetId("file", "/data/out/report"))
    assert(named("file://host/data/out") == DatasetId("file", "/data/out"))
    assert(named("file://host") == DatasetId("file", "/"))
    assert(named("file:rel/out") == DatasetId("file", "/work/job/rel/out"))
    assert(named("data/out/report") == DatasetId("file", "/work/job/data/out/report"))
    assert(named("./data/../out") == DatasetId("file", "/work/job/out"))
    assert(named("/a/./b/../c") == DatasetId("file", "/a/c"))
    assert(named("  /trimmed  ") == DatasetId("file", "/trimmed"))
    assert(named("C:\\data\\out") == DatasetId("file", "C:/data/out"))
  }

  test("Windows paths, as a job writes them and as a file: URI carries them, are the drive path with forward slashes") {
    assert(named("file:/C:/Users/x/orders") == DatasetId("file", "C:/Users/x/orders"), "Spark's form of a Windows path")
    assert(named("file:///C:/Users/x/orders") == DatasetId("file", "C:/Users/x/orders"))
    assert(named("C:/data/./out/../final") == DatasetId("file", "C:/data/final"))
    assert(named("C:\\data\\..\\..\\up") == DatasetId("file", "C:/up"), "no further up than the drive")
    assert(OpenLineageNaming.dataset("out\\report", None, "C:\\work\\job\\") == DatasetId("file", "C:/work/job/out/report"))
    assert(named("/C:x") == DatasetId("file", "/C:x"), "a drive is a letter, a colon and a separator")
    assert(named("/data/C:/x") == DatasetId("file", "/data/C:/x"), "only a leading drive is one")
  }

  test("normal form: empty segments, a trailing slash and .. past the root are gone; the root stays") {
    assert(named("//double//slash/") == DatasetId("file", "/double/slash"))
    assert(named("/../x") == DatasetId("file", "/x"))
    assert(named("/") == DatasetId("file", "/"))
    assert(named("file:///data/x/../y") == DatasetId("file", "/data/y"))
    assert(named("file://host/data/./y") == DatasetId("file", "/data/y"))
    assert(OpenLineageNaming.dataset("x", None, "/") == DatasetId("file", "/x"))
  }

  test("the default working directory is the process's own") {
    assert(OpenLineageNaming.dataset("rel") == DatasetId("file", java.nio.file.Paths.get(System.getProperty("user.dir"), "rel").normalize.toString.replace('\\', '/')))
  }

  test("object storage: the bucket is the namespace, the key the name; s3a and s3n are s3, gcs is gs") {
    assert(named("s3://bucket/a/b") == DatasetId("s3://bucket", "a/b"))
    assert(named("s3a://bucket/a/b") == DatasetId("s3://bucket", "a/b"))
    assert(named("s3n://bucket/a/b") == DatasetId("s3://bucket", "a/b"))
    assert(named("S3A://bucket/a") == DatasetId("s3://bucket", "a"), "a scheme is case-insensitive")
    assert(named("gs://bucket/a/b") == DatasetId("gs://bucket", "a/b"))
    assert(named("gcs://bucket/a") == DatasetId("gs://bucket", "a"))
    assert(named("s3://bucket") == DatasetId("s3://bucket", "/"), "the bucket itself, as openlineage-spark names it")
  }

  test("credentials never reach a name; an Azure container before @ is not a credential") {
    assert(named("s3a://AKIA:secret@bucket/a") == DatasetId("s3://bucket", "a"))
    assert(named("postgresql://user:pass@db.host:5432/sales/public/orders") == DatasetId("postgres://db.host:5432", "sales.public.orders"))
    assert(named("abfss://container@account.dfs.core.windows.net/path/t") == DatasetId("abfss://container@account.dfs.core.windows.net", "path/t"))
    assert(named("hdfs://user:pw@nn:8020/w") == DatasetId("hdfs://nn:8020", "/w"))
  }

  test("a password holding '@' is still stripped whole; an empty user part is no part of the host") {
    assert(named("s3a://user:p@ss@bucket/key") == DatasetId("s3://bucket", "key"))
    assert(named("hdfs://u:a@b@nn:8020/w") == DatasetId("hdfs://nn:8020", "/w"))
    assert(named("hdfs://@nn:8020/w") == DatasetId("hdfs://nn:8020", "/w"))
    assert(named("hdfs://nn/a?x=1?y=2#f") == DatasetId("hdfs://nn", "/a"), "the first ? ends the path")
    assert(named("hdfs://nn/a#f?x") == DatasetId("hdfs://nn", "/a"), "so does the first #, whichever comes first")
    assert(named("hdfs://nn/a#b#c") == DatasetId("hdfs://nn", "/a"), "the first # of several")
    assert(named("hdfs:///warehouse/t") == DatasetId("hdfs", "/warehouse/t"), "an empty authority: the scheme alone, the path still the path")
  }

  test("other hierarchical schemes: namespace scheme://authority, name the path; a query or fragment is not part of it") {
    assert(named("hdfs://nn:8020/warehouse/t") == DatasetId("hdfs://nn:8020", "/warehouse/t"))
    assert(named("hdfs://nn:8020") == DatasetId("hdfs://nn:8020", "/"))
    assert(named("wasbs://c@acct.blob.core.windows.net/x?sv=token") == DatasetId("wasbs://c@acct.blob.core.windows.net", "x"))
    assert(named("http://host/a#frag") == DatasetId("http://host", "/a"))
    assert(named("mysql://h:3306/db/t") == DatasetId("mysql://h:3306", "db.t"))
  }

  test("a trailing / names the same dataset; Azure's two schemes each name one container; a root is /") {
    // each as openlineage-spark names it (measured against its FilesystemDatasetUtils, docs/OPENLINEAGE.md section 12)
    assert(named("s3://bucket/out/") == DatasetId("s3://bucket", "out"))
    assert(named("s3://bucket/out//") == DatasetId("s3://bucket", "out"), "every trailing /")
    assert(named("s3://bucket/") == DatasetId("s3://bucket", "/"))
    assert(named("gs://bucket") == DatasetId("gs://bucket", "/"))
    assert(named("hdfs://nn:8020/w/t/") == DatasetId("hdfs://nn:8020", "/w/t"))
    assert(named("hdfs://nn:8020/") == DatasetId("hdfs://nn:8020", "/"))
    assert(named("hdfs://nn/a//b") == DatasetId("hdfs://nn", "/a//b"), "only a trailing / is dropped")
    assert(named("mysql://h:3306/db/t/") == DatasetId("mysql://h:3306", "db.t"))
    assert(named("abfs://c@a.dfs.core.windows.net/a/b/") == DatasetId("abfss://c@a.dfs.core.windows.net", "a/b"))
    assert(named("abfss://c@a.dfs.core.windows.net") == DatasetId("abfss://c@a.dfs.core.windows.net", "/"))
    assert(named("wasb://c@a.blob.core.windows.net/p") == DatasetId("wasbs://c@a.blob.core.windows.net", "p"))
    assert(named("ABFS://c@a.dfs.core.windows.net/p") == DatasetId("abfss://c@a.dfs.core.windows.net", "p"))
    assert(named("oss://bucket/p/") == DatasetId("oss://bucket", "/p"), "any other scheme keeps its leading /")
  }

  private def of(location: String, format: String) = OpenLineageNaming.dataset(location, None, "/work", Some(format))

  test("a Kafka topic: namespace kafka:// and the first server, name the topic") {
    assert(of("broker:9092/orders", "kafka") == DatasetId("kafka://broker:9092", "orders"))
    assert(of("b1:9092, b2:9092/orders", "KAFKA") == DatasetId("kafka://b1:9092", "orders"), "the first of several servers; any case")
    assert(of("kafka://broker:9092/orders", "kafka") == DatasetId("kafka://broker:9092", "orders"))
    assert(of("orders", "kafka") == DatasetId("kafka", "orders"), "no servers stated")
    assert(of("/orders", "kafka") == DatasetId("kafka", "orders"), "an empty server list")
    assert(of("u:p@broker:9092/orders", "kafka") == DatasetId("kafka://broker:9092", "orders"))
    assert(named("broker:9092/orders") == DatasetId("broker", "9092/orders"), "without its format, the same location is a URL")
  }

  test("a Pub/Sub topic or subscription: namespace pubsub, name topic:project:id or subscription:project:id") {
    assert(of("projects/p/topics/t", "pubsub") == DatasetId("pubsub", "topic:p:t"))
    assert(of("projects/p/subscriptions/s", "PubSub") == DatasetId("pubsub", "subscription:p:s"))
    assert(of("projects/p/snapshots/s", "pubsub") == DatasetId("pubsub", "projects/p/snapshots/s"), "anything else as it is")
    assert(of("projects/p/topics/t/x", "pubsub") == DatasetId("pubsub", "projects/p/topics/t/x"))
  }

  test("any other format is named by its location") {
    assert(of("s3://b/k", "parquet") == named("s3://b/k"))
    assert(OpenLineageNaming.dataset("rel/x", None, "/work", None) == DatasetId("file", "/work/rel/x"))
  }

  test("a JDBC table as openlineage-spark names it: the database's default port, its database and the table") {
    // each measured against openlineage-spark's JdbcDatasetUtils (lineage-crosscheck's NamingParitySpec)
    assert(named("jdbc:postgresql://h/sales/public.orders") == DatasetId("postgres://h:5432", "sales.public.orders"))
    assert(named("jdbc:postgresql://h:6000/sales/orders") == DatasetId("postgres://h:6000", "sales.orders"), "a stated port is kept")
    assert(named("jdbc:mysql://h/sales/orders") == DatasetId("mysql://h:3306", "sales.orders"))
    assert(named("jdbc:mariadb://h/sales/orders") == DatasetId("mariadb://h", "sales.orders"), "no default port: none")
    assert(named("jdbc:db2://h/sales/orders") == DatasetId("db2://h:6789", "sales.orders"))
    assert(named("jdbc:trino://h:8080/hive/sales/orders") == DatasetId("trino://h:8080", "hive/sales.orders"), "Trino's catalog/schema as it is")
    assert(named("jdbc:trino://h/hive/sales.orders") == DatasetId("trino://h:443", "hive.sales.orders"))
    assert(named("jdbc:redshift://c:5439/dev/public.orders") == DatasetId("redshift://c:5439", "dev.public.orders"))
    assert(named("jdbc:postgresql://u:p@h/sales/orders") == DatasetId("postgres://h:5432", "sales.orders"))
    assert(named("jdbc:postgresql://h:5432/sales?user=u&password=p/orders") == DatasetId("postgres://h:5432", "sales.orders"),
      "a query's properties are no part of either, and the table after them is still the table")
    assert(named("jdbc:postgresql://h:5432") == DatasetId("postgres://h:5432", ""), "no database, no table")
    assert(named("jdbc:postgresql:///orders") == DatasetId("postgres://", "orders"), "no host: the table is still the table")
    assert(named("jdbc:postgresql://[::1]/sales/orders") == DatasetId("postgres://[::1]", "sales.orders"), "an IPv6 host is left as it is")
  }

  test("SQL Server's and Teradata's database is a property; Teradata's port too") {
    assert(named("jdbc:sqlserver://h:1433;databaseName=sales/dbo.orders") == DatasetId("sqlserver://h:1433", "sales.dbo.orders"))
    assert(named("jdbc:sqlserver://h;database=sales;user=u;password=p/orders") == DatasetId("sqlserver://h", "sales.orders"))
    assert(named("jdbc:sqlserver://h;DATABASENAME=sales/orders") == DatasetId("sqlserver://h", "sales.orders"), "a property's name in any case")
    assert(named("jdbc:sqlserver://h/orders") == DatasetId("sqlserver://h", "orders"))
    assert(named("jdbc:sqlserver://h;encrypt/orders") == DatasetId("sqlserver://h", "orders"), "a property with no value is skipped")
    assert(named("jdbc:teradata://h/DATABASE=sales,DBS_PORT=1030/orders") == DatasetId("teradata://h:1030", "sales.orders"))
    assert(named("jdbc:teradata://h/DATABASE=sales/orders") == DatasetId("teradata://h:1025", "sales.orders"))
    assert(named("jdbc:teradata://h/orders") == DatasetId("teradata://h:1025", "orders"))
  }

  test("an Oracle thin URL: namespace oracle://host:port, name the SID or service and the table") {
    assert(named("jdbc:oracle:thin:@//h:1521/svc/S.T") == DatasetId("oracle://h:1521", "svc.S.T"))
    assert(named("jdbc:oracle:thin:@h/svc/T") == DatasetId("oracle://h:1521", "svc.T"), "the default port")
    assert(named("jdbc:oracle:thin:@h:1600:orcl/T") == DatasetId("oracle://h:1600", "orcl.T"))
    assert(named("jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=h)))/T") == DatasetId("oracle:thin:(DESCRIPTION=(ADDRESS=(HOST=h)))", "T"),
      "a TNS descriptor: the URL itself, as before")
    assert(named("jdbc:oracle:thin:h/T") == DatasetId("oracle:thin:h", "T"), "no @: not a thin address")
    assert(named("jdbc:oracle:thin:@/T") == DatasetId("oracle:thin:", "T"), "no host after the @")
    assert(named("jdbc:oracle:thin:scott/tiger@db:1521:orcl") == DatasetId("oracle://db:1521", "orcl"),
      "no table: the / before the @ is the credentials', which never reach the name")
    assert(named("jdbc:oracle:thin:@//h/a/b/T") == DatasetId("oracle://h:1521", "a/b.T"), "the host ends at its first /")
    assert(named("jdbc:oracle:thin:scott/ti@ger@(DESCRIPTION=(HOST=h:1))/T") == DatasetId("oracle:thin:(DESCRIPTION=(HOST=h:1))", "T"),
      "a TNS descriptor's credentials, a password holding '@' included, are stripped whole; the driver type is kept")
  }

  test("an opaque location's trailing / is dropped too; a lone / stays") {
    assert(named("dbfs:/mnt/data/t/") == DatasetId("dbfs", "/mnt/data/t"))
    assert(named("dbfs:/") == DatasetId("dbfs", "/"))
  }

  test("JDBC URLs are named by the database URL they wrap") {
    assert(named("jdbc:postgresql://h:5432/db/s/t") == DatasetId("postgres://h:5432", "db.s.t"))
    assert(named("jdbc:jdbc:postgresql://h:5432/db/t") == DatasetId("postgres://h:5432", "db.t"), "an adapter's prefix and the URL's")
  }

  test("an opaque JDBC URL is the namespace and the table the name, as openlineage-spark names them") {
    assert(named("jdbc:jdbc:h2:/data/bank;DB_CLOSE_DELAY=-1/ACCOUNTS") == DatasetId("h2:/data/bank;DB_CLOSE_DELAY=-1", "ACCOUNTS"))
    assert(named("jdbc:h2:mem:test/T") == DatasetId("h2:mem:test", "T"))
    assert(named("jdbc:sqlite:/var/db.sqlite/events") == DatasetId("sqlite:/var/db.sqlite", "events"))
    assert(named("jdbc:POSTGRESQL:x/t") == DatasetId("postgres:x", "t"), "the scheme as the conventions spell it")
    assert(named("jdbc:derby:memdb") == DatasetId("derby", "memdb"), "no table part: the URL is the name")
  }

  test("an opaque JDBC URL's credentials never reach its namespace: user/password@ or a user, password or pwd property") {
    assert(named("jdbc:oracle:thin:scott/tiger@db:1521:orcl/EMP") == DatasetId("oracle://db:1521", "orcl.EMP"))
    assert(named("jdbc:oracle:thin:@db:1521:orcl/EMP") == DatasetId("oracle://db:1521", "orcl.EMP"))
    assert(named("jdbc:oracle:thin:scott/ti@ger@db:1521:orcl/EMP") == DatasetId("oracle://db:1521", "orcl.EMP"), "a password holding '@' is stripped whole")
    assert(named("jdbc:oracle:@db:1521/EMP") == DatasetId("oracle://db:1521", "EMP"), "no driver type, no database: the table alone")
    assert(named("jdbc:h2:mem:t;USER=sa;PASSWORD=secret;MODE=MySQL/T") == DatasetId("h2:mem:t;MODE=MySQL", "T"))
    assert(named("jdbc:h2:mem:t;user = sa ;Pwd=x;username=u/T") == DatasetId("h2:mem:t", "T"))
    assert(!named("jdbc:h2:mem:t;PASSWORD=secret/T").toString.contains("secret"))
  }

  test("an opaque scheme (bigquery:...) is that scheme's namespace, its colons dots") {
    assert(named("bigquery:proj.ds.t") == DatasetId("bigquery", "proj.ds.t"))
    assert(named("bigquery:proj:ds.t") == DatasetId("bigquery", "proj.ds.t"))
  }

  test("a bare name is its catalog table when it resolved to one, else a relative path") {
    val catalog = CatalogInfo(Some("hive"), Some("spark_catalog"), None, List("sales"), Some("orders"))
    assert(named("sales.orders", Some(catalog)) == DatasetId("hive://spark_catalog", "sales.orders"))
    assert(named("sales.orders") == DatasetId("file", "/work/job/sales.orders"))
    assert(named("report.parquet", Some(catalog.copy(table = None))) == DatasetId("file", "/work/job/report.parquet"))
    assert(named("/abs/t", Some(catalog)) == DatasetId("file", "/abs/t"), "a path stays a path")
  }

  test("a bare name whose catalog says where the table is stored is named by that location, as openlineage-spark does") {
    val created = CatalogInfo(Some("iceberg"), Some("ice"), Some("/wh/ice/db/t"), List("db"), Some("t"))
    assert(named("ice.db.t", Some(created)) == DatasetId("file", "/wh/ice/db/t"))
    assert(named("ice.db.t", Some(created.copy(location = Some("s3a://bucket/wh/db/t")))) == DatasetId("s3://bucket", "wh/db/t"))
    assert(named("ice.db.t", Some(created.copy(location = Some("elsewhere")))) == DatasetId("file", "db.t"),
      "a location that is itself a bare name is no location: the catalog's table")
    assert(named("ice.db.t", Some(created.copy(location = None))) == DatasetId("iceberg://ice", "db.t"), "no location: the catalog's table")
  }

  test("table: a catalog's table, under its location's namespace or technology://catalog") {
    assert(OpenLineageNaming.table(CatalogInfo(Some("iceberg"), Some("prod"), Some("s3://wh/db"), List("db"), Some("t"))) == Some(DatasetId("s3://wh", "db.t")))
    assert(OpenLineageNaming.table(CatalogInfo(Some("iceberg"), Some("prod"), None, List("a", "b"), Some("t"))) == Some(DatasetId("iceberg://prod", "a.b.t")))
    assert(OpenLineageNaming.table(CatalogInfo(Some("hive"), None, None, Nil, Some("t"))) == Some(DatasetId("hive", "t")))
    assert(OpenLineageNaming.table(CatalogInfo(None, None, None, Nil, Some("t"))) == Some(DatasetId("catalog", "t")))
    assert(OpenLineageNaming.table(CatalogInfo(Some("hive"), Some("c"), None, Nil, None)).isEmpty)
    // a Hive metastore and a Glue Data Catalog, as openlineage-spark names them (NamingParitySpec holds it to its code)
    assert(OpenLineageNaming.table(CatalogInfo(Some("hive"), Some("spark_catalog"), Some("thrift://meta-a:9083,thrift://meta-b:9083"), List("sales"), Some("orders")))
      == Some(DatasetId("hive://meta-a:9083", "sales.orders")))
    assert(OpenLineageNaming.table(CatalogInfo(Some("hive"), Some("spark_catalog"), Some("THRIFT://meta-a"), List("sales"), Some("orders")))
      == Some(DatasetId("hive://meta-a", "sales.orders")))
    assert(OpenLineageNaming.table(CatalogInfo(Some("hive"), Some("spark_catalog"), Some("arn:aws:glue:eu-west-1:123456789012"), List("sales"), Some("orders")))
      == Some(DatasetId("arn:aws:glue:eu-west-1:123456789012", "table/sales/orders")))
    assert(OpenLineageNaming.table(CatalogInfo(Some("hive"), Some("spark_catalog"), Some("arn:aws:glue:eu-west-1:123456789012"), Nil, Some("orders")))
      == Some(DatasetId("arn:aws:glue:eu-west-1:123456789012", "table/orders")))
    assert(OpenLineageNaming.table(CatalogInfo(Some("hive"), Some("spark_catalog"), Some("arn:aws:s3:::bucket"), List("sales"), Some("orders"))).map(_.name)
      == Some("sales.orders"), "only a Glue ARN names a table by path")
    // a catalog with a warehouse is named by it, as openlineage-spark names it; a metastore or Glue first
    def info(location: Option[String], warehouse: Option[String]) = CatalogInfo(Some("hive"), Some("spark_catalog"), location, List("sales"), Some("orders"), warehouse)
    assert(OpenLineageNaming.table(info(None, Some("file:/data/wh/"))) == Some(DatasetId("file:/data/wh", "sales.orders")))
    assert(OpenLineageNaming.table(info(Some("embedded:jdbc:derby:;databaseName=/m"), Some("/data/wh"))) == Some(DatasetId("file:/data/wh", "sales.orders")))
    assert(OpenLineageNaming.table(info(Some("thrift://meta:9083"), Some("/data/wh"))) == Some(DatasetId("hive://meta:9083", "sales.orders")))
    assert(OpenLineageNaming.table(info(Some("arn:aws:glue:eu-west-1:1"), Some("/data/wh"))) == Some(DatasetId("arn:aws:glue:eu-west-1:1", "table/sales/orders")))
    assert(OpenLineageNaming.table(info(Some("s3://b/wh/sales.db/orders"), None)) == Some(DatasetId("s3://b", "sales.orders")), "no warehouse: by the location, as before")
    // a "table" that is a path (Delta's delta.`/data/orders`) is in no catalog: no symlink
    assert(OpenLineageNaming.table(CatalogInfo(Some("delta"), Some("spark_catalog"), None, List("delta"), Some("/data/orders"), Some("/wh"))).isEmpty)
    assert(OpenLineageNaming.table(CatalogInfo(Some("delta"), Some("spark_catalog"), None, List("delta"), Some("C:\\data\\orders"))).isEmpty)
    assert(OpenLineageNaming.warehouseNamespace("/data/wh/") == "file:/data/wh")
    assert(OpenLineageNaming.warehouseNamespace("file:///data/wh") == "file:/data/wh")
    assert(OpenLineageNaming.warehouseNamespace("file:/data/wh") == "file:/data/wh")
    assert(OpenLineageNaming.warehouseNamespace(" hdfs://nn:8020/wh/ ") == "hdfs://nn:8020/wh")
    assert(OpenLineageNaming.isCatalogService("thrift://m:9083") && OpenLineageNaming.isCatalogService("arn:aws:glue:r:1"))
    assert(!OpenLineageNaming.isCatalogService("embedded:jdbc:derby:x") && !OpenLineageNaming.isCatalogService("s3://b/t"))
    // a bare table its write creates is named by where it is stored, never by its metastore's address
    val hive = Some(info(Some("thrift://meta:9083"), Some("/data/wh")))
    assert(named("orders", hive) == DatasetId("hive://meta:9083", "sales.orders"))
    assert(named("orders", Some(info(Some("embedded:jdbc:derby:;databaseName=/m"), None))) == DatasetId("hive://spark_catalog", "sales.orders"))
    assert(named("orders", Some(info(Some("/data/wh/sales.db/orders"), None))) == DatasetId("file", "/data/wh/sales.db/orders"))
  }
}
