// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.types.StructType
import org.scalatest.BeforeAndAfterEach
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** Direct unit coverage for `CatalogIdentitySupport`'s Hive-metastore-URI
  * resolution and technology-gated location lookup. `HiveConnectorSpec`/
  * `StructuralVerifierSpec` already exercise this class indirectly, through
  * a real write/read - but never against the specific boundaries this
  * file's own logic branches on (an explicitly-empty `hive.metastore.uris`,
  * and a non-Hive session catalog). A scoped Stryker run against this file
  * (see CLAUDE.md's Mutation Testing Requirement) found exactly these
  * boundaries genuinely uncovered - not by inspection.
  */
class CatalogIdentitySupportSpec extends AnyFunSuite with BeforeAndAfterAll with BeforeAndAfterEach {
  private var spark: SparkSession = _
  private var defaultConnectionUrl: String = _

  override def beforeAll(): Unit = {
    // A unique, per-run embedded Derby metastore - the same convention
    // HiveConnectorSpec already uses, and for the same reason: embedded
    // Derby holds an exclusive lock on its database directory, so two
    // JVMs both defaulting to Spark's shared `./metastore_db` path (as
    // this suite did before adding the real `CREATE TABLE` calls below)
    // can collide. Confirmed the hard way: Stryker4s's own "2
    // test-runners" run this suite in separate JVM processes for its
    // initial coverage pass, and without this, that collision hung the
    // whole run until a socket-level timeout killed it - reproducible
    // locally and in CI alike, unrelated to any --timeout/--timeout-factor
    // setting, since the hang was never inside Stryker's own timeout logic.
    val scratchDir = Files.createTempDirectory("invaract-catalog-identity-support-test")
    System.setProperty("derby.stream.error.file", scratchDir.resolve("derby.log").toString)
    defaultConnectionUrl = s"jdbc:derby:;databaseName=${scratchDir.resolve("metastore_db")};create=true"

    spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("CatalogIdentitySupportSpec")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.sql.warehouse.dir", scratchDir.resolve("warehouse").toString)
      .config("javax.jdo.option.ConnectionURL", defaultConnectionUrl)
      .config("spark.ui.enabled", "false")
      .enableHiveSupport()
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()

  // Every test sets exactly the Hadoop-conf keys it needs, rather than
  // relying on a previous test's leftover values - `hiveMetastoreLocation`
  // reads `sessionState.newHadoopConf()`, a fresh copy of
  // `sparkContext.hadoopConfiguration` taken on every call, so a direct
  // mutation of the latter here is visible to the very next call.
  //
  // javax.jdo.option.ConnectionURL specifically is *restored* to
  // beforeAll's own per-run default, not unset - it was registered via
  // the SparkSession builder (SQLConf-level, not just hadoopConf), so
  // there is no separate "builder default" layer underneath a runtime
  // spark.conf.set/unset to fall back to. A plain unset here would
  // permanently erase that default the first time any test overrides it
  // via spark.conf.set, breaking every later test that relies on the
  // real per-run metastore path (confirmed the hard way: exactly this
  // bug silently made a later test's "real lookup" branch always resolve
  // to None, masking what it was meant to prove).
  override def afterEach(): Unit = {
    spark.sparkContext.hadoopConfiguration.unset("hive.metastore.uris")
    spark.sparkContext.hadoopConfiguration.unset("javax.jdo.option.ConnectionURL")
    spark.sparkContext.hadoopConfiguration.unset("hive.metastore.client.factory.class")
    spark.sparkContext.hadoopConfiguration.unset("hive.metastore.glue.catalogid")
    spark.conf.unset("spark.glue.accountId")
    spark.conf.unset("spark.sql.catalog.ice.warehouse")
    spark.conf.unset("spark.sql.catalog.spark_catalog.warehouse")
    spark.conf.set("javax.jdo.option.ConnectionURL", defaultConnectionUrl)
  }

  private def tableIn(db: String, name: String): CatalogTable =
    CatalogTable(
      identifier = TableIdentifier(name, Some(db)),
      tableType = CatalogTableType.EXTERNAL,
      storage = CatalogStorageFormat.empty,
      schema = new StructType()
    )

  test("hiveMetastoreLocation falls back to the embedded connection URL when hive.metastore.uris is set but empty") {
    // A real, observed shape - some deployments set hive.metastore.uris to
    // an explicitly empty string (e.g. a templated config file with an
    // unfilled placeholder) rather than leaving the key unset entirely.
    // Either way "" is not a usable metastore address, so it must be
    // treated exactly like "unset" - fall through to the embedded
    // connection URL - never returned as-is.
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.uris", "")
    // beforeAll's own javax.jdo.option.ConnectionURL (needed so a real
    // CREATE TABLE elsewhere in this suite doesn't collide with another
    // JVM's default embedded metastore - see beforeAll's own doc) is set
    // via the SparkSession builder, which registers it in the session's
    // SQLConf - `newHadoopConf()`'s merge overlays every currently-set
    // SQLConf key on top of a fresh sparkContext.hadoopConfiguration copy,
    // so overriding it here for this one test must go through the same
    // SQLConf-level setter (spark.conf.set), not hadoopConfiguration.set,
    // or the suite-wide default silently wins instead - confirmed the
    // hard way when this test failed after beforeAll gained that default.
    spark.conf.set("javax.jdo.option.ConnectionURL", "jdbc:derby:memory:catalogIdentitySupportSpec;create=true")

    val location = CatalogIdentitySupport.hiveMetastoreLocation

    assert(
      location.contains("embedded:jdbc:derby:memory:catalogIdentitySupportSpec;create=true"),
      s"an empty hive.metastore.uris must fall back to the embedded connection URL, got $location"
    )
  }

  test("hiveMetastoreLocation reports the real thrift URI when hive.metastore.uris is genuinely set") {
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.uris", "thrift://real-metastore.example.com:9083")
    spark.sparkContext.hadoopConfiguration.set("javax.jdo.option.ConnectionURL", "jdbc:derby:memory:catalogIdentitySupportSpec;create=true")

    val location = CatalogIdentitySupport.hiveMetastoreLocation

    assert(location.contains("thrift://real-metastore.example.com:9083"))
  }

  private val region = Map("AWS_DEFAULT_REGION" -> "eu-west-1")

  test("with the Glue Data Catalog as the metastore, the location is its ARN, as openlineage-spark names it, whatever hive.metastore.uris says") {
    val conf = spark.sparkContext.hadoopConfiguration
    conf.set("hive.metastore.client.factory.class", CatalogIdentitySupport.GlueClientFactory)
    conf.set("hive.metastore.uris", "thrift://not-used-with-glue:9083")
    conf.set("hive.metastore.glue.catalogid", "123456789012")
    assert(CatalogIdentitySupport.hiveMetastoreLocation(region.get).contains("arn:aws:glue:eu-west-1:123456789012"))
    assert(CatalogIdentitySupport.hiveMetastoreLocation(Map("AWS_REGION" -> "us-east-2").get).contains("arn:aws:glue:us-east-2:123456789012"))
    assert(CatalogIdentitySupport.hiveMetastoreLocation(Map.empty[String, String].get).isEmpty, "no region: no ARN, and not the thrift URI Glue replaces")
  }

  test("the Glue catalog id falls back to spark.glue.accountId; with neither, there is no location") {
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.client.factory.class", CatalogIdentitySupport.GlueClientFactory)
    assert(CatalogIdentitySupport.hiveMetastoreLocation(region.get).isEmpty)
    spark.conf.set("spark.glue.accountId", "210987654321")
    assert(CatalogIdentitySupport.hiveMetastoreLocation(region.get).contains("arn:aws:glue:eu-west-1:210987654321"))
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.glue.catalogid", "123456789012")
    assert(CatalogIdentitySupport.hiveMetastoreLocation(region.get).contains("arn:aws:glue:eu-west-1:123456789012"), "hive.metastore.glue.catalogid first")
  }

  test("another client factory is not Glue: the thrift URI stands") {
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.client.factory.class", "org.apache.hadoop.hive.ql.metadata.SessionHiveMetaStoreClientFactory")
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.uris", "thrift://real-metastore.example.com:9083")
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.glue.catalogid", "123456789012")
    assert(CatalogIdentitySupport.hiveMetastoreLocation(region.get).contains("thrift://real-metastore.example.com:9083"))
  }

  test("awsRegion: AWS_DEFAULT_REGION, then AWS_REGION; a blank one is none") {
    assert(CatalogIdentitySupport.awsRegion(Map("AWS_DEFAULT_REGION" -> "eu-west-1", "AWS_REGION" -> "us-east-2").get).contains("eu-west-1"))
    assert(CatalogIdentitySupport.awsRegion(Map("AWS_REGION" -> " us-east-2 ").get).contains("us-east-2"))
    assert(CatalogIdentitySupport.awsRegion(Map("AWS_DEFAULT_REGION" -> " ").get).isEmpty)
    assert(CatalogIdentitySupport.awsRegion(Map("AWS_DEFAULT_REGION" -> " ", "AWS_REGION" -> "us-east-2").get).contains("us-east-2"))
    assert(CatalogIdentitySupport.awsRegion(Map.empty[String, String].get).isEmpty)
    assert(CatalogIdentitySupport.glueCatalogArn(Some("1"), None).isEmpty)
    assert(CatalogIdentitySupport.glueCatalogArn(None, Some("r")).isEmpty)
  }

  test("warehouseOf: a catalog's own warehouse setting, else the session's warehouse for the session catalog only") {
    val sessionWarehouse = spark.conf.get("spark.sql.warehouse.dir")
    assert(sessionWarehouse.contains("warehouse"))
    assert(CatalogIdentitySupport.warehouseOf("spark_catalog").contains(sessionWarehouse))
    assert(CatalogIdentitySupport.warehouseOf("ice").isEmpty, "another catalog without a warehouse of its own has none")
    spark.conf.set("spark.sql.catalog.ice.warehouse", " s3://bucket/ice ")
    assert(CatalogIdentitySupport.warehouseOf("ice").contains("s3://bucket/ice"))
    spark.conf.set("spark.sql.catalog.ice.warehouse", " ")
    assert(CatalogIdentitySupport.warehouseOf("ice").isEmpty, "a blank one is none")
    spark.conf.set("spark.sql.catalog.spark_catalog.warehouse", "s3://bucket/own")
    assert(CatalogIdentitySupport.warehouseOf("spark_catalog").contains("s3://bucket/own"), "the catalog's own first")
  }

  test("a catalog identity carries its catalog's warehouse") {
    assert(CatalogIdentitySupport.fromCatalogTable(tableIn("default", "t")).warehouse.contains(spark.conf.get("spark.sql.warehouse.dir")))
  }

  test("withActiveSession runs with the given session active, then puts back the thread's own, or none") {
    val other = spark.newSession()
    SparkSession.setActiveSession(spark)
    assert(SparkAdapterListener.withActiveSession(other)(SparkSession.getActiveSession).contains(other))
    assert(SparkSession.getActiveSession.contains(spark))
    SparkSession.clearActiveSession()
    assert(SparkAdapterListener.withActiveSession(other)(SparkSession.getActiveSession).contains(other))
    assert(SparkSession.getActiveSession.isEmpty)
    intercept[IllegalStateException](SparkAdapterListener.withActiveSession(other)(throw new IllegalStateException("x")))
    assert(SparkSession.getActiveSession.isEmpty, "put back when f throws too")
    SparkSession.setActiveSession(spark)
  }

  test("fromCatalogTable resolves the real Hive metastore location on a Hive session catalog") {
    spark.sparkContext.hadoopConfiguration.set("hive.metastore.uris", "thrift://real-metastore.example.com:9083")

    val identity = CatalogIdentitySupport.fromCatalogTable(tableIn("default", "some_table"))

    assert(identity.technology.contains("hive"))
    assert(identity.location.contains("thrift://real-metastore.example.com:9083"))
    assert(identity.namespace == List("default"))
    assert(identity.table.contains("some_table"))
  }

  // `getClass.getSimpleName` is how `technologyOfCatalogPlugin` recognizes
  // Delta - a real, named class (not an anonymous one, whose
  // `getSimpleName` isn't reliably predictable) called literally
  // `NotDeltaCatalog` gives a real, controllable "definitely not delta"
  // technology without needing a real DSv2 connector dependency.
  private class NotDeltaCatalog(pluginName: String) extends org.apache.spark.sql.connector.catalog.CatalogPlugin {
    override def initialize(name: String, options: org.apache.spark.sql.util.CaseInsensitiveStringMap): Unit = ()
    override def name(): String = pluginName
  }

  test("fromV2 never resolves a location when the resolved technology isn't delta, even under spark_catalog on a Hive session") {
    // A real table registered exactly where deltaSessionCatalogMetastoreLocation
    // would look, so a bug that skips the technology check would find it
    // and wrongly return a location instead of None.
    spark.sql("CREATE TABLE catalog_identity_probe_not_delta (id INT) USING PARQUET")
    val identifier = org.apache.spark.sql.connector.catalog.Identifier.of(Array("default"), "catalog_identity_probe_not_delta")

    val identity = CatalogIdentitySupport.fromV2(new NotDeltaCatalog("spark_catalog"), identifier)

    assert(identity.location.isEmpty, s"a non-Delta technology must never resolve a Hive metastore location, got ${identity.location}")
  }
}
