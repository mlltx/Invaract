// Tests for invaract.yml: `semgrep --test` reads the annotations. A line after `ruleid:` must be reported by that rule,
// one after `ok:` must not.
import java.io.ObjectInputStream
import org.yaml.snakeyaml.{LoaderOptions, Yaml}
import org.yaml.snakeyaml.constructor.SafeConstructor

object Tests {
  def yaml(text: String, options: LoaderOptions): Unit = {
    // ruleid: invaract-snakeyaml-unsafe-constructor
    new Yaml().load[AnyRef](text)
    // ruleid: invaract-snakeyaml-unsafe-constructor
    new Yaml(options).loadAs(text, classOf[java.util.Map[String, AnyRef]])
    // ok: invaract-snakeyaml-unsafe-constructor
    new Yaml(new SafeConstructor(new LoaderOptions)).load[AnyRef](text)
    // ok: invaract-snakeyaml-unsafe-constructor
    new Yaml(new SafeConstructor(options), options).load[AnyRef](text)
  }

  def stored(text: String): Unit = {
    // ruleid: invaract-snakeyaml-unsafe-constructor
    val unsafe = new Yaml()
    unsafe.load[AnyRef](text)
  }

  def storedSafe(text: String): Unit = {
    // ok: invaract-snakeyaml-unsafe-constructor
    val safe = new Yaml(new SafeConstructor(new LoaderOptions))
    safe.load[AnyRef](text)
  }

  def dump(contract: AnyRef, dumper: DumperOptions): String = {
    // ok: invaract-snakeyaml-unsafe-constructor
    new Yaml(dumper).dump(contract)
  }

  def serial(in: java.io.InputStream): AnyRef =
    // ruleid: invaract-java-deserialization
    new ObjectInputStream(in).readObject()

  def sql(spark: SparkSession, df: DataFrame, name: String): Unit = {
    // ruleid: invaract-sql-string-interpolation
    spark.sql(s"SELECT * FROM $name")
    // ruleid: invaract-sql-string-interpolation
    df.filter(s"id = $name")
    // ruleid: invaract-sql-string-interpolation
    df.selectExpr(s"$name + 1")
    // ok: invaract-sql-string-interpolation
    spark.sql("SELECT * FROM fixed_table")
    // ok: invaract-sql-string-interpolation
    df.filter(col("id") === name)
  }

  def tls(): Unit = {
    // ruleid: invaract-tls-verification-disabled
    HttpsURLConnection.setDefaultHostnameVerifier(null)
    // ruleid: invaract-tls-verification-disabled
    val trustAll = new X509TrustManager { def checkClientTrusted(c: Array[X509Certificate], a: String): Unit = () }
    // ruleid: invaract-tls-verification-disabled
    val verifyAll = new HostnameVerifier { def verify(h: String, s: SSLSession): Boolean = true }
  }

  // ruleid: invaract-tls-verification-disabled
  class TrustAll extends X509TrustManager {
    def checkClientTrusted(c: Array[X509Certificate], a: String): Unit = ()
  }

  def xml(): Unit = {
    // ruleid: invaract-xml-parser-factory
    val f = DocumentBuilderFactory.newInstance()
    // ruleid: invaract-xml-parser-factory
    val s = SAXParserFactory.newInstance()
    // ok: invaract-xml-parser-factory
    val ok = scala.xml.XML.loadString("<a/>")
  }

  def process(cmd: String): Unit = {
    // ruleid: invaract-process-execution
    new ProcessBuilder(cmd).start()
    // ruleid: invaract-process-execution
    Runtime.getRuntime.exec(cmd)
    // ok: invaract-process-execution
    val rt = Runtime.getRuntime.availableProcessors()
  }

  def classes(name: String, loader: ClassLoader): Unit = {
    // ruleid: invaract-dynamic-class-loading
    Class.forName(name)
    // ruleid: invaract-dynamic-class-loading
    Class.forName(name, false, loader)
    // ruleid: invaract-dynamic-class-loading
    loader.loadClass(name)
    // ok: invaract-dynamic-class-loading
    Class.forName("org.apache.spark.sql.delta.DeltaLog")
    // ok: invaract-dynamic-class-loading
    Class.forName("org.apache.iceberg.Snapshot", false, loader)
  }

  def cases(name: String, names: List[String]): Unit = {
    // ruleid: invaract-locale-dependent-case
    val a = name.toLowerCase
    // ruleid: invaract-locale-dependent-case
    val b = name.toUpperCase() == "ID"
    // ruleid: invaract-locale-dependent-case
    val c = names.map(_.toLowerCase).toSet
    // ok: invaract-locale-dependent-case
    val d = name.toLowerCase(Locale.ROOT)
    // ok: invaract-locale-dependent-case
    val e = names.map(_.toUpperCase(java.util.Locale.ROOT))
  }
}
