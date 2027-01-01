// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.InvaractConf
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

/** Every `spark.invaract.*` key `ContractEnforcementRule` has always exposed is, by construction, the
  * neutral `InvaractConf` name under Spark's one prefix. Deployed `--conf` settings depend on these
  * exact spellings, so this pins them: if a neutral name were ever renamed, this fails before a
  * deployed job silently stops getting a setting.
  */
class SparkConfigSourceSpec extends AnyFunSuite {

  test("every public spark.invaract.* key is the neutral name under Spark's prefix") {
    assert(SparkConfigSource.Prefix == "spark.invaract.")
    val pairs = List(
      ContractEnforcementRule.LocationMapConfKey -> InvaractConf.LocationMap,
      ContractEnforcementRule.LocationUrlConfKey -> InvaractConf.LocationUrl,
      ContractEnforcementRule.LocationTokenEnvConfKey -> InvaractConf.LocationTokenEnv,
      ContractEnforcementRule.RejectUndeclaredInputsConfKey -> InvaractConf.RejectUndeclaredInputs,
      ContractEnforcementRule.RejectUndeclaredFieldsConfKey -> InvaractConf.RejectUndeclaredFields,
      ContractEnforcementRule.ComputeFingerprintConfKey -> InvaractConf.ComputeFingerprint,
      ContractEnforcementRule.StaticDataQualityConfKey -> InvaractConf.StaticDataQuality,
      ContractEnforcementRule.GuaranteedRulesConfKey -> InvaractConf.GuaranteedRules,
      ContractEnforcementRule.RoleConsistencyConfKey -> InvaractConf.RoleConsistency,
      ContractEnforcementRule.RuntimeDataQualityConfKey -> InvaractConf.RuntimeDataQuality,
      ContractEnforcementRule.OrgPolicyConfKey -> InvaractConf.OrgPolicy,
      ContractEnforcementRule.OrgPolicyOverlaysConfKey -> InvaractConf.OrgPolicyOverlays
    )
    pairs.foreach { case (sparkKey, neutral) => assert(sparkKey == SparkConfigSource.Prefix + neutral, neutral) }
  }

  test("a SparkConfigSource reads a live session's conf under the prefix, and describes a key by its full Spark name") {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("SparkConfigSourceSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.invaract.locationMap", "/m.properties")
      .getOrCreate()
    try {
      val source = SparkConfigSource(spark)
      assert(source.get(InvaractConf.LocationMap).contains("/m.properties"))
      assert(source.get(InvaractConf.OrgPolicy).isEmpty)
      assert(source.describe(InvaractConf.OrgPolicyOverlays) == "spark.invaract.orgPolicyOverlays")
      // A later runtime change is seen: the source reads the live conf, not a snapshot.
      spark.conf.set("spark.invaract.orgPolicy", "/p.yaml")
      assert(source.get(InvaractConf.OrgPolicy).contains("/p.yaml"))
    } finally spark.stop()
  }

  test("an application launched with a contract is one whose settings are fixed: a non-blank contract, and not dry run") {
    val contract = "spark.invaract.contract" -> "/c.yaml"
    assert(LaunchSettings.fixed(Map(contract, "spark.invaract.locationMap" -> "/m", "spark.master" -> "local")) ==
      Some(Map(contract, "spark.invaract.locationMap" -> "/m")), "the Invaract settings only")
    assert(LaunchSettings.fixed(Map(contract, "spark.invaract.dryRun" -> "false")).isDefined)
    assert(LaunchSettings.fixed(Map(contract, "spark.invaract.dryRun" -> " TRUE ")).isEmpty, "launched in dry-run mode")
    assert(LaunchSettings.fixed(Map.empty[String, String]).isEmpty)
    assert(LaunchSettings.fixed(Map("spark.invaract.locationMap" -> "/m")).isEmpty, "no contract")
    assert(LaunchSettings.fixed(Map("spark.invaract.contract" -> "  ")).isEmpty, "a blank contract")
  }

  test("the settings ignored after launch are the ones Invaract reads that the launch does not hold with that value, in key order") {
    val launched = Some(Map("spark.invaract.contract" -> "/c.yaml", "spark.invaract.rejectUndeclaredInputs" -> "true"))
    val session = Map(
      "spark.invaract.rejectUndeclaredInputs" -> "false",
      "spark.invaract.dryRun" -> "true",
      "spark.invaract.contract" -> "/c.yaml",
      "spark.invaract.job.metadata.team" -> "a",
      "spark.sql.shuffle.partitions" -> "2"
    )
    assert(LaunchSettings.ignored(launched, session) == List("spark.invaract.dryRun", "spark.invaract.rejectUndeclaredInputs"))
    assert(LaunchSettings.ignored(None, session) == Nil, "nothing is fixed")
    assert(
      SparkSettingNames.changedMessage(List("spark.invaract.a", "spark.invaract.b")) ==
        "Invaract: the application was launched with a contract, so Invaract reads the settings it was launched with and " +
        "ignores spark.invaract.a, spark.invaract.b, set while it runs. Set it at launch to use it."
    )
  }

  test("launched with a contract, no session can change what Invaract reads, and is warned without the values") {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("SparkConfigSourceSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.invaract.contract", "/c.yaml")
      .getOrCreate()
    try {
      spark.conf.set("spark.invaract.dryRun", "true")
      val other = spark.newSession()
      other.conf.set("spark.invaract.contract", "/secret/mine.yaml")
      other.conf.set("spark.invaract.dryRun", "true")
      List(spark, other).foreach { s =>
        val source = SparkConfigSource(s)
        assert(source.get(InvaractConf.Contract).contains("/c.yaml"))
        assert(source.get(InvaractConf.DryRun).isEmpty)
      }
      val logger = SparkSettingNames.getClass.getName
      def warnings(body: => Unit) = LogCapture.messages(logger, org.apache.logging.log4j.Level.WARN)(body)._2
      val warned = warnings(SparkSettingNames.check(other, enforcing = true))
      assert(warned == List(SparkSettingNames.changedMessage(List("spark.invaract.contract", "spark.invaract.dryRun"))), warned)
      assert(!warned.head.contains("/secret"))

      // A pin file still wins, and is the one reported.
      val pinned = spark.newSession()
      pinned.conf.set("spark.invaract.dryRun", "true")
      PinnedSettings.withPinsForTest(Map("spark.invaract.contract" -> "/pinned.yaml")) {
        assert(SparkConfigSource(pinned).get(InvaractConf.Contract).contains("/pinned.yaml"))
        val reported = warnings(SparkSettingNames.check(pinned, enforcing = true))
        assert(reported == List(SparkSettingNames.ignoredMessage(List("spark.invaract.contract", "spark.invaract.dryRun"))), reported)
      }
    } finally spark.stop()
  }

  test("while a pin file is in force it is the only source: a pinned setting wins, an unpinned one is unset whatever the session says") {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("SparkConfigSourceSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.invaract.dryRun", "true")
      .config("spark.invaract.locationMap", "/m.properties")
      .getOrCreate()
    try {
      PinnedSettings.withPinsForTest(Map("spark.invaract.dryRun" -> "false", "spark.invaract.orgPolicy" -> "/p.yaml")) {
        val source = SparkConfigSource(spark)
        assert(source.get(InvaractConf.DryRun).contains("false"))
        spark.conf.set("spark.invaract.dryRun", "true")
        assert(source.get(InvaractConf.DryRun).contains("false"), "nor can the job change it later")
        assert(source.get(InvaractConf.LocationMap).isEmpty, "the session's own setting is not read")
        assert(source.get(InvaractConf.OrgPolicy).contains("/p.yaml"))
      }
      PinnedSettings.withPinsForTest(Map.empty) {
        assert(SparkConfigSource(spark).get(InvaractConf.DryRun).isEmpty, "a pin file that pins nothing leaves every setting unset")
      }
      val unpinned = SparkConfigSource(spark)
      assert(unpinned.get(InvaractConf.DryRun).contains("true"), "with no pin file, the session's")
      assert(unpinned.get(InvaractConf.LocationMap).contains("/m.properties"))
    } finally spark.stop()
  }

  test("check warns, once per session, about the settings a pin file in force makes Invaract ignore, naming them and not their values") {
    val spark = SparkSession.builder().master("local[1]").appName("SparkConfigSourceSpec").config("spark.ui.enabled", "false").getOrCreate()
    try {
      def session(settings: (String, String)*) = { val s = spark.newSession(); settings.foreach { case (k, v) => s.conf.set(k, v) }; s }
      val logger = SparkSettingNames.getClass.getName
      def warnings(body: => Unit) = LogCapture.messages(logger, org.apache.logging.log4j.Level.WARN)(body)._2
      val pinned = Map("spark.invaract.dryRun" -> "false")
      val noisy = session("spark.invaract.dryRun" -> "false", "spark.invaract.locationMap" -> "/secret/m.properties", "spark.invaract.contract" -> "/c.yaml")
      val warned = warnings(PinnedSettings.withPinsForTest(pinned) { SparkSettingNames.check(noisy, enforcing = true); SparkSettingNames.check(noisy, enforcing = true) })
      assert(warned == List(SparkSettingNames.ignoredMessage(List("spark.invaract.contract", "spark.invaract.locationMap"))), warned)
      assert(!warned.head.contains("/secret"), "values are not logged")
      val quiet = session("spark.invaract.dryRun" -> "false")
      assert(warnings(PinnedSettings.withPinsForTest(pinned)(SparkSettingNames.check(quiet, enforcing = true))).isEmpty, "a session holding only the pinned values")
      val free = session("spark.invaract.locationMap" -> "/m.properties")
      assert(warnings(SparkSettingNames.check(free, enforcing = true)).isEmpty, "no pin file in force")
    } finally spark.stop()
  }

  test("the warning about ignored settings") {
    assert(
      SparkSettingNames.ignoredMessage(List("spark.invaract.a", "spark.invaract.b")) ==
        "Invaract: INVARACT_PINNED_CONF is in force, so Invaract reads its settings from that file alone and ignores " +
        "spark.invaract.a, spark.invaract.b, set by the job's configuration. Add a setting to the file to use it."
    )
  }

  test("the settings Invaract reads are known; nothing else under spark.invaract. is") {
    assert(SparkSettingNames.unknown(Map.empty) == Nil)
    assert(SparkSettingNames.unknown(Map("spark.sql.shuffle.partitions" -> "2", "spark.invaractx" -> "1")) == Nil, "only the prefix is judged")
    val known = InvaractConf.All.map(n => SparkConfigSource.Prefix + n -> "x").toMap
    assert(SparkSettingNames.unknown(known) == Nil)
    assert(
      SparkSettingNames.unknown(Map("spark.invaract.job.metadata.team" -> "a", "spark.invaract.contract.metadata.owner" -> "b")) == Nil,
      "the two per-key families"
    )
    assert(SparkSettingNames.unknown(Map("spark.invaract." -> "x")) == List("spark.invaract." -> None), "the bare prefix is no setting")
  }

  test("an unknown key is offered the nearest known one, ignoring case, within three edits") {
    def unknownOf(key: String) = SparkSettingNames.unknown(Map(key -> "true"))
    assert(unknownOf("spark.invaract.rejectUndeclaredInput") == List("spark.invaract.rejectUndeclaredInput" -> Some("spark.invaract.rejectUndeclaredInputs")))
    assert(unknownOf("spark.invaract.dryrun") == List("spark.invaract.dryrun" -> Some("spark.invaract.dryRun")), "case alone")
    assert(unknownOf("spark.invaract.dryRunXYZ").head._2.contains("spark.invaract.dryRun"), "three edits away")
    assert(unknownOf("spark.invaract.dryRunWXYZ").head._2.isEmpty, "four edits away")
    assert(unknownOf("spark.invaract.somethingElseEntirely").head._2.isEmpty)
    assert(SparkSettingNames.unknown(Map("spark.invaract.zz" -> "1", "spark.invaract.aa" -> "1")).map(_._1) == List("spark.invaract.aa", "spark.invaract.zz"), "in key order")
  }

  test("the refusal names every unknown key, its suggestion when there is one, and where the settings are listed") {
    val text = SparkSettingNames.describe(List("spark.invaract.dryrun" -> Some("spark.invaract.dryRun"), "spark.invaract.foo" -> None))
    assert(
      text ==
        "Invaract does not read 'spark.invaract.dryrun'. Did you mean 'spark.invaract.dryRun'?\n" +
        "Invaract does not read 'spark.invaract.foo'.\n" +
        s"(The settings Invaract reads: ${SparkSettingNames.SettingsPage})"
    )
  }

  test("every entry point checks the setting names: both forContract overloads refuse a misspelt one, dryRun only warns") {
    val spark = SparkSession.builder().master("local[1]").appName("SparkConfigSourceSpec").config("spark.ui.enabled", "false").getOrCreate()
    try {
      val contract = com.invaract.contract.ContractParser.parse(
        """id: names
          |version: "1.0.0"
          |outputs:
          |  - { name: out, location: /tmp/names-out, schema: { fields: [ { name: id, type: long } ] } }
          |""".stripMargin
      )
      // A session is checked once, so each entry point gets a session of its own with the misspelt key.
      def withTypo = { val s = spark.newSession(); s.conf.set("spark.invaract.rejectUndeclaredInput", "true"); s }
      val refusals = List(
        "forContract(contract, options)" -> (() => ContractEnforcementRule.forContract(contract, com.invaract.verification.VerificationOptions())(withTypo)),
        "forContract(contract, options, sink)" -> (() =>
          ContractEnforcementRule.forContract(contract, com.invaract.verification.VerificationOptions(), new com.invaract.verification.notification.LoggingNotificationSink)(withTypo)
        )
      )
      refusals.foreach { case (entry, build) =>
        val e = intercept[IllegalArgumentException](build())
        assert(e.getMessage.contains("'spark.invaract.rejectUndeclaredInput'") && e.getMessage.contains("spark.invaract.rejectUndeclaredInputs"), entry)
      }
      val (_, warned) = LogCapture.messages(SparkSettingNames.getClass.getName, org.apache.logging.log4j.Level.WARN) {
        ContractEnforcementRule.dryRun(_ => ())(withTypo) // must not throw
      }
      assert(warned.count(_.contains("'spark.invaract.rejectUndeclaredInput'")) == 1, warned)
    } finally spark.stop()
  }
}
