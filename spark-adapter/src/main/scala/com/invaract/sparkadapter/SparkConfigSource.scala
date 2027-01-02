// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.LogText
import com.invaract.verification.{ConfigSource, InvaractConf}
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession

/** Spark's spelling of the neutral `InvaractConf` names: every Invaract setting
  * lives under `spark.invaract.` - the only prefix `spark-submit --conf` passes
  * through to a job - so `locationMap` is `spark.invaract.locationMap`, exactly
  * as documented and as every existing deployment sets it. Reads the live
  * session's `conf`, at the moment the caller asks (session construction) - unless
  * the application was launched with a contract (`LaunchSettings`).
  */
private[sparkadapter] object SparkConfigSource {
  val Prefix = "spark.invaract."

  /** Whether every session of `session`'s application has the same settings, whatever it sets itself: a pin file is in force, or the
    * application was launched with a contract. */
  def fixedForApplication(session: SparkSession): Boolean = PinnedSettings.inForce || LaunchSettings.fixed(session).isDefined

  /** The session's setting. While a pin file is in force (`PinnedSettings.inForce`), the file's and nothing else;
    * otherwise, in an application launched with a contract, the launch's and nothing else (`LaunchSettings`). A
    * setting that names a file may name it by any Hadoop file system URI: it reads as a local copy (`RemoteFiles`). */
  def apply(session: SparkSession): ConfigSource = {
    lazy val launched = LaunchSettings.fixed(session)
    source(key => launched.fold(session.conf.getOption(key))(_.get(key)), key => session.conf.getOption(key), session, session.sparkContext)
  }

  /** The same before any session exists: the application's own configuration, or the pin file. */
  def apply(sc: SparkContext): ConfigSource = source(sc.getConf.getOption, sc.getConf.getOption, sc, sc)

  /** @param setting reads an Invaract setting, where no pin file is in force
    * @param conf reads any other key of Spark's configuration
    * @param owner what a local copy of a remote file is kept for */
  private def source(setting: String => Option[String], conf: String => Option[String], owner: AnyRef, sc: => SparkContext): ConfigSource = new ConfigSource {
    def get(name: String): Option[String] = {
      val key = Prefix + name
      val value = if (PinnedSettings.inForce) PinnedSettings.get(key) else setting(key)
      value.map(RemoteFiles.localizeSetting(name, key, _, owner, sc))
    }
    override def describe(name: String): String = Prefix + name
    override def environment(name: String): Option[String] =
      SparkConfigSource.OrchestratorRuns.get(name).flatMap { case (namespace, job, run) =>
        List(namespace, job, run).map(k => conf(k).map(_.trim).filter(_.nonEmpty)) match {
          case List(Some(n), Some(j), Some(r)) => Some(s"$n/$j/$r")
          case _                               => None
        }
      }.orElse(super.environment(name))
  }

  /** The OpenLineage parent and root runs as an orchestrator hands them to a Spark job (the keys Airflow's OpenLineage
    * provider injects, and openlineage-spark reads), by the environment variable each stands for: `<namespace>/<job>/<run>`
    * when all three are set. */
  val OrchestratorRuns: Map[String, (String, String, String)] = Map(
    "OPENLINEAGE_PARENT_ID" ->
      (("spark.openlineage.parentJobNamespace", "spark.openlineage.parentJobName", "spark.openlineage.parentRunId")),
    "OPENLINEAGE_ROOT_PARENT_ID" ->
      (("spark.openlineage.rootParentJobNamespace", "spark.openlineage.rootParentJobName", "spark.openlineage.rootParentRunId"))
  )
}

/** The settings an application was launched with, which a running job cannot change. When the `SparkContext`'s conf
  * names a contract and does not ask for dry run, the application was launched to enforce, and every Invaract setting is
  * read from that conf: a `spark.conf.set`, a `newSession()` with its own settings or a later
  * `SparkSession.builder.config` cannot switch to dry run, name another contract or turn a stricter check off. The
  * context's conf is fixed once the application starts, while a session's is the job's to change.
  *
  * An application launched without a contract is configured by the job itself, so its sessions' settings are read as
  * they are. A `builder.config` that runs before the context exists is part of the launch and cannot be told apart from
  * `spark-submit --conf`: only `PinnedSettings` covers that.
  */
private[sparkadapter] object LaunchSettings {

  /** The settings fixed by `launch` (a context's conf): all of its `spark.invaract.*` ones, or `None` when it was not
    * launched to enforce a contract. */
  def fixed(launch: Map[String, String]): Option[Map[String, String]] = {
    def setting(name: String) = launch.get(SparkConfigSource.Prefix + name).map(_.trim)
    val enforcing = setting(InvaractConf.Contract).exists(_.nonEmpty) && !setting(InvaractConf.DryRun).exists(_.equalsIgnoreCase("true"))
    if (enforcing) Some(launch.filter { case (key, _) => key.startsWith(SparkConfigSource.Prefix) }) else None
  }

  def fixed(session: SparkSession): Option[Map[String, String]] = fixed(session.sparkContext.getConf.getAll.toMap)

  /** The settings in `conf` (a session's) that Invaract ignores because `launched` fixes them: each one it reads that
    * the launch does not hold with the same value, in key order. The per-key metadata families are read from the session
    * either way.
    */
  def ignored(launched: Option[Map[String, String]], conf: Map[String, String]): List[String] =
    launched.fold(List.empty[String]) { settings =>
      conf.toList.collect { case (k, v) if SparkSettingNames.Known.contains(k) && !settings.get(k).contains(v) => k }.sorted
    }
}

/** The `spark.invaract.*` keys Invaract reads, so that one it does not read - almost always a typo, such as
  * `spark.invaract.rejectUndeclaredInput` for `rejectUndeclaredInputs` - is refused rather than silently ignored. A
  * mistyped strict-mode flag left unnoticed would leave a platform believing a check is on when it is not.
  *
  * Known: every neutral `InvaractConf` name under `SparkConfigSource.Prefix`, and any key in the two per-key families
  * dry-run reporting reads (`spark.invaract.job.metadata.<key>`, `spark.invaract.contract.metadata.<key>`).
  */
private[sparkadapter] object SparkSettingNames {
  private val logger = org.slf4j.LoggerFactory.getLogger(SparkSettingNames.getClass)

  /** The settings page every refusal points at. */
  val SettingsPage = "https://mlltx.github.io/Invaract/reference/configuration/"

  /** How far (in single-character edits, ignoring case) a key may be from a known one to be offered as its spelling. */
  val MaxSuggestionDistance = 3

  val Known: List[String] = com.invaract.verification.InvaractConf.All.map(SparkConfigSource.Prefix + _)

  private val Families: List[String] = List(DryRunReporter.JobMetadataConfPrefix, DryRunReporter.ContractMetadataConfPrefix)

  def isKnown(key: String): Boolean = Known.contains(key) || Families.exists(key.startsWith)

  /** The `spark.invaract.*` keys in `conf` that Invaract does not read, in key order, each with the nearest key it does
    * read when one is close enough to be what was meant.
    */
  def unknown(conf: Map[String, String]): List[(String, Option[String])] =
    conf.keys.toList.sorted.filter(k => k.startsWith(SparkConfigSource.Prefix) && !isKnown(k)).map(k => k -> nearest(k))

  /** The known key closest to `key` ignoring case, if within `MaxSuggestionDistance`; ties go to the alphabetically first. */
  def nearest(key: String): Option[String] = {
    val lower = key.toLowerCase(java.util.Locale.ROOT)
    Known
      .map(k => (com.invaract.contract.Suggestions.distance(lower, k.toLowerCase(java.util.Locale.ROOT)), k))
      .filter(_._1 <= MaxSuggestionDistance)
      .sorted
      .headOption
      .map(_._2)
  }

  /** One line per unknown key, then where the settings are listed. */
  def describe(unknown: List[(String, Option[String])]): String =
    unknown.map { case (key, suggestion) => s"Invaract does not read '$key'." + suggestion.fold("")(s => s" Did you mean '$s'?") }
      .mkString("", "\n", s"\n(The settings Invaract reads: $SettingsPage)")

  // Sessions already checked, so a session's settings are read once, not on every rule built for it.
  private val checked = java.util.Collections.synchronizedMap(new java.util.WeakHashMap[SparkSession, java.lang.Boolean]())

  /** Refuses (enforcement) or warns about (dry-run, which never stops a job) the unknown keys in `session`'s settings,
    * and warns about the ones Invaract ignores because a pin file is in force (`PinnedSettings.ignored`) or the
    * application was launched with a contract (`LaunchSettings.ignored`). A refusal is not
    * remembered: Spark builds the rule again for the next query, which is refused the same way.
    */
  def check(session: SparkSession, enforcing: Boolean): Unit =
    if (!checked.containsKey(session)) {
      val conf = session.conf.getAll
      val found = unknown(conf)
      if (found.nonEmpty && enforcing) throw new IllegalArgumentException(describe(found))
      if (found.nonEmpty) logger.warn(describe(found) + "\nDry-run mode carries on; these settings have no effect.")
      val ignored = PinnedSettings.ignored(conf)
      if (ignored.nonEmpty) logger.warn(LogText.oneLine(ignoredMessage(ignored)))
      val changed = if (PinnedSettings.inForce) Nil else LaunchSettings.ignored(LaunchSettings.fixed(session), conf)
      if (changed.nonEmpty) logger.warn(LogText.oneLine(changedMessage(changed)))
      checked.put(session, java.lang.Boolean.TRUE)
    }

  /** The warning for the settings changed after launch in an application launched with a contract: names, never values. */
  def changedMessage(keys: List[String]): String =
    "Invaract: the application was launched with a contract, so Invaract reads the settings it was launched with and " +
      "ignores " + keys.mkString(", ") + ", set while it runs. Set it at launch to use it."

  /** The warning for the settings a pin file in force makes Invaract ignore: their names, never their values. */
  def ignoredMessage(keys: List[String]): String =
    s"Invaract: ${PinnedSettings.EnvVar} is in force, so Invaract reads its settings from that file alone and ignores " +
      keys.mkString(", ") + ", set by the job's configuration. Add a setting to the file to use it."
}
