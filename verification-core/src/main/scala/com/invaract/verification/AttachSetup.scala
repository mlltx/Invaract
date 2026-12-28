// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractParser, ContractValidator, ValidationIssue}
import com.invaract.verification.notification.{FingerprintSigning, NotificationConfig, NotificationSink, NotificationSinkFactory, SafeNotificationSink, SigningNotificationSink, TeeNotificationSink}
import com.invaract.verification.openlineage.{OpenLineageSettings, OpenLineageSink}

import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

/** What a job is attached to, decided from configuration alone. */
sealed trait AttachPlan {

  /** Where validation events go, if a sink is configured. */
  def sink: Option[NotificationSink]
}

object AttachPlan {

  /** Enforce `contract`: a write that violates it is blocked. */
  final case class Enforce(contract: Contract, sink: Option[NotificationSink]) extends AttachPlan

  /** Dry-run: infer a contract from what the job really does, enforce nothing. */
  final case class DryRun(sink: Option[NotificationSink]) extends AttachPlan
}

/** The decisions every adapter makes once, when it is attached to a job whose
  * source it does not own: dry-run or enforcement, which contract (a path or a
  * `registry://` reference), and which notification sink. They depend only on
  * configuration, so they live here and not in an adapter - an adapter supplies
  * a `ConfigSource` that spells the neutral `InvaractConf` names its engine's
  * way, calls `select`, and acts on the `AttachPlan` it gets back with its
  * engine's own hook (CLAUDE.md's External Attachability Requirement;
  * docs/MULTI_ENGINE_ADAPTERS.md).
  *
  * `select` only decides; installing a check rule, listener or runner stays the
  * adapter's. Location resolution, option overlay and organizational policy are
  * `VerificationSetup`'s, applied to the contract a plan carries.
  */
object AttachSetup {
  private val logger = LoggerFactory.getLogger(AttachSetup.getClass)

  /** Before enforcing: refuses, when `requireVerifiedVersions` is true, if `unverified` names any release (an adapter's
    * own description of each engine or library release its CI has not verified, such as `Spark 3.5.1 (verified: 3.5.6,
    * 3.5.9)`). Otherwise the adapter's warning is all there is. Called for enforcement only: dry-run never stops a job. */
  def requireVerifiedVersions(config: ConfigSource, unverified: List[String]): Unit =
    if (unverified.nonEmpty && ConfigSource.flag(config, InvaractConf.RequireVerifiedVersions))
      throw new IllegalStateException(
        s"Invaract will not enforce on a release its CI has not verified, as '${config.describe(InvaractConf.RequireVerifiedVersions)}=true' " +
          s"asks: ${unverified.mkString("; ")}. Run the job on a verified release, or set it to false to enforce with a warning."
      )

  /** The plan `config` describes.
    *
    * Dry-run (`dryRun=true`) ignores `contract` entirely and is lenient about its
    * sink, because its whole promise is that it is safe to attach to a job
    * nobody here owns: a sink that cannot be set up costs one WARN and a plan
    * with no sink, never the job. Enforcement requires `contract`, and a sink
    * that cannot be set up fails the job at start-up - a typo'd sink class is
    * caught the moment the job starts, not after it has produced no events.
    */
  def select(config: ConfigSource): AttachPlan =
    if (ConfigSource.flag(config, InvaractConf.DryRun)) {
      AttachPlan.DryRun(lenientSink(config))
    } else {
      val reference = config.get(InvaractConf.Contract).getOrElse(
        throw new IllegalStateException(
          s"A contract is required: set '${config.describe(InvaractConf.Contract)}' " +
            s"(or '${config.describe(InvaractConf.DryRun)}=true' for dry-run mode, which needs no contract at all)."
        )
      )
      val contract = ContractReference.resolve(reference, config)
      contractWarnings(contract, reference).foreach(w => logger.warn(LogText.oneLine(s"Invaract: contract ${contract.id}@${contract.version}: $w")))
      AttachPlan.Enforce(contract, strictSink(config))
    }

  /** What is worth a person's attention in the contract a job enforces but does not stop it: `ContractValidator`'s
    * warnings (a field type or format it does not know, a dataset with no columns declared) and, for a contract read from
    * a file, keys spelt close to ones Invaract reads (`ContractParser.unknownKeyWarnings`). `select` logs each once, when
    * the job starts, since nothing else would show them.
    */
  def contractWarnings(contract: Contract, reference: String): List[ValidationIssue] = {
    val keys =
      if (ContractReference.parse(reference).isDefined) Nil
      else ContractParser.unknownKeyWarnings(new String(Files.readAllBytes(Paths.get(reference)), StandardCharsets.UTF_8))
    keys ++ ContractValidator.validate(contract).warnings
  }

  /** The sinks the settings name - `notifyConfig`'s, and OpenLineage's (`openLineageUrl`/`openLineageConfig`) - failing
    * loudly if one cannot be built. */
  def strictSink(config: ConfigSource): Option[NotificationSink] =
    signed(combine(config.get(InvaractConf.NotifyConfig).flatMap(notifySink(config, _)),
      openLineageSink(config)), signingKey(config))

  /** The key `fingerprintSigningKeyEnv` names (`FingerprintSigning`), or `None` when it names none; throws
    * `IllegalArgumentException` naming the setting when the variable is not set or holds no key it can use. */
  def signingKey(config: ConfigSource): Option[FingerprintSigning.SigningKey] =
    ConfigSource.secret(config, InvaractConf.FingerprintSigningKeyEnv, config.environment, new IllegalArgumentException(_))(FingerprintSigning.signingKey)

  /** `sink` signing every fingerprint it publishes with `key`, unless it does already. */
  private def signed(sink: Option[NotificationSink], key: Option[FingerprintSigning.SigningKey]): Option[NotificationSink] =
    (sink, key) match {
      case (Some(s: SigningNotificationSink), _) => Some(s)
      case (Some(s), Some(k))                    => Some(new SigningNotificationSink(s, k))
      case _                                     => sink
    }

  /** The OpenLineage sink the settings ask for (docs/OPENLINEAGE.md), or `None`; throws `IllegalArgumentException` naming the
    * setting for one it cannot use. One per distinct set of settings in a process, so a job building several sessions
    * (Spark) publishes one run, from one worker. */
  def openLineageSink(config: ConfigSource): Option[NotificationSink] =
    OpenLineageSettings.from(config, config.environment).map { settings =>
      openLineageSinks.computeIfAbsent(settings, s => new SafeNotificationSink(new OpenLineageSink(s)))
    }

  private val openLineageSinks = new java.util.concurrent.ConcurrentHashMap[OpenLineageSettings, NotificationSink]()

  /** `sink` with the OpenLineage sink the settings in `config` ask for joined to it, for an adapter installed in code with a
    * sink of its own (Spark's `forContract`): OpenLineage is still attached through configuration alone. A `sink` that already
    * carries that OpenLineage sink (one `strictSink` built) is returned as it is, so no event is published twice. */
  def withOpenLineage(sink: Option[NotificationSink], config: ConfigSource): Option[NotificationSink] = {
    val joined = openLineageSink(config) match {
      case Some(openLineage) if !sink.exists(carries(_, openLineage)) => combine(sink, Some(openLineage))
      case _                                                          => sink
    }
    signed(joined, signingKey(config))
  }

  private def carries(sink: NotificationSink, member: NotificationSink): Boolean = sink match {
    case same if same eq member  => true
    case s: SigningNotificationSink => carries(s.inner, member)
    case tee: TeeNotificationSink => tee.members.exists(carries(_, member))
    case _                        => false
  }

  /** Both sinks, each isolated from the other's failures; either alone; or none. */
  private[verification] def combine(first: Option[NotificationSink], second: Option[NotificationSink]): Option[NotificationSink] =
    (first, second) match {
      case (Some(a), Some(b)) => Some(new TeeNotificationSink(List(a, b)))
      case (a, b)             => a.orElse(b)
    }

  /** The sink the file at `path` describes, if it is enabled: one per distinct configuration in a process, as OpenLineage's
    * is. An application that serves many sessions, each attached with the same settings, would otherwise open a connection
    * (and for Kafka's a thread) for every one, and nothing closes them before the process ends. */
  private def notifySink(config: ConfigSource, path: String): Option[NotificationSink] = {
    val loaded = notificationConfig(config, path)
    if (loaded.enabled) Some(notifySinks.computeIfAbsent(loaded, c => NotificationSinkFactory.create(c).get)) else None
  }

  private val notifySinks = new java.util.concurrent.ConcurrentHashMap[NotificationConfig, NotificationSink]()

  /** The file `notifyConfig` names, refused with the setting's name when it is not there. */
  private def notificationConfig(config: ConfigSource, path: String): NotificationConfig = {
    if (!new java.io.File(path).isFile) {
      throw new IllegalArgumentException(s"'${config.describe(InvaractConf.NotifyConfig)}' names '$path', which is not a file that exists.")
    }
    val loaded = NotificationConfig.load(path)
    warnIfDisabled(config.describe(InvaractConf.NotifyConfig), path, loaded)
    loaded
  }

  // The (setting, file) pairs already warned about, so a job building several sessions warns once.
  private val warnedDisabled = java.util.concurrent.ConcurrentHashMap.newKeySet[(String, String)]()

  /** A file named by `setting` whose sink is not enabled publishes nothing, which looks like a sink that does not work: said
    * once, at WARN. Whether it was said now. */
  private[verification] def warnIfDisabled(setting: String, path: String, loaded: NotificationConfig): Boolean =
    !loaded.enabled && warnedDisabled.add((setting, path)) && {
      logger.warn(LogText.oneLine(disabledSinkMessage(setting, path)))
      true
    }

  private[verification] def disabledSinkMessage(setting: String, path: String): String =
    s"'$setting' names '$path', but sink.enabled is not true in it, so no events are published."

  /** The sinks the settings name, each one that cannot be built leaving `None` in its place after one WARN. */
  def lenientSink(config: ConfigSource): Option[NotificationSink] = {
    val openLineage =
      try openLineageSink(config)
      catch {
        case NonFatal(e) =>
          logger.warn(LogText.oneLine(s"Invaract dry-run mode: could not set up OpenLineage publishing ($e); continuing without it. The job is not affected."))
          None
      }
    val key =
      try signingKey(config)
      catch {
        case NonFatal(e) =>
          logger.warn(LogText.oneLine(s"Invaract dry-run mode: could not read the fingerprint signing key (${e.getMessage}); publishing unsigned. The job is not affected."))
          None
      }
    signed(combine(lenientNotifySink(config), openLineage), key)
  }

  private def lenientNotifySink(config: ConfigSource): Option[NotificationSink] =
    config.get(InvaractConf.NotifyConfig).flatMap { path =>
      try notifySink(config, path)
      catch {
        case NonFatal(e) =>
          logger.warn(
            LogText.oneLine(s"Invaract dry-run mode: could not set up the notification sink named by " +
              s"'${config.describe(InvaractConf.NotifyConfig)}=$path' ($e); falling back to logging inferred contracts. " +
              "The job is not affected.")
          )
          None
      }
    }
}
