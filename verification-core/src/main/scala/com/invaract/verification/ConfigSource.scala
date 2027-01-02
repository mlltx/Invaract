// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

/** An engine-neutral view of the runtime configuration a verification setup
  * reads - what lets a platform attach a capability purely through the
  * engine's own configuration surface, against a job whose source it does not
  * own (CLAUDE.md's External Attachability Requirement).
  *
  * Keys are the neutral names in `InvaractConf` (`locationMap`, `orgPolicy`,
  * ...), not full keys: each adapter decides how its engine spells them.
  * Spark spells `locationMap` as `spark.invaract.locationMap` (the only prefix
  * `spark-submit --conf` passes through); another engine would map the same
  * names onto its own options.
  */
trait ConfigSource {

  /** The value configured for neutral key `name`, if any. */
  def get(name: String): Option[String]

  /** How `name` is spelled in this engine, for error messages that tell a
    * person which setting to fix. Defaults to the neutral name.
    */
  def describe(name: String): String = name

  /** The environment variable `name` as the job sees it - the process environment, unless the engine carries the same
    * value its own way. Spark answers `OPENLINEAGE_PARENT_ID` and `OPENLINEAGE_ROOT_PARENT_ID` from the
    * `spark.openlineage.parent*` and `spark.openlineage.rootParent*` settings an orchestrator (Airflow's OpenLineage
    * provider) injects into the jobs it launches, so an Invaract run is its task's child with nothing configured.
    */
  def environment(name: String): Option[String] = Option(System.getenv(name))
}

object ConfigSource {

  /** The on/off setting `name`: `false` when unset, `true` or `false` when set to either (any case, surrounding space
    * ignored). Any other value is refused with an error naming the setting as the engine spells it, rather than read as
    * `false`: `dryRun=yes` silently enforcing, or `rejectUndeclaredFields=1` silently not, would be worse than failing.
    */
  def flag(config: ConfigSource, name: String): Boolean = choice(config, name, List("true" -> true, "false" -> false)).getOrElse(false)

  /** The secret in the environment variable the setting `name` names (`locationTokenEnv`, `fingerprintKeyEnv`,
    * `fingerprintSigningKeyEnv`: the name, so the secret never appears in a job's configuration), read from `environment`
    * and made what `parse` makes of it; `None` when the setting names none. A variable that is not set, or that `parse`
    * refuses, is `fail`ed with a message naming the setting, rather than read as no secret. */
  private[verification] def secret[A](config: ConfigSource, name: String, environment: String => Option[String], fail: String => Exception)(
      parse: String => Either[String, A]): Option[A] =
    config.get(name).map(_.trim).filter(_.nonEmpty).map { variable =>
      val named = s"'${config.describe(name)}' names the environment variable '$variable'"
      val value = environment(variable).filter(_.trim.nonEmpty).getOrElse(throw fail(s"$named, which is not set."))
      parse(value).fold(why => throw fail(s"$named, but $why."), a => a)
    }

  /** The setting `name` as one of `choices` (by name, any case, surrounding space ignored), or `None` when unset. Any
    * other value is refused with an error naming the setting as the engine spells it and every value it takes. */
  def choice[A](config: ConfigSource, name: String, choices: List[(String, A)]): Option[A] =
    config.get(name).map { raw =>
      choices.collectFirst { case (n, a) if n.equalsIgnoreCase(raw.trim) => a }.getOrElse {
        val names = choices.map(_._1)
        throw new IllegalArgumentException(
          s"'${config.describe(name)}' must be ${names.init.mkString(", ")} or ${names.last}, not '$raw'.")
      }
    }

  /** A neutral name in snake case (`dryRun` is `dry_run`): how the Python adapters spell a setting (`--invaract_dry_run` for a
    * Beam Python pipeline, `INVARACT_DRY_RUN` in a Python I/O job's environment), so the two never spell it differently. */
  private[invaract] def snakeCase(name: String): String = name.flatMap(c => if (c.isUpper) "_" + c.toLower else c.toString)

  /** Nothing configured. */
  val empty: ConfigSource = new ConfigSource {
    def get(name: String): Option[String] = None
  }

  /** A fixed map, keyed by neutral name - for tests and for adapters whose
    * configuration is already a map.
    */
  def fromMap(entries: Map[String, String]): ConfigSource = new ConfigSource {
    def get(name: String): Option[String] = entries.get(name)
  }

  /** `lookup` called with `prefix + name` - the shape of an engine that spells
    * every Invaract setting under one prefix (Spark's `spark.invaract.`).
    */
  def prefixed(prefix: String)(lookup: String => Option[String]): ConfigSource = new ConfigSource {
    def get(name: String): Option[String] = lookup(prefix + name)
    override def describe(name: String): String = prefix + name
  }
}

/** The neutral names of the settings `VerificationSetup` reads. An adapter
  * prefixes them as its engine requires (Spark: `spark.invaract.<name>`).
  */
object InvaractConf {
  /** Path of an `id=location` `.properties` file `ref://<id>` locations resolve against (`StaticMapLocationResolver`). */
  val LocationMap = "locationMap"
  /** Base URL of a location service `ref://<id>` locations not in the location map are asked of (`HttpLocationResolver`). */
  val LocationUrl = "locationUrl"
  /** Name of the environment variable holding the location service's bearer token: the name, so the token itself never
    * appears in a job's configuration. */
  val LocationTokenEnv = "locationTokenEnv"
  val RejectUndeclaredInputs = "rejectUndeclaredInputs"
  val RejectUndeclaredFields = "rejectUndeclaredFields"
  val ComputeFingerprint = "computeFingerprint"
  /** Publish the fingerprint's manifest with it, so two runs can be compared (`FingerprintDiff`): `numeric` (also `true`),
    * `all` or `hidden`, the literal values the manifest shows (`LiteralPolicy`); `false` is off, and any other value is
    * refused. Turns `computeFingerprint` on. */
  val FingerprintManifest = "fingerprintManifest"
  /** Name of the environment variable holding the key every fingerprint hash is keyed with (`FingerprintKey`, at least 32
    * characters): the name, so the key itself never appears in a job's configuration. Unset, hashes are plain SHA-256. */
  val FingerprintKeyEnv = "fingerprintKeyEnv"
  /** Name of the environment variable holding the PEM private key (EC, RSA or Ed25519) every published fingerprint is
    * signed with (`FingerprintSigning`): the name, so the key itself never appears in a job's configuration. */
  val FingerprintSigningKeyEnv = "fingerprintSigningKeyEnv"
  val StaticDataQuality = "staticDataQuality"
  /** `"true"` lists the value rules the job's code guarantees and the contract does not declare in each validation event, and
    * declares them in the contract a dry run drafts. It shows constants of the job's code. */
  val GuaranteedRules = "guaranteedRules"
  /** `false` writes an output whose value constraints nothing proves or checks, and logs them (`true` when unset). */
  val RequireProvenConstraints = "requireProvenConstraints"
  val RoleConsistency = "roleConsistency"
  /** `"true"` checks the values each write puts in an output against its fields' declared constraints (`RuntimeDataQuality`). */
  val RuntimeDataQuality = "runtimeDataQuality"
  val OrgPolicy = "orgPolicy"
  val OrgPolicyOverlays = "orgPolicyOverlays"
  /** `"true"` makes a job that never wrote an output its contract declares exit with a failure status, for an adapter
    * that finds that only once the job has ended (Spark). An adapter that sees the whole job first refuses it instead. */
  val FailOnMissingOutput = "failOnMissingOutput"
  /** Comma-separated names of the steps a platform trusts not to move governed data (`TrustedSteps`): a step that ends a job
    * without being a write the adapter recognises is not refused when named here. `*` stands for any run of characters. */
  val TrustedSteps = "trustedSteps"
  /** `"true"` refuses to enforce on an engine or library release Invaract's CI has not verified, where an adapter only warns
    * by default (`AttachSetup.requireVerifiedVersions`): a release whose plans the adapter may misread is refused rather than
    * checked. Dry-run mode, which never stops a job, still only warns. */
  val RequireVerifiedVersions = "requireVerifiedVersions"
  /** `"true"` lets a write (or another change a check allows) go on only once its validation event has been delivered
    * (`NotificationSink.deliver`): one that cannot be, or a job with no notification sink, is refused
    * (`EVENT_NOT_DELIVERED`), so a sink that is down or blocked cannot leave allowed writes unrecorded. Off, events are
    * best-effort and never stop a write. */
  val RequireEventDelivery = "requireEventDelivery"
  /** Path to the `.properties` file in which the platform describes where the job runs (`ExecutionEnvironment`): what a
    * contract's `dataLocationPolicy` is judged against. Only as trustworthy as whoever can set it, so an adapter reads it from
    * a source the job's author does not control (on Spark, only the pinned settings). */
  val ExecutionEnvironment = "executionEnvironment"

  // What `AttachSetup` reads to decide what a job is attached to, and how.
  /** The contract to enforce: a file path, or a `registry://<id>@<version>` reference (`ContractReference`). */
  val Contract = "contract"
  /** `"true"` runs dry-run mode, which needs no contract at all. */
  val DryRun = "dryRun"
  /** Path to a notification-sink `.properties` file. */
  val NotifyConfig = "notifyConfig"
  /** Base URL of the contract registry a `registry://` reference is fetched from. */
  val RegistryUrl = "registryUrl"
  /** Class name of the registry client to load, overriding the default. */
  val RegistryClientClass = "registryClientClass"

  // OpenLineage (docs/OPENLINEAGE.md): what was verified, published as OpenLineage run events.
  /** Base URL of an OpenLineage HTTP endpoint (`http://marquez:5000`): publishing is on, with every default. */
  val OpenLineageUrl = "openLineageUrl"
  /** Path to an OpenLineage `.properties` file holding every OpenLineage setting (transport, scope, delivery). */
  val OpenLineageConfig = "openLineageConfig"
  /** The OpenLineage namespace this job's runs are published in. */
  val OpenLineageNamespace = "openLineageNamespace"

  // Who the events come from (`VerificationSetup.identify`): set by the platform that runs the job, on every engine.
  /** The job's stable identity across runs (every event's `job.jobId`), where the engine's own name for a run (Spark's
    * application name, Beam's job name) can change from run to run under a scheduler. */
  val JobId = "jobId"
  /** Facts the platform attaches to every event of this run (`job.attributes`): comma-separated `key=value` pairs, such as
    * `team=orders,dag=orders_daily`. A value cannot hold a comma. */
  val JobAttributes = "jobAttributes"

  // What a dry run writes into the contract it drafts (`VerificationSetup.contractMetadata`).
  /** Facts about the *contract* a dry run drafts (owner, team, source system), put in every draft's `extensions` and echoed as
    * each dry-run event's `metadata`: comma-separated `key=value` pairs, such as `owner=orders-team,source=erp`. Unlike
    * `jobAttributes`, which describe one run, these persist in the contract once a draft is adopted. */
  val ContractMetadata = "contractMetadata"

  /** Every setting above. An adapter whose engine spells the settings in its own way (Beam's pipeline options, a Python package's
    * flags) checks its spelling against this list in its tests, so a setting added here cannot be left unreachable on one engine. */
  val All: List[String] = List(
    Contract, DryRun, NotifyConfig, RegistryUrl, RegistryClientClass, OpenLineageUrl, OpenLineageConfig, OpenLineageNamespace, LocationMap, LocationUrl, LocationTokenEnv, OrgPolicy, OrgPolicyOverlays, RejectUndeclaredInputs,
    RejectUndeclaredFields, ComputeFingerprint, FingerprintManifest, FingerprintKeyEnv, FingerprintSigningKeyEnv, StaticDataQuality, RoleConsistency, RuntimeDataQuality, FailOnMissingOutput, TrustedSteps,
    RequireVerifiedVersions, RequireEventDelivery, JobId, JobAttributes, ContractMetadata, RequireProvenConstraints, GuaranteedRules,
    ExecutionEnvironment
  )
}
