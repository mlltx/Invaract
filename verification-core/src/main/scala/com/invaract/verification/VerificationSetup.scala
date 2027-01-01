// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, OrgPolicy, OrgPolicyParseException, OrgPolicyParser, OrgPolicyValidator, ValidationIssue}
import com.invaract.ir
import com.invaract.verification.location.{
  ContractLocationResolution, HttpLocationResolver, LocationRef, LocationResolutionException, LocationResolver, StaticMapLocationResolver
}
import com.invaract.verification.notification.{JobInfo, NotificationSink}
import org.slf4j.LoggerFactory

/** Everything an engine adapter does once, at session/job start, to turn
  * configuration into the contract and `VerificationOptions` it will enforce -
  * independent of the engine, because it reads configuration only through a
  * `ConfigSource`:
  *
  *   1. `resolveContractLocations`: `ref://<id>` locations in the contract,
  *      against a `locationMap` properties file.
  *   2. `resolveVerificationOptions`: the five `Boolean` options, overlaid from
  *      configuration (a flag is on if code *or* configuration turns it on).
  *   3. `enforceOrgPolicy`: organizational policy layers - rejecting a contract
  *      that doesn't satisfy platform-wide rules, injecting required rules, and
  *      raising the verification-option floor.
  *   4. `identify`: the job's identity and the platform's facts about the run,
  *      laid over what the adapter knows of the job, for every event it publishes.
  *
  * This is what makes each capability attachable purely through the engine's
  * own configuration surface against a job whose source a platform doesn't own
  * (CLAUDE.md's External Attachability Requirement) - an adapter supplies a
  * `ConfigSource` spelling the neutral `InvaractConf` names its own way, and
  * gets all three for free. `spark-adapter`'s `ContractEnforcementRule` is a
  * thin caller of exactly these.
  */
object VerificationSetup {
  private val logger = LoggerFactory.getLogger(VerificationSetup.getClass)

  /** The steps `config` says the platform trusts (`InvaractConf.TrustedSteps`): what an adapter does not refuse as an
    * unverifiable step that ends the job. */
  def trustedSteps(config: ConfigSource): TrustedSteps = TrustedSteps.from(config)

  /** `job` (what the adapter knows of the job: its engine, its run, its name) as every event names it, with what the platform
    * says of it in `config`: its stable identity across runs (`jobId`, in place of any the adapter found), and its facts about
    * this run (`jobAttributes`; an attribute the adapter already has, from a more specific setting of its own, keeps its
    * value). A malformed `jobAttributes` is refused, naming the setting, rather than half read. */
  def identify(job: JobInfo, config: ConfigSource): JobInfo =
    job.copy(
      jobId = config.get(InvaractConf.JobId).map(_.trim).filter(_.nonEmpty).orElse(job.jobId),
      attributes = jobAttributes(config) ++ job.attributes
    )

  /** The `jobAttributes` setting as a map: `team=orders, dag=orders_daily` is `team -> orders`, `dag -> orders_daily`. */
  private[verification] def jobAttributes(config: ConfigSource): Map[String, String] = keyValuePairs(config, InvaractConf.JobAttributes)

  /** What the platform says of the contract a dry run drafts (`contractMetadata`), as a map: every draft carries it in its
    * `extensions`, and every dry-run event in its `metadata`. Refused, naming the setting, when malformed. */
  def contractMetadata(config: ConfigSource): Map[String, String] = keyValuePairs(config, InvaractConf.ContractMetadata)

  /** The setting `name` read as comma-separated `key=value` pairs, trimmed; a value may hold `=` or be empty. An entry that is
    * not `key=value`, or a key given twice, is refused with the setting as the engine spells it, rather than half read. */
  private def keyValuePairs(config: ConfigSource, name: String): Map[String, String] =
    config.get(name).fold(Map.empty[String, String]) { raw =>
      def malformed(why: String) =
        new IllegalArgumentException(s"'${config.describe(name)}' must be comma-separated key=value pairs ($why), not '$raw'.")
      val pairs = splitCommaSeparated(raw).map { entry =>
        entry.split("=", 2) match {
          case Array(key, value) if key.trim.nonEmpty => key.trim -> value.trim
          case _                                      => throw malformed(s"'$entry' is not key=value")
        }
      }
      val repeated = pairs.groupBy(_._1).collect { case (key, all) if all.size > 1 => key }.toList.sorted
      if (repeated.nonEmpty) throw malformed(s"${repeated.mkString("'", "', '", "'")} given more than once")
      pairs.toMap
    }

  /** `ref://<id>` locations in `contract`, resolved from the `.properties` file `locationMap` names and from the location
    * service `locationUrl` names (`HttpLocationResolver`, with the bearer token in the environment variable
    * `locationTokenEnv` names), the map first: an id the map holds is never asked of the service, so a platform can
    * override one dataset's location without touching the service. A contract with no `ref://` locations is completely
    * unaffected, set or not; one that does declare a reference fails immediately, naming the setting and the id (and, with
    * a map set, the ids it does map), instead of a confusing downstream `MissingInput`/`OutputLocationMismatch` against the
    * literal `ref://...`.
    */
  def resolveContractLocations(contract: Contract, config: ConfigSource): Contract =
    resolveContractLocations(contract, config, sys.env.get)

  /** `resolveContractLocations`, reading the token's environment variable from `environment`. */
  private[verification] def resolveContractLocations(contract: Contract, config: ConfigSource, environment: String => Option[String]): Contract = {
    val map = locationMap(config)
    val service = locationService(config, environment)
    val resolver: LocationResolver = id =>
      map.filter(_._1.ids.contains(id)).map(_._1.resolve(id))
        .orElse(service.map(_.resolve(id)))
        .getOrElse(throw unresolved(id, map.map(_._2), config))
    ContractLocationResolution.resolve(contract, resolver)
  }

  /** The location map `locationMap` names, with its path; `None` when it names none. */
  private def locationMap(config: ConfigSource): Option[(StaticMapLocationResolver, String)] =
    config.get(InvaractConf.LocationMap).map { path =>
      if (!new java.io.File(path).isFile) {
        throw new LocationResolutionException(s"'${config.describe(InvaractConf.LocationMap)}' names '$path', which is not a file that exists.")
      }
      StaticMapLocationResolver.fromPropertiesFile(path) -> path
    }

  /** The location service `locationUrl` names, with the token `locationTokenEnv` points to; `None` when it names none. A
    * token setting that names an unset variable, or that is set with no service to send it to, is refused rather than
    * ignored: the service would refuse the request anyway, or the platform meant a service it did not name. */
  private def locationService(config: ConfigSource, environment: String => Option[String]): Option[HttpLocationResolver] = {
    val tokenSetting = config.describe(InvaractConf.LocationTokenEnv)
    val token = ConfigSource.secret(config, InvaractConf.LocationTokenEnv, environment, new LocationResolutionException(_))(Right(_))
    config.get(InvaractConf.LocationUrl).map(_.trim).filter(_.nonEmpty) match {
      case Some(url) => Some(new HttpLocationResolver(url, token.map(_.trim)))
      case None if token.isDefined =>
        throw new LocationResolutionException(
          s"'$tokenSetting' is set, but '${config.describe(InvaractConf.LocationUrl)}' names no location service to send the token to."
        )
      case None => None
    }
  }

  private def unresolved(id: String, mapPath: Option[String], config: ConfigSource): LocationResolutionException = {
    val reference = s"${LocationRef.Scheme}$id"
    val mapSetting = config.describe(InvaractConf.LocationMap)
    mapPath match {
      case Some(path) =>
        val ids = StaticMapLocationResolver.fromPropertiesFile(path).ids
        val known = if (ids.isEmpty) "it maps no ids at all" else "the ids it maps are: " + ids.toList.sorted.mkString(", ")
        new LocationResolutionException(
          s"The contract declares '$reference', but the location map '$path' (named by '$mapSetting') has no line for '$id'; $known."
        )
      case None =>
        new LocationResolutionException(
          s"The contract declares '$reference', but no location map or location service is set: set '$mapSetting' to a " +
            s".properties file with a line '$id=<real location>', or '${config.describe(InvaractConf.LocationUrl)}' to a location service."
        )
    }
  }

  /** Overlays the six option flags onto `options` - `||`, not a replacement: a
    * flag ends up `true` if *either* the caller's own `VerificationOptions`
    * already set it, or the matching configuration value is `"true"`, so a
    * platform attaching a stricter check can never be silently weakened by code
    * that left a flag at its default, and code that deliberately opted in can
    * never be silently turned off by a key's mere absence.
    */
  def resolveVerificationOptions(options: VerificationOptions, config: ConfigSource): VerificationOptions = {
    // A key the configuration names wins over one the code set: the configuration is what a platform can pin. A variable
    // that is unset, or holds too short a key, stops the job here rather than publish hashes not keyed as intended.
    val configuredKey = ConfigSource.secret(config, InvaractConf.FingerprintKeyEnv, config.environment, new IllegalArgumentException(_))(
      com.invaract.fingerprint.FingerprintKey(_))
    def flag(name: String): Boolean = ConfigSource.flag(config, name)
    // For the checks that are on by default, so that a configuration can turn one off as well as on.
    def strict(name: String, current: Boolean): Boolean =
      ConfigSource.choice(config, name, List("true" -> true, "false" -> false)).getOrElse(current)
    // Either side turns the manifest on; where both choose a literal policy, the more restrictive holds, so a job's own
    // code cannot show more than its configuration - which a platform can pin - allows, nor the other way round. A value
    // that names no policy is refused, as a flag's is, rather than read as off.
    import com.invaract.fingerprint.LiteralPolicy
    val policies = LiteralPolicy.Values.map(p => p.name -> Option(p)) ++ List("true" -> Option(LiteralPolicy.Numeric), "false" -> None)
    val configured = ConfigSource.choice(config, InvaractConf.FingerprintManifest, policies).flatten
    val manifest = (options.fingerprintManifest.toList ++ configured).reduceOption(LiteralPolicy.mostRestrictive)
    options.copy(
      rejectUndeclaredInputs = strict(InvaractConf.RejectUndeclaredInputs, options.rejectUndeclaredInputs),
      rejectUndeclaredFields = strict(InvaractConf.RejectUndeclaredFields, options.rejectUndeclaredFields),
      requireProvenConstraints = strict(InvaractConf.RequireProvenConstraints, options.requireProvenConstraints),
      // `rejectUndeclaredFields=false` turns off the write half too, where an engine has it on by default
      rejectUndeclaredOutputFields = strict(InvaractConf.RejectUndeclaredFields, options.rejectUndeclaredOutputFields),
      computeFingerprint = options.computeFingerprint || flag(InvaractConf.ComputeFingerprint),
      fingerprintManifest = manifest,
      fingerprintKey = configuredKey.orElse(options.fingerprintKey),
      staticDataQuality = options.staticDataQuality || flag(InvaractConf.StaticDataQuality),
      guaranteedRules = options.guaranteedRules || flag(InvaractConf.GuaranteedRules),
      roleConsistency = options.roleConsistency || flag(InvaractConf.RoleConsistency),
      runtimeDataQuality = options.runtimeDataQuality || flag(InvaractConf.RuntimeDataQuality),
      requireEventDelivery = options.requireEventDelivery || flag(InvaractConf.RequireEventDelivery)
    )
  }

  /** The full, ordered stack of organizational policy layers configured, each
    * paired with the path it was loaded from (so a later validation failure can
    * name exactly which layer it came from): `orgPolicy`'s document first (the
    * org-wide base), then each comma-separated path in `orgPolicyOverlays`, in
    * the order listed. `Nil` when neither is set - a job with no org policy pays
    * no cost and sees no behavior change.
    *
    * Setting overlays without a base is rejected rather than silently treating
    * the first overlay as the base: layering is additive to a named org-wide
    * anchor, and letting it stand in for a missing one risks a misconfigured job
    * losing org-wide governance entirely rather than failing loudly.
    */
  private[invaract] def resolveOrgPolicyLayers(config: ConfigSource): List[(String, OrgPolicy)] = {
    val overlayPaths = config.get(InvaractConf.OrgPolicyOverlays).toList.flatMap(splitCommaSeparated)
    (config.get(InvaractConf.OrgPolicy), overlayPaths) match {
      case (None, Nil) => Nil
      case (None, _) =>
        throw new OrgPolicyParseException(
          s"'${config.describe(InvaractConf.OrgPolicyOverlays)}' is set (${overlayPaths.mkString(", ")}) but " +
            s"'${config.describe(InvaractConf.OrgPolicy)}' is not - " +
            "policy layering requires an org-wide base policy to layer onto; set both, or neither"
        )
      case (Some(basePath), overlays) => (basePath :: overlays).map(path => path -> OrgPolicyParser.parseFile(path))
    }
  }

  /** The configured layers, and what is worth a warning in them: refused (`OrgPolicyParseException`) when they are invalid. */
  private def validOrgPolicyLayers(config: ConfigSource): (List[(String, OrgPolicy)], List[ValidationIssue]) = {
    val layers = resolveOrgPolicyLayers(config)
    val validation = OrgPolicyValidator.validateLayers(layers)
    if (!validation.isValid) {
      throw new OrgPolicyParseException(s"Organizational policy layers are invalid: ${validation.errors.mkString("; ")}")
    }
    (layers, validation.warnings)
  }

  /** The layers a data location policy is looked up in: the same refusals, with the warnings left to `checkedOrgPolicyLayers`,
    * which reads them for the same job. */
  private[verification] def dataLocationLayers(config: ConfigSource): List[OrgPolicy] = validOrgPolicyLayers(config)._1.map(_._2)

  /** The configured layers, each known to be usable: refused (`OrgPolicyParseException`) when the layers are invalid or name a
    * verification option this engine does not know. A rule that is not doing what it looks as if it does (a misplaced property,
    * a type nothing evaluates) is logged where the job runs too, not only in the lint. */
  private[verification] def checkedOrgPolicyLayers(config: ConfigSource): OrgPolicyLayers = {
    val (layers, warnings) = validOrgPolicyLayers(config)
    warnings.foreach(w => logger.warn(LogText.oneLine(s"Invaract: organizational policy $w")))
    layers.foreach { case (path, layer) => requireKnownMinVerificationOptionKeys(layer, path) }
    OrgPolicyLayers(layers.map(_._2))
  }

  /** Applies the configured organizational policy layers to `contract` and
    * `options`: injects the rules/options they require and, if any `Enforce`
    * policy is violated, rejects the contract itself *before any plan is
    * analyzed* (throwing `ContractViolationException`, after publishing a
    * FAILED event). A `Warn` policy never blocks - it is published so a
    * platform can watch a newly-introduced policy's violations accumulate
    * before flipping it to Enforce. Checked once, eagerly, at setup: a policy
    * rule depends only on the contract's own declared shape, never on what a
    * job writes. Returns the governed contract and options unchanged when no
    * layer is configured.
    */
  def enforceOrgPolicy(
      contract: Contract,
      options: VerificationOptions,
      config: ConfigSource,
      sink: Option[NotificationSink],
      runId: Option[String],
      job: Option[JobInfo] = None
  ): (Contract, VerificationOptions) =
    checkedOrgPolicyLayers(config) match {
      case OrgPolicyLayers(Nil) => (contract, options)
      case policy =>
        val governedContract = policy.govern(contract)
        val (refused, warned) = policy.evaluate(governedContract)

        if (refused.nonEmpty) {
          val result = VerificationResult.of(s"${governedContract.id}@${governedContract.version}", refused)
          VerificationPipeline.publishValidation(governedContract, result, sink, runId, job)
          // No parenthesized fragment here: PlanPrinter renders UnknownPlan as
          // "UnknownPlan(<description>)" verbatim - wrapping the description in
          // its own parens too produced a confusing doubled "((...))".
          val describedPlan = ir.UnknownPlan(
            "no transformation plan exists yet - rejected by organizational policy before any plan was analyzed"
          )
          // Its own headline: the policy refuses the contract, so every query of the job is refused (a count() too),
          // and "Write aborted" would describe a write there may never have been.
          throw new ContractViolationException(
            result,
            VerificationPipeline.explain(governedContract, describedPlan, result, orgPolicyHeadline(governedContract))
          )
        } else if (warned.nonEmpty) {
          // Built directly rather than via VerificationResult.of: that helper
          // infers FAILED from a non-empty violation list, which would
          // misrepresent a Warn-only result as a rejection that never happened.
          val result = VerificationResult("PASSED", s"${governedContract.id}@${governedContract.version}", warned)
          VerificationPipeline.publishValidation(governedContract, result, sink, runId, job)
        }

        (governedContract, policy.govern(options))
    }

  private val KnownMinVerificationOptionKeys =
    Set("rejectUndeclaredInputs", "rejectUndeclaredFields", "computeFingerprint", "staticDataQuality", "roleConsistency", "runtimeDataQuality",
      "requireProvenConstraints")

  /** A policy's `inject.minVerificationOptions` naming an option this engine
    * doesn't know would otherwise be silently ignored - a typo'd floor that
    * enforces nothing - so it is rejected.
    */
  private[invaract] def requireKnownMinVerificationOptionKeys(policy: OrgPolicy, policyPath: String): Unit = {
    val unknownKeys = policy.inject.minVerificationOptions.keySet -- KnownMinVerificationOptionKeys
    if (unknownKeys.nonEmpty) {
      throw new OrgPolicyParseException(
        s"Organizational policy at '$policyPath' declares unrecognized " +
          s"inject.minVerificationOptions key(s): ${unknownKeys.toList.sorted.mkString(", ")} " +
          s"(known keys: ${KnownMinVerificationOptionKeys.toList.sorted.mkString(", ")})"
      )
    }
  }

  /** Raises `options` to `policy`'s floor: a flag the policy names `true` is on
    * whatever `options` said; a flag it doesn't name is left as it was.
    */
  private[invaract] def applyMinVerificationOptions(options: VerificationOptions, policy: OrgPolicy): VerificationOptions = {
    def floor(key: String, current: Boolean): Boolean =
      current || policy.inject.minVerificationOptions.getOrElse(key, false)
    options.copy(
      rejectUndeclaredInputs = floor("rejectUndeclaredInputs", options.rejectUndeclaredInputs),
      rejectUndeclaredFields = floor("rejectUndeclaredFields", options.rejectUndeclaredFields),
      computeFingerprint = floor("computeFingerprint", options.computeFingerprint),
      staticDataQuality = floor("staticDataQuality", options.staticDataQuality),
      roleConsistency = floor("roleConsistency", options.roleConsistency),
      runtimeDataQuality = floor("runtimeDataQuality", options.runtimeDataQuality),
      requireProvenConstraints = floor("requireProvenConstraints", options.requireProvenConstraints)
    )
  }

  /** Splits a comma-separated configuration value into its trimmed, non-blank entries. */
  /** The first line of the explanation when the organizational policy refuses `contract`. */
  private[invaract] def orgPolicyHeadline(contract: Contract): String =
    s"Contract '${contract.id}@${contract.version}' does not meet the organizational policy, so Invaract will not run this job's queries."

  private[invaract] def splitCommaSeparated(raw: String): List[String] =
    raw.split(",").map(_.trim).filter(_.nonEmpty).toList
}
