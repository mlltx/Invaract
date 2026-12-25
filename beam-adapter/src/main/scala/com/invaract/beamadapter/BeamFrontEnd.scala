// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import com.invaract.contract.Contract
import com.invaract.verification.notification.{JobInfo, NotificationSink}
import com.invaract.verification.{AdapterCapabilities, AttachPlan, AttachSetup, ConfigSource, DryRunPolicy, InvaractConf, UnverifiedRelease, VerificationOptions, VerificationSetup}

/** What differs between the two ways a pipeline reaches the adapter - a Java pipeline constructed in this JVM (`Java`) and a
  * Python one read from its portable form (`Python`, docs/BEAM_PYTHON_ADAPTER.md): the engine its events name, the catalogue of
  * steps its pipelines are made of, what it declares it can check, and the advice a refusal gives. Everything else (the
  * translation, the checks, the events) is the same, so these four always travel together and never get mixed.
  */
private[beamadapter] final case class BeamFrontEnd(
    engine: String,
    steps: StepCatalogue,
    capabilities: Option[AdapterCapabilities],
    advice: BeamAdvice,
    unverifiedReleases: () => Option[List[UnverifiedRelease]]
) {

  /** The check the settings in `config` describe: enforcement of the contract named there, or dry-run mode. Organizational policy
    * is enforced here, once, eagerly - before any pipeline is looked at. The job is named in its events as `config` says
    * (`VerificationSetup.identify`), and a dry run's drafts carry the contract metadata it gives (`contractMetadata`). */
  def check(config: ConfigSource, job: JobInfo): BeamCheck =
    AttachSetup.select(config) match {
      case AttachPlan.Enforce(contract, sink) => enforcing(contract, VerificationOptions(), sink, config, job)
      case AttachPlan.DryRun(sink) =>
        new BeamCheck(
          None, VerificationOptions(), sink, VerificationSetup.identify(job, config), capabilities, VerificationSetup.trustedSteps(config), advice,
          VerificationSetup.contractMetadata(config), DryRunPolicy.of(config)
        )
    }

  /** Enforcement of `contract` under `options`, resolving `ref://` locations, overlaying the settings in `config` and applying
    * organizational policy exactly as every adapter does (`VerificationSetup`). */
  def enforcing(contract: Contract, options: VerificationOptions, givenSink: Option[NotificationSink], config: ConfigSource, given: JobInfo): BeamCheck = {
    BeamFrontEnd.releaseWarnings(config, unverifiedReleases()).foreach(BeamFrontEnd.Log.warn)
    // OpenLineage attaches through the settings to a check built in code too, once (a sink from AttachSetup carries it already)
    val sink = AttachSetup.withOpenLineage(givenSink, config)
    val job = VerificationSetup.identify(given, config)
    val located = VerificationSetup.resolveContractLocations(contract, config)
    val resolved = VerificationSetup.resolveVerificationOptions(options, config)
    val (governed, governedOptions) = VerificationSetup.enforceOrgPolicy(located, resolved, config, sink, job.runId, Some(job))
    new BeamCheck(Some(governed), governedOptions, sink, job, capabilities, VerificationSetup.trustedSteps(config), advice)
  }

  /** Which job a check's events come from: the job's name (also its run id: Beam gives a job no other), the SDK release that
    * built it, the runner it is handed to, the user submitting it, and whether it is only checked (`checkOnly`: handed to no
    * runner, so a platform can tell a CI check from a run). */
  def jobInfo(jobName: Option[String], sdkVersion: Option[String], runner: Option[String], checkOnly: Boolean = false): JobInfo =
    JobInfo(
      runId = jobName,
      name = jobName,
      engine = Some(engine),
      engineVersion = sdkVersion,
      engineDetails = runner.map("runner" -> _).toMap ++ (if (checkOnly) Map("checkOnly" -> "true") else Map.empty),
      user = Option(System.getProperty("user.name")),
      startTimeMs = Some(System.currentTimeMillis())
    )
}

private[beamadapter] object BeamFrontEnd {
  private val Log = org.slf4j.LoggerFactory.getLogger(classOf[BeamFrontEnd])

  // A Java pipeline is built with this JVM's Beam SDK; a Python pipeline's release is not known to the checker.
  lazy val Java: BeamFrontEnd = BeamFrontEnd(InvaractBeam.Engine, JavaSteps, BeamCapabilities.declared, BeamAdvice.Java, () => Some(BeamVersions.ofThisSdk))
  lazy val Python: BeamFrontEnd = BeamFrontEnd(PortableCheck.Engine, PythonSteps, BeamCapabilities.python, BeamAdvice.Python, () => None)

  /** Before enforcing: the warnings to log about the release a pipeline is built with (`unverified`: the unverified ones, or
    * `None` when the release is not known), after refusing an unverified one under `requireVerifiedVersions`. An unknown
    * release has nothing to refuse, and when the setting asks for a check a warning says it had no effect. */
  def releaseWarnings(config: ConfigSource, unverified: Option[List[UnverifiedRelease]]): List[String] = unverified match {
    case Some(found) =>
      AttachSetup.requireVerifiedVersions(config, found.map(_.describe))
      found.map(u => s"Invaract: this pipeline is built with ${u.describe}, a Beam release Invaract's CI has not verified.")
    case None if ConfigSource.flag(config, InvaractConf.RequireVerifiedVersions) =>
      List(
        s"Invaract: ${config.describe(InvaractConf.RequireVerifiedVersions)} has no effect on a Python pipeline: the checker is not told the release of the Beam SDK it was built with."
      )
    case None => Nil
  }
}
