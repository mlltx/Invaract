// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import java.util.Locale
import com.invaract.verification.{ConfigSource, InvaractConf}
import org.apache.beam.sdk.options.{Description, PipelineOptions, PipelineOptionsRegistrar}

/** Invaract's settings as Beam pipeline options: `--invaract<Name>=value` on the job's command line, like any Beam option.
  *
  * This is how the adapter satisfies the External Attachability Requirement (CLAUDE.md): a platform team turns checking on
  * for a job whose source it does not own with `--runner=com.invaract.beamadapter.InvaractRunner --invaractContract=...`.
  * The options are found by Beam through `InvaractOptionsRegistrar` (a `ServiceLoader` entry), so the job needs no code
  * that knows about them. Every value is text, because the engine-neutral settings (`InvaractConf`) are; the flags are
  * parsed by the shared setup.
  */
trait InvaractBeamOptions extends PipelineOptions {
  @Description("The data contract to enforce: a file path, or registry://<id>@<version>.")
  def getInvaractContract: String
  def setInvaractContract(value: String): Unit

  @Description("true: observe and infer a contract from the job's writes instead of enforcing one; needs no contract.")
  def getInvaractDryRun: String
  def setInvaractDryRun(value: String): Unit

  @Description("Path of a notification-sink .properties file: where validation events are sent.")
  def getInvaractNotifyConfig: String
  def setInvaractNotifyConfig(value: String): Unit

  @Description("Base URL of the contract registry a registry:// contract is fetched from.")
  def getInvaractRegistryUrl: String
  def setInvaractRegistryUrl(value: String): Unit

  @Description("Class name of the registry client to load, overriding the default.")
  def getInvaractRegistryClientClass: String
  def setInvaractRegistryClientClass(value: String): Unit

  @Description("Path of an id=location .properties file that ref://<id> locations in the contract resolve against.")
  def getInvaractLocationMap: String
  def setInvaractLocationMap(value: String): Unit

  @Description("Base URL of a location service that ref://<id> locations the location map does not hold are asked of (GET <url>/locations/<id>).")
  def getInvaractLocationUrl: String
  def setInvaractLocationUrl(value: String): Unit

  @Description("Name of the environment variable holding the location service's bearer token (the name, never the token).")
  def getInvaractLocationTokenEnv: String
  def setInvaractLocationTokenEnv(value: String): Unit

  @Description("Path of an organizational policy document layered on the contract.")
  def getInvaractOrgPolicy: String
  def setInvaractOrgPolicy(value: String): Unit

  @Description("Comma-separated paths of further organizational policy layers.")
  def getInvaractOrgPolicyOverlays: String
  def setInvaractOrgPolicyOverlays(value: String): Unit

  @Description("true: a read of a dataset the contract does not declare is blocked.")
  def getInvaractRejectUndeclaredInputs: String
  def setInvaractRejectUndeclaredInputs(value: String): Unit

  @Description("true: an output column the contract does not declare is blocked.")
  def getInvaractRejectUndeclaredFields: String
  def setInvaractRejectUndeclaredFields(value: String): Unit

  @Description("true: compute a semantic fingerprint of the job (the Beam adapter declares this unsupported, so none is computed and a warning says so).")
  def getInvaractComputeFingerprint: String
  def setInvaractComputeFingerprint(value: String): Unit

  @Description("numeric, all or hidden: publish the fingerprint's manifest, to compare two runs (the Beam adapter computes no fingerprint, so none is published and a warning says so).")
  def getInvaractFingerprintManifest: String
  def setInvaractFingerprintManifest(value: String): Unit

  @Description("Name of the environment variable holding the key fingerprint hashes are keyed with (the name, never the key; the Beam adapter computes no fingerprint, so nothing is keyed).")
  def getInvaractFingerprintKeyEnv: String
  def setInvaractFingerprintKeyEnv(value: String): Unit

  @Description("Name of the environment variable holding the PEM private key published fingerprints are signed with (the name, never the key; the Beam adapter publishes no fingerprint).")
  def getInvaractFingerprintSigningKeyEnv: String
  def setInvaractFingerprintSigningKeyEnv(value: String): Unit

  @Description("false: run a pipeline whose output constraints nothing proves or checks, and log them. On by default: Beam cannot prove them, so such a contract is refused.")
  def getInvaractRequireProvenConstraints: String
  def setInvaractRequireProvenConstraints(value: String): Unit

  @Description("true: statically prove the contract's value constraints (declared unsupported on Beam, so a run with it is refused).")
  def getInvaractStaticDataQuality: String
  def setInvaractStaticDataQuality(value: String): Unit

  @Description("true: list the value rules the job's code guarantees and the contract does not declare (Beam's graph does not show them, so none are listed and a warning says so).")
  def getInvaractGuaranteedRules: String
  def setInvaractGuaranteedRules(value: String): Unit

  @Description("true: check each input's declared role against how the job uses it (declared unsupported on Beam, so a run with it is refused).")
  def getInvaractRoleConsistency: String
  def setInvaractRoleConsistency(value: String): Unit

  @Description("true: check the values each write puts in an output against its declared constraints (declared unsupported on Beam, which checks a pipeline before it runs, so a run with it and constrained outputs is refused).")
  def getInvaractRuntimeDataQuality: String
  def setInvaractRuntimeDataQuality(value: String): Unit

  @Description("Comma-separated names of steps the platform trusts not to move governed data (a metrics or a notification step), * for any run of characters: a step that ends the pipeline without a recognised write is not refused when named here.")
  def getInvaractTrustedSteps: String
  def setInvaractTrustedSteps(value: String): Unit

  @Description("true: refuse to check a pipeline built with a Beam release Invaract's CI has not verified, rather than warn (Java pipelines; a Python pipeline's release is not known to the checker).")
  def getInvaractRequireVerifiedVersions: String
  def setInvaractRequireVerifiedVersions(value: String): Unit

  @Description("true: refuse a pipeline whose validation event the notification sink cannot deliver, or that has no sink, rather than run it unrecorded.")
  def getInvaractRequireEventDelivery: String
  def setInvaractRequireEventDelivery(value: String): Unit

  @Description("The job's stable identity across runs, named by every event (job.jobId), where --jobName may change from run to run.")
  def getInvaractJobId: String
  def setInvaractJobId(value: String): Unit

  @Description("Facts about this run every event carries (job.attributes): comma-separated key=value pairs, such as team=orders,dag=orders_daily.")
  def getInvaractJobAttributes: String
  def setInvaractJobAttributes(value: String): Unit

  @Description("Facts about the contract a dry run drafts, put in every draft's extensions and every dry-run event's metadata: comma-separated key=value pairs, such as owner=orders-team,source=erp.")
  def getInvaractContractMetadata: String
  def setInvaractContractMetadata(value: String): Unit

  @Description("The OpenLineage endpoint the job's lineage is published to (http or https; the events go to <url>/api/v1/lineage), such as a Marquez or DataHub server. Unset: nothing is published.")
  def getInvaractOpenLineageUrl: String
  def setInvaractOpenLineageUrl(value: String): Unit

  @Description("A .properties file configuring OpenLineage publishing: transport, endpoint, headers, compression, retries, which facets, how events are batched (docs: OpenLineage guide).")
  def getInvaractOpenLineageConfig: String
  def setInvaractOpenLineageConfig(value: String): Unit

  @Description("The OpenLineage namespace the job is published under. Default: the configuration file's, else OPENLINEAGE_NAMESPACE, else 'default'.")
  def getInvaractOpenLineageNamespace: String
  def setInvaractOpenLineageNamespace(value: String): Unit

  @Description("The runner the checked pipeline is handed to once it passes (a runner's simple or full class name). Default: DirectRunner.")
  def getInvaractDelegate: String
  def setInvaractDelegate(value: String): Unit

  @Description("true: check the pipeline (or, with --invaractDryRun, infer its contract) and stop there: it is handed to no runner, and the delegate is not built, so a CI build needs no data, cluster or credentials for it.")
  def getInvaractCheckOnly: String
  def setInvaractCheckOnly(value: String): Unit
}

private[beamadapter] object InvaractBeamOptions {

  /** Whether `--invaractCheckOnly` asks for the pipeline only to be checked. A value other than true or false is refused, naming the
    * flag, rather than read as false: a check-only run that went on to run the job would write where CI should not. */
  def checkOnly(options: PipelineOptions): Boolean =
    Option(options.as(classOf[InvaractBeamOptions]).getInvaractCheckOnly).map(_.trim).filter(_.nonEmpty).exists { value =>
      value.toLowerCase(Locale.ROOT) match {
        case "true"  => true
        case "false" => false
        case _       => throw new IllegalArgumentException(s"--invaractCheckOnly=$value must be true or false.")
      }
    }
}

/** The engine-neutral settings a Beam pipeline can be given: every one but `failOnMissingOutput`, which is for an adapter that finds a
  * missing output only once the job has ended, where Beam's adapters refuse the job before it starts, and `executionEnvironment`,
  * since they do not judge where a job runs (they refuse a contract that asks for it: `policy.dataLocation`). `BeamConfigSource` and the
  * Python package's flags (`PythonConfigSource`) are each checked against this list in tests, so a new setting cannot be left
  * unreachable on either. */
private[beamadapter] object BeamSettings {
  val Names: List[String] = InvaractConf.All.filterNot(Set(InvaractConf.FailOnMissingOutput, InvaractConf.ExecutionEnvironment))
}

/** The Beam spelling of the engine-neutral settings: `--invaract<Name>`, read off the pipeline's own options. */
private[beamadapter] final class BeamConfigSource(options: InvaractBeamOptions) extends ConfigSource {

  override def get(name: String): Option[String] =
    Option(name match {
      case InvaractConf.Contract               => options.getInvaractContract
      case InvaractConf.DryRun                 => options.getInvaractDryRun
      case InvaractConf.NotifyConfig           => options.getInvaractNotifyConfig
      case InvaractConf.RegistryUrl            => options.getInvaractRegistryUrl
      case InvaractConf.RegistryClientClass    => options.getInvaractRegistryClientClass
      case InvaractConf.LocationMap            => options.getInvaractLocationMap
      case InvaractConf.LocationUrl            => options.getInvaractLocationUrl
      case InvaractConf.LocationTokenEnv       => options.getInvaractLocationTokenEnv
      case InvaractConf.OrgPolicy              => options.getInvaractOrgPolicy
      case InvaractConf.OrgPolicyOverlays      => options.getInvaractOrgPolicyOverlays
      case InvaractConf.RejectUndeclaredInputs => options.getInvaractRejectUndeclaredInputs
      case InvaractConf.RejectUndeclaredFields => options.getInvaractRejectUndeclaredFields
      case InvaractConf.ComputeFingerprint     => options.getInvaractComputeFingerprint
      case InvaractConf.FingerprintManifest    => options.getInvaractFingerprintManifest
      case InvaractConf.FingerprintKeyEnv      => options.getInvaractFingerprintKeyEnv
      case InvaractConf.FingerprintSigningKeyEnv => options.getInvaractFingerprintSigningKeyEnv
      case InvaractConf.StaticDataQuality      => options.getInvaractStaticDataQuality
      case InvaractConf.RequireProvenConstraints => options.getInvaractRequireProvenConstraints
      case InvaractConf.GuaranteedRules        => options.getInvaractGuaranteedRules
      case InvaractConf.RoleConsistency        => options.getInvaractRoleConsistency
      case InvaractConf.RuntimeDataQuality     => options.getInvaractRuntimeDataQuality
      case InvaractConf.TrustedSteps           => options.getInvaractTrustedSteps
      case InvaractConf.RequireVerifiedVersions => options.getInvaractRequireVerifiedVersions
      case InvaractConf.RequireEventDelivery   => options.getInvaractRequireEventDelivery
      case InvaractConf.JobId                  => options.getInvaractJobId
      case InvaractConf.JobAttributes          => options.getInvaractJobAttributes
      case InvaractConf.ContractMetadata       => options.getInvaractContractMetadata
      case InvaractConf.OpenLineageUrl         => options.getInvaractOpenLineageUrl
      case InvaractConf.OpenLineageConfig      => options.getInvaractOpenLineageConfig
      case InvaractConf.OpenLineageNamespace   => options.getInvaractOpenLineageNamespace
      case _                                   => null
    }).filter(_.trim.nonEmpty)

  override def describe(name: String): String = BeamConfigSource.spelling(name)
}

private[beamadapter] object BeamConfigSource {

  /** How a Java pipeline is given the setting `name`: `--invaract` and its name, capitalised (`--invaractDryRun`). */
  def spelling(name: String): String = "--invaract" + name.capitalize
}

/** Registers `InvaractBeamOptions` with Beam, found through `META-INF/services/org.apache.beam.sdk.options.PipelineOptionsRegistrar`. */
class InvaractOptionsRegistrar extends PipelineOptionsRegistrar {
  override def getPipelineOptions: java.lang.Iterable[Class[_ <: PipelineOptions]] =
    java.util.Collections.singletonList[Class[_ <: PipelineOptions]](classOf[InvaractBeamOptions])
}
