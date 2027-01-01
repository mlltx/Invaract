# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Invaract's flags, as options of a Beam pipeline: ``--invaract_<setting>=value`` on the job's command line.

The settings are Invaract's engine-neutral ones (the Java checker reads them; see docs/BEAM_PYTHON_ADAPTER.md), spelled
the way Python pipeline options are. This package does not interpret them: each one given is forwarded to the checker
unchanged, so a setting means the same here as on every other engine. ``SETTINGS`` must name every setting the checker
reads; beam-adapter's PortableCheckSpec fails, naming this file, when the two differ.
"""
from apache_beam.options.pipeline_options import PipelineOptions

# The engine-neutral settings, in the checker's spelling after the ``--invaract_`` prefix, each with its help text.
SETTINGS = {
    "contract": "The data contract to enforce: a file path, or registry://<id>@<version>.",
    "dry_run": "true: observe and infer a contract from the job's writes instead of enforcing one; needs no contract.",
    "notify_config": "Path of a notification-sink .properties file: where validation events are sent.",
    "registry_url": "Base URL of the contract registry a registry:// contract is fetched from.",
    "registry_client_class": "Class name of the registry client the checker loads, overriding the default.",
    "location_map": "Path of an id=location .properties file that ref://<id> locations in the contract resolve against.",
    "location_url": "Base URL of a location service that ref://<id> locations the location map does not hold are asked of.",
    "location_token_env": "Name of the environment variable holding the location service's bearer token (the name, never the token).",
    "org_policy": "Path of an organizational policy document layered on the contract.",
    "org_policy_overlays": "Comma-separated paths of further organizational policy layers.",
    "reject_undeclared_inputs": "true: a read of a dataset the contract does not declare is blocked.",
    "reject_undeclared_fields": "true: an output column the contract does not declare is blocked.",
    "compute_fingerprint": "true: compute a semantic fingerprint (declared unsupported for Python pipelines, so none is computed and a warning says so).",
    "fingerprint_manifest": "numeric, all or hidden: publish the fingerprint's manifest (no fingerprint is computed for Python pipelines, so none is published and a warning says so).",
    "fingerprint_signing_key_env": "Name of the environment variable holding the PEM private key published fingerprints are signed with (the name, never the key; no fingerprint is computed for Python pipelines).",
    "fingerprint_key_env": "Name of the environment variable holding the key fingerprint hashes are keyed with (the name, never the key; no fingerprint is computed for Python pipelines).",
    "require_proven_constraints": "false: run a pipeline whose output constraints nothing proves or checks (refused by default).",
    "static_data_quality": "true: prove the contract's value constraints (declared unsupported for Python pipelines, so a run with it is refused).",
    "guaranteed_rules": "true: list the value rules the job's code guarantees and the contract does not declare (Beam's graph does not show them, so none are listed and a warning says so).",
    "role_consistency": "true: check each input's declared role (declared unsupported for Python pipelines, so a run with it is refused).",
    "runtime_data_quality": "true: check written values against declared constraints (declared unsupported for Python pipelines, so a run with it and constrained outputs is refused).",
    "trusted_steps": "Comma-separated names of steps the platform trusts not to move governed data (* for any run of characters).",
    "require_event_delivery": "true: refuse a pipeline whose validation event the notification sink cannot deliver, or that has no sink, rather than run it unrecorded.",
    "require_verified_versions": "true: refuse to check a pipeline built with an unverified Beam release (no effect on a Python pipeline, whose release the checker is not told: a warning says so).",
    "job_id": "The job's stable identity across runs, named by every event (job.jobId), where the job name may change per run.",
    "job_attributes": "Facts about this run every event carries (job.attributes): comma-separated key=value pairs, team=orders,dag=daily.",
    "contract_metadata": "Facts about the contract a dry run drafts, in every draft's extensions: comma-separated key=value pairs, owner=orders-team.",
    "open_lineage_url": "The OpenLineage endpoint the job's lineage is published to (events go to <url>/api/v1/lineage). Unset: nothing is published.",
    "open_lineage_config": "Path of a .properties file configuring OpenLineage publishing: transport, headers, compression, retries, facets, batching.",
    "open_lineage_namespace": "The OpenLineage namespace the job is published under. Default: the configuration file's, else OPENLINEAGE_NAMESPACE.",
}


class InvaractOptions(PipelineOptions):
    """The options ``InvaractRunner`` reads: where the checked pipeline goes next, how to run the checker, and the settings."""

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--invaract_delegate", default="DirectRunner",
            help="The runner the pipeline is handed to once it passes: a runner name (DataflowRunner) or module.Class. Default: DirectRunner.")
        parser.add_argument(
            "--invaract_check_only", default=None,
            help="true: check the pipeline (or, with --invaract_dry_run, infer its contract) and stop there: it is handed to no runner, "
                 "so a CI build needs no data, cluster or credentials for it.")
        parser.add_argument(
            "--invaract_checker_jar", default=None,
            help="Path of an Invaract checker jar to run with Java. Default: the INVARACT_BEAM_CHECKER_JAR environment variable, else "
                 "the checker this package carries.")
        parser.add_argument(
            "--invaract_java", default=None,
            help="The java program that runs a checker jar. Default: $JAVA_HOME/bin/java, else java on the PATH.")
        parser.add_argument(
            "--invaract_java_options", default=None,
            help="Options for the JVM a checker jar runs in (-Xmx512m). A classpath here (-cp), with no checker jar named, runs the "
                 "checker from it, with classes of your own such as a notification sink.")
        for name, description in SETTINGS.items():
            parser.add_argument("--invaract_" + name, default=None, help=description)
