// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractParseException, ContractParser, ContractValidator, Dataset, Field, Locations, LogicalField, LogicalSchema, LogicalType, PartitionOverwriteModes}
import com.invaract.ir.{CatalogIdentity, DatasetRef, Read, Union, Write}
import com.invaract.verification.notification.SelfCheckStatus

import scala.util.control.NonFatal

/** A dry run's check of a draft against the very write it was inferred from (`ContractInferenceEvent.selfCheck`): enforcement, run on
  * the draft as it will be when someone saves it and turns enforcement on. The draft is read back from the text that is published, so
  * text that cannot be read, or that reads as another contract, is found here and not on the day it is used; the verdict is the one
  * `VerificationPipeline.evaluateWrite` gives the same write, with the adapter's own view of it and its own capabilities. The
  * organizational policy is held against the draft too (`DryRunPolicy`), with the rules it adds to every contract. */
private[invaract] object DryRunSelfCheck {

  /** `(status, violations, diagnostics)`: a `SelfCheckStatus`, the violations behind `FAILED` or `INVALID`, and what went wrong
    * for `ERROR` or what a `warn` policy found. A draft that would pass, had the configured policy been usable, is an `ERROR`:
    * nothing says enforcement would accept it.
    *
    * @param yaml the draft as it is published
    * @param write the write as the adapter's enforcement of the given contract would describe it. One that throws is an `ERROR`
    * @param refusal why the adapter would refuse the write without checking it, given the contract and the options enforcement would run
    *   under: it takes the place of what the write itself breaks, as enforcement reports it
    */
  def of(
      yaml: String,
      write: Contract => CheckedWrite,
      options: VerificationOptions,
      capabilities: Option[AdapterCapabilities],
      dryRunPolicy: DryRunPolicy,
      refusal: (Contract, VerificationOptions) => Option[UnverifiableOperation] = (_, _) => None
  ): (String, List[Violation], List[String]) =
    try {
      val policy = dryRunPolicy.policy
      val governed = policy.govern(ContractParser.parse(Locations.scrub(yaml))) // as an event's text is published
      val validation = ContractValidator.validate(governed)
      if (!validation.isValid) (SelfCheckStatus.Invalid, validation.errors.map(i => Violations.invalidInferredContract(i.path, i.message)), Nil)
      else {
        val (refused, warned) = policy.evaluate(governed)
        // what a check reports beside its verdict is not wanted here
        val enforced = policy.govern(options).copy(computeFingerprint = false, fingerprintManifest = None, guaranteedRules = false)
        val violations = refused ++ refusal(governed, enforced).fold(VerificationPipeline.evaluateWrite(governed, write(governed), enforced, capabilities).violations)(
          op => List(Violations.unverifiableWrite(op, s"${governed.id}@${governed.version}")))
        val status =
          if (violations.nonEmpty) SelfCheckStatus.Failed else if (dryRunPolicy.problem.isDefined) SelfCheckStatus.Error else SelfCheckStatus.Passed
        (status, violations, dryRunPolicy.problem.toList ++ policyWarnings(warned))
      }
    } catch {
      case e: ContractParseException => (SelfCheckStatus.Invalid, List(Violations.invalidInferredContract("contract", e.getMessage)), Nil)
      case NonFatal(e)               => (SelfCheckStatus.Error, Nil, List(s"self-check threw ${e.getClass.getSimpleName}: ${e.getMessage}"))
    }

  /** What a `warn` policy found, as notes. */
  def policyWarnings(warned: List[Violation]): List[String] = warned.map(v => s"organizational policy warning: ${v.message}")
}

/** Shows that a merged contract accepts every write its drafts describe: each draft is made back into the write it came from, as far as
  * a contract says (where, how, which columns, from what), and that write is enforced against the merged contract. The merger only
  * leaves out what the writes do not share, so nothing should be found; when something is, two of the job's datasets cannot be told
  * apart by the contract, and it is better said in the dry run than by a refused job.
  *
  * @param caseSensitive whether the job is known to tell columns apart by case. A draft does not say, so otherwise the contract is held
  *   to both answers */
private[invaract] final class MergedProof(merged: Contract, caseSensitive: Boolean) {
  private val outputs = LocationIndex(merged.outputs.map(o => o.location -> o))
  private val inputs = LocationIndex(merged.inputs.map(i => i.location -> i))
  // what every write to an output must read: few, where what it may read can be as many as the job's writes
  private val needed: Map[String, List[Dataset]] = merged.outputs.map(o => o.name -> merged.inputsFor(o).filter(_.required)).toMap
  private val derived: Map[String, Option[Set[String]]] = merged.outputs.map(o => o.name -> o.derivedFrom.map(_.toSet)).toMap

  /** What enforcing the merged contract finds wrong with the writes `draft` describes. Without the columns' value rules: one holds of
    * every write or is not in the merged contract at all. */
  def violations(draft: Contract): List[Violation] = draft.outputs.flatMap { output =>
    val reads = draft.inputsFor(output)
    val relevant = outputs.first(output.location).fold(merged.copy(outputs = merged.outputs.take(2))) { target =>
      val among = (needed(target.name) ++ reads.flatMap(r => inputs.matching(r.location))).distinct
      merged.copy(
        inputs = among,
        outputs = List(target.copy(
          derivedFrom = derived(target.name).map(names => among.map(_.name).filter(names)),
          schema = target.schema.copy(fields = target.schema.fields.map(_.copy(constraints = Nil)))
        ))
      )
    }
    val write = MergedProof.writeOf(output, reads)
    (if (caseSensitive) List(true) else List(false, true)).flatMap { c =>
      VerificationPipeline.evaluateWrite(relevant.copy(rules = Nil), write.copy(caseSensitive = c), MergedProof.Options, None).violations
    }
  }.distinct
}

private[invaract] object MergedProof {

  /** As strict as enforcement can be asked to be about what a draft describes. */
  private val Options = VerificationOptions(rejectUndeclaredInputs = true, rejectUndeclaredFields = true, requireProvenConstraints = false)

  /** The write to `output` from `reads` that a dry run would draft as they are declared. */
  private def writeOf(output: Dataset, reads: List[Dataset]): CheckedWrite =
    CheckedWrite(
      plan = Write(DatasetRef(output.location), Union(reads.map(r => Read(DatasetRef(r.location), catalog = identityOf(r)))), output.format, output.saveMode, identityOf(output)),
      inputSchemas = reads.filter(_.schema.fields.nonEmpty).map(r => r.location -> columnsOf(r.schema.fields)),
      outputSchema = columnsOf(output.schema.fields),
      caseSensitive = false,
      rowMutation = None,
      lineageBoundaryTypes = Set.empty,
      partitioning = Some(WritePartitioning(output.partitionKeys, output.partitionOverwriteMode.getOrElse(PartitionOverwriteModes.Static))),
      formatOptions = (output :: reads).flatMap(d => d.csv.map(d.location -> _.declared.toMap)).toMap,
      inputFormats = reads.flatMap(r => r.format.map(r.location -> _)).toMap
    )

  private def identityOf(d: Dataset): Option[CatalogIdentity] =
    d.catalog.map(c => CatalogIdentity(c.technology, c.catalogName, c.location, c.namespace, c.table))

  private def columnsOf(fields: List[Field]): LogicalSchema =
    LogicalSchema(fields.filter(_.required).map(f => LogicalField(f.name, LogicalType.parse(f.fieldType).getOrElse(LogicalType.OtherType(f.fieldType, f.fieldType)), f.nullable)))
}
