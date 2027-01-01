// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import com.invaract.contract.DataLocationPolicyRef
import com.invaract.verification.{Capability, Support}

import scala.concurrent.duration.FiniteDuration

/** Checks that an adapter which does not judge where a job runs refuses a contract that says where it may, instead of
  * running the job with that requirement unchecked. An adapter that does judge it shows so in its own tests
  * (`Scenarios.attested`), because what decides it is the platform a job runs on, which no scenario describes.
  */
private[testkit] object DataLocationConformance {

  /** The kit's conforming job, whose contract also names a data location policy: nothing else can be what refuses it. */
  val restricted: Scenario = {
    val conforming = Scenarios.all.find(_.id == "conforming-write").getOrElse(throw new IllegalStateException("the kit has no conforming-write scenario"))
    conforming.copy(
      focus = Set(Capability.PolicyDataLocation),
      contract = conforming.contract.copy(dataLocationPolicy = Some(DataLocationPolicyRef("somewhere", 1)))
    )
  }

  /** `Skipped` for an adapter that judges where a job runs, or that cannot run the job at all (a new one, which declares
    * even reading unsupported); otherwise whether it refused the contract. `limit` is `AdapterConformanceSpec.scenarioTimeLimit`. */
  def verdict(adapter: ConformanceAdapter, limit: Option[FiniteDuration]): ScenarioVerdict = {
    val capabilities = adapter.capabilities
    val support = capabilities.supportOf(Capability.PolicyDataLocation)
    if (support != Support.Unsupported)
      ScenarioVerdict.Skipped(s"it declares ${Capability.PolicyDataLocation.id} ${support.id}, which its own tests demonstrate (AttestedClaimsSpec)")
    else
      limit match {
        case Some(most) => Conformance.evaluateWithin(adapter, capabilities, restricted, most)
        case None       => Conformance.evaluateOne(adapter, capabilities, restricted)
      }
  }
}
