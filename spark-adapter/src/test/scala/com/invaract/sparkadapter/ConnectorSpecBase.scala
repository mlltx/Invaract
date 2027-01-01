// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.VerificationOptions
import com.invaract.contract.{Contract, ContractParser}
import com.invaract.verification.notification.NotificationSink

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Shared scaffolding for every `*ConnectorSpec` in this module — the
  * `injectCheckRule` wiring that lets `ContractEnforcementRule.verifyOrThrow`
  * observe a suite's real Spark session, plus the `activeContract`/
  * `withContract` convention every connector spec uses to scope a contract
  * to one test. Extracted after the sixth connector (ClickHouse) copied the
  * same ~15 lines of this a sixth time — see docs/ADDING_A_SPARK_CONNECTOR.md.
  *
  * Session construction itself (extensions, catalog config, embedded
  * metastores, external test servers) stays in each spec's own `beforeAll`
  * — that part is genuinely connector-specific, not boilerplate to share.
  * A spec builds its session with `.withExtensions(injectContractCheck)` in
  * place of hand-writing the closure, and calls `super.afterAll()` first if
  * it needs its own additional teardown (e.g. stopping a test server).
  */
object ConnectorSpecBase {
  /** The default of every connector spec: these are about what a connector's plans show, with contracts that declare only
    * what each case is about, so the checks that are strict by default are off unless a test asks for them. */
  val lenient: VerificationOptions =
    VerificationOptions(rejectUndeclaredInputs = false, rejectUndeclaredFields = false, requireProvenConstraints = false)
}

trait ConnectorSpecBase extends AnyFunSuite with BeforeAndAfterAll {
  protected var spark: SparkSession = _

  @volatile protected var activeContract: Option[Contract] = None
  @volatile protected var activeOptions: VerificationOptions = ConnectorSpecBase.lenient
  // None by default (every existing *ConnectorSpec's behavior is
  // unaffected) - a spec that wants to observe real ContractValidationEvent
  // JSON (not just PASS/FAIL) sets this via withSink, and injectContractCheck
  // passes it straight through to the same sink-aware verifyOrThrow overload
  // ContractEnforcementRule.forContract(contract, options, sink) itself uses.
  @volatile protected var activeSink: Option[NotificationSink] = None
  protected val capturedPlans: scala.collection.mutable.ListBuffer[LogicalPlan] =
    scala.collection.mutable.ListBuffer.empty[LogicalPlan]

  protected def injectContractCheck(ext: SparkSessionExtensions): Unit =
    ContractEnforcementRule.install(ext, session => (plan: LogicalPlan) => {
      capturedPlans += plan
      activeContract.foreach(c =>
        ContractEnforcementRule.verifyOrThrow(c, plan, activeOptions, activeSink, Some(session.sparkContext.applicationId))
      )
    })

  override def afterAll(): Unit = {
    spark.stop()
    capturedPlans.clear() // the runner holds every suite until the last has run: a plan kept here keeps its session's data too
  }

  protected def parseContract(yaml: String) = ContractParser.parse(yaml)

  protected def withContract[T](yaml: String, options: VerificationOptions = ConnectorSpecBase.lenient)(body: => T): T = {
    activeContract = Some(parseContract(yaml))
    activeOptions = options
    try body
    finally activeContract = None
  }

  /** Scopes a `NotificationSink` to `body`, the same convention `withContract`
    * already uses - for a test that wants to inspect the real
    * `ContractValidationEvent`/`WriteEvent` JSON a sink receives, not just
    * whether a write passed or failed.
    */
  protected def withSink[T](sink: NotificationSink)(body: => T): T = {
    activeSink = Some(sink)
    try body
    finally activeSink = None
  }

  /** Whether `refusal` is Spark's own, for a statement the table's source does not have (Spark 3 and Spark 4 word it differently). */
  protected def unsupportedBySpark(refusal: Exception, statement: String): Boolean =
    refusal.getMessage.contains(s"$statement is not supported") || refusal.getMessage.contains(s"does not support $statement")

  protected def df() = spark.createDataFrame(Seq((1L, 10L), (2L, 20L))).toDF("id", "value")
}
