package com.invaract.sparkadapter

import org.scalatest.funsuite.AnyFunSuite
import sbt.testing.{SuiteSelector, TaskDef}

class OrderedSuitesSpec extends AnyFunSuite {

  private def ran(framework: OrderedSuites, suites: String*): Seq[String] = {
    val runner = framework.runner(Array.empty, Array.empty, getClass.getClassLoader)
    val defs = suites.map(s => new TaskDef(s"com.invaract.sparkadapter.$s", framework.fingerprints().head, false, Array(new SuiteSelector)))
    try runner.tasks(defs.toArray).map(_.taskDef().fullyQualifiedName().split('.').last).toSeq
    finally runner.done()
  }

  private val slow = Map("ContractEnforcementRuleSpec" -> 120, "HiveConnectorSpec" -> 51)

  test("the slow suites run last, the slowest of all at the end, and the rest by name") {
    assert(
      ran(new OrderedSuites(Set.empty, slow), "ContractEnforcementRuleSpec", "WriteKeysSpec", "HiveConnectorSpec", "DeepPlansSpec")
        == Seq("DeepPlansSpec", "WriteKeysSpec", "HiveConnectorSpec", "ContractEnforcementRuleSpec")
    )
  }

  test("the suites named after a mutated file run before every other, however slow") {
    assert(
      ran(
        new OrderedSuites(Set("ContractEnforcementRule"), slow),
        "DeepPlansSpec", "ContractEnforcementRuleSpec", "HiveConnectorSpec", "ContractEnforcementRuleOrgPolicySpec"
      ) == Seq("ContractEnforcementRuleOrgPolicySpec", "ContractEnforcementRuleSpec", "DeepPlansSpec", "HiveConnectorSpec")
    )
  }
}
