// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.nio.file.{Files, Path}

import scala.collection.mutable.ListBuffer

import com.invaract.contract.{Contract, ContractParser, DataLocationPolicyRef, OrgPolicy, OrgPolicyParseException, OrgPolicyParser}
import com.invaract.verification.notification.{ContractValidationEvent, JobInfo, NotificationEvent, NotificationSink}
import org.scalatest.funsuite.AnyFunSuite

/** Where a job may run (`DataLocationCheck`), what the platform says of where it does (`ExecutionEnvironment`), and the
  * command that asks before the job is submitted (`DataLocationCommand`). */
class DataLocationCheckSpec extends AnyFunSuite {

  private val dir: Path = Files.createTempDirectory("invaract-data-location")

  private def file(name: String, text: String): String = {
    val path = dir.resolve(name)
    Files.write(path, text.getBytes("UTF-8"))
    path.toString
  }

  private def contractText(policy: Option[String]): String =
    s"""id: orders
       |version: "1.0.0"
       |${policy.fold("")(p => s"dataLocationPolicy: $p")}
       |outputs: [ { name: out, location: out/path, schema: { fields: [ { name: id, type: long } ] } } ]
       |""".stripMargin

  private def contract(policy: String): Contract = ContractParser.parse(contractText(Some(policy)))
  private val unrestricted = ContractParser.parse(contractText(None))

  private val policyText =
    """version: "1.0"
      |dataLocationPolicies:
      |  - { id: uk-cloud, version: 1, hostingEnvironments: [CLOUD], jurisdictions: [UK], processingRegions: [europe-west2, uk-south] }
      |  - { id: uk-cloud, version: 2, hostingEnvironments: [CLOUD, ON_PREMISES], jurisdictions: [UK], processingRegions: [europe-west2, uk-south, london-dc1] }
      |""".stripMargin
  private val layers: List[OrgPolicy] = List(OrgPolicyParser.parse(policyText))

  private val london = ExecutionEnvironment("CLOUD", "UK", "europe-west2")
  private val dataCentre = ExecutionEnvironment("ON_PREMISES", "UK", "london-dc1")

  private def decide(policy: String, environment: ExecutionEnvironment, in: List[OrgPolicy] = layers): List[Violation] =
    DataLocationCheck.decide(contract(policy), in, Right(environment))

  private def summary(violations: List[Violation]) = violations.map(v => (v.violationType, v.expected, v.actual, v.rule))

  test("an environment every attribute of which is permitted is allowed, whatever its case") {
    assert(decide("uk-cloud@1", london).isEmpty)
    assert(decide("uk-cloud@1", ExecutionEnvironment("cloud", "uk", "UK-South")).isEmpty)
  }

  test("each attribute is judged on its own, naming what is permitted and what was found") {
    val rule = Some("uk-cloud@1")
    assert(summary(decide("uk-cloud@1", london.copy(hostingEnvironment = "ON_PREMISES"))) ==
      List(("DATA_LOCATION_MISMATCH", Some("CLOUD"), Some("ON_PREMISES"), rule)))
    assert(summary(decide("uk-cloud@1", london.copy(jurisdiction = "US"))) == List(("DATA_LOCATION_MISMATCH", Some("UK"), Some("US"), rule)))
    val region = decide("uk-cloud@1", london.copy(processingRegion = "us-east1"))
    assert(summary(region) == List(("DATA_LOCATION_MISMATCH", Some("europe-west2, uk-south"), Some("us-east1"), rule)))
    assert(region.head.message == "data location policy 'uk-cloud@1' permits processing region europe-west2 or uk-south, but this job runs in 'us-east1'")
    assert(region.head.remediation.startsWith("Run this job where the processing region is europe-west2 or uk-south."))
  }

  test("everything wrong is named at once, in the same order every time") {
    assert(decide("uk-cloud@1", ExecutionEnvironment("ON_PREMISES", "US", "us-east1")).flatMap(_.actual) == List("ON_PREMISES", "US", "us-east1"))
  }

  test("a contract is judged by the version it names: another version permitting more changes nothing for it") {
    assert(decide("uk-cloud@1", dataCentre).map(_.violationType) == List("DATA_LOCATION_MISMATCH", "DATA_LOCATION_MISMATCH"))
    assert(decide("uk-cloud@2", dataCentre).isEmpty)
  }

  test("a policy nobody defined, or defined twice, is refused, and so is an environment that is not known") {
    def why(violations: List[Violation]) = violations match {
      case List(v) => assert(v.violationType == "DATA_LOCATION_UNVERIFIABLE" && v.rule.isDefined); v.message
      case other   => fail(s"expected one violation: $other")
    }
    assert(why(decide("uk-cloud@3", london)) ==
      "whether data location policy 'uk-cloud@3' is met cannot be established: no organizational policy this job is given defines it")
    assert(why(decide("UK-CLOUD@1", london)).contains("defines it"), "ids are exact")
    assert(why(decide("uk-cloud@1", london, Nil)).contains("no organizational policy"))
    assert(why(decide("uk-cloud@1", london, layers ++ layers)).endsWith("the organizational policy defines it more than once"))
    assert(why(DataLocationCheck.decide(contract("uk-cloud@1"), layers, Left("nobody said"))).endsWith("where this job runs is not known: nobody said"))
  }

  test("a contract that names no policy may run anywhere; a policy document that cannot be read is an error for any contract") {
    assert(DataLocationCheck.decide(unrestricted, layers, Left("nobody said")).isEmpty)
    val unreadable = ConfigSource.fromMap(Map("orgPolicy" -> dir.resolve("absent.yaml").toString))
    intercept[OrgPolicyParseException](DataLocationCheck.evaluate(unrestricted, unreadable, Right(london)))
    intercept[OrgPolicyParseException](DataLocationCheck.evaluate(contract("uk-cloud@1"), unreadable, Right(london)))
  }

  private def requiring(more: String) = s"""version: "1.0"
    |policies:
    |  - { id: say-where, type: require_data_location_policy$more }
    |""".stripMargin

  test("an organization that requires every contract to name a policy refuses one that names none, wherever it runs") {
    val requires = OrgPolicyParser.parse(requiring(""))
    DataLocationCheck.decide(unrestricted, List(requires), Right(london)) match {
      case List(v) =>
        assert(v.violationType == "ORG_POLICY_VIOLATION" && v.rule.contains("say-where"))
        assert(v.message.contains("requires contract 'orders' to name a data location policy"))
      case other => fail(s"expected one violation: $other")
    }
    assert(DataLocationCheck.decide(unrestricted, layers :+ requires, Right(london)).size == 1, "in any layer")
    assert(DataLocationCheck.decide(contract("uk-cloud@1"), layers :+ requires, Right(london)).isEmpty, "one is named, and met")
    assert(DataLocationCheck.decide(contract("uk-cloud@1"), layers :+ requires, Right(london.copy(jurisdiction = "US"))).map(_.violationType) ==
      List("DATA_LOCATION_MISMATCH"))
  }

  test("requiring a policy: no refusal in warn mode, for an exempted contract, or from another rule the contract breaks") {
    def refusals(text: String) = DataLocationCheck.decide(unrestricted, List(OrgPolicyParser.parse(text)), Right(london))
    assert(refusals(requiring(", mode: warn")).isEmpty)
    def exempting(id: String) = requiring("") + s"exemptions: [ { contractId: $id, policyIds: [say-where], reason: moving } ]\n"
    assert(refusals(exempting("orders")).isEmpty && refusals(exempting("other")).size == 1)
    assert(refusals(requiring("") + "  - { id: owner, type: require_extension, key: owner }\n").flatMap(_.rule) == List("say-where"),
      "the organizational policy's own check reports the rest")
  }

  test("the command denies a contract that names no policy where one is required") {
    val (status, out, _) = command("--contract", file("unnamed.yaml", contractText(None)), "--org-policy", file("requires.yaml", requiring("")), "--environment", good)
    assert(status == 1)
    assert(out.startsWith("DENY: contract 'orders@1.0.0' - it names no data location policy\n  [ORG_POLICY_VIOLATION] "), out)
  }

  test("enforce: a contract refused for naming no policy is told what the organization asks of it") {
    val violations = DataLocationCheck.decide(unrestricted, List(OrgPolicyParser.parse(requiring(""))), Right(london))
    val e = intercept[ContractViolationException](DataLocationCheck.enforce(unrestricted, violations, None, None, None))
    assert(e.getMessage.startsWith("Contract 'orders@1.0.0' does not meet the organizational policy, "), e.getMessage)
  }

  test("evaluate: the policy may be defined in any layer, and layers that are not valid are refused") {
    val base = file("base.yaml", "version: \"1.0\"\n")
    val overlay = file("overlay.yaml", policyText)
    def evaluate(overlays: String) =
      DataLocationCheck.evaluate(contract("uk-cloud@1"), ConfigSource.fromMap(Map("orgPolicy" -> base, "orgPolicyOverlays" -> overlays)), Right(london))
    assert(evaluate(overlay).isEmpty)
    assert(intercept[OrgPolicyParseException](evaluate(s"$overlay,$overlay")).getMessage.contains("'uk-cloud@1' is defined more than once"))
  }

  test("enforce: a refusal is published as a FAILED validation, then thrown with what is wrong and what to do; no violations, nothing") {
    val published = ListBuffer.empty[NotificationEvent]
    val sink = new NotificationSink { override def publish(event: NotificationEvent): Unit = published += event }
    val restricted = contract("uk-cloud@1")
    DataLocationCheck.enforce(restricted, Nil, Some(sink), None, None)
    assert(published.isEmpty)

    val job = JobInfo(name = Some("nightly"))
    val violations = decide("uk-cloud@1", london.copy(jurisdiction = "US"))
    val e = intercept[ContractViolationException](DataLocationCheck.enforce(restricted, violations, Some(sink), Some("run-1"), Some(job)))
    assert(e.result.violations == violations && e.result.status == "FAILED" && e.result.contract == "orders@1.0.0")
    assert(e.getMessage.startsWith("Contract 'orders@1.0.0' may not be run here: its data location policy refuses this job.\n"))
    assert(e.getMessage.contains("the job was refused for where it may run"))
    assert(e.getMessage.contains("[DATA_LOCATION_MISMATCH] data location policy 'uk-cloud@1' permits jurisdiction UK"))
    published.toList match {
      case List(v: ContractValidationEvent) =>
        assert(v.status == "FAILED" && v.runId.contains("run-1") && v.job.contains(job) && v.violations == violations)
      case other => fail(s"expected one validation event: $other")
    }
  }

  private def environment(text: String) = ExecutionEnvironment.load(file("environment.properties", text))

  test("an environment file: each key once, trimmed") {
    assert(environment("hostingEnvironment = CLOUD \njurisdiction=UK\nprocessingRegion=europe-west2\n") == Right(london))
  }

  test("an environment file that leaves something out, says something else or cannot be read describes nothing") {
    def why(text: String) = environment(text).left.toOption.getOrElse(fail("read as an environment"))
    assert(why("hostingEnvironment=CLOUD\njurisdiction=\n").endsWith("gives no jurisdiction, processingRegion"))
    assert(why("").endsWith("gives no hostingEnvironment, jurisdiction, processingRegion"))
    assert(why("hostingEnvironment=CLOUD\njurisdiction=UK\nprocessingRegion=r\nregion=r\ncloud=c\n")
      .endsWith("has unknown key(s) cloud, region (known: hostingEnvironment, jurisdiction, processingRegion)"))
    assert(ExecutionEnvironment.load(dir.resolve("absent.properties").toString).left.exists(_.contains("could not be read")))
    assert(why("jurisdiction=\\u00zz").contains("could not be read"), "a malformed escape")
  }

  // -- the command ------------------------------------------------------------------------------------------------

  private val contractFile = file("contract.yaml", contractText(Some("uk-cloud@1")))
  private val policyFile = file("org.yaml", policyText)
  private val good = file("good.properties", "hostingEnvironment=CLOUD\njurisdiction=UK\nprocessingRegion=uk-south\n")
  private val bad = file("bad.properties", "hostingEnvironment=CLOUD\njurisdiction=US\nprocessingRegion=us-east1\n")

  private def command(args: String*): (Int, String, String) = {
    val (out, err) = (new StringBuilder, new StringBuilder)
    val status = DataLocationCommand.run(args.toList, out.append(_), err.append(_))
    (status, out.toString, err.toString)
  }
  private def check(env: String, more: String*) =
    command(List("--contract", contractFile, "--org-policy", policyFile, "--environment", env) ++ more: _*)

  test("the command answers ALLOW with 0 and DENY with 1, as text") {
    assert(check(good) == ((0, "ALLOW: contract 'orders@1.0.0' - data location policy 'uk-cloud@1'", "")))
    val (status, out, err) = check(bad)
    assert(status == 1 && err.isEmpty)
    val lines = out.split('\n')
    assert(lines.head == "DENY: contract 'orders@1.0.0' - data location policy 'uk-cloud@1'")
    assert(lines.count(_.startsWith("  [DATA_LOCATION_MISMATCH] ")) == 2 && lines.count(_.startsWith("    Run this job where")) == 2)
  }

  test("the command's JSON: the decision, what it was about, and each violation") {
    assert(check(good, "--json") == ((0,
      """{"decision":"ALLOW","contract":"orders@1.0.0","policy":"uk-cloud@1","environment":{"hostingEnvironment":"CLOUD","jurisdiction":"UK","processingRegion":"uk-south"},"violations":[]}""", "")))
    val (status, out, _) = check(bad, "--json")
    assert(status == 1)
    assert(out.contains("\"decision\":\"DENY\"") && out.contains("\"type\":\"DATA_LOCATION_MISMATCH\"") && out.contains("\"expected\":\"UK\",\"actual\":\"US\""))
    val (unknown, noEnvironment, _) = check(dir.resolve("absent").toString, "--json")
    assert(unknown == 1 && noEnvironment.contains("DATA_LOCATION_UNVERIFIABLE") && !noEnvironment.contains("\"environment\""))
  }

  test("the command: overlays are read, and a contract that names no policy is allowed and said to be") {
    val base = file("plain.yaml", "version: \"1.0\"\n")
    assert(command("--contract", contractFile, "--org-policy", s"$base,$policyFile", "--environment", good)._1 == 0)
    assert(command("--contract", contractFile, "--org-policy", base, "--environment", good)._1 == 1)
    val open = file("open.yaml", contractText(None))
    assert(command("--contract", open, "--org-policy", base, "--environment", bad) ==
      ((0, "ALLOW: contract 'orders@1.0.0' - it names no data location policy, so it may run anywhere", "")))
  }

  test("the command judges nothing, with 2, on wrong arguments or a file it cannot read") {
    def refused(args: String*): String = command(args: _*) match {
      case (2, "", err) => err
      case other        => fail(s"expected status 2 and nothing on stdout: $other")
    }
    assert(refused().startsWith("missing --contract, --environment, --org-policy\nusage: "))
    assert(refused("--contract", contractFile, "--org-policy", policyFile).startsWith("missing --environment\n"))
    assert(refused("--contract").startsWith("--contract needs a file"))
    assert(refused("--contract", "--json").startsWith("--contract needs a file"))
    assert(refused("--region", "x").startsWith("unknown argument '--region'"))
    assert(refused("--contract", dir.resolve("absent.yaml").toString, "--org-policy", policyFile, "--environment", good).startsWith("Nothing was judged: "))
    assert(refused("--contract", contractFile, "--org-policy", contractFile + "x", "--environment", good).startsWith("Nothing was judged: "))
  }

  test("a reference prints as it is written") {
    assert(DataLocationPolicyRef("uk", 2).toString == "uk@2")
  }
}
