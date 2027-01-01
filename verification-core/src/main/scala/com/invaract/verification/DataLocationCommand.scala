// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import scala.annotation.tailrec
import scala.util.control.NonFatal

import com.invaract.contract.ContractParser
import com.invaract.verification.notification.JsonText

/** Whether a job may run in an environment, answered before it is submitted: `DataLocationCheck`'s decision for a contract,
  * an organizational policy and an environment file, without starting Spark or needing a cluster.
  *
  * {{{
  * java -cp "<an Invaract jar>:<Scala's library, such as the jars in Spark's own folder>" com.invaract.verification.DataLocationCommand \
  *   --contract contract.yaml --org-policy org.yaml[,overlay.yaml] --environment environment.properties [--json]
  * }}}
  *
  * Exit status: 0 the job may run there, 1 it may not (or that could not be established, which is a refusal), 2 nothing was
  * judged - wrong arguments, or a contract or policy file that cannot be read. It is the earlier answer, not the
  * deciding one: the job is checked again where it actually runs.
  */
object DataLocationCommand {

  final case class Arguments(contract: String, orgPolicies: List[String], environment: String, json: Boolean)

  val Usage: String =
    """usage: DataLocationCommand --contract FILE --org-policy FILE[,FILE...] --environment FILE [--json]
      |  --contract     the contract, with the 'dataLocationPolicy' it names
      |  --org-policy   the organizational policy defining it, then any overlays, comma-separated
      |  --environment  the .properties file describing where the job would run:
      |                 hostingEnvironment, jurisdiction and processingRegion
      |  --json         print the decision as JSON
      |exit status: 0 allowed, 1 denied, 2 nothing was judged (wrong arguments, or a file that cannot be read)""".stripMargin

  def parse(args: List[String]): Either[String, Arguments] = {
    val valued = Set("--contract", "--org-policy", "--environment")
    @tailrec def go(rest: List[String], given: Map[String, String], json: Boolean): Either[String, Arguments] = rest match {
      case Nil =>
        (given.get("--contract"), given.get("--org-policy"), given.get("--environment")) match {
          case (Some(c), Some(p), Some(e)) => Right(Arguments(c, VerificationSetup.splitCommaSeparated(p), e, json))
          case _ => Left(s"missing ${valued.diff(given.keySet).toList.sorted.mkString(", ")}")
        }
      case "--json" :: tail                                                     => go(tail, given, json = true)
      case name :: value :: tail if valued(name) && !value.startsWith("--")     => go(tail, given + (name -> value), json)
      case name :: _ if valued(name)                                            => Left(s"$name needs a file")
      case other :: _                                                           => Left(s"unknown argument '$other'")
    }
    go(args, Map.empty, json = false)
  }

  /** Runs the command: its exit status, with what it says given to `out`, or to `err` when nothing was judged. */
  def run(args: List[String], out: String => Unit, err: String => Unit): Int = parse(args) match {
    case Left(problem) =>
      err(s"$problem\n$Usage")
      2
    case Right(a) =>
      try {
        val contract = ContractParser.parseFile(a.contract)
        val config = ConfigSource.fromMap(
          Map(InvaractConf.OrgPolicy -> a.orgPolicies.headOption.getOrElse(""), InvaractConf.OrgPolicyOverlays -> a.orgPolicies.drop(1).mkString(","))
            .filter(_._2.nonEmpty)
        )
        val environment = ExecutionEnvironment.load(a.environment)
        val violations = DataLocationCheck.evaluate(contract, config, environment)
        val named = s"${contract.id}@${contract.version}"
        val policy = contract.dataLocationPolicy.map(_.toString)
        val decision = if (violations.isEmpty) "ALLOW" else "DENY"
        out(
          if (a.json) JsonText.published(asJson(decision, named, policy, environment.toOption, violations))
          else {
            val unnamed = "it names no data location policy" + (if (violations.isEmpty) ", so it may run anywhere" else "")
            val why = policy.fold(unnamed)(p => s"data location policy '$p'")
            (s"$decision: contract '$named' - $why" :: violations.flatMap(v => List(s"  [${v.violationType}] ${v.message}", s"    ${v.remediation}"))).mkString("\n")
          }
        )
        if (violations.isEmpty) 0 else 1
      } catch {
        case NonFatal(e) =>
          err(s"Nothing was judged: ${e.getMessage}")
          2
      }
  }

  private def asJson(
      decision: String, contract: String, policy: Option[String], environment: Option[ExecutionEnvironment], violations: List[Violation]
  ): Any =
    JsonText.obj(
      "decision" -> decision,
      "contract" -> contract,
      "policy" -> policy,
      "environment" -> environment.map(e =>
        JsonText.obj("hostingEnvironment" -> e.hostingEnvironment, "jurisdiction" -> e.jurisdiction, "processingRegion" -> e.processingRegion)),
      "violations" -> violations.map(v =>
        JsonText.obj("type" -> v.violationType, "message" -> v.message, "remediation" -> v.remediation, "expected" -> v.expected, "actual" -> v.actual))
    )

  def main(args: Array[String]): Unit = sys.exit(run(args.toList, println(_), System.err.println(_)))
}
