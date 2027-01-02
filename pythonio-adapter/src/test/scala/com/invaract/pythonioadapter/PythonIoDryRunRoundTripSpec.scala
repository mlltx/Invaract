// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.pythonioadapter

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import com.invaract.contract.{Contract, ContractParser}
import org.scalatest.funsuite.AnyFunSuite
import org.yaml.snakeyaml.Yaml

/** A job dry-run, its summary's contract saved as it was published, and the same job run with that contract: what a dry run hands over
  * lets its own job through, the next day too. */
class PythonIoDryRunRoundTripSpec extends AnyFunSuite {

  private def column(name: String, nulls: Int, nullable: Boolean = true) = s"""{"name": "$name", "type": "int64", "nullable": $nullable, "nulls": $nulls}"""
  private def at(location: String) = if (location.isEmpty) "" else s""""location": "$location", """
  private def read(name: String, location: String, nulls: Int = 0, more: String = "") =
    s"""{"op": "read", "name": "$name", ${at(location)}"format": "parquet", "schema": [${column("id", nulls)}$more]}"""
  private def write(name: String, location: String, nulls: Int = 0, mode: String = "overwrite") = List(
    s"""{"op": "write", "name": "$name", ${at(location)}"format": "parquet", "saveMode": "$mode", "schema": [{"name": "id", "type": "int64", "nullable": true}]}""",
    s"""{"op": "written", "name": "$name", "nulls": {"id": $nulls}}""")

  private def field(event: String, name: String): Option[AnyRef] = Option(new Yaml().load[java.util.Map[String, AnyRef]](event).get(name))

  private def dryRun(requests: Seq[String], settings: Map[String, String] = Map.empty): (List[String], String) = {
    val events = PythonIoDryRunEvents.of(settings, requests: _*)
    (events.filter(field(_, "eventType").contains("CONTRACT_INFERENCE")), events.find(field(_, "eventType").contains("DRY_RUN_SUMMARY")).get)
  }

  private def enforce(yaml: String, requests: Seq[String]): List[Map[String, Any]] = {
    val contract = Files.write(Files.createTempFile("round-trip", ".yaml"), yaml.getBytes(UTF_8)).toString.replace("\\", "/")
    val run = new Run
    (s"""{"op": "open", "settings": {"contract": "$contract"}, "job": {"name": "dry.main", "runId": "run-2"}}""" +: requests :+ """{"op": "finish", "completed": true}""").map(run.answer).toList
  }

  private def roundTrip(first: Seq[String], next: Seq[String]): Contract = {
    val (drafts, summary) = dryRun(first)
    assert(drafts.forall(field(_, "selfCheck").contains("PASSED")), drafts.mkString("\n"))
    val yaml = field(summary, "mergedContractYaml").getOrElse(fail(summary)).toString
    val replies = enforce(yaml, next)
    assert(replies.forall(_("ok") == true), replies.mkString("\n") + "\n" + yaml)
    ContractParser.parse(yaml)
  }

  test("the datasets keep the names the job reads and writes them by, wherever they are") {
    val job = read("orders", "data/2024 export/x.parquet") +: write("report", "out/final")
    val contract = roundTrip(job, read("orders", "") +: write("report", ""))
    assert(contract.inputs.map(_.name) == List("orders") && contract.outputs.map(o => o.name -> o.derivedFrom) == List("report" -> Some(List("orders"))))
  }

  test("the next day: another folder, a value empty that was not, and an input read after the last write") {
    def day(d: String, nulls: Int) = (read("orders", s"landing/$d", nulls) +: write("report", s"out/dt=$d", nulls)) :+ read("totals", "ref/totals")
    val contract = roundTrip(day("2026-12-31", 0), day("2027-01-01", 3))
    assert(contract.inputs.map(i => i.name -> i.location) == List("orders" -> "landing/{yyyy-MM-dd}", "totals" -> "ref/totals"))
    assert((contract.inputs ++ contract.outputs).forall(_.schema.fields.forall(_.nullable)))
  }

  test("upstream may drop a column the output has none of: the job's code cannot be seen, and one that uses it fails by itself") {
    val job = read("orders", "in/orders", more = "," + column("unused", 0)) +: write("report", "out/r")
    val contract = roundTrip(job, read("orders", "in/orders", more = "," + column("new", 0)) +: write("report", "out/r"))
    assert(contract.inputs.head.schema.fields.map(f => f.name -> f.required) == List("id" -> true, "unused" -> false))
    val replies = enforce(ContractParser.write(contract), List(read("orders", "in/orders").replace("\"id\"", "\"unused\"")))
    assert(replies.exists(_.toString.contains("required field 'id' is absent")), replies)
  }

  test("a column empty that day is not declared, as nobody can tell its type, and the day it has values passes") {
    def write(t: String) = List(s"""{"op": "write", "name": "report", "location": "out/r", "format": "parquet", "saveMode": "overwrite", "schema": [
      {"name": "id", "type": "int64", "nullable": true}, {"name": "note", "type": "$t", "nullable": true}]}""".replace("\n", ""), """{"op": "written", "name": "report", "nulls": {"id": 0, "note": 0}}""")
    val (_, summary) = dryRun(read("orders", "in/o", more = """, {"name": "code", "type": "null", "nullable": true, "nulls": 2}""") +: write("null"))
    val notes = field(summary, "mergeNotes").get.toString
    assert(notes == "[input 'in/o' does not declare 'code': with no value in a run, its type is not known, output 'out/r' does not declare 'note': with no value in a run, its type is not known]")
    val contract = roundTrip(read("orders", "in/o") +: write("null"), read("orders", "in/o") +: write("string"))
    assert(contract.outputs.head.schema.fields.map(_.name) == List("id"))
  }

  test("what a dry run has only from the values in text files is said, once an input; a file that states its types says nothing") {
    def notes(format: String) = field(dryRun(List("in/2026-12-30", "in/2026-12-31").map(l => read("orders", l).replace("parquet", format)) ++ write("report", "out/r"))._2, "mergeNotes").get.toString
    List("csv", "json").foreach(f => assert(notes(f) == s"[known only from the data of one run: the types of the columns of input 'in/{yyyy-MM-dd}', which are worked out from its $f files]"))
    assert(notes("parquet") == "[]")
  }

  test("a column Arrow itself says is never empty is drafted so") {
    val (_, summary) = dryRun(read("orders", "in/o", more = ", " + column("key", 0, nullable = false)) +: write("report", "out/r"))
    assert(ContractParser.parse(field(summary, "mergedContractYaml").get.toString).inputs.head.schema.fields.map(f => f.name -> f.nullable) == List("id" -> true, "key" -> false))
  }

  test("a location that changes every run is one the package asks the job for") {
    val (_, summary) = dryRun(read("orders", "landing/2026-12-31") +: write("report", "out/r"))
    val opened = enforce(field(summary, "mergedContractYaml").get.toString, Nil).head("contract").asInstanceOf[Map[String, Any]]
    def varies(side: String) = opened(side).asInstanceOf[List[Map[String, Any]]].map(_.get("locationVaries"))
    assert(varies("inputs") == List(Some(true)) && varies("outputs") == List(None))
  }

  test("one name for two places, or two names for one, fails the self-check: no contract can say it") {
    def failed(requests: Seq[String]) = {
      val last = dryRun(requests)._1.last
      assert(field(last, "selfCheck").contains("FAILED"), last)
      last
    }
    assert(failed(read("orders", "in/us") +: read("orders", "in/de") +: write("report", "out/r")).contains("the job calls 'in/us' and 'in/de' by the one name 'orders'"))
    assert(failed(read("orders", "in/us") +: read("sales", "in/us") +: write("report", "out/r")).contains("the job calls 'in/us' by the names 'orders' and 'sales'"))
    assert(failed(write("report", "out/a") ++ write("report", "out/b")).contains("the job calls 'out/a' and 'out/b' by the one name 'report'"))
    // two days of one place are one place
    assert(dryRun(read("orders", "in/2026-12-30") +: read("orders", "in/2026-12-31") +: write("report", "out/r"))._1.forall(field(_, "selfCheck").contains("PASSED")))
  }

  test("the self-check is made under the job's own settings: one this adapter cannot do is refused as it will be") {
    val (drafts, _) = dryRun(read("orders", "in/o") +: write("report", "out/r"), Map("roleConsistency" -> "true"))
    assert(drafts.forall(d => field(d, "selfCheck").contains("FAILED") && d.contains("UNSUPPORTED_CONTRACT_FEATURE")), drafts.mkString("\n"))
  }

  test("a job that only reads has no contract to draft") {
    val (drafts, summary) = dryRun(Seq(read("orders", "in/o")))
    assert(drafts.isEmpty && field(summary, "mergeStatus").contains("NO_DRAFTS"))
  }
}
