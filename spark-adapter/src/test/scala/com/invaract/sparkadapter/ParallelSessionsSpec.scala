// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.invaract.verification.ContractViolationException
import org.apache.spark.TestListenerBus
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.concurrent.{CyclicBarrier, Executors, TimeUnit}
import scala.collection.JavaConverters._
import scala.util.Try

/** One application serving many people at once, as a Spark Thrift server or a notebook server does: a session each, a contract each,
  * all writing at the same time, and a good part of the writes refused. No session's contract may decide another's write, and no
  * event may name another session's contract or write. */
class ParallelSessionsSpec extends AnyFunSuite with BeforeAndAfterAll {
  import ParallelSessionsSpec._

  private lazy val dir = Files.createTempDirectory("invaract-parallel")
  private lazy val spark = SparkSession.builder().master("local[4]").appName("ParallelSessionsSpec")
    .config("spark.sql.extensions", classOf[InvaractSparkSessionExtension].getName)
    .config("spark.sql.warehouse.dir", dir.resolve("warehouse").toString)
    .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
    .config("spark.invaract.dryRun", "true") // the session that only makes the inputs
    .getOrCreate()
  private val json = new ObjectMapper()

  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("OFF")
    for (name <- List("orders", "payroll")) spark.range(1, 101).selectExpr("id", "id * 2 AS amount").write.parquet(at("in", name))
  }
  override def afterAll(): Unit = spark.stop()

  private def at(names: String*): String = names.foldLeft(dir)(_ resolve _).toString.replace('\\', '/')

  /** One person: their session, their contract, and where their events go. */
  private final class Person(val n: Int) {
    val id = s"person_$n"
    val files: String = at("out", id)
    val table = s"table_$n"
    val eventsFile: Path = dir.resolve(s"$id.jsonl")
    private val columns = s"schema: { fields: [ { name: id, type: long }, { name: mine_$n, type: long } ] }"
    private val contract = Files.write(dir.resolve(s"$id.yaml"),
      s"""id: $id
         |version: "1.0.0"
         |inputs:
         |  - { name: orders, location: "${at("in", "orders")}" }
         |outputs:
         |  - { name: files, location: "$files", $columns }
         |  - { name: table, location: "default/$table", $columns }
         |""".stripMargin.getBytes(UTF_8))
    private val sink = Files.write(dir.resolve(s"$id.properties"), s"""sink.enabled=true
         |sink.class=com.invaract.verification.notification.FileNotificationSink
         |sink.property.path=${eventsFile.toString.replace('\\', '/')}
         |""".stripMargin.getBytes(UTF_8))
    val session: SparkSession = spark.newSession()
    Map("dryRun" -> "false", "contract" -> contract.toString, "notifyConfig" -> sink.toString).foreach { case (k, v) => session.conf.set(s"spark.invaract.$k", v) }

    /** The person's rows in round `round`: how many tells the round. */
    private def rows(input: String, round: Int): DataFrame =
      session.read.parquet(at("in", input)).where(s"id <= ${round + 1}").selectExpr("id", s"amount + $n AS mine_$n")

    /** What this person does in round `round`: everyone is at another one of them at any one time. */
    def turn(round: Int): (String, Option[String]) = Turns((n + round) % Turns.size)

    /** One write, and the violation it is refused for if it has to be. */
    def write(round: Int): Unit = {
      val (what, refusal) = turn(round)
      val outcome = Try(what match {
        case "files"             => rows("orders", round).write.mode("overwrite").parquet(files)
        case "table"             => rows("orders", round).write.mode("overwrite").saveAsTable(table)
        case "another's column"  => rows("orders", round).withColumnRenamed(s"mine_$n", s"mine_${n + 1}").write.mode("overwrite").parquet(files)
        case "another's files"   => rows("orders", round).write.mode("overwrite").parquet(at("out", s"person_${n + 1}"))
        case "undeclared input"  => rows("payroll", round).write.mode("overwrite").parquet(files)
      })
      val found = outcome.failed.toOption.map {
        case e: ContractViolationException => e.result.contract -> e.result.violations.map(_.violationType).toSet
        case other                         => throw new AssertionError(s"$id, round $round, $what", other)
      }
      assert(found.map(_._1).forall(_ == s"$id@1.0.0"), s"$id was refused by the contract of ${found.map(_._1)}")
      assert(refusal.forall(found.toList.flatMap(_._2).contains) && refusal.isDefined == found.isDefined, s"$id, round $round, $what: $found")
    }

    def events(kind: String): List[JsonNode] =
      Files.readAllLines(eventsFile).asScala.toList.map(json.readTree).filter(_.path("eventType").asText == kind)
  }

  test(s"$People sessions with a contract each, writing at once: every write is let through or refused as its own contract says") {
    val people = (0 until People).map(new Person(_))
    val pool = Executors.newFixedThreadPool(People)
    val together = new CyclicBarrier(People)
    try {
      val done = people.map(p => pool.submit(new Runnable {
        override def run(): Unit = { together.await(); (0 until Writes).foreach(p.write) }
      }))
      val failures = done.flatMap(d => Try(d.get(10, TimeUnit.MINUTES)).failed.toOption)
      assert(failures.isEmpty, failures.map(_.getCause).mkString("\n"))
    } finally pool.shutdownNow()
    TestListenerBus.drain(spark.sparkContext)

    for (p <- people) withClue(p.id + ": ") {
      val rounds = (0 until Writes).filter(p.turn(_)._2.isEmpty) // those let through
      val checks = p.events("CONTRACT_VALIDATION")
      val written = p.events("WRITE")
      assert((checks ++ written).map(_.path("contract").asText).distinct == List(s"${p.id}@1.0.0"))
      assert(written.size == rounds.size, "one WRITE event for each write that was let through")
      assert(checks.filter(_.path("status").asText == "FAILED").map(_.path("writeKey").asText).distinct.size == Writes - rounds.size)
      assert(checks.filter(_.path("status").asText == "PASSED").map(_.path("writeKey").asText).distinct.size == rounds.size)
      // each says where its round wrote, and the round's number of rows
      assert(written.map(_.path("location").asText.split('/').last) == rounds.map(r => if (p.turn(r)._1 == "files") p.id else p.table))
      assert(written.map(_.path("rowCount").asLong) == rounds.map(_ + 1L))
      // what is there is what they wrote last, not what a refused write or another person would have
      for ((what, there) <- List("files" -> p.session.read.parquet(p.files), "table" -> p.session.table(p.table))) {
        val last = rounds.filter(p.turn(_)._1 == what).last
        assert(there.columns.toList == List("id", s"mine_${p.n}") && there.count() == last + 1, what)
      }
    }
  }
}

object ParallelSessionsSpec {
  private val People = 32
  private val Writes = 10

  /** What a person does, and what a write of theirs has to be refused for. */
  private val Turns: Vector[(String, Option[String])] = Vector(
    "files" -> None,
    "another's column" -> Some("UNDECLARED_OUTPUT_COLUMN"),
    "table" -> None,
    "another's files" -> Some("OUTPUT_LOCATION_MISMATCH"),
    "undeclared input" -> Some("UNDECLARED_INPUT"))
}
