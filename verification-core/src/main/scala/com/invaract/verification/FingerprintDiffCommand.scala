// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import scala.collection.JavaConverters._
import scala.util.Try

import com.invaract.fingerprint.{ChangeReport, FingerprintDiff, Severity, TransformationFingerprint, TransformationFingerprinter}
import com.invaract.verification.notification.NotificationJson
import org.yaml.snakeyaml.{LoaderOptions, Yaml}
import org.yaml.snakeyaml.constructor.SafeConstructor

/** `dev/fingerprint-diff`: what changed between two runs of a job, from what they published
  * (docs/FINGERPRINT_CHANGE_REPORTS.md). Each side is a file of events, one JSON object a line, as the file sink writes
  * them, or one JSON event, or one event's `fingerprints` object on its own; the run compared is the last event in the
  * file that carries a fingerprint (and contains `--select`'s text, when given).
  *
  * {{{
  * fingerprint-diff [--select TEXT] [--json] [--fail-on LEVEL] [--title NAME] BEFORE AFTER
  * }}}
  *
  * Exit status: 0 when the report is below `--fail-on` (or no `--fail-on`: without it the command only reports), 1 when it reaches it - for a CI step - and 2
  * when the input cannot be read. `--fail-on` takes `any`, `value`, `rows`, `function`, `dependencies`,
  * `configuration`, `datasets` or `rewrite`: each fails on its own kind of change and every more serious one.
  */
object FingerprintDiffCommand {

  /** `--fail-on`'s names, each the least serious kind of change it fails on. */
  val FailOn: Map[String, Severity] = Map(
    "any" -> Severity.Rewritten, "rewrite" -> Severity.Rewritten, "datasets" -> Severity.DatasetsChanged,
    "configuration" -> Severity.ConfigurationChanged, "dependencies" -> Severity.DependenciesChanged,
    "function" -> Severity.FunctionEdited, "rows" -> Severity.RowsChanged, "value" -> Severity.ValueChanged
  )

  /** @param title the report's name; without `--title`, the contract the AFTER run was checked against, else `--select`'s
    *   text, else "the job" */
  final case class Arguments(before: String, after: String, select: Option[String], json: Boolean, failOn: Option[Severity], title: Option[String])

  val Usage: String =
    "usage: fingerprint-diff [--select TEXT] [--json] [--fail-on any|value|rows|function|dependencies|configuration|datasets|rewrite] " +
      "[--title NAME] BEFORE AFTER\n" +
      "  BEFORE, AFTER: a file of events (one JSON object a line, as the file sink writes them), one event, or one fingerprint\n" +
      "  --select TEXT: compare the last event one of whose fields (its contract, its job, where it wrote) contains TEXT\n" +
      "  --json: print the report as JSON\n" +
      "  --title NAME: name the report (by default, the contract the AFTER run was checked against)\n" +
      "  --fail-on LEVEL: exit with status 1 when the report holds a change of that kind or a more serious one\n" +
      "exit status: 0 the report (below --fail-on, if given), 1 a change at --fail-on or above, 2 a file that cannot be read"

  def parse(args: List[String]): Either[String, Arguments] = {
    @annotation.tailrec
    def go(rest: List[String], files: List[String], a: Arguments): Either[String, Arguments] =
      rest match {
        case "--select" :: text :: tail => go(tail, files, a.copy(select = Some(text)))
        case "--json" :: tail           => go(tail, files, a.copy(json = true))
        case "--title" :: name :: tail  => go(tail, files, a.copy(title = Some(name)))
        case "--fail-on" :: level :: tail =>
          FailOn.get(level.toLowerCase) match {
            case Some(s) => go(tail, files, a.copy(failOn = Some(s)))
            case None    => Left(s"--fail-on: unknown level '$level' (one of ${FailOn.keys.toList.sorted.mkString(", ")})")
          }
        case flag :: _ if flag.startsWith("--") => Left(s"unknown option $flag")
        case file :: tail                       => go(tail, files :+ file, a)
        case Nil => files match {
          case List(b, af) => Right(a.copy(before = b, after = af))
          case _           => Left(s"expected two files, BEFORE and AFTER; got ${files.size}")
        }
      }
    go(args, Nil, Arguments("", "", None, json = false, None, None))
  }

  private val yaml: Yaml = {
    val options = new LoaderOptions
    options.setCodePointLimit(Int.MaxValue) // a manifest of a wide job is several megabytes of one line
    new Yaml(new SafeConstructor(options))
  }

  /** One run as a file gives it: its fingerprint, and the id of the contract it was checked against (`orders_daily` of
    * `orders_daily@1.0.0`), when its event names one. */
  final case class Run(fingerprint: TransformationFingerprint, contract: Option[String])

  /** The run `text` holds: the last of its events (lines) that carries a fingerprint, among those one of whose fields
    * (its contract, its job, where it wrote, ...) contains `select`; or `text` itself, when it is one event or a
    * fingerprint on its own. Events are read last first, and only until one matches. */
  def runIn(text: String, select: Option[String]): Either[String, Run] = {
    val lines = text.split("\n").iterator.map(_.trim).filter(_.nonEmpty).toVector
    val documents =
      if (lines.size > 1 && lines.forall(_.startsWith("{"))) lines.reverseIterator.filter(_.contains("\"fingerprints\""))
      else Iterator(text)
    def selected(event: Map[String, Any]) =
      select.forall(s => (event - "fingerprints").values.exists(v => String.valueOf(v).contains(s)))
    documents.flatMap(d => Try(yaml.load[Any](d)).toOption).collect {
      case m: java.util.Map[_, _] => m.asScala.map { case (k, v) => k.toString -> v }.toMap
    }.collectFirst {
      case event if event.get("fingerprints").exists(_ != null) && selected(event) =>
        (event("fingerprints"), event.get("contract").collect { case c: String if c.nonEmpty => c.split('@').head })
      case fingerprint if fingerprint.contains("overall") && fingerprint.contains("version") => (fingerprint, None)
    } match {
      case Some((fingerprint, contract)) => TransformationFingerprinter.fromMap(fingerprint).map(Run(_, contract))
      case None =>
        Left(s"no event${select.fold("")(s => s" containing '$s'")} carries a fingerprint (is computeFingerprint or fingerprintManifest on?)")
    }
  }

  /** The report for two runs' files' contents, with the AFTER run's contract, or why there is none. */
  def report(before: String, after: String, select: Option[String]): Either[String, (ChangeReport, Option[String])] =
    for {
      b <- runIn(before, select).left.map(e => s"BEFORE: $e")
      a <- runIn(after, select).left.map(e => s"AFTER: $e")
    } yield (FingerprintDiff.diff(b.fingerprint, a.fingerprint), a.contract)

  /** What `main` prints, and the status it exits with. */
  def run(args: List[String], read: String => Either[String, String]): (String, Int) =
    parse(args) match {
      case Left(problem) => (s"$problem\n$Usage", 2)
      case Right(a) =>
        (for {
          before <- read(a.before)
          after <- read(a.after)
          r <- report(before, after, a.select)
        } yield r) match {
          case Left(problem) => (problem, 2)
          case Right((r, contract)) =>
            val title = a.title.orElse(contract).orElse(a.select).getOrElse("the job")
            val text = if (a.json) NotificationJson.anyToJson(r.toMap) else r.render(title)
            (text, if (a.failOn.exists(f => r.severity.rank <= f.rank)) 1 else 0)
        }
    }

  def main(args: Array[String]): Unit = {
    val (text, status) = run(args.toList, path =>
      Try(new String(Files.readAllBytes(Paths.get(path)), UTF_8)).toEither.left.map(e => s"cannot read $path: ${e.getMessage}"))
    // UTF-8 whatever the platform's default: the report's text (an ellipsis, a name, a literal) is not only ASCII
    val out = new java.io.PrintStream(new java.io.FileOutputStream(if (status == 2) java.io.FileDescriptor.err else java.io.FileDescriptor.out), true, "UTF-8")
    out.println(text)
    sys.exit(status)
  }
}
