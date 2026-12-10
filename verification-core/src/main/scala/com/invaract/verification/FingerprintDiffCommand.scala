// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import scala.collection.JavaConverters._
import scala.util.Try

import com.invaract.fingerprint.{ChangeReport, FingerprintDiff, Severity, TransformationFingerprint}
import com.invaract.verification.notification.NotificationJson
import org.yaml.snakeyaml.{LoaderOptions, Yaml}

/** `dev/fingerprint-diff`: what changed between two runs of a job, from what they published
  * (docs/FINGERPRINT_CHANGE_REPORTS.md). Each side is a file of events, one JSON object a line, as the file sink writes
  * them, or one JSON event, or one event's `fingerprints` object on its own; the run compared is the last event in the
  * file that carries a fingerprint (and contains `--select`'s text, when given).
  *
  * {{{
  * fingerprint-diff [--select TEXT] [--json] [--fail-on LEVEL] [--title NAME] BEFORE AFTER
  * }}}
  *
  * Exit status: 0 when the report is below `--fail-on` (or no `--fail-on`), 1 when it reaches it - for a CI step - and 2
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

  final case class Arguments(before: String, after: String, select: Option[String], json: Boolean, failOn: Option[Severity], title: String)

  val Usage: String =
    "usage: fingerprint-diff [--select TEXT] [--json] [--fail-on any|value|rows|function|dependencies|configuration|datasets|rewrite] " +
      "[--title NAME] BEFORE AFTER\n" +
      "  BEFORE, AFTER: a file of events (one JSON object a line, as the file sink writes them), one event, or one fingerprint\n" +
      "  --select TEXT: compare the last event that contains TEXT (a job id, a dataset, a contract) rather than the last one\n" +
      "  --json: print the report as JSON\n" +
      "  --fail-on LEVEL: exit with status 1 when the report holds a change of that kind or a more serious one"

  def parse(args: List[String]): Either[String, Arguments] = {
    @annotation.tailrec
    def go(rest: List[String], files: List[String], select: Option[String], json: Boolean, failOn: Option[Severity], title: Option[String]): Either[String, Arguments] =
      rest match {
        case "--select" :: text :: tail => go(tail, files, Some(text), json, failOn, title)
        case "--json" :: tail           => go(tail, files, select, json = true, failOn, title)
        case "--title" :: name :: tail  => go(tail, files, select, json, failOn, Some(name))
        case "--fail-on" :: level :: tail =>
          FailOn.get(level.toLowerCase) match {
            case Some(s) => go(tail, files, select, json, Some(s), title)
            case None    => Left(s"--fail-on: unknown level '$level' (one of ${FailOn.keys.toList.sorted.mkString(", ")})")
          }
        case flag :: _ if flag.startsWith("--") => Left(s"unknown option $flag")
        case file :: tail                       => go(tail, files :+ file, select, json, failOn, title)
        case Nil => files match {
          case List(b, a) => Right(Arguments(b, a, select, json, failOn, title.getOrElse(select.getOrElse("the job"))))
          case _          => Left(s"expected two files, BEFORE and AFTER; got ${files.size}")
        }
      }
    go(args, Nil, None, json = false, None, None)
  }

  private def yaml: Yaml = {
    val options = new LoaderOptions
    options.setCodePointLimit(Int.MaxValue) // a manifest of a wide job is several megabytes of one line
    new Yaml(options)
  }

  /** The fingerprint `text` holds: the last of its events (lines) that carries one and contains `select`, or the
    * fingerprint itself. */
  def fingerprintIn(text: String, select: Option[String]): Either[String, TransformationFingerprint] = {
    val documents = text.split("\n").toList.map(_.trim).filter(_.nonEmpty) match {
      case lines if lines.size > 1 && lines.forall(l => l.startsWith("{")) => lines
      case _                                                              => List(text)
    }
    val candidates = documents.filter(d => select.forall(d.contains)).reverse.flatMap { d =>
      Try(yaml.load[Any](d)).toOption.toList.collect { case m: java.util.Map[_, _] => m.asScala.map { case (k, v) => k.toString -> v }.toMap }
    }
    candidates.collectFirst {
      case m if m.get("fingerprints").exists(_ != null) => TransformationFingerprint.fromMap(m("fingerprints"))
      case m if m.contains("overall") && m.contains("version") => TransformationFingerprint.fromMap(m)
    }.getOrElse(Left(s"no event${select.fold("")(s => s" containing '$s'")} carries a fingerprint (is computeFingerprint or fingerprintManifest on?)"))
  }

  /** The report for two runs' files' contents, or why there is none. */
  def report(before: String, after: String, select: Option[String]): Either[String, ChangeReport] =
    for {
      b <- fingerprintIn(before, select).left.map(e => s"BEFORE: $e")
      a <- fingerprintIn(after, select).left.map(e => s"AFTER: $e")
    } yield FingerprintDiff.diff(b, a)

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
          case Right(r) =>
            val text = if (a.json) NotificationJson.anyToJson(r.toMap) else r.render(a.title)
            (text, if (a.failOn.exists(f => r.severity.rank <= f.rank)) 1 else 0)
        }
    }

  def main(args: Array[String]): Unit = {
    val (text, status) = run(args.toList, path =>
      Try(new String(Files.readAllBytes(Paths.get(path)), UTF_8)).toEither.left.map(e => s"cannot read $path: ${e.getMessage}"))
    if (status == 2) System.err.println(text) else println(text)
    sys.exit(status)
  }
}
