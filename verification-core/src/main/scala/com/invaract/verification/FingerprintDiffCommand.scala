// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.util.Locale
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

import scala.collection.JavaConverters._
import scala.util.Try

import com.invaract.fingerprint.{ChangeReport, FingerprintDiff, FingerprintKey, LiteralPolicy, Severity, TransformationFingerprint, TransformationFingerprinter}
import com.invaract.verification.notification.{FingerprintSigning, NotificationJson}
import org.yaml.snakeyaml.{LoaderOptions, Yaml}
import org.yaml.snakeyaml.constructor.SafeConstructor

/** `dev/fingerprint-diff`: what changed between two runs of a job, from what they published
  * (docs/FINGERPRINT_CHANGE_REPORTS.md). Each side is a file of events, one JSON object a line, as the file sink writes
  * them, or one JSON event, or one event's `fingerprints` object on its own; the run compared is the last event in the
  * file that carries a fingerprint (and contains `--select`'s text, when given).
  *
  * {{{
  * fingerprint-diff [--select TEXT] [--json] [--fail-on LEVEL] [--title NAME] [--literals POLICY] [--verify KEY] BEFORE AFTER
  * }}}
  *
  * Exit status: 0 when the report is below `--fail-on` (or no `--fail-on`: without it the command only reports), 1 when
  * it reaches it - for a CI step - and 2 when there is nothing to compare: a file that cannot be read or holds no
  * fingerprint, or wrong arguments. `--fail-on` takes `any`, `value`, `rows`, `function`, `dependencies`,
  * `configuration`, `datasets` or `rewrite`: each fails on its own kind of change and every more serious one.
  *
  * Every message says what is wrong, with which file, and what to do about it; notes on a comparison that ran but may
  * not be the one meant (a file compared with itself, two jobs' runs, the runs in the other order) go to stderr, so
  * that `--json`'s output stays only JSON.
  */
object FingerprintDiffCommand {

  /** `--fail-on`'s names, each the least serious kind of change it fails on. */
  val FailOn: Map[String, Severity] = Map(
    "any" -> Severity.Rewritten, "rewrite" -> Severity.Rewritten, "datasets" -> Severity.DatasetsChanged,
    "configuration" -> Severity.ConfigurationChanged, "dependencies" -> Severity.DependenciesChanged,
    "function" -> Severity.FunctionEdited, "rows" -> Severity.RowsChanged, "value" -> Severity.ValueChanged
  )

  /** `--fail-on`'s levels as a person reads them: least serious first. */
  private val Levels = "any, datasets, configuration, dependencies, function, rows, value"

  private val Options = List("--select", "--json", "--fail-on", "--title", "--literals", "--verify", "--help")

  /** `--literals`'s names: the literal policies, as a setting spells them. */
  private val Policies = LiteralPolicy.Values.map(_.name)

  /** @param title the report's name; without `--title`, the contract the AFTER run was checked against, else `--select`'s
    *   text, else "the job"
  * @param literals with `--literals`, the most the report shows of the runs' literal values: less than their manifests
  *   show, never more (`FingerprintManifest.restrict`) - `hidden` for a report a CI log keeps
  * @param verify with `--verify`, the public key file both runs' fingerprints must be signed by (`FingerprintSigning`) */
  final case class Arguments(before: String, after: String, select: Option[String], json: Boolean, failOn: Option[Severity], title: Option[String],
                             literals: Option[LiteralPolicy] = None, verify: Option[String] = None)

  val Usage: String =
    """fingerprint-diff: what changed between two runs of a job, from the events they published.
      |
      |usage: fingerprint-diff [options] BEFORE AFTER
      |  BEFORE, AFTER     the two runs: each a file of events (one JSON event a line, as the file sink
      |                    writes them), one event, or one fingerprint saved on its own
      |
      |options:
      |  --fail-on LEVEL   exit with status 1 on a change of that kind or a more serious one; LEVEL is,
      |                    least serious first: any, datasets, configuration, dependencies, function, rows, value
      |  --select TEXT     compare the last event one of whose fields (its contract, its job, where it
      |                    wrote) contains TEXT, when a file holds several jobs' events
      |  --json            print the report as JSON
      |  --title NAME      name the report (by default, the contract the AFTER run was checked against)
      |  --literals POLICY show no more literal values than POLICY would: hidden (none), numeric (numbers,
      |                    dates and times), or all; never more than the runs published. Use hidden where the
      |                    report is kept, such as a CI log
      |  --verify KEY      compare only runs whose fingerprints are signed by the private key matching
      |                    the public key in the file KEY (PEM): not changed since they were published
      |  --help            print this and stop
      |
      |exit status: 0 the report (and nothing as serious as --fail-on), 1 a change at --fail-on or above,
      |             2 nothing to compare (a file that cannot be read or holds no fingerprint, wrong arguments)
      |
      |example: fingerprint-diff --fail-on rows --literals hidden yesterday.jsonl today.jsonl""".stripMargin

  /** How to see the options, after a mistake in the arguments. */
  private val SeeHelp = "Run fingerprint-diff --help to see the options."

  /** The closest of `candidates` to `word`, when it is close enough to be what was meant: a typo (one edit to a short
    * word, two to a longer one), not another word. The first of the closest, on a tie. */
  private[verification] def closest(word: String, candidates: Seq[String]): Option[String] =
    candidates.map(c => c -> distance(word.toLowerCase(Locale.ROOT), c)).filter { case (c, d) => d <= (if (c.length <= 3) 1 else 2) }
      .sortBy(_._2).headOption.map(_._1)

  /** The number of single-character edits from `a` to `b` (Levenshtein). */
  private[verification] def distance(a: String, b: String): Int = {
    val row = Array.tabulate(b.length + 1)(identity)
    a.indices.foreach { i =>
      var diagonal = row(0)
      row(0) = i + 1
      b.indices.foreach { j =>
        val above = row(j + 1)
        row(j + 1) = math.min(math.min(row(j), above) + 1, diagonal + (if (a(i) == b(j)) 0 else 1))
        diagonal = above
      }
    }
    row(b.length)
  }

  private def didYouMean(word: String, candidates: Seq[String]): String =
    closest(word, candidates).fold("")(c => s" Did you mean $c?")

  /** The arguments, or what is wrong with them. No arguments at all, or `--help`, gives `Left("")`: print the usage. */
  def parse(args: List[String]): Either[String, Arguments] = {
    @annotation.tailrec
    def go(rest: List[String], files: List[String], a: Arguments): Either[String, Arguments] =
      rest match {
        case ("--help" | "-h") :: _ => Left("")
        case "--json" :: tail       => go(tail, files, a.copy(json = true))
        case "--select" :: text :: tail if !text.startsWith("--") => go(tail, files, a.copy(select = Some(text)))
        case "--title" :: name :: tail if !name.startsWith("--")  => go(tail, files, a.copy(title = Some(name)))
        case "--literals" :: policy :: tail if !policy.startsWith("--") =>
          LiteralPolicy.byName(policy.toLowerCase(Locale.ROOT)) match {
            case Some(p) => go(tail, files, a.copy(literals = Some(p)))
            case None =>
              Left(s"--literals doesn't know the policy '$policy'.${didYouMean(policy, Policies)}\n  The policies: ${Policies.mkString(", ")}.")
          }
        case "--fail-on" :: level :: tail if !level.startsWith("--") =>
          FailOn.get(level.toLowerCase(Locale.ROOT)) match {
            case Some(s) => go(tail, files, a.copy(failOn = Some(s)))
            case None =>
              Left(s"--fail-on doesn't know the level '$level'.${didYouMean(level, FailOn.keys.toList.sorted)}\n" +
                s"  The levels, least serious first: $Levels.")
          }
        case "--select" :: _  => Left("--select needs the text to look for, as in: --select orders_daily")
        case "--title" :: _   => Left("--title needs the report's name, as in: --title nightly")
        case "--verify" :: key :: tail if !key.startsWith("--") => go(tail, files, a.copy(verify = Some(key)))
        case "--verify" :: _ => Left("--verify needs the public key file the runs were signed for, as in: --verify signing.pub")
        case "--literals" :: _ => Left(s"--literals needs a policy, as in: --literals hidden\n  The policies: ${Policies.mkString(", ")}.")
        case "--fail-on" :: _ => Left(s"--fail-on needs a level, as in: --fail-on rows\n  The levels, least serious first: $Levels.")
        case flag :: _ if flag.startsWith("-") && flag.length > 1 =>
          Left(s"There is no option $flag.${didYouMean(flag, Options)}")
        case file :: tail => go(tail, files :+ file, a)
        case Nil => files match {
          case List(b, af) => Right(a.copy(before = b, after = af))
          case Nil         => Left("")
          case List(one)   => Left(s"Give two files to compare, BEFORE and AFTER; only one was given: $one")
          case many =>
            Left(s"Give two files to compare, BEFORE and AFTER; ${many.size} were given: ${many.mkString(", ")}\n" +
              "  A value with spaces, such as a --title, needs quotes.")
        }
      }
    go(args, Nil, Arguments("", "", None, json = false, None, None))
  }

  private val yaml: Yaml = {
    val options = new LoaderOptions
    options.setCodePointLimit(Int.MaxValue) // a manifest of a wide job is several megabytes of one line
    new Yaml(new SafeConstructor(options))
  }

  /** One run as a file gives it: its fingerprint, and the event it was published in (`None` for a fingerprint saved on
    * its own). */
  final case class Run(fingerprint: TransformationFingerprint, event: Option[Map[String, Any]] = None) {
    /** The id of the contract it was checked against (`orders_daily` of `orders_daily@1.0.0`), when its event says. */
    def contract: Option[String] = event.flatMap(contractOf).map(_.split('@').head)
    /** When it was checked, when its event says. */
    def timestamp: Option[Long] = event.flatMap(_.get("timestamp")).collect { case t: Number => t.longValue }
  }

  private def load(document: String): Option[Map[String, Any]] =
    Try(yaml.load[Any](document)).toOption.collect { case m: java.util.Map[_, _] => m.asScala.map { case (k, v) => k.toString -> v }.toMap }

  private def contractOf(event: Map[String, Any]): Option[String] =
    event.get("contract").collect { case c: String if c.nonEmpty => c }

  private def plural(n: Int, one: String, many: String): String = if (n == 1) s"1 $one" else s"$n $many"

  /** The run `text` holds: the last of its events (lines) that carries a fingerprint, among those one of whose fields
    * (its contract, its job, where it wrote, ...) contains `select`; or `text` itself, when it is one event or a
    * fingerprint on its own. Events are read last first, and only until one matches. Without one, it says why. */
  def runIn(text: String, select: Option[String]): Either[String, Run] = {
    val lines = text.split("\n").iterator.map(_.trim).filter(_.nonEmpty).toVector
    val eventLines = lines.size > 1 && lines.forall(_.startsWith("{"))
    val documents = if (eventLines) lines.reverseIterator.filter(_.contains("\"fingerprints\"")) else Iterator(text)
    def selected(event: Map[String, Any]) =
      select.forall(s => (event - "fingerprints").values.exists(v => String.valueOf(v).contains(s)))
    documents.flatMap(load).collectFirst {
      case event if event.get("fingerprints").exists(_ != null) && selected(event) =>
        (event("fingerprints"), Some(event))
      case fingerprint if fingerprint.contains("overall") && fingerprint.contains("version") => (fingerprint, None)
    } match {
      case Some((fingerprint, event)) =>
        TransformationFingerprinter.fromMap(fingerprint).map(Run(_, event)).left.map(problem =>
          s"its fingerprint can't be read: $problem.\n  The file may have been cut short or edited; compare a file as the run wrote it.")
      case None => Left(whyNoRun(text, lines, eventLines, select))
    }
  }

  /** Why `runIn` found no run: what the file holds instead, and what to do. Only read when there is no run. */
  private def whyNoRun(text: String, lines: Vector[String], eventLines: Boolean, select: Option[String]): String =
    if (lines.isEmpty)
      "the file is empty.\n  Check that the run finished, and that its notification sink writes to this file (sink.property.path)."
    else {
      val events = if (eventLines) lines.flatMap(load) else load(text).toVector
      val fingerprinted = events.filter(_.get("fingerprints").exists(_ != null))
      val notAnEvent = lines.indexWhere(!_.startsWith("{"))
      if (events.isEmpty && notAnEvent >= 0 && lines.exists(_.startsWith("{")))
        s"line ${notAnEvent + 1} isn't a JSON event: ${lines(notAnEvent).take(60)}\n" +
          "  In a file of events, every line must be one JSON event, as the file sink writes them."
      else if (events.isEmpty)
        "it holds no JSON event.\n  Give the file a notification sink writes (one JSON event a line), one event, or a fingerprint saved on its own."
      else if (fingerprinted.isEmpty)
        s"it holds ${plural(events.size, "event", "events")}, but none carries a fingerprint.\n" +
          "  Fingerprinting was off for the run: set spark.invaract.fingerprintManifest=true and compare runs made after that.\n" +
          "  (Beam pipelines and plain Python jobs publish no fingerprint.)"
      else {
        val contracts = fingerprinted.flatMap(contractOf).distinct
        val listed = if (contracts.size > 5) contracts.take(5).mkString(", ") + s" and ${contracts.size - 5} more" else contracts.mkString(", ")
        s"none of its ${plural(fingerprinted.size, "event", "events")} with a fingerprint contains '${select.getOrElse("")}'." +
          (if (contracts.nonEmpty) s"\n  Their contracts: $listed." else "") +
          "\n  --select looks for the text in an event's fields, such as its contract, its job or where it wrote."
      }
    }

  /** The file at `path`, or why it can't be read. */
  def readFile(path: String): Either[String, String] = {
    val file: Path = Paths.get(path)
    if (!Files.exists(file))
      Left(s"there is no such file.\n  Looked for ${file.toAbsolutePath.normalize}; a relative path starts from the directory you run the command in.")
    else if (Files.isDirectory(file))
      Left("it is a directory.\n  Give the events file in it: the file your notification sink's sink.property.path names.")
    else if (!Files.isReadable(file))
      Left("you don't have permission to read it.")
    else
      Try(new String(Files.readAllBytes(file), UTF_8)).toEither.left.map(e => s"it can't be read: ${e.getMessage}")
  }

  /** What the command prints and the status it exits with: `out` to stdout, `err` to stderr. */
  final case class Outcome(out: String, err: String, status: Int)

  private val Time = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss 'UTC'").withZone(ZoneOffset.UTC)

  /** Notes on a comparison that ran but may not be the one meant. */
  private[verification] def notes(a: Arguments, before: Run, after: Run): List[String] =
    List(
      if (a.before == a.after) Some("Note: BEFORE and AFTER are the same file, so this compares a run with itself.") else None,
      for { b <- before.contract; af <- after.contract if b != af } yield
        s"Note: BEFORE was checked against the contract '$b' and AFTER against '$af'. Are these runs of the same job?\n" +
          "  If a file holds several jobs' events, --select picks one job's.",
      for { b <- before.timestamp; af <- after.timestamp if af < b } yield
        s"Note: the AFTER run (${Time.format(Instant.ofEpochMilli(af))}) is older than the BEFORE run (${Time.format(Instant.ofEpochMilli(b))}).\n" +
          "  The report reads BEFORE -> AFTER; if you meant the other order, swap the two files."
    ).flatten

  /** What `main` prints, and the status it exits with, reading each file with `read`. */
  def run(args: List[String], read: String => Either[String, String] = readFile): Outcome =
    parse(args) match {
      case Left("") if args.exists(a => a == "--help" || a == "-h") => Outcome(Usage, "", 0)
      case Left("")      => Outcome("", Usage, 2)
      case Left(problem) => Outcome("", s"$problem\n$SeeHelp", 2)
      case Right(a) =>
        val key: Either[String, Option[FingerprintSigning.VerifyingKey]] = a.verify.fold[Either[String, Option[FingerprintSigning.VerifyingKey]]](Right(None))(
          path => read(path).flatMap(FingerprintSigning.verifyingKey).map(Some(_)).left.map(problem => s"--verify ($path): $problem"))
        def side(label: String, path: String, k: Option[FingerprintSigning.VerifyingKey]): Either[String, Run] =
          read(path).flatMap(runIn(_, a.select)).flatMap(r => k.fold[Either[String, Run]](Right(r))(signedBy(r, _))).left
            .map(problem => s"$label ($path): $problem")
        (for { k <- key; before <- side("BEFORE", a.before, k); after <- side("AFTER", a.after, k) } yield (before, after)) match {
          case Left(problem) => Outcome("", problem, 2)
          case Right((before, after)) =>
            unlike(before.fingerprint, after.fingerprint).fold(compare(a, before, after))(why => Outcome("", why, 2))
        }
    }

  /** `run`, if its fingerprint is signed by the private key matching `key`; otherwise why not. */
  private[verification] def signedBy(run: Run, key: FingerprintSigning.VerifyingKey): Either[String, Run] =
    (run.event, run.fingerprint.attestation) match {
      case (None, _) =>
        Left("it is a fingerprint saved on its own: a signature covers the event it was published in, so give the events file.")
      case (_, None) =>
        Left("its fingerprint is not signed.\n  Sign runs with the fingerprintSigningKeyEnv setting, and compare runs made after that.")
      case (Some(event), Some(attestation)) if key.verifies(FingerprintSigning.statement(event, run.fingerprint), attestation) => Right(run)
      case _ =>
        Left("its signature does not match the public key: the event was changed after it was signed, or signed with another key.")
    }

  /** Why two runs cannot be compared, if they cannot: their hashes were made differently - one keyed and one not, or
    * with two keys (`FingerprintKey`) - so every hash differs whatever changed, and a report would say all of it did. */
  private[verification] def unlike(before: TransformationFingerprint, after: TransformationFingerprint): Option[String] = {
    def how(algorithm: String) =
      FingerprintKey.idOf(algorithm).fold(s"not keyed ($algorithm)")(id => s"keyed with the key $id")
    val (b, af) = (before.overall.algorithm, after.overall.algorithm)
    if (b == af) None
    else Some(s"BEFORE's hashes are ${how(b)} and AFTER's are ${how(af)}, so every hash differs whatever changed: nothing was compared.\n" +
      "  Compare two runs fingerprinted the same way: both with the same key (the fingerprintKeyEnv setting), or both without one.")
  }

  /** The report on two runs read. Status 1 is a change found, and nothing else: a failure of the comparison itself (a
    * stack overflow included) is status 2 with what went wrong, so a CI step never reads a crash as a change. */
  private[verification] def compare(a: Arguments, before: Run, after: Run, diff: (TransformationFingerprint, TransformationFingerprint) => ChangeReport =
      FingerprintDiff.diff(_, _)): Outcome =
    try {
      // --literals: each run's manifest as if it had been published under that policy, before anything reads it
      def shown(fingerprint: TransformationFingerprint) =
        a.literals.fold(fingerprint)(p => fingerprint.copy(manifest = fingerprint.manifest.map(_.restrict(p))))
      val report: ChangeReport = diff(shown(before.fingerprint), shown(after.fingerprint))
      val title = a.title.orElse(after.contract).orElse(a.select).getOrElse("the job")
      val text = if (a.json) NotificationJson.anyToJson(report.toMap) else report.render(title)
      Outcome(text, notes(a, before, after).mkString("\n"), if (a.failOn.exists(f => report.severity.rank <= f.rank)) 1 else 0)
    } catch {
      case e @ (scala.util.control.NonFatal(_) | _: StackOverflowError) =>
        Outcome("", s"The comparison failed: ${e.getClass.getName}${Option(e.getMessage).fold("")(m => s": $m")}\n" +
          "  Nothing was compared. This is a bug in Invaract: please report it, with the two files if you can share them.", 2)
    }

  /** What `main` does short of exiting: runs, prints the report to `out` and anything else to `err` (UTF-8, whatever the
    * platform's default: the report's text, an ellipsis or a literal, is not only ASCII), and gives the status. Every
    * throwable but running out of memory - which the JVM ends with status 3 (dev/fingerprint-diff's
    * ExitOnOutOfMemoryError) - is status 2, a class missing from a broken jar too: uncaught, it would exit with 1, which is
    * "changed". */
  private[verification] def runMain(args: List[String], read: String => Either[String, String], out: java.io.OutputStream,
      err: java.io.OutputStream): Int = {
    val outcome =
      try run(args, read)
      catch {
        case e: Throwable if !e.isInstanceOf[OutOfMemoryError] =>
          Outcome("", s"fingerprint-diff failed: ${e.getClass.getName}${Option(e.getMessage).fold("")(m => s": $m")}\n" +
            "  Nothing was compared. This is a bug in Invaract: please report it.", 2)
      }
    // "\n" on every platform, as the lines inside a message are: println would end a Windows report with "\r\n" alone
    def print(text: String, to: java.io.OutputStream): Unit =
      if (text.nonEmpty) new java.io.PrintStream(to, true, "UTF-8").print(text + "\n")
    print(outcome.out, out)
    print(outcome.err, err)
    outcome.status
  }

  def main(args: Array[String]): Unit =
    sys.exit(runMain(args.toList, readFile, new java.io.FileOutputStream(java.io.FileDescriptor.out),
      new java.io.FileOutputStream(java.io.FileDescriptor.err)))
}
