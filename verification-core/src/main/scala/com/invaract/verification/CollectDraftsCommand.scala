// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.io.InputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.zip.GZIPInputStream

import scala.collection.JavaConverters._
import scala.util.Try
import scala.util.control.NonFatal

import com.invaract.contract.{Contract, ContractDraftMerger, ContractParser, LocationPattern, YamlText}
import com.invaract.verification.notification.{InferenceStatus, JobInfo, JsonText, MergeStatus, SelfCheckStatus}
import org.yaml.snakeyaml.{LoaderOptions, Yaml}
import org.yaml.snakeyaml.constructor.SafeConstructor

/** `dev/collect-drafts`: the contracts of every job a dry run has seen, from the events the dry runs published, and which of the jobs
  * are ready to be enforced with them (docs/CONTRACT_MODEL.md, "From dry run to enforcement").
  *
  * {{{
  * collect-drafts [--out DIR] [--overwrite] [--json] EVENTS...
  * }}}
  *
  * One contract a job, made from all its runs: what one run did differently from another is not asked for. Each has been written,
  * read back, and shown to accept every write its runs drafted (`DryRunSummary.merge`).
  *
  * Exit status: 0 when every job is ready (or wrote nothing), 1 when one is not, 2 when there was nothing to collect.
  */
object CollectDraftsCommand {

  val Usage: String =
    """collect-drafts: one contract for each job, from the events its dry runs published, and which jobs are ready
      |to be enforced with them.
      |
      |usage: collect-drafts [options] EVENTS...
      |  EVENTS          files of events, or folders of them at any depth: one JSON event a line (the file sink),
      |                  or one a file (the Hadoop sink); .gz files too. Give every run there is: what differs from
      |                  run to run is found by comparing them
      |
      |options:
      |  --out DIR       write each job's contract to DIR/<contract id>.yaml, except a blocked job's
      |  --overwrite     replace a contract already in DIR that says something else (without it, it is kept)
      |  --json          print the report as JSON
      |  --help          print this and stop
      |
      |each job is one of:
      |  READY           enforcing the contract accepts everything the dry runs saw the job do
      |  REVIEW          so does this one, as far as Invaract could see: the reasons say what it could not
      |  BLOCKED         enforcement would refuse the job: the reasons say why
      |  NO_WRITES       no run wrote anything Invaract recognised, so there is nothing to enforce
      |
      |exit status: 0 every job is READY or NO_WRITES, 1 some job is not (or a contract was kept), 2 nothing was collected
      |
      |example: collect-drafts --out contracts/ dry-run-events/""".stripMargin

  final case class Arguments(events: List[String], out: Option[String] = None, overwrite: Boolean = false, json: Boolean = false)

  /** The arguments, or what is wrong with them: `Left("")` for `--help`, or none at all. */
  def parse(args: List[String]): Either[String, Arguments] = {
    @annotation.tailrec
    def go(rest: List[String], a: Arguments): Either[String, Arguments] = rest match {
      case ("--help" | "-h") :: _                           => Left("")
      case "--json" :: tail                                 => go(tail, a.copy(json = true))
      case "--overwrite" :: tail                            => go(tail, a.copy(overwrite = true))
      case "--out" :: dir :: tail if !dir.startsWith("--") => go(tail, a.copy(out = Some(dir)))
      case "--out" :: _                                     => Left("--out needs the folder to write the contracts to, as in: --out contracts/")
      case flag :: _ if flag.startsWith("-")               => Left(s"There is no option $flag.")
      case path :: tail                                     => go(tail, a.copy(events = a.events :+ path))
      case Nil if a.events.isEmpty                          => Left(if (args.isEmpty) "" else "Give the events to collect from: a file, or a folder of them.")
      case Nil if a.overwrite && a.out.isEmpty              => Left("--overwrite says what to do with the contracts in --out DIR: give that too.")
      case Nil                                              => Right(a)
    }
    go(args, Arguments(Nil))
  }

  val Ready = "READY"
  val Review = "REVIEW"
  val Blocked = "BLOCKED"
  val NoWrites = "NO_WRITES"
  private val Worst = List(Blocked, Review, Ready, NoWrites)

  /** What was made of one job: its `verdict`, why it is not `READY` (`reasons`), and what to know about its contract (`notes`), as what it leaves undeclared. */
  final case class Job(name: String, contractId: String, verdict: String, runs: Int, reasons: List[String], notes: List[String], yaml: Option[String])

  private type Event = Map[String, Any]

  private def text(event: Event, key: String): Option[String] = event.get(key).flatMap(Option(_)).map(_.toString)
  private def texts(event: Event, key: String): List[String] = items(event, key).map(String.valueOf)
  private def items(event: Event, key: String): List[Any] = event.get(key) match {
    case Some(all: java.util.List[_]) => all.asScala.toList
    case _                            => Nil
  }
  private def mapOf(value: Any): Event = value match {
    case m: java.util.Map[_, _] => m.asScala.map { case (k, v) => String.valueOf(k) -> v }.toMap
    case _                      => Map.empty
  }
  private def counts(event: Event, key: String): Map[String, Long] =
    mapOf(event.getOrElse(key, null)).collect { case (k, n: Number) => k -> n.longValue }

  private def isSummary(event: Event): Boolean = text(event, "eventType").contains("DRY_RUN_SUMMARY")

  /** The jobs of `events`, in order of name, the worst verdicts first. */
  def jobs(events: Seq[Event]): List[Job] = {
    val named = events.groupBy { event =>
      val job = mapOf(event.getOrElse("job", null))
      // a name with the run's date in it is the same job every day
      (text(job, "jobId").orElse(text(job, "name").map(LocationPattern.generalize)).getOrElse("(a job with no name)"), text(job, "engine").getOrElse(""))
    }.toList.sortBy(_._1)
    val ids = scala.collection.mutable.Map.empty[String, Int] // by the name of its file, which may not tell case apart
    named.map { case ((name, _), all) =>
      val job = mapOf(all.head.getOrElse("job", null))
      val id = DryRunSummary.mergedContractId(JobInfo(jobId = text(job, "jobId"), name = text(job, "name")))
      val file = id.toLowerCase(java.util.Locale.ROOT)
      ids(file) = ids.getOrElse(file, 0) + 1
      of(name, if (ids(file) == 1) id else s"${id}_${ids(file)}", all)
    }.sortBy(job => Worst.indexOf(job.verdict)) // a stable sort: by name within a verdict
  }

  /** One run of a job: the contract its summary merged, which also knows what the job did besides writing (a table it dropped first), or
    * the draft of each write when it has none. */
  private final class Run(events: Seq[Event]) {
    private val writes = events.filterNot(isSummary)
    val summary: Option[Event] = events.filter(isSummary).lastOption
    private def parsed(yamls: Seq[String]): List[Contract] = yamls.toList.distinct.map(y => general(ContractParser.parse(y)))
    private val merged: Option[String] = summary.filter(text(_, "mergeStatus").contains(MergeStatus.Merged)).flatMap(text(_, "mergedContractYaml"))
    val drafts: Either[String, List[Contract]] =
      try Right(parsed(merged.fold(writes.flatMap(text(_, "contractYaml")))(List(_))))
      catch { case NonFatal(e) => Left(s"a draft cannot be read: ${Option(e.getMessage).getOrElse(e.toString)}") }
    /** Conflicts only the summary tells of: the writes' own drafts conflict again when they are merged. */
    val conflicts: List[String] = if (writes.exists(text(_, "contractYaml").isDefined)) Nil else summary.toList.flatMap(texts(_, "mergeConflicts"))
    val notes: List[String] = summary.toList.flatMap(texts(_, "mergeNotes"))
    val statuses: Map[String, Long] = summary.map(counts(_, "statusCounts")).getOrElse(counted(writes.flatMap(text(_, "status"))))
    val selfChecks: Map[String, Long] =
      summary.map(counts(_, "selfCheckCounts")).filter(_.nonEmpty).getOrElse(counted(writes.flatMap(text(_, "selfCheck"))))
  }

  private def counted(all: Seq[String]): Map[String, Long] = all.groupBy(identity).map { case (k, same) => k -> same.size.toLong }

  /** `draft`, its locations as every run would name them: one from a version of Invaract that drafted the run's own. */
  private def general(draft: Contract): Contract = {
    def each(datasets: List[com.invaract.contract.Dataset]) = datasets.map(d => d.copy(location = LocationPattern.generalize(d.location)))
    draft.copy(inputs = each(draft.inputs), outputs = each(draft.outputs))
  }

  private def of(name: String, id: String, events: Seq[Event]): Job = {
    val runs = events.groupBy(e => text(mapOf(e.getOrElse("job", null)), "runId")).toList
      .sortBy { case (_, of) => of.flatMap(_.get("timestamp")).collect { case t: Number => t.longValue }.reduceOption(_ min _).getOrElse(0L) }
      .map { case (_, of) => new Run(of) }
    val unreadable = runs.flatMap(_.drafts.left.toOption).distinct
    val merged = DryRunSummary.merge(runs.flatMap(_.drafts.right.toOption), id, DryRunSummary.namesDatasets(text(mapOf(events.head.getOrElse("job", null)), "engine")))
    def seen(statuses: String*) = runs.exists(r => statuses.exists(s => r.statuses.getOrElse(s, 0L) > 0))
    def checked(statuses: String*) = runs.exists(r => statuses.exists(s => r.selfChecks.getOrElse(s, 0L) > 0))
    def reasonsOf(status: String) = events.filter(text(_, "status").contains(status)).flatMap(text(_, "reason")).distinct.toList
    def or(reasons: List[String], otherwise: String) = if (reasons.isEmpty) List(otherwise) else reasons

    /** Why a write's own draft refused it, one reason a violation, each saying which write, as every run names it. */
    def refusals(write: Event) = {
      val where = text(write, "writeLocation").fold("")(location => s"write to '${LocationPattern.generalize(location)}': ")
      items(write, "selfCheckViolations").map(mapOf).flatMap(text(_, "message")).map(where + _)
    }

    val blocked =
      unreadable ++ runs.flatMap(_.conflicts).distinct ++ merged.conflicts ++
        (if (seen(InferenceStatus.SkippedUnrecognized)) or(reasonsOf(InferenceStatus.SkippedUnrecognized), "a statement that may write data is one Invaract cannot check") else Nil) ++
        (if (seen(InferenceStatus.InferenceError)) or(reasonsOf(InferenceStatus.InferenceError), "a write could not be described") else Nil) ++
        (if (checked(SelfCheckStatus.Failed, SelfCheckStatus.Invalid))
           or(events.toList.flatMap(refusals).distinct, "a write was refused by its own draft")
         else Nil)
    val review =
      (if (seen(InferenceStatus.InferredDegraded)) or(reasonsOf(InferenceStatus.InferredDegraded), "a write could be described only in part") else Nil) ++
        (if (seen(InferenceStatus.SkippedUnsupported)) or(reasonsOf(InferenceStatus.SkippedUnsupported), "a statement is checked by enforcement but drafted by no dry run") else Nil) ++
        (if (checked(SelfCheckStatus.Error))
           or(events.filter(text(_, "selfCheck").contains(SelfCheckStatus.Error)).flatMap(texts(_, "diagnostics")).distinct.toList, "a draft could not be checked")
         else Nil) ++
        (runs.count(_.summary.isEmpty) match {
          case 0 => Nil
          case n => List(s"$n of ${runs.size} runs published no summary: it did not finish, or its last events were lost, so it may write more than was seen")
        })
    val allNotes = merged.yaml.foldLeft((runs.flatMap(_.notes) ++ merged.notes).distinct)((notes, yaml) => ContractInference.stillUnknown(notes, ContractParser.parse(yaml)))
    val (fromData, notes) = allNotes.partition(_.startsWith(DryRunSummary.FromData))
    val unsure =
      (if (runs.size == 1) fromData.map(_ + "; collect another day's run to see what changes") else Nil) ++
        (if (nothingShared(runs.flatMap(_.drafts.right.toOption)))
           List(s"no two of its ${runs.size} runs wrote the same dataset: if they are different jobs under one name, give each a jobId of its own")
         else Nil)
    val verdict =
      if (blocked.nonEmpty) Blocked
      else if ((review ++ unsure).nonEmpty && merged.yaml.isDefined) Review
      else if (merged.yaml.isDefined) Ready
      else if (review.nonEmpty) Review
      else NoWrites
    Job(name, id, verdict, runs.size, blocked ++ review ++ (if (merged.yaml.isEmpty) Nil else unsure), if (merged.yaml.isEmpty) Nil else notes, merged.yaml)
  }

  /** Whether `runs`, more than one of which wrote something, have no output in common: a generic name (`ingest`, a notebook's) that many jobs
    * run under, whose contracts would be one that holds none of them to anything. */
  private def nothingShared(runs: List[List[Contract]]): Boolean = {
    val wrote = ContractDraftMerger.aligned(runs.filter(_.nonEmpty), converts = false)._1.map(_.flatMap(_.outputs).map(_.location).toSet).filter(_.nonEmpty)
    wrote.size > 1 && wrote.flatten.distinct.size == wrote.map(_.size).sum
  }

  // ---- reading events

  private val yaml: () => Yaml = () => {
    val options = new LoaderOptions
    options.setCodePointLimit(Int.MaxValue)
    new Yaml(new SafeConstructor(options))
  }

  /** JSON allows characters as they are that YAML, which reads it here, wants escaped. */
  private val Unprintable = "[\\x7F-\\x9F\uFEFF\uFFFE\uFFFF]".r

  private def event(document: String): Option[Event] =
    Try(yaml().load[Any](YamlText.reader(Unprintable.replaceAllIn(document, c => f"\\\\u${c.matched.head.toInt}%04x")))).toOption.map(mapOf).filter(_.nonEmpty)

  /** Whether `text` holds a dry run's event: the rest of what a sink wrote is not read at all. */
  private def mentionsDryRun(text: String): Boolean = text.contains("CONTRACT_INFERENCE") || text.contains("DRY_RUN_SUMMARY")
  private def ofDryRun(event: Event): Boolean = text(event, "eventType").exists(t => t == "CONTRACT_INFERENCE" || t == "DRY_RUN_SUMMARY")

  /** The dry runs' events in `content`, one a line or the whole of it one, and how many of its lines cannot be read. An event sent
    * twice is one (`eventId`). */
  private[verification] def eventsIn(content: String): (List[Event], Int) = {
    val lines = content.split("\n").iterator.map(_.trim).filter(_.nonEmpty).toList
    val documents = if (lines.size > 1 && lines.forall(_.startsWith("{")) && lines.tail.exists(_.length > 1)) lines else List(content)
    val read = documents.filter(mentionsDryRun).map(event)
    (read.flatten.filter(ofDryRun), read.count(_.isEmpty))
  }

  private def filesUnder(path: Path): List[Path] =
    if (!Files.isDirectory(path)) List(path)
    else {
      val all = Files.walk(path.toRealPath()) // a walk does not enter a folder it is given as a link
      // Spark and Hadoop leave checksums and markers (`.x.crc`, `_SUCCESS`) beside what they write
      try all.iterator.asScala.filter(Files.isRegularFile(_)).filterNot(f => f.getFileName.toString.matches("[._].*")).toList.sortBy(_.toString)
      finally all.close()
    }

  private def contentOf(file: Path): String = {
    val in: InputStream = Files.newInputStream(file)
    try {
      val source = if (file.toString.endsWith(".gz")) new GZIPInputStream(in) else in
      val out = new java.io.ByteArrayOutputStream
      val buffer = new Array[Byte](65536)
      Iterator.continually(source.read(buffer)).takeWhile(_ >= 0).foreach(out.write(buffer, 0, _))
      new String(out.toByteArray, UTF_8)
    } finally in.close()
  }

  /** What the command prints and the status it exits with: `out` to stdout, `err` to stderr. */
  final case class Outcome(out: String, err: String, status: Int)

  def run(args: List[String]): Outcome = parse(args) match {
    case Left("")      => Outcome(Usage + "\n", "", if (args.isEmpty) 2 else 0)
    case Left(problem) => Outcome("", s"collect-drafts: $problem\n  Run collect-drafts --help to see the options.\n", 2)
    case Right(a) =>
      val missing = a.events.filterNot(p => Files.exists(Paths.get(p)))
      if (missing.nonEmpty) Outcome("", s"collect-drafts: there is no such file or folder: ${missing.mkString(", ")}\n", 2)
      else collect(a)
  }

  private def collect(a: Arguments): Outcome = {
    val err = new StringBuilder
    val seen = scala.collection.mutable.Set.empty[String]
    val events = a.events.flatMap(p => filesUnder(Paths.get(p))).distinct.flatMap { file =>
      try {
        val (found, unreadable) = eventsIn(contentOf(file))
        if (unreadable > 0) err.append(s"Note: $unreadable event(s) in $file cannot be read, and are left out: a line cut short, or not JSON.\n")
        found.filter(e => text(e, "eventId").forall(seen.add))
      } catch { case NonFatal(e) => err.append(s"Note: $file cannot be read, and is left out: $e\n"); Nil }
    }
    if (events.isEmpty) {
      err.append("collect-drafts: no dry run's events were found.\n" +
        "  Run the jobs with spark.invaract.dryRun=true and a notification sink (spark.invaract.notifyConfig), and give what the sink wrote.\n")
      Outcome("", err.toString, 2)
    } else {
      val found = jobs(events)
      val files = a.out.toList.flatMap(dir => found.flatMap(job => job.yaml.filter(_ => job.verdict != Blocked).map(job.contractId -> save(Paths.get(dir), job.contractId, _, a.overwrite)))).toMap
      val kept = files.values.exists(_.kept)
      Outcome(if (a.json) json(found, files) else report(found, files), err.toString, if (kept || found.exists(j => j.verdict == Blocked || j.verdict == Review)) 1 else 0)
    }
  }

  /** Where a contract went; `kept` when there was another there already, which was left as it is. */
  private final case class Saved(file: Path, kept: Boolean)

  private def save(dir: Path, id: String, yaml: String, overwrite: Boolean): Saved = {
    val file = dir.resolve(s"$id.yaml")
    val bytes = yaml.getBytes(UTF_8)
    if (Files.exists(file) && !overwrite) Saved(file, kept = !java.util.Arrays.equals(Files.readAllBytes(file), bytes))
    else {
      Files.createDirectories(dir)
      Files.write(file, bytes)
      Saved(file, kept = false)
    }
  }

  private def report(jobs: List[Job], files: Map[String, Saved]): String = {
    def listed(lines: List[String]) = lines.map(l => s"    - ${LogText.oneLine(l)}\n").mkString
    val counts = Worst.reverse.map(v => jobs.count(_.verdict == v) -> v).filter(_._1 > 0).map { case (n, v) => s"$n $v" }.mkString(", ")
    jobs.map { job =>
      val where = files.get(job.contractId).fold("")(s => if (s.kept) s"  kept ${s.file}, which says something else (--overwrite replaces it)" else s"  ${s.file}")
      s"${job.verdict.padTo(9, ' ')} ${LogText.oneLine(job.name)}  (${job.runs} ${if (job.runs == 1) "run" else "runs"})$where\n" + listed(job.reasons) +
        (if (job.notes.isEmpty) "" else "    notes:\n" + listed(job.notes))
    }.mkString("", "", s"${jobs.size} ${if (jobs.size == 1) "job" else "jobs"}: $counts\n")
  }

  private def json(jobs: List[Job], files: Map[String, Saved]): String =
    JsonText.render(JsonText.obj("jobs" -> jobs.map { job =>
      val saved = files.get(job.contractId)
      JsonText.obj("job" -> job.name, "verdict" -> job.verdict, "runs" -> job.runs, "contractId" -> job.contractId, "reasons" -> job.reasons, "notes" -> job.notes,
        "file" -> saved.map(_.file.toString), "kept" -> saved.map(_.kept), "contractYaml" -> job.yaml)
    })) + "\n"

  def main(args: Array[String]): Unit = {
    val outcome = run(args.toList)
    val out = new java.io.PrintStream(System.out, true, "UTF-8")
    val err = new java.io.PrintStream(System.err, true, "UTF-8")
    out.print(outcome.out); out.flush()
    err.print(outcome.err); err.flush()
    sys.exit(outcome.status)
  }
}
