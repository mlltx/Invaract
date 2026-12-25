// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import com.invaract.verification.{ConfigSource, ContractViolationException}

import java.io.PrintStream
import java.nio.file.{Files, Paths}

/** The checker a Beam pipeline written in Python is checked by: the program the Python package (`invaract_beam`, in this module's
  * `python/` folder) runs, once, after the job has built its pipeline and before it hands it to the real runner
  * (docs/BEAM_PYTHON_ADAPTER.md, D1 and D4).
  *
  * {{{
  * invaract-beam-checker --pipeline=<file> [--sdk_version=2.77.0] [--runner=DataflowRunner] [--job_name=...] [--check_only=true]
  *     [--invaract_contract=...] [--invaract_dry_run=true] [--invaract_<setting>=...]
  * }}}
  *
  * `--pipeline` is the pipeline's portable form, as the Python SDK serializes it; the Invaract settings are the engine-neutral ones
  * (`BeamSettings`), spelled as the Python package spells its flags. The check is the Java adapter's own (`BeamCheck`), over the same
  * translation, with the Python adapter's declaration (`BeamCapabilities.python`) and events naming the engine `beam-python`.
  *
  * It is built as a native program for each platform a wheel of the package is made for, and as a jar run with Java for any other
  * (the same arguments after `java -jar invaract-beam-checker.jar`).
  *
  * The exit status is what the Python package acts on: 0, submit the pipeline; 1, the contract refuses it (the explanation is
  * printed to standard output); 2, it could not be checked (an unknown setting, a file that is not a pipeline, a contract that
  * cannot be read), which the package also treats as a refusal - the job does not start unchecked.
  */
object PortableCheck {

  /** The engine every event this checker publishes names (`job.engine`). */
  val Engine = "beam-python"

  val Passed = 0
  val Refused = 1
  val NotChecked = 2

  def main(args: Array[String]): Unit = {
    val status = run(args, System.out)
    System.out.flush()
    // a sink that keeps a thread alive must not keep the job from starting, or from being refused
    System.exit(status)
  }

  /** Checks the pipeline `args` name, printing the reason to `out` when it is not let through; returns the exit status. */
  def run(args: Array[String], out: PrintStream): Int = {
    // The check walks the pipeline step by step from each write to its reads, so a job of thousands of steps in a row needs more
    // stack than a thread has by default. The size is a limit, not a cost: memory is used only as far as the walk goes.
    var status = NotChecked
    val thread = new Thread(null, () => status = check(args, out), "invaract-check", StackBytes)
    thread.start()
    thread.join()
    status
  }

  private val StackBytes = 64L * 1024 * 1024

  private def check(args: Array[String], out: PrintStream): Int =
    try {
      val given = arguments(args)
      val settings = given.collect { case (k, v) if k.startsWith(PythonConfigSource.Prefix) => k.stripPrefix(PythonConfigSource.Prefix) -> v }
      val unknownSettings = settings.keySet -- PythonConfigSource.Flags
      require(unknownSettings.isEmpty, s"this checker does not know the setting(s) ${unknownSettings.toList.sorted.map("--" + PythonConfigSource.Prefix + _).mkString(", ")}")
      val unknown = given.keySet.filterNot(_.startsWith(PythonConfigSource.Prefix)) -- Arguments
      require(unknown.isEmpty, s"this checker does not know the argument(s) ${unknown.toList.sorted.map("--" + _).mkString(", ")}")
      val pipeline = given.getOrElse("pipeline", throw new IllegalArgumentException("--pipeline=<file> must name the pipeline to check"))
      val python = BeamFrontEnd.Python
      val checkOnly = given.get("check_only").exists { v =>
        require(v == "true" || v == "false", s"--check_only=$v must be true or false")
        v == "true"
      }
      val check = python.check(new PythonConfigSource(settings), python.jobInfo(given.get("job_name"), given.get("sdk_version"), given.get("runner"), checkOnly))
      // the checker's run is the job's run as far as Invaract is concerned: it ends here, refused or let through to be submitted
      try check.verifyTranslation(BeamTranslator.translate(PortablePipeline.steps(Files.readAllBytes(Paths.get(pipeline))), python.steps))
      finally check.endRun()
      Passed
    } catch {
      case e: ContractViolationException =>
        out.println(e.getMessage)
        Refused
      // anything at all, errors included: left to the JVM it would end the program with status 1, which means refused
      case e: Throwable =>
        out.println(s"Invaract could not check the pipeline, so it is not submitted: ${e.getClass.getSimpleName}: ${e.getMessage}")
        NotChecked
    }

  /** The arguments other than the Invaract settings. */
  private val Arguments = Set("pipeline", "sdk_version", "runner", "job_name", "check_only")

  /** `--name=value` arguments, by name; anything else is a mistake in how the checker was called. */
  private def arguments(args: Array[String]): Map[String, String] =
    args.toList.map { arg =>
      val at = arg.indexOf('=')
      require(arg.startsWith("--") && at > 2, s"an argument must be --name=value, not '$arg'")
      arg.substring(2, at) -> arg.substring(at + 1)
    }.toMap
}

/** The Python package's spelling of the engine-neutral settings: `--invaract_<name in snake case>` (`--invaract_dry_run`), the way
  * a Python pipeline's own options are spelled. The package forwards each flag it was given to the checker unchanged. */
private[beamadapter] final class PythonConfigSource(settings: Map[String, String]) extends ConfigSource {
  override def get(name: String): Option[String] = settings.get(PythonConfigSource.flag(name)).filter(_.trim.nonEmpty)
  override def describe(name: String): String = PythonConfigSource.spelling(name)
}

private[beamadapter] object PythonConfigSource {
  val Prefix = "invaract_"

  /** `dryRun` as the Python package spells it after the prefix: `dry_run`. */
  def flag(name: String): String = ConfigSource.snakeCase(name)

  /** How a Python pipeline is given the setting `name`: `--invaract_dry_run`. */
  def spelling(name: String): String = "--" + Prefix + flag(name)

  /** Every setting a Python pipeline can be given, as spelled after the prefix. */
  val Flags: Set[String] = BeamSettings.Names.map(flag).toSet
}
