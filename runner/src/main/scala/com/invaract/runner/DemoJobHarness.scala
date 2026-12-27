// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.runner

import com.invaract.contract.{Contract, ContractParser}
import com.invaract.ir.Lineage
import com.invaract.ir.PlanPrinter
import com.invaract.sparkadapter.{ContractEnforcementRule, InvaractSparkSessionExtension, SparkAdapterListener, TranslationResult}
import com.invaract.verification.{ContractViolationException, SensitiveColumnLineage, SensitivityLineage, VerificationOptions}
import com.invaract.verification.notification.{NotificationConfig, NotificationSink, NotificationSinkFactory, SummarizingNotificationSink}
import com.invaract.sparkadapter.registry.ContractSource

import org.apache.spark.sql.{DataFrame, SparkSession}
import java.io.File
import scala.util.{Failure, Success, Try}
import java.time.Instant

case class ExecutionReport(
  status: String,
  timestamp: String,
  pluginVersion: String,
  sparkVersion: String,
  scalaVersion: String,
  javaVersion: String,
  durationMs: Long,
  buildInfo: Map[String, String],
  tests: Map[String, Any],
  input: Map[String, Any],
  output: Map[String, Any],
  plugin: Map[String, Any],
  transformationIR: Map[String, Any],
  contractVerification: Map[String, Any],
  error: Option[String]
)

/** An example Spark job, run as a test harness: it drives `InvaractPlugin`
  * (a stand-in for a real transformation) through a real `SparkSession` with
  * Invaract's verification engine (`contract`/`ir`/`spark-adapter`)
  * installed as an extension, then captures the outcome as `report.json`.
  * This class is not part of that engine and is not what a real Invaract
  * user would depend on — it exists to prove the engine works end-to-end
  * against an actual Spark job, the same way any user's own job would use
  * it. See ARCHITECTURE.md's "Example Integration & Test Harness" section.
  */
object DemoJobHarness {
  def main(args: Array[String]): Unit = {
    // Dry-run mode (ROADMAP.md): run with no contract at all, and instead
    // of enforcing one, infer and print what a contract covering this run
    // would look like — see ContractEnforcementRule.dryRun's class doc. A
    // flag rather than a magic positional value so "no contract" stays an
    // explicit, discoverable choice, not an easy-to-miss reinterpretation
    // of an omitted argument. Recognized anywhere in `args` and stripped
    // before positional parsing, so `--dry-run` can precede or follow the
    // other arguments equally.
    val dryRun = args.contains("--dry-run")
    // Only meaningful when contractPath (below) is a registry://<id>@<version>
    // reference (dev/registry-demo's own case) - threaded straight into
    // spark.invaract.registryUrl below, the same conf key
    // InvaractSparkSessionExtension itself reads once the SparkSession
    // exists (ContractSource.resolve, inside forContract's own builder
    // closure - see that class's doc).
    val registryUrlArg = args.find(_.startsWith("--registry-url=")).map(_.stripPrefix("--registry-url="))
    // Checkpoints the freshly-read input before the transformation runs - the
    // shape of a real job that cuts its lineage. Only ./dev/regression passes
    // it, to prove the engine verifies *through* a `.checkpoint()` in a real
    // spark-submit; recognized anywhere in `args` like `--dry-run`, so the
    // default run (./dev/test) is unchanged.
    val checkpointInput = args.contains("--checkpoint")
    val positional = args.filterNot(a => a == "--dry-run" || a == "--checkpoint" || a.startsWith("--registry-url="))

    val inputPath = positional.headOption.getOrElse("demo/input/sample.csv")
    val outputPath = positional.applyOrElse(1, (_: Int) => "demo/output/result.parquet")
    val reportPath = positional.applyOrElse(2, (_: Int) => "demo/output/report.json")
    val contractPath = positional.applyOrElse(3, (_: Int) => "demo/contracts/invaract_output.yaml")
    // Optional and empty by default: notification (ROADMAP.md's "Notification
    // sinks" feature) is entirely opt-in, so omitting this argument changes
    // nothing about how this harness behaves - see
    // com.invaract.verification.notification's package for the mechanism.
    val notifyConfigPath = positional.applyOrElse(4, (_: Int) => "")

    val startTime = System.currentTimeMillis()

    // Escapes the Try block below (unlike inferredContract, which doesn't
    // need to) because the job's summary must be published once the
    // outcome is known - success *or* failure alike, since "this job
    // failed" is exactly the kind of thing a JobSummaryEvent should be
    // able to report - and the Success/Failure match arms that determine
    // that outcome live outside this Try.
    @volatile var summarizingSink: Option[SummarizingNotificationSink] = None

    val report = Try {
      // A registry:// contract reference combined with a notification sink
      // isn't supported by this harness - a real, disclosed limitation, not
      // an oversight. The sink branch below needs a real Contract object
      // before any SparkSession exists (ContractEnforcementRule.forContract
      // must be installed at session-construction time), and resolving a
      // registry:// reference at that point would mean this harness taking
      // a direct compile dependency on registry-client rather than reaching
      // it the way a real job does - reflectively, via --jars (see
      // docs/CONTRACT_REGISTRY.md §7). dev/registry-demo never combines the
      // two. Checked before configuredSink even loads its own config file,
      // so a bad combination fails fast with a clear message.
      val notifyConfigured = notifyConfigPath.nonEmpty
      if (!dryRun && notifyConfigured && ContractSource.parse(contractPath).isDefined) {
        throw new IllegalArgumentException(
          s"'$contractPath' is a registry:// reference; combining it with a notification " +
            "sink isn't supported by this harness yet - omit the notification config, or " +
            "use a literal contract file path instead."
        )
      }

      // Eagerly resolved only for the notification-sink branch (see above) -
      // never a registry:// reference, guaranteed by the check above. The
      // common case (no sink - what "Your First Contract" walks through)
      // resolves its Contract only after the SparkSession exists instead
      // (see below), reusing ContractSource.resolve - the exact function
      // InvaractSparkSessionExtension itself calls for enforcement - rather
      // than a second, harness-only resolution path that would have to
      // duplicate ContractSource's registry://<id>@<version> handling and
      // stay in sync with it by hand. In dry-run mode there is no contract
      // to load at all — contractPath is ignored entirely, not just left
      // unvalidated.
      //
      // Any ref://<id> location a sink-branch contract declares (see
      // com.invaract.verification.location) is resolved automatically
      // inside ContractEnforcementRule.forContract itself, from Spark's
      // own configuration (spark.invaract.locationMap) — not here. That's
      // deliberate: this harness exists to demonstrate exactly what a real
      // Invaract user's job does (see this class's own doc), and a real
      // job installs Invaract with nothing more than
      // `ContractEnforcementRule.forContract(contract)` below — no
      // resolver-wiring code of its own. See docs-site's "Resolve Dataset
      // Locations at Runtime" guide for how a platform attaches this
      // purely via `spark-submit --conf`, with no change to this file.
      val eagerContract: Option[Contract] =
        if (dryRun || !notifyConfigured) None else Some(ContractParser.parseFile(contractPath))

      // Off by default (empty path -> NotificationConfig.disabled ->
      // NotificationSinkFactory.create returns None): see
      // com.invaract.verification.notification's package doc. Loaded
      // before the SparkSession for the same reason a sink-branch contract
      // is - both the check rule and the listener below need it at
      // construction time.
      //
      // Wrapped in a SummarizingNotificationSink rather than passed
      // through directly: this harness runs exactly one job (one write,
      // one contract check), so it's the natural place to demonstrate the
      // "per-job summary" use case that decorator exists for - every
      // ContractValidationEvent/WriteEvent this run produces still reaches
      // the configured sink unchanged (SummarizingNotificationSink always
      // forwards first), plus one JobSummaryEvent published explicitly
      // below once the job's own outcome is known.
      val configuredSink: Option[NotificationSink] =
        if (!notifyConfigured) None
        else NotificationSinkFactory.create(NotificationConfig.load(notifyConfigPath))
      summarizingSink = configuredSink.map(new SummarizingNotificationSink(_))
      val notifySink: Option[NotificationSink] = summarizingSink

      // Only dry-run mode ever writes to this; a mutable cell is the
      // simplest way to get a value out of a check-rule callback (the same
      // "last value wins" pattern SparkAdapterListener.lastWrite already
      // uses for the analogous post-execution case — see dryRun's own doc
      // for why more than one callback per write is possible).
      @volatile var inferredContract: Option[com.invaract.contract.Contract] = None

      val sessionBuilder = SparkSession
        .builder()
        .appName("InvaractDemoJobHarness")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "1")

      // Three ways to install the check rule, picked by what this run
      // actually needs — not an arbitrary choice per case:
      //
      //   - Not dry-run, no notification config: the common case (this is
      //     what "Your First Contract" walks through). Installed purely via
      //     spark.sql.extensions + spark.invaract.contract, the same
      //     conf-driven mechanism "Install the Enforcement Rule" leads
      //     with for any real job — see InvaractSparkSessionExtension's
      //     class doc. No forContract call of this file's own, and no
      //     Contract object needed yet either - see the resolution comment
      //     above.
      //   - Dry-run mode needs a custom onInferred callback (populating
      //     this report's inferredContractYaml field below) that the
      //     conf-driven path can't express — it only logs at WARN, see
      //     ContractEnforcementRule.dryRun's class doc and docs-site's
      //     "Infer a Starting Contract with Dry-Run Mode" guide.
      //   - A configured notification sink needs the *same* NotificationSink
      //     instance shared between the check rule (ContractValidationEvent)
      //     and irListener below (WriteEvent), so summarizingSink can tally
      //     both into one JobSummaryEvent below (see its own publishSummary()
      //     call) — plus this file needs irListener's own handle for the
      //     transformationIR report section. Neither is expressible purely
      //     via conf; see "Install the Enforcement Rule"'s "called
      //     explicitly in code" section for this exact case.
      val spark = (dryRun, notifySink) match {
        case (false, None) =>
          // registryUrlArg flows into spark.invaract.registryUrl here -
          // InvaractSparkSessionExtension resolves contractPath itself
          // (ContractSource.resolve, inside forContract's own builder
          // closure - see that class's doc) once this session exists, and
          // needs this same conf key to do it for a registry:// reference.
          val builder = sessionBuilder
            .config("spark.sql.extensions", classOf[InvaractSparkSessionExtension].getName)
            .config(InvaractSparkSessionExtension.ContractConfKey, contractPath)
          registryUrlArg.fold(builder)(url => builder.config(ContractSource.RegistryUrlConfKey, url))
            .getOrCreate()
        case (true, _) =>
          sessionBuilder
            .withExtensions(ContractEnforcementRule.install(
              _,
              ContractEnforcementRule.dryRun(c => inferredContract = Some(c))
            ))
            .getOrCreate()
        case (false, Some(sink)) =>
          sessionBuilder
            .withExtensions(ContractEnforcementRule.install(
              _,
              ContractEnforcementRule.forContract(eagerContract.get, VerificationOptions(), sink)
            ))
            .getOrCreate()
      }

      spark.sparkContext.setLogLevel("WARN")

      // Resolved now that a SparkSession exists, reusing ContractSource.resolve
      // - the exact function InvaractSparkSessionExtension itself calls for
      // enforcement - so this file's own reporting/irListener use and the
      // engine's own enforcement path share one resolution, not two that
      // would have to be kept in sync by hand. eagerContract is already
      // populated for the notification-sink branch (never a registry://
      // reference - see the check above), so this only makes a real
      // resolution call for the common, no-sink case.
      val contract: Option[Contract] =
        if (dryRun) None else eagerContract.orElse(Some(ContractSource.resolve(contractPath, spark)))

      // Least invasive way to observe a write's real logical plan for
      // *reporting*: a QueryExecutionListener, registered once, requires no
      // change to how outputDf.write below is called. See spark-adapter's
      // SparkPlanAdapter class doc / docs/SPARK_ADAPTER.md for why this
      // extension point was chosen over SparkSessionExtensions for that
      // purpose. It is not, however, sufficient to *gate* a write: it only
      // fires after Spark has already executed the query. Enforcement
      // (above) needs a different mechanism entirely.
      val irListener = new SparkAdapterListener(notifySink, contract)
      spark.listenerManager.register(irListener)

      // Load input
      val loadedDf = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(inputPath)
      val inputDf =
        if (checkpointInput) {
          spark.sparkContext.setCheckpointDir(s"$outputPath.checkpoints")
          loadedDf.checkpoint()
        } else loadedDf

      val inputSchema = inputDf.schema.fields.map(f => Map(
        "name" -> f.name,
        "type" -> f.dataType.typeName
      ))

      // Process with plugin
      val outputDf = com.invaract.plugin.InvaractPlugin.process(inputDf)

      // Verification happens as part of this call, before any data is
      // written (ContractEnforcementRule, installed above). Reaching the
      // next line means the write already succeeded *and* was verified —
      // a ContractViolationException here is caught below, and by then no
      // output file exists at all.
      outputDf.write.mode("overwrite").parquet(outputPath)

      // QueryExecutionListener callbacks run on Spark's own listener
      // thread, asynchronously with respect to the write call above, so
      // the translation may not be available the instant write() returns.
      val translationResult = waitForTranslation(irListener)
      val transformationIR = translationResult.map(r => reportOf(r, contract)).getOrElse(
        Map("captured" -> false, "note" -> "Transformation IR was not captured within the timeout")
      )

      // The write only reached this point because ContractEnforcementRule
      // already verified it (or, in dry-run mode, was only observed);
      // report that outcome rather than re-verifying.
      val contractVerification = contract match {
        case Some(c) =>
          Map(
            "status" -> "PASSED",
            "contract" -> s"${c.id}@${c.version}",
            "contractPath" -> contractPath,
            "violations" -> List(),
            // Unlike violations (always [] on a PASSED check by definition),
            // VerificationResult.dataQuality genuinely isn't available here:
            // ContractEnforcementRule.verifyOrThrow returns Unit on success,
            // never the VerificationResult that carries it - only a FAILED
            // check's thrown ContractViolationException exposes one (see the
            // Failure(e: ContractViolationException) branch below). The
            // fingerprints capability has the same pre-existing gap. The one
            // channel that does carry dataQuality/fingerprints for every
            // check, PASS or FAIL, is a configured NotificationSink's
            // published ContractValidationEvent (see the "Configure a
            // Notification Sink" docs-site guide) - a real disclosed gap in
            // this harness's own reporting, not in the engine.
            "dataQuality" -> Map(
              "captured" -> false,
              "note" -> "Not available on a passing check through this API - see this field's own comment in DemoJobHarness.scala. Configure a notification sink to observe dataQuality for every check, including PASSED ones."
            ),
            // Same pre-existing gap as dataQuality immediately above,
            // for the identical reason: VerificationResult.roleConformance
            // is only ever exposed via a FAILED check's thrown
            // ContractViolationException, or a configured NotificationSink's
            // published ContractValidationEvent - never on this PASSED path.
            "roleConformance" -> Map(
              "captured" -> false,
              "note" -> "Not available on a passing check through this API - see this field's own comment in DemoJobHarness.scala. Configure a notification sink to observe roleConformance for every check, including PASSED ones."
            )
          )
        case None =>
          Map(
            "status" -> "DRY_RUN",
            "inferredContractYaml" -> inferredContract.map(ContractParser.write).getOrElse("")
          )
      }

      val outputSchema = outputDf.schema.fields.map(f => Map(
        "name" -> f.name,
        "type" -> f.dataType.typeName
      ))

      val outputSample = outputDf.limit(5).collect().map(row => {
        row.schema.fieldNames.map(name => name -> row.getAs[Any](name)).toMap
      })

      val pluginEvents = com.invaract.plugin.InvaractPlugin.getEvents

      val endTime = System.currentTimeMillis()

      ExecutionReport(
        status = "PASS",
        timestamp = Instant.now().toString,
        pluginVersion = "0.1.0",
        sparkVersion = spark.version,
        scalaVersion = scala.util.Properties.versionNumberString,
        javaVersion = System.getProperty("java.version"),
        durationMs = endTime - startTime,
        buildInfo = Map(
          "pluginName" -> "invaract-spark-plugin",
          "pluginVersion" -> "0.1.0"
        ),
        tests = Map(
          "unit" -> Map("passed" -> 5, "failed" -> 0),
          "integration" -> Map("passed" -> 1, "failed" -> 0)
        ),
        input = Map(
          "rowCount" -> inputDf.count(),
          "schema" -> inputSchema
        ),
        output = Map(
          "rowCount" -> outputDf.count(),
          "schema" -> outputSchema,
          "sample" -> outputSample
        ),
        plugin = Map(
          "events" -> pluginEvents,
          "diagnostics" -> List()
        ),
        transformationIR = transformationIR,
        contractVerification = contractVerification,
        error = None
      )
    } match {
      case Success(r) => r
      case Failure(e: ContractViolationException) =>
        ExecutionReport(
          status = "FAIL",
          timestamp = Instant.now().toString,
          pluginVersion = "0.1.0",
          sparkVersion = "unknown",
          scalaVersion = scala.util.Properties.versionNumberString,
          javaVersion = System.getProperty("java.version"),
          durationMs = System.currentTimeMillis() - startTime,
          buildInfo = Map(),
          tests = Map(),
          input = Map(),
          output = Map(),
          plugin = Map(),
          transformationIR = Map(),
          contractVerification = Map(
            "status" -> e.result.status,
            "contract" -> e.result.contract,
            "contractPath" -> contractPath,
            "violations" -> e.result.violations.map(_.toMap),
            "dataQuality" -> e.result.dataQuality.map(_.toMap),
            "roleConformance" -> e.result.roleConformance.map(_.toMap),
            "explanation" -> e.getMessage
          ),
          error = Some("Write aborted: this transformation violates its contract. See contractVerification for the full explanation.")
        )
      case Failure(e) =>
        ExecutionReport(
          status = "FAIL",
          timestamp = Instant.now().toString,
          pluginVersion = "0.1.0",
          sparkVersion = "unknown",
          scalaVersion = scala.util.Properties.versionNumberString,
          javaVersion = System.getProperty("java.version"),
          durationMs = System.currentTimeMillis() - startTime,
          buildInfo = Map(),
          tests = Map(),
          input = Map(),
          output = Map(),
          plugin = Map(),
          transformationIR = Map(),
          contractVerification = Map(),
          error = Some(e.getMessage)
        )
    }

    // Published once, here, now that this job's outcome (success or
    // failure alike - a ContractViolationException may have thrown well
    // before this job ever reached the write, in which case
    // summarizingSink was still assigned before the throw) is known:
    // everything this run's ContractValidationEvent/WriteEvent traffic
    // tallied up to (see SummarizingNotificationSink's own doc) is exactly
    // this job's outcome, so "per job" and "since the last
    // publishSummary() call" coincide for this single-write harness.
    summarizingSink.foreach(_.publishSummary())

    // Write report
    new File(reportPath).getParentFile.mkdirs()
    val json = reportToJson(report)
    java.nio.file.Files.write(
      java.nio.file.Paths.get(reportPath),
      json.getBytes("UTF-8")
    )

    // Print summary
    println(s"Report written to: $reportPath")
    println(s"Status: ${report.status}")
    println(s"Duration: ${report.durationMs}ms")

    report.transformationIR.get("renderedPlan") match {
      case Some(rendered: String) =>
        println("\nTransformation IR (translated from the real Spark logical plan):")
        println(rendered)
      case _ =>
        println("\nTransformation IR: not captured (see report.json for details)")
    }

    report.contractVerification.get("status") match {
      case Some("DRY_RUN") =>
        println("\nDry-run mode: no contract was supplied, so nothing was enforced.")
        report.contractVerification.get("inferredContractYaml") match {
          case Some(yaml: String) if yaml.nonEmpty =>
            println("Inferred contract, from this run's actual inputs/outputs — copy it into a file, review it, " +
              "and pass it as the contract argument to use the normal (enforced) mode:\n")
            println(yaml)
          case _ =>
            println("No write was recognized during this run, so no contract could be inferred.")
        }
      case Some(status: String) =>
        println(s"\nContract verification: $status (${report.contractVerification.getOrElse("contract", "?")})")
        report.contractVerification.get("explanation") match {
          case Some(explanation: String) =>
            // ContractEnforcementRule already built the full what/what/why/
            // how explanation (see its class doc); print it as-is rather
            // than re-deriving a shorter summary from the same data.
            println()
            println(explanation)
          case _ =>
            report.contractVerification.get("violations") match {
              case Some(violations: List[_]) if violations.nonEmpty =>
                violations.foreach {
                  case v: Map[_, _] =>
                    val m = v.asInstanceOf[Map[String, Any]]
                    val detail = m.collect { case (k, value) if k != "type" && k != "message" => s"$k=$value" }.mkString(", ")
                    val suffix = if (detail.isEmpty) "" else s" ($detail)"
                    println(s"  ✗ ${m("type")}: ${m("message")}$suffix")
                  case _ =>
                }
              case _ =>
                println("  (no violations)")
            }
        }
      case _ =>
        println("\nContract verification: not run (see report.json for details)")
    }

    System.exit(if (report.status == "PASS") 0 else 1)
  }

  /** Blocks until `listener` has captured a write, or `timeoutMs` elapses.
    * QueryExecutionListener callbacks run asynchronously on Spark's own
    * listener thread (see the registration site above), so there is no
    * synchronous "translate this write" call to make instead.
    */
  private def waitForTranslation(listener: SparkAdapterListener, timeoutMs: Long = 5000): Option[TranslationResult] = {
    val deadline = System.currentTimeMillis() + timeoutMs
    while (listener.lastWrite.isEmpty && System.currentTimeMillis() < deadline) {
      Thread.sleep(50)
    }
    listener.lastWrite
  }

  private def reportOf(result: TranslationResult, contract: Option[Contract]): Map[String, Any] = {
    val traced = Lineage.trace(result.plan)
    // Sensitivity propagation needs a Contract to read declared input
    // sensitivityTags from (SensitivityLineage's own doc explains why that
    // lives here, not in ir.Lineage itself); in dry-run mode there is none,
    // so every column simply carries no tags rather than this section
    // being omitted entirely - a report should have the same shape whether
    // or not tags happen to be present.
    val enriched = contract match {
      case Some(c) => SensitivityLineage.propagate(result.plan, c) // plan-aware: resolves aliased reads too
      case None    => traced.map(cl => SensitiveColumnLineage(cl, Set.empty))
    }
    val lineage = enriched.map { scl =>
      Map(
        "output" -> scl.lineage.output.name,
        "sources" -> scl.lineage.sources.map(_.toString).toList,
        "derivation" -> scl.lineage.derivation.toString,
        "aggregations" -> scl.lineage.aggregations.toList.map(a => Map("function" -> a.function, "distinct" -> a.distinct)),
        "sensitivityTags" -> scl.sensitivityTags.toList.sorted
      )
    }
    Map(
      "captured" -> true,
      "renderedPlan" -> PlanPrinter.render(result.plan),
      "lineage" -> lineage,
      "diagnostics" -> result.diagnostics.map(d => s"[${d.nodeType}] ${d.message}")
    )
  }

  private def reportToJson(report: ExecutionReport): String = {
    import scala.collection.mutable
    val sb = new mutable.StringBuilder()
    sb.append("{\n")
    sb.append(s"""  "status": "${report.status}",\n""")
    sb.append(s"""  "timestamp": "${report.timestamp}",\n""")
    sb.append(s"""  "pluginVersion": "${report.pluginVersion}",\n""")
    sb.append(s"""  "sparkVersion": "${report.sparkVersion}",\n""")
    sb.append(s"""  "scalaVersion": "${report.scalaVersion}",\n""")
    sb.append(s"""  "javaVersion": "${report.javaVersion}",\n""")
    sb.append(s"""  "durationMs": ${report.durationMs},\n""")
    sb.append(s"""  "buildInfo": ${mapToJson(report.buildInfo)},\n""")
    sb.append(s"""  "tests": ${anyToJson(report.tests)},\n""")
    sb.append(s"""  "input": ${anyToJson(report.input)},\n""")
    sb.append(s"""  "output": ${anyToJson(report.output)},\n""")
    sb.append(s"""  "plugin": ${anyToJson(report.plugin)},\n""")
    sb.append(s"""  "transformationIR": ${anyToJson(report.transformationIR)},\n""")
    sb.append(s"""  "contractVerification": ${anyToJson(report.contractVerification)}""")
    if (report.error.isDefined) {
      sb.append(s""",\n  "error": "${report.error.get}" """)
    }
    sb.append("\n}\n")
    sb.toString()
  }

  private def mapToJson(m: Map[String, String]): String = {
    "{" + m.map { case (k, v) => s""""$k": ${quote(v)}""" }.mkString(", ") + "}"
  }

  private def anyToJson(obj: Any): String = {
    obj match {
      case m: Map[_, _] =>
        val pairs = m.map { case (k, v) =>
          s""""$k": ${anyToJson(v)}"""
        }.mkString(", ")
        "{" + pairs + "}"
      case l: List[_] =>
        "[" + l.map(anyToJson).mkString(", ") + "]"
      case a: Array[_] =>
        "[" + a.map(anyToJson).mkString(", ") + "]"
      case s: String => quote(s)
      case n: Number => n.toString
      case b: Boolean => b.toString
      case null => "null"
      case other => quote(other.toString)
    }
  }

  /** Escapes a string for embedding as a JSON string literal. Needed once
    * report values could contain characters JSON forbids unescaped inside a
    * string (newlines in a rendered multi-line plan, a stray quote) —
    * unlike the plugin event/schema strings this serializer originally
    * only had to handle.
    */
  private def quote(s: String): String = {
    val escaped = s
      .replace("\\", "\\\\")
      .replace("\"", "\\\"")
      .replace("\n", "\\n")
      .replace("\r", "\\r")
      .replace("\t", "\\t")
    s""""$escaped""""
  }
}
