// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.notification.{NotificationSink, WriteEvent, WriteFieldInfo}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.streaming.WriteToStream
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryListener}

import java.util.concurrent.ConcurrentHashMap
import scala.util.Try

/** A streaming query's writes, reported as it runs: a `WriteEvent` for its first micro-batch that wrote rows, then at
  * most one every `interval` milliseconds with the rows written since the last, and a last one, with the rest, when the
  * query ends. So a long-running stream shows it is alive in an OpenLineage backend (its run gets a `RUNNING` event with
  * `outputStatistics`), every row counted once, however short its trigger (docs/LINEAGE_PRODUCTION_PLAN.md, item 7).
  *
  * A query's writes are the stream's own: what it writes and where is read from the query's write plan
  * (`WriteToStream`, `WriteCommandSupport`), or, into Kafka, from its options (`KafkaSupport`), which the stream's plan
  * does not carry. A `foreachBatch` stream is not reported here: each write its function makes is a batch write,
  * reported as one (`SparkAdapterListener`). Neither is a stream Invaract cannot place (a console or memory sink).
  *
  * The stream itself is checked once, when it starts (or, into Kafka, once per micro-batch); this reports, it never
  * refuses. Every failure here is swallowed: reporting never fails a query.
  */
private[sparkadapter] final class StreamingProgressReporter(
    session: SparkSession,
    sink: NotificationSink,
    contract: Option[String],
    interval: Long = StreamingProgressReporter.DefaultIntervalMs,
    clock: () => Long = () => System.currentTimeMillis()
) extends StreamingQueryListener {

  /** Per run of a query: where it writes, when it was last reported, and the rows written since. */
  private final class Progress(query: StreamingQuery) {
    // read at its first report, on Spark's listener thread, with this reporter's session active (SparkAdapterListener.onSuccess)
    lazy val target: Option[StreamingProgressReporter.Target] =
      SparkAdapterListener.withActiveSession(session)(StreamingProgressReporter.targetOf(query))
    var reportedAt: Option[Long] = None
    var rows: Long = 0L
  }

  private val queries = new ConcurrentHashMap[java.util.UUID, Progress]()

  /** Spark calls this while the query starts, and the others later, on a thread of its own: by then a short query can have
    * ended, and Spark no longer knows it. So the query is kept here, from its start to its end. */
  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit =
    Try(queries.put(event.runId, new Progress(session.streams.get(event.id))))

  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = Try {
    val p = event.progress
    val progress = queries.computeIfAbsent(p.runId, _ => new Progress(session.streams.get(p.id))) // started before this listened
    progress.synchronized {
      progress.rows += math.max(0L, Option(p.sink).map(_.numOutputRows).filter(_ >= 0).getOrElse(p.numInputRows))
      val due = progress.reportedAt.forall(at => clock() - at >= interval)
      if (progress.rows > 0 && due) report(progress)
    }
  }

  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = Try {
    Option(queries.remove(event.runId)).foreach(progress => progress.synchronized(if (progress.rows > 0) report(progress)))
  }

  private def report(progress: Progress): Unit = {
    progress.target.foreach { t =>
      sink.publish(WriteEvent(
        contract = contract,
        location = t.location,
        format = t.format,
        saveMode = Some("append"),
        schema = t.schema,
        timestamp = clock(),
        metadata = Map("streaming" -> true),
        rowCount = Some(progress.rows),
        runId = Some(session.sparkContext.applicationId),
        job = Some(DryRunReporter.jobInfoOf(session))
      ))
    }
    progress.reportedAt = Some(clock())
    progress.rows = 0L
  }
}

private[sparkadapter] object StreamingProgressReporter {

  /** A minute: a stream with a one-second trigger is reported 60 times an hour, not 3600, each with its rows. */
  val DefaultIntervalMs: Long = 60000L

  /** Where a stream writes, as a `WriteEvent` names it. */
  final case class Target(location: String, format: Option[String], schema: List[WriteFieldInfo])

  private val registered = java.util.Collections.newSetFromMap(new java.util.WeakHashMap[SparkSession, java.lang.Boolean]())

  /** Reports `session`'s streams to `sink`, once per session however often it is asked. */
  def installFor(session: SparkSession, sink: NotificationSink, contract: Option[String]): Unit =
    if (registered.synchronized(registered.add(session))) session.streams.addListener(new StreamingProgressReporter(session, sink, contract))

  /** `rule`, that also starts reporting `session`'s streams once it is given a plan that reads one, which every stream begins
    * with. Not before: Spark keeps a session whose streams have been asked for (`SparkSession.streams`) for as long as the
    * application runs, and an application that starts a session for every user or query would keep them all. */
  def onFirstStream(session: SparkSession, sink: NotificationSink, contract: Option[String])(rule: LogicalPlan => Unit): LogicalPlan => Unit =
    plan => {
      if (plan.isStreaming) installFor(session, sink, contract)
      rule(plan)
    }

  /** Where `query` writes: its write plan's target, or its Kafka topic; `None` for a `foreachBatch` stream, a sink
    * Invaract cannot place, or a query it cannot reach. */
  def targetOf(query: StreamingQuery): Option[Target] = Try {
    val execution = query match {
      case w: SparkClasses.StreamingQueryWrapper => w.streamingQuery
      case other                                                             => other
    }
    targetOf(field[WriteToStream](execution, "plan"), Try(field[scala.collection.Map[String, String]](execution, "extraOptions")).getOrElse(Map.empty))
  }.toOption.flatten

  /** Where a stream with write plan `plan` and options `options` writes. */
  def targetOf(plan: WriteToStream, options: scala.collection.Map[String, String]): Option[Target] = {
    def fields = plan.inputQuery.schema.fields.map(f => WriteFieldInfo(f.name, f.dataType.typeName, f.nullable)).toList
    if (KafkaSupport.isSinkTable(plan.sink)) {
      def option(name: String) = options.collectFirst { case (k, v) if k.equalsIgnoreCase(name) => v }
      Some(Target(KafkaSupport.writeLocation(option)._1, Some(KafkaSupport.Format), fields))
    } else WriteCommandSupport.combined.lift(plan).filter(_.diagnostic.isEmpty).map(info => Target(info.location, info.format, fields))
  }

  private def field[A](o: AnyRef, name: String): A = {
    val f = Iterator.iterate[Class[_]](o.getClass)(_.getSuperclass).takeWhile(_ != null)
      .flatMap(c => Try(c.getDeclaredField(name)).toOption).next()
    f.setAccessible(true)
    f.get(o).asInstanceOf[A]
  }
}
