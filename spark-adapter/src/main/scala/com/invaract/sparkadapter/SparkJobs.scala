// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd, SparkListenerEvent}
import org.apache.spark.sql.SparkSession

/** A client of a Spark Connect server: who it says it is, the id of its session, and when it connected. */
private[sparkadapter] final case class ConnectClient(user: String, session: String, startedMs: Long)

/** Which job a session's writes are part of, and when that job is over (docs/SPARK_ADAPTER.md, "Spark Connect").
  *
  * Normally the application is the job. A Spark Connect server is one application that runs for as long as the server does, and each
  * client that connects is a job of its own, over when its session closes. */
private[sparkadapter] object SparkJobs {

  // Held once found: the last events of a client are reported after the server has forgotten its session.
  private val clients = java.util.Collections.synchronizedMap(new java.util.WeakHashMap[SparkSession, Option[ConnectClient]]())

  /** The Spark Connect client `session` is of; `None` for any other session. */
  def clientOf(session: SparkSession): Option[ConnectClient] = clients.computeIfAbsent(session, s => ConnectClients.find(s))

  /** Runs `ended` when `client`'s session closes, or when the application ends if that comes first or there is no client: once,
    * and what is returned is then no longer attached to the application. */
  def onEnd(session: SparkSession, client: Option[ConnectClient])(ended: () => Unit): SparkListener = {
    val sc = session.sparkContext
    val listener = new SparkListener {
      private val over = new java.util.concurrent.atomic.AtomicBoolean(false)
      private def end(): Unit = if (over.compareAndSet(false, true)) try ended() finally sc.removeSparkListener(this)
      override def onApplicationEnd(end: SparkListenerApplicationEnd): Unit = this.end()
      override def onOtherEvent(event: SparkListenerEvent): Unit =
        if (client.exists(c => ConnectClients.closed(event).contains((c.user, c.session)))) end()
    }
    sc.addSparkListener(listener)
    listener
  }
}
