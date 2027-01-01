package org.apache.spark.sql.connect.service

import org.apache.spark.scheduler.SparkListenerEvent

/** Stands in for a Spark Connect server, which is not on this module's test classpath: only what `ConnectClients` reads of one. The
  * real one is checked by `.github/scripts/check_spark_connect.py`. */
object SparkConnectService {
  @volatile var sessions: Seq[SessionHolderInfo] = Nil
  object Sessions { def listActiveSessions: Seq[SessionHolderInfo] = sessions }
  def sessionManager: Sessions.type = Sessions
}
final case class SessionHolderInfo(userId: String, sessionId: String, serverSessionId: String, startTimeMs: Long)
final case class SparkListenerConnectSessionClosed(sessionId: String, userId: String) extends SparkListenerEvent
