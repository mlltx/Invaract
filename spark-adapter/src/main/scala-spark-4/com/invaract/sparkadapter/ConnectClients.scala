package com.invaract.sparkadapter

import org.apache.spark.scheduler.SparkListenerEvent
import org.apache.spark.sql.SparkSession

import scala.util.Try

/** The clients of the Spark Connect server in this application, if it is one. By reflection: a job that is not a server need not have
  * Spark Connect on its classpath. */
private[sparkadapter] object ConnectClients {
  private val Package = "org.apache.spark.sql.connect.service"

  /** The client whose session `session` is, by the id the server gives both. */
  def find(session: SparkSession): Option[ConnectClient] = Try {
    val service = Class.forName(s"$Package.SparkConnectService$$").getField("MODULE$").get(null)
    val sessions = call[Iterable[AnyRef]](call[AnyRef](service, "sessionManager"), "listActiveSessions")
    val id = call[String](session, "sessionUUID")
    sessions.find(s => call[String](s, "serverSessionId") == id)
      .map(s => ConnectClient(call[String](s, "userId"), call[String](s, "sessionId"), call[Long](s, "startTimeMs")))
  }.toOption.flatten

  /** The user and session of the client whose session `event` says has closed. */
  def closed(event: SparkListenerEvent): Option[(String, String)] =
    if (event.getClass.getName != s"$Package.SparkListenerConnectSessionClosed") None
    else Try((call[String](event, "userId"), call[String](event, "sessionId"))).toOption

  private def call[A](on: AnyRef, method: String): A = on.getClass.getMethod(method).invoke(on).asInstanceOf[A]
}
