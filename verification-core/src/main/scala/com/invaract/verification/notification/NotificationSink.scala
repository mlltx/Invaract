// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import com.invaract.verification.LogText
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.slf4j.LoggerFactory

/** A destination for `NotificationEvent`s. Implementations are looked up by
  * fully-qualified class name (see `NotificationConfig`/
  * `NotificationSinkFactory`) and must have a public no-arg constructor;
  * `configure` then receives whatever `sink.property.*` keys the
  * configuration file declared, before any event is ever published.
  *
  * A custom sink (e.g. one that calls out to a message queue or an HTTP
  * endpoint) is ordinary user code outside this module — nothing here
  * requires it to live in `com.invaract.verification`.
  */
trait NotificationSink {

  /** Called exactly once, right after construction, with this sink's
    * `sink.property.*` configuration (key with that prefix stripped — see
    * `NotificationConfig`). The default no-op suits a sink that needs no
    * configuration at all (`LoggingNotificationSink`).
    */
  def configure(properties: Map[String, String]): Unit = ()

  /** Publish one event. Called synchronously, on whatever thread the
    * engine itself runs on (Spark's analysis path for
    * `ContractValidationEvent`, Spark's listener thread for `WriteEvent`)
    * — a slow implementation adds real latency there. Any exception this
    * throws is caught and logged by the `SafeNotificationSink` wrapper
    * `NotificationSinkFactory.create` always returns, never allowed to
    * abort the write or check that triggered it — implementations don't
    * need their own defensive try/catch for that reason, though they may
    * still want one for their own diagnostics.
    */
  def publish(event: NotificationEvent): Unit

  /** Publish one event and return only once it has been delivered, throwing if it was not: what
    * `requireEventDelivery` asks of the sink before a write its check allowed may go on. A sink whose `publish` writes
    * synchronously and throws when it cannot (`FileNotificationSink`, `LoggingNotificationSink`) needs nothing more: the
    * default is `publish`. One whose `publish` returns before the event is delivered (`HttpNotificationSink`, a message
    * queue's) overrides it to wait for the outcome; a wrapping sink passes it on. Unlike `publish`, nothing catches what
    * this throws: the caller refuses the write.
    */
  def deliver(event: NotificationEvent): Unit = publish(event)

  /** Gives a sink that delivers asynchronously (`HttpNotificationSink`) a chance to
    * finish what it has already accepted, waiting at most `timeoutMs`. Called once,
    * at application end, by dry-run reporting - a short job can otherwise exit
    * before its last request completes and silently lose it. The default no-op
    * suits every synchronous sink. Must not throw for a delivery that failed or
    * timed out (that is already logged); it only waits.
    */
  def flush(timeoutMs: Long): Unit = ()

  /** The run `job` names has ended: the adapter knows it (Spark: the application ended; Beam: the pipeline finished;
    * Python: the job's process is ending). A sink that keeps state per run - `OpenLineageSink`, which publishes the
    * run's terminal event - closes it here; every other sink has nothing to do, the default. A wrapping sink passes it
    * on. Must not throw (the job has already ended); called at most once per run, and possibly never - a run nobody saw
    * end is closed when the process ends, if at all.
    */
  def endRun(job: Option[JobInfo]): Unit = ()
}

/** Wraps a sink so a broken or slow `publish` call (a network sink timing
  * out, an implementation bug) can never turn an otherwise-successful
  * contract check or write into a job failure — notification is a
  * best-effort side channel, not part of enforcement. Every
  * `NotificationSinkFactory.create` result is already wrapped in one of
  * these; a caller constructing a `NotificationSink` directly (e.g. in a
  * test) gets no such protection unless it wraps it itself.
  */
private[invaract] class SafeNotificationSink(delegate: NotificationSink) extends NotificationSink {
  private val logger = LoggerFactory.getLogger(classOf[SafeNotificationSink])

  override def configure(properties: Map[String, String]): Unit = delegate.configure(properties)

  override def publish(event: NotificationEvent): Unit =
    try {
      delegate.publish(event)
    } catch {
      case e: Exception =>
        logger.warn(
          LogText.oneLine(s"Notification sink ${delegate.getClass.getName} failed to publish a ${event.eventType} event; continuing without it."),
          e
        )
    }

  /** Not made safe: a delivery that fails must reach the caller, which refuses the write. */
  override def deliver(event: NotificationEvent): Unit = delegate.deliver(event)

  override def flush(timeoutMs: Long): Unit =
    try {
      delegate.flush(timeoutMs)
    } catch {
      case e: Exception =>
        logger.warn(s"Notification sink ${delegate.getClass.getName} failed to flush; continuing without it.", e)
    }

  override def endRun(job: Option[JobInfo]): Unit =
    try {
      delegate.endRun(job)
    } catch {
      case e: Exception =>
        logger.warn(s"Notification sink ${delegate.getClass.getName} failed to end a run; continuing without it.", e)
    }
}

/** Logs every event, at INFO, as a single JSON line via SLF4J — the
  * simplest possible sink, useful as a default/demonstration and for
  * environments where the enclosing application already aggregates its own
  * logs (e.g. into a log-shipping pipeline) rather than wanting a second,
  * separate delivery mechanism.
  */
class LoggingNotificationSink extends NotificationSink {
  private val logger = LoggerFactory.getLogger(classOf[LoggingNotificationSink])

  override def publish(event: NotificationEvent): Unit =
    logger.info(NotificationJson.toJson(event))
}

/** Appends every event, as a single JSON line, to a file — configured with
  * a required `path` property (i.e. `sink.property.path=...` in the
  * configuration file). Intended for local development, testing (this is
  * what `./dev/test`/`./dev/regression` use to prove real events are
  * published against a real Spark job — see `demo/notify.properties`), or
  * any environment already tailing a well-known file into wherever events
  * should ultimately land.
  *
  * Opens and closes the file on every `publish` call rather than holding a
  * writer open: this sink is invoked at most a handful of times per job
  * (once per checked write, once per completed write), so the per-call
  * open/close overhead is immaterial, and this avoids needing any
  * lifecycle hook (a `close()` this trait doesn't define) to flush a
  * held-open writer before the JVM exits.
  */
class FileNotificationSink extends NotificationSink {
  private var path: String = _

  override def configure(properties: Map[String, String]): Unit =
    path = properties.getOrElse(
      "path",
      throw new IllegalArgumentException("FileNotificationSink requires a 'path' property (sink.property.path=...)")
    )

  override def publish(event: NotificationEvent): Unit = {
    OwnerOnly.append(java.nio.file.Paths.get(path), (NotificationJson.toJson(event) + "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8))
  }
}

/** POSTs every event, as JSON, to an HTTP endpoint — configured with a
  * required `url` property (`sink.property.url=...`) and an optional
  * `timeoutMs` property (`sink.property.timeoutMs=...`, default `5000`)
  * bounding how long a single request may run. Built on
  * `java.net.http.HttpClient`, part of the JDK since Java 11 — this needs
  * no new dependency, the same reasoning `FileNotificationSink` and
  * `NotificationConfig` already give for staying dependency-free.
  *
  * Requests are sent via `HttpClient.sendAsync`, not blocking `publish`'s
  * caller on the network round-trip: `NotificationSink.publish`'s own doc
  * already warns that a slow implementation adds real latency to whatever
  * thread called it (Spark's analysis path for a `ContractValidationEvent`,
  * its listener thread for a `WriteEvent`), and this sink's entire purpose
  * is calling an external service whose latency is out of this module's
  * control. A connection failure or non-2xx response is logged at WARN
  * once the async response arrives — by then there is no longer a call
  * stack for `SafeNotificationSink` to catch an exception on, so this sink
  * does its own equivalent logging for the async case.
  *
  * Because delivery is asynchronous, a job that ends right after its last
  * `publish` can lose that request; `flush` waits (bounded) for every
  * request still in flight, and dry-run reporting calls it at application end.
  *
  * Authentication: every `sink.property.header.<Name>=<value>` is sent as a
  * request header, and `sink.property.bearerTokenEnv=<VAR>` sends
  * `Authorization: Bearer <value of environment variable VAR>`. The token is
  * deliberately read from the environment, never from the properties file:
  * that file is a deployment artifact people copy, commit and attach to
  * tickets. A named variable that is unset fails at setup, loudly, rather than
  * silently sending unauthenticated requests forever. Credentials (the bearer
  * token, and any header named like one: `PlainHttp.credentialHeader`) are
  * refused at setup over a plain `http://` URL to another machine, unless
  * `sink.property.allowPlainHttpCredentials=true` says the connection is
  * protected another way (`PlainHttp`).
  *
  * Reliability: an attempt that fails in a way another try could fix (a connection
  * failure, a timeout, `408`, `429`, any `5xx`) is retried with capped exponential backoff
  * - `sink.property.retry.maxAttempts` (default `3`, counting the first try),
  * `retry.initialBackoffMs` (`200`), `retry.backoffMultiplier` (`2.0`), `retry.maxBackoffMs`
  * (`5000`) - without ever blocking the caller. Any other non-2xx (`400`, `401`, `404`, ...)
  * is the receiver refusing this request and is not retried. An event that is given up on,
  * or is still undelivered when `flush` runs out of time at application end, is saved to
  * the dead letter if `sink.property.deadLetter.path` is set (see `deadLetterFrom`) and
  * otherwise logged and dropped. Delivery is therefore at-least-once; every event carries
  * a deterministic `eventId` (see `NotificationJson`) for the receiver to deduplicate on.
  */
class HttpNotificationSink extends NotificationSink {
  import HttpNotificationSink._

  private val logger = LoggerFactory.getLogger(classOf[HttpNotificationSink])
  private var url: String = _
  private var timeout: java.time.Duration = _
  private var client: java.net.http.HttpClient = _
  private var headers: Map[String, String] = Map.empty
  private var retryPolicy: RetryPolicy = RetryPolicy()
  private var deadLetter: Option[NotificationSink] = None
  private val pending = java.util.concurrent.ConcurrentHashMap.newKeySet[PendingDelivery]()

  /** Seam for tests: where `bearerTokenEnv` is looked up. */
  protected def environmentVariable(name: String): Option[String] = Option(System.getenv(name))

  override def configure(properties: Map[String, String]): Unit = {
    url = properties.getOrElse(
      "url",
      throw new IllegalArgumentException("HttpNotificationSink requires a 'url' property (sink.property.url=...)")
    )
    val timeoutMs = properties.get("timeoutMs") match {
      case Some(v) =>
        try {
          v.toLong
        } catch {
          case _: NumberFormatException =>
            throw new IllegalArgumentException(s"HttpNotificationSink's 'timeoutMs' property must be a number, got '$v'")
        }
      case None => 5000L
    }
    timeout = java.time.Duration.ofMillis(timeoutMs)
    client = java.net.http.HttpClient.newBuilder().connectTimeout(timeout).build()

    val configured = properties.collect {
      case (key, value) if key.startsWith(HttpNotificationSink.HeaderPrefix) =>
        key.stripPrefix(HttpNotificationSink.HeaderPrefix) -> value
    }
    val bearer = properties.get("bearerTokenEnv").map { variable =>
      val token = environmentVariable(variable).filter(_.nonEmpty).getOrElse(
        throw new IllegalArgumentException(
          s"HttpNotificationSink's 'bearerTokenEnv' names environment variable '$variable', which is not set"
        )
      )
      "Authorization" -> s"Bearer $token"
    }
    headers = configured ++ bearer
    PlainHttp.refusal("HttpNotificationSink", url, headers.keys.filter(PlainHttp.credentialHeader),
      PlainHttp.allowed("HttpNotificationSink", properties)).foreach(why => throw new IllegalArgumentException(why))
    // Validate now: HttpRequest.Builder rejects a malformed or restricted header name only
    // when it is added, which would otherwise be inside publish() - once per event, forever.
    headers.foldLeft(java.net.http.HttpRequest.newBuilder().uri(java.net.URI.create(url))) {
      case (builder, (name, value)) =>
        try builder.header(name, value)
        catch {
          case e: IllegalArgumentException =>
            throw new IllegalArgumentException(s"HttpNotificationSink has an invalid header '$name': ${e.getMessage}", e)
        }
    }

    retryPolicy = RetryPolicy.from(properties)
    deadLetter = deadLetterFrom(properties)
  }

  override def publish(event: NotificationEvent): Unit = { send(event); () }

  /** Sends `event` and waits for the outcome, retries included (at most `deliveryWaitMs`): returns once the endpoint has
    * accepted it, and throws when it was given up on (it is in the dead letter then, if one is configured) or was still
    * not delivered when the wait ran out (it is handed to the dead letter then). */
  override def deliver(event: NotificationEvent): Unit = {
    val delivery = send(event)
    val delivered =
      try delivery.result.get(deliveryWaitMs, java.util.concurrent.TimeUnit.MILLISECONDS).booleanValue()
      catch {
        case _: java.util.concurrent.TimeoutException =>
          abandon(delivery)
          false
      }
    if (!delivered) throw new IllegalStateException(s"HttpNotificationSink could not deliver a ${event.eventType} event to $url")
  }

  /** How long `deliver` waits: every attempt's request timeout and the longest backoff between attempts. */
  private[notification] def deliveryWaitMs: Long = retryPolicy.maxAttempts * (timeout.toMillis + retryPolicy.maxBackoffMs)

  private def send(event: NotificationEvent): PendingDelivery = {
    val builder = java.net.http.HttpRequest
      .newBuilder()
      .uri(java.net.URI.create(url))
      .timeout(timeout)
      .header("Content-Type", "application/json")
    val request = headers
      .foldLeft(builder) { case (b, (name, value)) => b.header(name, value) }
      .POST(java.net.http.HttpRequest.BodyPublishers.ofString(NotificationJson.toJson(event)))
      .build()

    val delivery = new PendingDelivery(event)
    pending.add(delivery)
    delivery.result = attempt(request, delivery, 1)
    delivery.result.whenComplete { (_, _) => pending.remove(delivery); () }
    delivery
  }

  /** One attempt, then - if it failed in a way another try could fix - the next, after a
    * backoff; completes, `true` once the event is delivered, `false` once it is given up on. Tracking the whole
    * chain (not a single request) is what lets `flush` wait for retries too.
    */
  private def attempt(
      request: java.net.http.HttpRequest,
      delivery: PendingDelivery,
      attemptNumber: Int
  ): java.util.concurrent.CompletableFuture[java.lang.Boolean] =
    if (delivery.abandoned.get()) java.util.concurrent.CompletableFuture.completedFuture[java.lang.Boolean](false)
    else
      client
        .sendAsync(request, java.net.http.HttpResponse.BodyHandlers.discarding())
        .handle[Option[Failure]] { (response, throwable) =>
          // `response` is null exactly when `throwable` is set; statusCode is by-name so it is
          // never read in that case.
          failureOf(throwable, response.statusCode(), delivery.event.eventType, url)
        }
        .thenCompose[java.lang.Boolean] {
          case None => java.util.concurrent.CompletableFuture.completedFuture[java.lang.Boolean](true)
          case Some(failure) =>
            if (delivery.abandoned.get()) {
              // flush already handed this event to the dead letter; nothing more to do for it.
              java.util.concurrent.CompletableFuture.completedFuture[java.lang.Boolean](false)
            } else if (failure.retryable && attemptNumber < retryPolicy.maxAttempts) {
              logger.debug(LogText.oneLine(s"${failure.message}; retrying (attempt ${attemptNumber + 1} of ${retryPolicy.maxAttempts})"))
              val wait = retryPolicy.backoffMs(attemptNumber)
              java.util.concurrent.CompletableFuture
                .supplyAsync[Void](
                  () => null,
                  java.util.concurrent.CompletableFuture.delayedExecutor(wait, java.util.concurrent.TimeUnit.MILLISECONDS)
                )
                .thenCompose[java.lang.Boolean](_ => attempt(request, delivery, attemptNumber + 1))
            } else {
              giveUp(delivery.event, failure, attemptNumber)
              java.util.concurrent.CompletableFuture.completedFuture[java.lang.Boolean](false)
            }
        }

  private def giveUp(event: NotificationEvent, failure: Failure, attempts: Int): Unit = {
    logger.warn(
      LogText.oneLine(s"${failure.message} (gave up after $attempts attempt(s)" +
        (if (deadLetter.isDefined) "; saved to the dead letter" else "; no deadLetter.path configured, so it is dropped") + ")"),
      failure.cause
    )
    toDeadLetter(event)
  }

  /** Gives up on `delivery` and hands it to the dead letter, unless something already did: `true` if this call did. */
  private def abandon(delivery: PendingDelivery): Boolean =
    delivery.abandoned.compareAndSet(false, true) && { toDeadLetter(delivery.event); true }

  private def toDeadLetter(event: NotificationEvent): Unit =
    deadLetter.foreach { sink =>
      try sink.publish(event)
      catch { case e: Exception => logger.warn(LogText.oneLine(s"HttpNotificationSink could not write a ${event.eventType} event to its dead letter: $e")) }
    }

  /** Waits (bounded by `timeoutMs`) for every event still being delivered, retries
    * included. Whatever has not finished when the time is up is handed to the dead
    * letter right then, because a JVM that is about to exit would otherwise take it
    * with it. That can, rarely, send an event twice (the request completes just after
    * being handed over): delivery is at-least-once, which is what `eventId` is for.
    */
  override def flush(timeoutMs: Long): Unit = {
    val deadline = System.nanoTime() + timeoutMs * 1000000L
    pending.asScala.toList.foreach { delivery =>
      val remainingMs = (deadline - System.nanoTime()) / 1000000L
      // Mutation testing: this guard's `>=` and always-true mutants survive by design - they are
      // equivalent. `get` with a zero or negative timeout just times out at once, which the catch
      // below already swallows; the guard only skips that pointless call once the deadline has passed.
      if (remainingMs > 0) {
        // Whether it succeeded or failed was already logged by the delivery chain itself; this only waits.
        try delivery.result.get(remainingMs, java.util.concurrent.TimeUnit.MILLISECONDS)
        catch { case _: Exception => () }
      }
    }
    val stragglers = pending.asScala.toList.filter(d => !d.result.isDone && abandon(d))
    if (stragglers.nonEmpty) {
      logger.warn(
        s"HttpNotificationSink still had ${stragglers.size} undelivered event(s) at shutdown" +
          (if (deadLetter.isDefined) "; saved them to the dead letter" else "; no deadLetter.path configured, so they are dropped")
      )
    }
  }
}

private[notification] object HttpNotificationSink {
  val HeaderPrefix = "header."
  val DeadLetterPrefix = "deadLetter."

  /** One event on its way: `result` completes when it is delivered or given up on;
    * `abandoned` is set by `flush` once it has been handed to the dead letter, so a late
    * failure does not hand it over a second time.
    */
  final class PendingDelivery(val event: NotificationEvent) {
    @volatile var result: java.util.concurrent.CompletableFuture[java.lang.Boolean] = _
    val abandoned = new java.util.concurrent.atomic.AtomicBoolean(false)
  }

  /** Why one attempt failed, and whether trying again could help. */
  final case class Failure(message: String, retryable: Boolean, cause: Throwable)

  /** `None` for a delivered (2xx) attempt. Retryable: a connection failure or timeout, `408`,
    * `429`, and any `5xx` - things that can be different a moment later. Any other non-2xx
    * (`400`, `401`, `403`, `404`, `422`, ...) is the receiver rejecting this request, which a
    * retry cannot change, so it goes straight to the dead letter. `statusCode` is by-name for
    * the same reason `failureMessage`'s is.
    */
  def failureOf(throwable: Throwable, statusCode: => Int, eventType: String, url: String): Option[Failure] =
    failureMessage(throwable, statusCode, eventType, url).map { message =>
      Failure(message, retryable = throwable != null || isRetryableStatus(statusCode), cause = throwable)
    }

  def isRetryableStatus(status: Int): Boolean = status == 408 || status == 429 || status / 100 == 5

  /** `retry.maxAttempts` counts the first try (so `1` means no retries). Backoff before
    * attempt `n + 1` is `initialBackoffMs * backoffMultiplier^(n - 1)`, capped at `maxBackoffMs`.
    */
  final case class RetryPolicy(
      maxAttempts: Int = 3,
      initialBackoffMs: Long = 200L,
      backoffMultiplier: Double = 2.0,
      maxBackoffMs: Long = 5000L
  ) {
    def backoffMs(attemptNumber: Int): Long =
      math.min(maxBackoffMs.toDouble, initialBackoffMs * math.pow(backoffMultiplier, (attemptNumber - 1).toDouble)).toLong
  }

  object RetryPolicy {
    def from(properties: Map[String, String]): RetryPolicy = {
      val defaults = RetryPolicy()
      def number[T](key: String, default: T, parse: String => T, valid: T => Boolean, expectation: String): T =
        properties.get(key) match {
          case None => default
          case Some(raw) =>
            val parsed =
              try Some(parse(raw.trim))
              catch { case _: NumberFormatException => None }
            parsed.filter(valid).getOrElse(
              throw new IllegalArgumentException(s"HttpNotificationSink's '$key' property must be $expectation, got '$raw'")
            )
        }
      val maxAttempts = number[Int]("retry.maxAttempts", defaults.maxAttempts, _.toInt, _ >= 1, "a whole number >= 1")
      val initial = number[Long]("retry.initialBackoffMs", defaults.initialBackoffMs, _.toLong, _ >= 0L, "a number >= 0")
      val multiplier = number[Double]("retry.backoffMultiplier", defaults.backoffMultiplier, _.toDouble, _ >= 1.0, "a number >= 1")
      val maxBackoff = number[Long]("retry.maxBackoffMs", defaults.maxBackoffMs, _.toLong, _ >= 0L, "a number >= 0")
      RetryPolicy(maxAttempts, initial, multiplier, maxBackoff)
    }
  }

  /** The dead letter named by `deadLetter.path`: a plain path is appended to as a local
    * file (`FileNotificationSink`). A path with a `scheme://` (`s3a://`, `hdfs://`, `gs://`)
    * needs a sink that can write there, which depends on the engine's storage libraries, so
    * it must be named with `deadLetter.class` (the Spark adapter ships
    * `com.invaract.sparkadapter.notification.HadoopFsNotificationSink` for exactly this: one
    * object per event through Hadoop's `FileSystem`, the cluster-safe choice, since a local
    * file on a driver container disappears with the container). `deadLetter.class` also
    * overrides the local-file default for a plain path. Every `deadLetter.*` property is
    * handed to that sink with the prefix stripped (so `deadLetter.hadoop.fs.s3a.access.key`
    * reaches Hadoop's configuration, exactly as for `HadoopFsNotificationSink` itself).
    */
  def deadLetterFrom(properties: Map[String, String]): Option[NotificationSink] = {
    val own = properties.collect { case (k, v) if k.startsWith(DeadLetterPrefix) => k.stripPrefix(DeadLetterPrefix) -> v }
    if (own.isEmpty) None
    else {
      val path = own.getOrElse(
        "path",
        throw new IllegalArgumentException(
          "HttpNotificationSink has deadLetter.* properties but no 'deadLetter.path' (sink.property.deadLetter.path=...)"
        )
      )
      val sink: NotificationSink = own.get("class") match {
        case Some(className) => NotificationSinkFactory.instantiate(className)
        case None if path.contains("://") =>
          throw new IllegalArgumentException(
            s"deadLetter.path '$path' has a scheme, which needs a sink that can write there: name one with " +
              "deadLetter.class (Spark: com.invaract.sparkadapter.notification.HadoopFsNotificationSink)"
          )
        case None => new FileNotificationSink
      }
      sink.configure(own)
      Some(sink)
    }
  }

  /** The decision of *whether* (and what) to log, pulled out of `publish`'s
    * async callback so it's directly unit-testable: a mutation on the
    * status-code/throwable branches there is a real behavioral bug (log a
    * genuine failure, or don't), not a `StringLiteral` mutant on message
    * text, so CLAUDE.md's mutation-testing bar requires it actually be
    * killed — asserting only "no exception, no crash" (the shape every
    * other async-callback test here was limited to before this existed)
    * never observes which branch ran. `statusCode` is by-name specifically
    * so a test can pass a literal that would blow up if evaluated (proving
    * the `throwable != null` branch never touches it, the same short-
    * circuit `publish`'s own callback relies on when the response is
    * `null` on failure).
    */
  private[notification] def failureMessage(throwable: Throwable, statusCode: => Int, eventType: String, url: String): Option[String] =
    if (throwable != null) {
      Some(s"HttpNotificationSink failed to publish a $eventType event to $url")
    } else if (statusCode / 100 != 2) {
      Some(s"HttpNotificationSink got HTTP $statusCode publishing a $eventType event to $url")
    } else {
      None
    }
}

/** Wraps a sink to also tally `WriteEvent`/`ContractValidationEvent` traffic
  * and, on demand via `publishSummary()`, publish one `JobSummaryEvent`
  * aggregating everything seen since construction (or since the previous
  * `publishSummary()` call — each call atomically reads and resets every
  * counter, so a second call reports only what happened *since* the first,
  * not a running cumulative total). This makes the same sink work for a
  * batch job (call `publishSummary()` once, right before the job ends) and
  * a long-running one (call it periodically for a rolling summary).
  *
  * Deliberately a decorator around an ordinary `NotificationSink`, not a
  * built-in behavior of `ContractEnforcementRule`/`SparkAdapterListener`
  * themselves: they publish `ContractValidationEvent`/`WriteEvent` as each
  * one happens and have no natural "the job is over" moment of their own
  * to hook — the caller wiring a sink into their job already knows exactly
  * when that is (e.g. `DemoJobHarness` calling `publishSummary()` right
  * before `spark.stop()`), so it's cheaper and more flexible to let them
  * decide than to guess at a Spark lifecycle hook. Construct exactly one
  * instance and pass it as the `sink` to *both*
  * `ContractEnforcementRule.forContract` and `new SparkAdapterListener` -
  * two separate instances would each only see half the job's events.
  *
  * `runId`/`job`/`metadata` on the published summary come from whichever
  * event most recently supplied a non-empty value - `orElse`/plain
  * reassignment, not `getOrElse`, so an event that happens not to carry an
  * `runId` (there is no such real code path today, but nothing
  * enforces there never will be) doesn't blank out an already-known one.
  */
class SummarizingNotificationSink(delegate: NotificationSink) extends NotificationSink {
  override def endRun(job: Option[JobInfo]): Unit = delegate.endRun(job)

  private val writesPublished = new java.util.concurrent.atomic.AtomicLong(0L)
  private val checksPassed = new java.util.concurrent.atomic.AtomicLong(0L)
  private val checksFailed = new java.util.concurrent.atomic.AtomicLong(0L)
  private val violationsTotal = new java.util.concurrent.atomic.AtomicLong(0L)
  private val periodStart = new java.util.concurrent.atomic.AtomicLong(System.currentTimeMillis())
  @volatile private var lastApplicationId: Option[String] = None
  @volatile private var lastJob: Option[JobInfo] = None
  @volatile private var lastMetadata: Map[String, Any] = Map.empty

  override def configure(properties: Map[String, String]): Unit = delegate.configure(properties)

  override def flush(timeoutMs: Long): Unit = delegate.flush(timeoutMs)

  override def publish(event: NotificationEvent): Unit = { tally(event); delegate.publish(event) }

  // counted once delivered: one that is not is refused, and counted through the refusal published instead
  override def deliver(event: NotificationEvent): Unit = { delegate.deliver(event); tally(event) }

  private def tally(event: NotificationEvent): Unit =
    event match {
      case e: WriteEvent =>
        writesPublished.incrementAndGet()
        lastApplicationId = e.runId.orElse(lastApplicationId)
        lastJob = e.job.orElse(lastJob)
        lastMetadata = e.metadata
      case e: ContractValidationEvent =>
        if (e.status == "PASSED") checksPassed.incrementAndGet() else checksFailed.incrementAndGet()
        violationsTotal.addAndGet(e.violations.size.toLong)
        lastApplicationId = e.runId.orElse(lastApplicationId)
        lastJob = e.job.orElse(lastJob)
        lastMetadata = e.metadata
      // a summary isn't itself summarized; dry-run events and code scans are not write/check traffic (a scan that
      // refuses a run is counted through the run's ContractValidationEvent, like any other refusal)
      case _: JobSummaryEvent | _: ContractInferenceEvent | _: DryRunSummaryEvent | _: CodeScanEvent => ()
    }

  /** Builds and publishes one `JobSummaryEvent` from everything tallied
    * since construction or the last call, then resets every counter -
    * see this class's own doc for why that reset makes both a
    * once-per-job and a periodic call pattern work with the same sink.
    */
  def publishSummary(): Unit = {
    val now = System.currentTimeMillis()
    delegate.publish(
      JobSummaryEvent(
        totalWrites = writesPublished.getAndSet(0L),
        checksPassed = checksPassed.getAndSet(0L),
        checksFailed = checksFailed.getAndSet(0L),
        totalViolations = violationsTotal.getAndSet(0L),
        durationMs = now - periodStart.getAndSet(now),
        timestamp = now,
        metadata = lastMetadata,
        runId = lastApplicationId,
        job = lastJob
      )
    )
  }
}

/** Wraps a sink to forward only the events a "just tell me when something's
  * wrong" consumer actually wants: a `ContractValidationEvent` whose
  * `status` isn't `"PASSED"`, and every `JobSummaryEvent` (a single
  * once-per-job message is never noise, whatever it says). Every
  * `WriteEvent` and every PASSED `ContractValidationEvent` is dropped
  * without reaching the delegate at all.
  *
  * For a team that wants PagerDuty or an on-call Slack channel to fire only
  * on real problems, without drowning it in the routine-success traffic a
  * job with many writes and checks otherwise produces. Compose it with any
  * other sink: `new FailureOnlyNotificationSink(new HttpNotificationSink)`,
  * or wrap a `SummarizingNotificationSink` the same way if only the
  * end-of-job summary (not every individual failure) should reach a given
  * destination.
  */
class FailureOnlyNotificationSink(delegate: NotificationSink) extends NotificationSink {
  override def endRun(job: Option[JobInfo]): Unit = delegate.endRun(job)

  override def configure(properties: Map[String, String]): Unit = delegate.configure(properties)

  override def flush(timeoutMs: Long): Unit = delegate.flush(timeoutMs)

  override def publish(event: NotificationEvent): Unit = if (forwards(event)) delegate.publish(event)

  /** An event this sink does not forward is not for its destination, so there is nothing to deliver. */
  override def deliver(event: NotificationEvent): Unit = if (forwards(event)) delegate.deliver(event)

  private def forwards(event: NotificationEvent): Boolean = event match {
    case e: ContractValidationEvent => e.status != "PASSED"
    case _: JobSummaryEvent => true
    // Anything short of a clean, undegraded inference is a "problem" for this
    // sink's purposes; the once-per-job dry-run summary, like JobSummaryEvent, always goes.
    case e: ContractInferenceEvent => e.status != InferenceStatus.Inferred
    case _: DryRunSummaryEvent => true
    // a scan that found nothing is routine; one with findings, exceptions or nothing scanned is worth a look
    case e: CodeScanEvent => e.status != CodeScanStatus.Clean
    case _: WriteEvent => false
  }
}

/** Wraps a sink to retry a failed `publish` (with capped exponential
  * backoff) before giving up, and — if every attempt fails — publishes the
  * event to `deadLetterSink` instead of letting it vanish, the way it
  * would with no retry at all: `SafeNotificationSink` (what
  * `NotificationSinkFactory.create` always wraps its result in) catches
  * and logs a `publish` failure but does not retry or persist the event
  * anywhere, since a broken sink must never be allowed to fail the write
  * or check that triggered it — this decorator sits *underneath* that
  * safety net, giving a flaky-but-usually-fine destination (a network
  * call that occasionally times out) a chance to succeed on a later
  * attempt, and giving an operator a durable record of what didn't make
  * it through even when it never does.
  *
  * Deliberately synchronous, not queued onto a background thread: a
  * bounded number of short, capped-backoff retries keeps the added
  * latency small and predictable for `publish`'s caller (Spark's own
  * analysis or listener thread — see `NotificationSink.publish`'s own
  * doc), whereas a background retry queue would need its own lifecycle
  * tied to the `SparkSession` for a benefit this module doesn't need: a
  * sink down for longer than a few short retries is expected to stay down
  * for a while, and the dead-letter sink already gives an operator
  * everything needed to replay those events later by hand — no
  * scheduled retry-from-dead-letter is attempted here.
  *
  * `deadLetterSink` is any ordinary `NotificationSink`, not a new
  * concrete type — pointing a plain `FileNotificationSink` (or
  * `HadoopFsNotificationSink`, for S3/GCS/HDFS) at a separate path is
  * enough to get a durable, replayable record, reusing the exact
  * serialization/writing this module already has rather than inventing a
  * dedicated dead-letter format.
  */
class RetryingNotificationSink(
  delegate: NotificationSink,
  deadLetterSink: NotificationSink,
  maxAttempts: Int = 3,
  initialBackoffMs: Long = 100L,
  backoffMultiplier: Double = 2.0
) extends NotificationSink {
  private val logger = LoggerFactory.getLogger(classOf[RetryingNotificationSink])

  override def configure(properties: Map[String, String]): Unit = delegate.configure(properties)

  override def flush(timeoutMs: Long): Unit = {
    delegate.flush(timeoutMs)
    deadLetterSink.flush(timeoutMs)
  }

  override def endRun(job: Option[JobInfo]): Unit = delegate.endRun(job)

  /** Pulled out so a test can override it (to a no-op, or to one that
    * records the requested duration) instead of a real test run actually
    * blocking for the full backoff — the real behavior is exactly
    * `Thread.sleep`.
    */
  protected def sleep(ms: Long): Unit = Thread.sleep(ms)

  override def publish(event: NotificationEvent): Unit = { attempts(event, delegate.publish); () }

  /** The same attempts, through the delegate's `deliver`; an event every attempt failed to deliver goes to the dead letter
    * and is not delivered, so this throws. */
  override def deliver(event: NotificationEvent): Unit =
    attempts(event, delegate.deliver).foreach(failure =>
      throw new IllegalStateException(s"RetryingNotificationSink could not deliver a ${event.eventType} event in $maxAttempts attempt(s)", failure))

  /** Up to `maxAttempts` tries of `send`; the last failure when every one failed, after the event is in the dead letter. */
  private def attempts(event: NotificationEvent, send: NotificationEvent => Unit): Option[Exception] = {
    var attempt = 1
    var backoffMs = initialBackoffMs
    var lastFailure: Option[Exception] = None
    var delivered = false
    while (!delivered && attempt <= maxAttempts) {
      try {
        send(event)
        delivered = true
      } catch {
        case e: Exception =>
          lastFailure = Some(e)
          if (attempt < maxAttempts) {
            sleep(backoffMs)
            backoffMs = (backoffMs * backoffMultiplier).toLong
          }
          attempt += 1
      }
    }
    if (!delivered) {
      logger.warn(
        s"RetryingNotificationSink exhausted $maxAttempts attempt(s) publishing a ${event.eventType} event " +
          s"to ${delegate.getClass.getName}; sending it to the dead-letter sink instead.",
        lastFailure.orNull
      )
      deadLetterSink.publish(event)
    }
    if (delivered) None else lastFailure
  }
}

/** Publishes every event to several sinks - "the contracts to the registry's endpoint,
  * and a copy to a file", or "everything to one endpoint, only the problems to another".
  * One sink class, configured entirely from the one properties file
  * `spark.invaract.notifyConfig` already names, so it attaches with
  * `spark-submit --conf` alone like any other sink:
  *
  * {{{
  * sink.enabled=true
  * sink.class=com.invaract.verification.notification.FanOutNotificationSink
  * sink.property.sinks=registry,audit
  * sink.property.registry.class=com.invaract.verification.notification.HttpNotificationSink
  * sink.property.registry.property.url=https://registry.corp.internal/inferred
  * sink.property.registry.property.bearerTokenEnv=INVARACT_TOKEN
  * sink.property.registry.statuses=INFERRED,INFERRED_DEGRADED
  * sink.property.audit.class=com.invaract.verification.notification.FileNotificationSink
  * sink.property.audit.property.path=/var/log/invaract-events.jsonl
  * }}}
  *
  * `sinks` is the ordered list of ids; each id `x` takes `x.class` (required) and
  * `x.property.*` (that sink's own `sink.property.*`, as for any sink). The optional
  * `x.statuses` is a comma-separated allow-list applied to events that carry a
  * `status` (`ContractInferenceEvent`, `ContractValidationEvent`, `CodeScanEvent`); every other event,
  * the end-of-job `DryRunSummaryEvent` included, always passes, so a destination
  * that only wants problems still learns that the job ended.
  *
  * Each target is isolated: one that throws is logged and skipped, and the others
  * still receive the event. A target that cannot be built fails at setup, like
  * any single sink does.
  */
class FanOutNotificationSink extends NotificationSink {
  private val logger = LoggerFactory.getLogger(classOf[FanOutNotificationSink])
  private var targets: List[FanOutNotificationSink.Target] = Nil

  override def configure(properties: Map[String, String]): Unit = {
    val ids = properties.get("sinks").toList.flatMap(_.split(",").map(_.trim).filter(_.nonEmpty))
    if (ids.isEmpty) {
      throw new IllegalArgumentException(
        "FanOutNotificationSink requires a 'sinks' property naming at least one target (sink.property.sinks=a,b)"
      )
    }
    ids.groupBy(identity).collectFirst { case (id, occurrences) if occurrences.size > 1 => id }.foreach { id =>
      throw new IllegalArgumentException(s"FanOutNotificationSink lists target '$id' more than once")
    }
    targets = ids.map { id =>
      val className = properties.getOrElse(
        s"$id.class",
        throw new IllegalArgumentException(s"FanOutNotificationSink target '$id' has no '$id.class' property")
      )
      val targetProperties = properties.collect {
        case (key, value) if key.startsWith(s"$id.property.") => key.stripPrefix(s"$id.property.") -> value
      }
      val statuses = properties.get(s"$id.statuses").map(_.split(",").map(_.trim).filter(_.nonEmpty).toSet).filter(_.nonEmpty)
      val sink = NotificationSinkFactory
        .create(NotificationConfig(enabled = true, sinkClassName = Some(className), properties = targetProperties))
        .get
      FanOutNotificationSink.Target(id, sink, statuses)
    }
  }

  override def publish(event: NotificationEvent): Unit =
    targets.filter(_.accepts(event)).foreach { target =>
      try target.sink.publish(event)
      catch { case NonFatal(e) => logger.warn(LogText.oneLine(s"FanOutNotificationSink target '${target.id}' failed: $e")) }
    }

  /** Delivered to every target that accepts it; the first that cannot deliver it is the failure (the others are tried too). */
  override def deliver(event: NotificationEvent): Unit = {
    val failures = targets.filter(_.accepts(event)).flatMap { target =>
      try { target.sink.deliver(event); None }
      catch { case NonFatal(e) => Some(target.id -> e) }
    }
    failures.headOption.foreach { case (id, e) => throw new IllegalStateException(s"FanOutNotificationSink target '$id' could not deliver it: $e", e) }
  }

  override def flush(timeoutMs: Long): Unit =
    targets.foreach { target =>
      try target.sink.flush(timeoutMs)
      catch { case NonFatal(e) => logger.warn(LogText.oneLine(s"FanOutNotificationSink target '${target.id}' failed to flush: $e")) }
    }

  override def endRun(job: Option[JobInfo]): Unit =
    targets.foreach { target =>
      try target.sink.endRun(job)
      catch { case NonFatal(e) => logger.warn(LogText.oneLine(s"FanOutNotificationSink target '${target.id}' failed to end a run: $e")) }
    }
}

private[notification] object FanOutNotificationSink {
  final case class Target(id: String, sink: NotificationSink, statuses: Option[Set[String]]) {
    def accepts(event: NotificationEvent): Boolean = statuses match {
      case None => true
      case Some(allowed) =>
        event match {
          case e: ContractInferenceEvent => allowed.contains(e.status)
          case e: ContractValidationEvent => allowed.contains(e.status)
          case e: CodeScanEvent => allowed.contains(e.status)
          case _ => true
        }
    }
  }
}

/** Publishes every event to each of `sinks`, in order, none of their failures reaching the others or the caller: how
  * `AttachSetup` joins the `notifyConfig` sink and the OpenLineage one. */
private[invaract] final class TeeNotificationSink(sinks: List[NotificationSink]) extends NotificationSink {
  private[invaract] def members: List[NotificationSink] = sinks

  private val logger = LoggerFactory.getLogger(classOf[TeeNotificationSink])

  override def publish(event: NotificationEvent): Unit = publish(event, sinks)

  private def publish(event: NotificationEvent, to: List[NotificationSink]): Unit =
    to.foreach { sink =>
      try sink.publish(event)
      catch { case NonFatal(e) => logger.warn(s"Notification sink ${sink.getClass.getName} failed to publish a ${event.eventType} event; continuing without it.", e) }
    }

  /** Delivered through the first sink (`AttachSetup.combine` puts the configured sink first) and published to the others,
    * as `publish` would: the OpenLineage sink that follows cannot confirm delivery before the write (`OpenLineageSink`). */
  override def deliver(event: NotificationEvent): Unit = {
    sinks.headOption.foreach(_.deliver(event))
    publish(event, sinks.drop(1))
  }

  override def flush(timeoutMs: Long): Unit =
    sinks.foreach { sink =>
      try sink.flush(timeoutMs)
      catch { case NonFatal(e) => logger.warn(s"Notification sink ${sink.getClass.getName} failed to flush; continuing without it.", e) }
    }

  override def endRun(job: Option[JobInfo]): Unit =
    sinks.foreach { sink =>
      try sink.endRun(job)
      catch { case NonFatal(e) => logger.warn(s"Notification sink ${sink.getClass.getName} failed to end a run; continuing without it.", e) }
    }
}
