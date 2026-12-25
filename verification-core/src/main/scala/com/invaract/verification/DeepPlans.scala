// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

/** Running Invaract's work on a plan so that a very deep plan never crashes the job.
  *
  * Translating a plan, and checking it, recurse along it, so a job of thousands of steps in a row needs more stack than a
  * thread has by default. An adapter that checks once can run the whole check with `onLargeStack` (Beam's does).
  *
  * On Spark, the check rule translates every plan Spark analyzes, not just writes (it has to, to remember what a later
  * `.checkpoint()` was made from). Translation recurses once per plan node, with larger frames than Spark's own
  * analyzer, so a plan Spark handles - a loop of a thousand `withColumn` calls before a `count()` - could exhaust the
  * thread's stack inside Invaract and fail a query that writes nothing. `attempt` reports that instead of throwing it;
  * `onLargeStack` runs the same work again on a thread whose stack is large enough for any plan Spark itself can
  * analyze. `ContractEnforcementRule` uses the two in that order and decides what an overflow on both means.
  */
private[invaract] object DeepPlans {

  /** The stack of the retry thread. Reserved address space, not memory: the JVM commits only what is used. */
  val LargeStackBytes: Long = 512L * 1024 * 1024

  /** `body` on the calling thread; `Left` if it ran out of stack. Anything else it throws is thrown. */
  def attempt[A](body: => A): Either[StackOverflowError, A] =
    try Right(body)
    catch { case e: StackOverflowError => Left(e) }

  /** `body` on a new thread with a stack of `stackBytes`, waited for; `Left` if even that ran out. Anything else
    * `body` throws (a `ContractViolationException` above all) is rethrown on the calling thread as itself, unwrapped.
    *
    * The new thread inherits the caller's inheritable thread-locals; Spark keeps the active `SparkSession` in one, so
    * `SparkSession.active` and `SQLConf.get` mean the same there as on the analyzer thread that called this.
    *
    * `stackBytes` can be smaller where work that never ends must not take the machine with it, as in tests: unwinding a full
    * stack costs the JVM several times its size in native memory (`DeepPlansSpec`).
    */
  def onLargeStack[A](body: => A, stackBytes: Long = LargeStackBytes): Either[StackOverflowError, A] = {
    @volatile var outcome: Option[Either[StackOverflowError, A]] = None
    @volatile var thrown: Option[Throwable] = None
    val worker = new Thread(
      null,
      () =>
        try outcome = Some(attempt(body))
        catch { case e: Throwable => thrown = Some(e) },
      "invaract-deep-plan",
      stackBytes
    )
    worker.start()
    worker.join()
    thrown.foreach(e => throw e)
    outcome.get
  }
}
