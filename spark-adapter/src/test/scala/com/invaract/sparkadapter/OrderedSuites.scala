package com.invaract.sparkadapter

import sbt.testing.{Fingerprint, Framework, Runner, Task, TaskDef}

/** ScalaTest, running first the suites named after a file being mutated, then the others, each with the slow ones last.
  *
  * Only mutation testing uses it (`Test / loadedTestFrameworks` in `build.sbt`). Stryker4s is done with a mutant at the
  * first suite that fails, so the order decides how long a mutant takes, but it keeps the suites in a hash set: the order
  * the build gives them is lost, and only the framework it asks for the tests can set one.
  *
  * @param mutated names of the files being mutated, without `.scala`
  * @param seconds how long the slow suites take, by simple class name
  */
class OrderedSuites(mutated: Set[String], seconds: Map[String, Int]) extends Framework {

  /** What sbt and Stryker4s call: the build passes the rest as system properties. */
  def this() = this(OrderedSuites.listed("invaract.mutatedFiles").toSet, OrderedSuites.slowSuites)

  private val scalaTest = new org.scalatest.tools.Framework

  private[sparkadapter] def order(suite: String): (Boolean, Int, String) = {
    val name = suite.split('.').last
    (!mutated.exists(name.startsWith), seconds.getOrElse(name, 0), suite)
  }

  override def name(): String = scalaTest.name()
  override def fingerprints(): Array[Fingerprint] = scalaTest.fingerprints()

  override def runner(args: Array[String], remoteArgs: Array[String], loader: ClassLoader): Runner = {
    val runner = scalaTest.runner(args, remoteArgs, loader)
    new Runner {
      override def tasks(suites: Array[TaskDef]): Array[Task] = runner.tasks(suites.sortBy(suite => order(suite.fullyQualifiedName())))
      override def done(): String = runner.done()
      override def args(): Array[String] = runner.args()
      override def remoteArgs(): Array[String] = runner.remoteArgs()
    }
  }
}

private object OrderedSuites {
  def listed(property: String): Seq[String] = sys.props.getOrElse(property, "").split(',').toSeq.filter(_.nonEmpty)

  def slowSuites: Map[String, Int] =
    listed("invaract.slowSuites").map(_.split('=')).map(entry => entry(0) -> entry(1).toInt).toMap
}
