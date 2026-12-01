// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.LocationMatching

import scala.util.Try

/** Kafka topics, as Spark's Kafka connector (`spark-sql-kafka-0-10`) reads and writes them, located the way the Beam
  * adapter locates them: `<bootstrap servers>/<topic>` (`broker:9092/orders`), format `kafka`. A contract that declares
  * `orders` matches the topic on any cluster; one that declares `broker:9092/orders` only that cluster's
  * (`LocationMatching`). OpenLineage names it `kafka://broker:9092`, `orders`, as openlineage-spark does.
  *
  * Before this, every Kafka read was one dataset (its source's name, `kafka`, or its relation's text) and every Kafka
  * write another (`KafkaSourceProvider(no path)`, `KafkaTable`): a contract could not say which topic a job may read or
  * write, and every topic was one node in a lineage graph (docs/LINEAGE_PRODUCTION_PLAN.md, item 1).
  *
  * The connector's classes are private to it, so they are matched by class name and read by reflection, as JDBC's are:
  * spark-adapter has no compile-time dependency on the connector. What it reads:
  *   - a batch read (`KafkaRelation`): its consumer strategy and its options' `kafka.bootstrap.servers`;
  *   - a stream's source (`StreamingRelationV2` named `kafka`): its options;
  *   - a micro-batch's source (`KafkaMicroBatchStream`): its offset reader's consumer strategy and its Kafka parameters'
  *     `bootstrap.servers`;
  *   - a write (`SaveIntoDataSourceCommand`, a micro-batch's `WriteToMicroBatchDataSource`): its `topic` and
  *     `kafka.bootstrap.servers` options.
  *
  * The topics a read takes: each `subscribe` topic, each topic `assign` names, or a `subscribePattern` pattern as it is
  * (which topics it matches is known only when the query runs: a contract declares the pattern).
  */
private[sparkadapter] object KafkaSupport {

  val Format = "kafka"

  /** A topic's location. */
  def location(servers: Option[String], topic: String): String = LocationMatching.fromParts(servers.toSeq :+ topic)

  /** The topics a read's options name: `subscribe`'s, `assign`'s, or `subscribePattern`'s pattern. */
  def topicsOf(option: String => Option[String]): List[String] =
    option("subscribe").map(_.split(',').map(_.trim).filter(_.nonEmpty).toList)
      .orElse(option("assign").map(assignedTopics))
      .orElse(option("subscribePattern").map(p => List(p.trim)))
      .getOrElse(Nil)

  /** The topics of `assign`'s JSON (`{"orders":[0,1],"other":[0]}`): its keys, each once, in order. */
  def assignedTopics(json: String): List[String] = "\"([^\"]+)\"\\s*:".r.findAllMatchIn(json).map(_.group(1)).toList.distinct

  /** The topics a consumer strategy (`Subscribe[...]`, `Assign[...]`, `SubscribePattern[...]`) takes. */
  def topicsOf(strategy: AnyRef): List[String] = Try(strategy.getClass.getSimpleName match {
    case "SubscribeStrategy" => call[scala.collection.Seq[String]](strategy, "topics").toList
    case "AssignStrategy" => call[Array[AnyRef]](strategy, "partitions").map(call[String](_, "topic")).toList.distinct
    case "SubscribePatternStrategy" => List(call[String](strategy, "topicPattern"))
    case _                          => Nil
  }).getOrElse(Nil)

  /** The locations a batch Kafka read (`KafkaRelation`) reads; `None` for any other relation. */
  def relationLocations(relation: AnyRef): Option[List[String]] =
    if (relation.getClass.getSimpleName != "KafkaRelation") None
    else Try {
      val options = field[scala.collection.Map[String, String]](relation, "sourceOptions")
      val servers = options.collectFirst { case (k, v) if k.equalsIgnoreCase("kafka.bootstrap.servers") => v }
      topicsOf(field[AnyRef](relation, "strategy")).map(location(servers, _))
    }.toOption.filter(_.nonEmpty)

  /** The locations a stream's Kafka source reads, from its options; `None` for another source. */
  def streamSourceLocations(sourceName: String, option: String => Option[String]): Option[List[String]] =
    if (!sourceName.equalsIgnoreCase(Format)) None
    else Some(topicsOf(option).map(location(option("kafka.bootstrap.servers"), _))).filter(_.nonEmpty)

  /** The locations a micro-batch's Kafka source (`KafkaMicroBatchStream`) reads; `None` for another source. */
  def microBatchLocations(stream: AnyRef): Option[List[String]] =
    if (stream.getClass.getSimpleName != "KafkaMicroBatchStream") None
    else Try {
      val params = field[java.util.Map[String, AnyRef]](stream, "executorKafkaParams")
      val servers = Option(params.get("bootstrap.servers")).map(_.toString)
      val reader = field[AnyRef](stream, "kafkaOffsetReader")
      topicsOf(field[AnyRef](reader, "consumerStrategy")).map(location(servers, _))
    }.toOption.filter(_.nonEmpty)

  /** A Kafka write's location, from its options: its `topic` under its servers, or, with no `topic` option, its servers
    * and a diagnostic: each row's `topic` column says which topic it goes to, which no plan says before the write runs. */
  def writeLocation(option: String => Option[String]): (String, Option[String]) = {
    val servers = option("kafka.bootstrap.servers")
    option("topic") match {
      case Some(topic) => (location(servers, topic), None)
      case None =>
        (location(servers, PerRowTopic),
          Some("A Kafka write with no 'topic' option: each row's 'topic' column decides which topic it is written to, " +
            "which Invaract cannot know before the write runs. Set the 'topic' option to the topic the contract declares."))
    }
  }

  /** What a Kafka write with no `topic` option is located at: no contract can declare it, so it fails closed. */
  val PerRowTopic = "<each row's topic column>"

  /** Whether `table` is the Kafka connector's sink table (`KafkaTable`). */
  def isSinkTable(table: AnyRef): Boolean = table.getClass.getSimpleName == "KafkaTable"

  private def call[A](o: AnyRef, method: String): A = o.getClass.getMethod(method).invoke(o).asInstanceOf[A]

  /** A field `name` of `o` or of a class it extends (the connector keeps its constructor parameters as private fields). */
  private def field[A](o: AnyRef, name: String): A = {
    val f = Iterator.iterate[Class[_]](o.getClass)(_.getSuperclass).takeWhile(_ != null)
      .flatMap(c => Try(c.getDeclaredField(name)).toOption).next()
    f.setAccessible(true)
    f.get(o).asInstanceOf[A]
  }
}
