// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import kafka.server.{KafkaConfig, KafkaServer}
import org.apache.kafka.clients.admin.{Admin, AdminClientConfig, NewTopic}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.network.ListenerName
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.kafka.common.utils.Time
import org.apache.zookeeper.server.{ServerCnxnFactory, ZooKeeperServer}

import java.net.InetSocketAddress
import java.nio.file.{Files, Path}
import java.util.{Collections, Properties}
import scala.collection.JavaConverters._

/** A Kafka broker in this JVM, for tests: an embedded ZooKeeper and one broker in ZooKeeper mode, both on free local
  * ports, as Spark's own `KafkaTestUtils` (spark-sql-kafka-0-10's test jar) starts one, with the same few calls. It
  * replaces `KafkaTestUtils`, which Spark 3.5 compiled against Kafka 3.4 and which cannot run on the Kafka this build
  * tests with (3.9.2, for its CVE fixes: docs/CVE_REMEDIATION.md 7ae): it calls `new SystemTime()`, a class Kafka 3.9
  * made package-private (`IllegalAccessError`). Uses only Kafka's and ZooKeeper's public server API. Test sources
  * only; a copy of spark-adapter's (KafkaConnectorSpec's broker), for the corpus's Kafka jobs. */
final class KafkaTestBroker {
  private val dir: Path = Files.createTempDirectory("kafka-test-broker")
  private var zookeeper: ZooKeeperServer = _
  private var connections: ServerCnxnFactory = _
  private var server: KafkaServer = _

  def setup(): Unit = {
    zookeeper = new ZooKeeperServer(dir.resolve("zk-snap").toFile, dir.resolve("zk-log").toFile, 500)
    connections = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", 0), 64)
    connections.startup(zookeeper)
    val props = new Properties()
    Map(
      "broker.id" -> "0",
      "zookeeper.connect" -> s"127.0.0.1:${connections.getLocalPort}",
      "listeners" -> "PLAINTEXT://127.0.0.1:0", // a free port, advertised as the one bound
      "log.dirs" -> dir.resolve("logs").toString,
      "offsets.topic.replication.factor" -> "1",
      "offsets.topic.num.partitions" -> "1",
      "transaction.state.log.replication.factor" -> "1",
      "transaction.state.log.min.isr" -> "1",
      "group.initial.rebalance.delay.ms" -> "0"
    ).foreach { case (k, v) => props.put(k, v) }
    server = new KafkaServer(KafkaConfig.fromProps(props), Time.SYSTEM, None, false)
    server.startup()
  }

  /** `host:port` of the broker, for `kafka.bootstrap.servers`. */
  def brokerAddress: String = s"127.0.0.1:${server.boundPort(ListenerName.normalised("PLAINTEXT"))}"

  /** Creates `topic` and returns once the broker reports a leader for each of its partitions. */
  def createTopic(topic: String, partitions: Int): Unit = withAdmin { admin =>
    admin.createTopics(Collections.singleton(new NewTopic(topic, partitions, 1.toShort))).all().get()
    val deadline = System.currentTimeMillis() + 30000
    def ready = scala.util.Try(admin.describeTopics(Collections.singleton(topic)).allTopicNames().get().get(topic))
      .toOption.exists(d => d.partitions().size == partitions && d.partitions().asScala.forall(_.leader() != null))
    while (!ready) {
      if (System.currentTimeMillis() > deadline) throw new IllegalStateException(s"topic $topic has no leader")
      Thread.sleep(50)
    }
  }

  /** Sends each message, as the value of a record with no key, and returns once the broker has every one. */
  def sendMessages(topic: String, messages: Array[String]): Unit = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerAddress)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    val producer = new KafkaProducer[String, String](props, new StringSerializer, new StringSerializer)
    try messages.foreach(m => producer.send(new ProducerRecord[String, String](topic, m)).get())
    finally producer.close()
  }

  def teardown(): Unit = {
    if (server != null) { scala.util.Try(server.shutdown()); scala.util.Try(server.awaitShutdown()) }
    if (connections != null) scala.util.Try(connections.shutdown())
    if (zookeeper != null) scala.util.Try(zookeeper.shutdown())
    scala.util.Try(Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).iterator().asScala.foreach(Files.delete))
  }

  private def withAdmin[T](f: Admin => T): T = {
    val props = new Properties()
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokerAddress)
    val admin = Admin.create(props)
    try f(admin) finally admin.close()
  }
}
