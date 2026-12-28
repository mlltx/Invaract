// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.apache.spark.sql.{SparkSession, TPCDSSchema}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{CharType, DataType, StringType, StructType, VarcharType}

import java.nio.file.Path
import scala.collection.JavaConverters._

/** One query of a standard benchmark. */
final case class BenchmarkQuery(suite: String, name: String, sql: String, tables: Set[String]) {
  def id: String = s"$suite-$name"
}

/** The queries of TPC-DS (99, four of them in two parts) and TPC-H (22): analytics SQL that nobody here wrote. Their text and TPC-DS's
  * tables are in Spark's own tests jar; the data is made by Trino's ports of the official generators, at the smallest scale that
  * still has something in every table. */
object BenchmarkQueries {
  private object TpcDs extends TPCDSSchema { def columns: Map[String, String] = tableColumns }

  private def resource(path: String): Option[String] =
    Option(getClass.getClassLoader.getResourceAsStream(path)).map { in =>
      try scala.io.Source.fromInputStream(in, "UTF-8").mkString finally in.close()
    }

  /** The tables `sql` names, which its text says whatever a plan of it looks like: comments and quoted text left out. */
  private def named(sql: String, tables: Set[String]): Set[String] = {
    val bare = sql.replaceAll("--[^\n]*", " ").replaceAll("'[^']*'", " ")
    val words = "(?i)(?<![.\\w])[a-z_]+(?![.\\w(])".r.findAllIn(bare).map(_.toLowerCase).toSet
    tables.intersect(words)
  }

  /** A table's name that a query gives to something of its own instead. */
  private val namedOtherwise = Map("q49" -> Set("store", "item"), "q51" -> Set("store"))

  private lazy val tpcH = io.trino.tpch.TpchTable.getTables.asScala.toList

  val all: List[BenchmarkQuery] = {
    val dsNames = (1 to 99).flatMap(n => if (Set(14, 23, 24, 39)(n)) List(s"q${n}a", s"q${n}b") else List(s"q$n")).toList
    val ds = dsNames.map(n => BenchmarkQuery("tpcds", n, resource(s"tpcds/$n.sql").getOrElse(sys.error(s"no TPC-DS $n")), Set.empty))
      .map(q => q.copy(tables = named(q.sql, TpcDs.columns.keySet) -- namedOtherwise.getOrElse(q.name, Set.empty)))
    val h = (1 to 22).toList.map(n => BenchmarkQuery("tpch", s"q$n", resource(s"tpch/q$n.sql").getOrElse(sys.error(s"no TPC-H $n")), Set.empty))
      .map(q => q.copy(tables = named(q.sql, tpcH.map(_.getTableName).toSet)))
    ds ++ h
  }

  /** Writes every table of both benchmarks under `dir`, as Parquet. */
  def createData(spark: SparkSession, dir: Path): Unit = {
    val session = io.trino.tpcds.Session.getDefaultSession.withScale(0.01)
    for (table <- io.trino.tpcds.Table.getBaseTables.asScala if TpcDs.columns.contains(table.getName)) {
      val rows = io.trino.tpcds.Results.constructResults(table, session.withTable(table)).iterator.asScala.map(_.get(0))
      save(spark, dir, "tpcds", table.getName, StructType.fromDDL(TpcDs.columns(table.getName)), rows.map(_.asScala.toList))
    }
    for (table <- tpcH) {
      val columns = table.getColumns.asScala.toList.asInstanceOf[List[io.trino.tpch.TpchColumn[io.trino.tpch.TpchEntity]]]
      val schema = StructType.fromDDL(columns.map { c =>
        val sqlType = c.getType.getBase match {
          case io.trino.tpch.TpchColumnType.Base.IDENTIFIER => "bigint"
          case io.trino.tpch.TpchColumnType.Base.INTEGER    => "int"
          case io.trino.tpch.TpchColumnType.Base.DOUBLE     => "decimal(12,2)"
          case io.trino.tpch.TpchColumnType.Base.DATE       => "date"
          case _                                            => "string"
        }
        s"`${c.getColumnName}` $sqlType"
      }.mkString(", "))
      val rows = table.asInstanceOf[io.trino.tpch.TpchTable[io.trino.tpch.TpchEntity]].createGenerator(0.01, 1, 1).asScala
      // dbgen's own text format: every value ends with a bar
      save(spark, dir, "tpch", table.getTableName, schema, rows.iterator.map(_.toLine.split("\\|", -1).toList.take(schema.size)))
    }
  }

  /** `rows`, as text, written as a Parquet table of `schema`: through a file, because one of TPC-DS's tables has 1.9 million rows
    * at any scale. */
  private def save(spark: SparkSession, dir: Path, suite: String, table: String, schema: StructType, rows: Iterator[List[String]]): Unit = {
    val text = java.nio.file.Files.createTempFile(dir, table, ".txt")
    val out = java.nio.file.Files.newBufferedWriter(text)
    try rows.foreach(r => out.append(r.map(v => if (v == null) "" else v).mkString("|")).append('\n')) finally out.close()
    def plain(t: DataType): DataType = t match { case _: CharType | _: VarcharType => StringType; case other => other }
    spark.read.schema(StructType(schema.map(_.copy(dataType = StringType, nullable = true)))).option("sep", "|").option("quote", "").csv(text.toString)
      .select(schema.map(f => col(s"`${f.name}`").cast(plain(f.dataType)).as(f.name)): _*)
      .coalesce(1).write.parquet(dir.resolve(suite).resolve(table).toString)
    java.nio.file.Files.delete(text)
  }

  /** The tables of `suite` as `spark` finds them by name. */
  def register(spark: SparkSession, dir: Path): Unit =
    for ((suite, tables) <- List("tpcds" -> TpcDs.columns.keys.toList, "tpch" -> tpcH.map(_.getTableName))) {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $suite")
      tables.foreach(t => spark.sql(s"CREATE TABLE IF NOT EXISTS $suite.$t USING parquet LOCATION '${Harness.slashes(dir.resolve(suite).resolve(t))}'"))
    }
}
