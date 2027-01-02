// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._
import scala.util.Random

/** What `ContractParser.write` writes, `parse` reads back as the same contract, whatever its text holds: a dry run's draft is the
  * contract the job is enforced with next, and its columns and locations are whatever the job has. */
class ContractRoundTripTest extends AnyFunSuite {

  private def contract(text: String): Contract = {
    val t = if (text.trim.isEmpty) "x" + text else text // a name that is blank is no name
    Contract(t, ContractVersion(1, 2, 3), text, List(Dataset(t, t, Some(text), Schema(List(Field(t, t, required = true, nullable = false))), required = false)),
      List(Dataset(t, t, None, Schema(List(
        Field(t, "string", constraints = List(FieldConstraint("equals", Map("value" -> text)), FieldConstraint("oneOf", Map("values" -> List(text, text).asJava)))),
        Field(t + "2", "struct", sensitivityTags = Set(text), properties = List(Field(t, t)))
      )), description = Some(text), derivedFrom = Some(List(t)),
        csv = Some(CsvOptions(Some(text), Some(true), Some(text), Some(text), Some(text), Some(text), Some(text), Some(text))))),
      List(ContractRule(t, Map(t + "k" -> text))), Map(t -> text, t + "m" -> Map(t -> List(text).asJava).asJava), Map(t -> text))
  }

  private def assertSame(text: String): Unit = {
    val before = contract(text)
    assert(ContractParser.parse(ContractParser.write(before)) == before, text.map(c => f"${c.toInt}%04x").mkString(" "))
  }

  test("text YAML gives a meaning to, and text it has no plain way to write") {
    List("", " ", "on", "No", "null", "~", "123", "0123", "1_000", "0x1F", "1e5", ".5", "12:30:45", "2026-12-31", "true", "=", "<<", "- a", "a: b", "a #b", "#a", "'", "\"", "\\", "a\\b",
      "'a'", "\"a\"", "{a}", "[a]", "*a", "&a", "!a", "!!binary x", "%a", "@a", "`a`", "|", ">", "?", "? a", "---", "...", " a ", "a\n", "\na", "a\nb", "a\n\n b\n", "a\tb", "\t", "\n", "a\rb", "a\r\nb",
      "\u0000", "\u0001", "a\u0007", "\u007f", "\u0085", "a\u0085b", "\u2028", "a\u2029b", "\ufeffa", "\ud83d\ude00", "\u540d\u524d", "na\u00efve", "x" * 300, "word " * 60, "a  b " * 40, "\u0001 " * 60)
      .foreach(assertSame)
  }

  test("any text at all") {
    val random = new Random(20270101)
    val pieces = Vector("a", "B", "1", " ", "  ", "\n", "\t", "\r", ":", ": ", "#", " #", "-", "- ", "'", "\"", "\\", "{", "}", "[", "]", ",", "&", "*", "!", "|", ">", "%", "@", "`", "~", "=",
      "\u0000", "\u0001", "\u001b", "\u0085", "\u00a0", "\u2028", "\u2029", "\ufeff", "\ufffd", "\ud83d\ude00", "\u00e9", "null", "true", "0", ".", "?", "<<")
    (1 to 1500).foreach(_ => assertSame(Seq.fill(1 + random.nextInt(12))(pieces(random.nextInt(pieces.size))).mkString))
  }

  test("a character made of two, wherever in the document it is, from text and from a stream") {
    (1000 to 1060).foreach { n =>
      val c = contract("x" * n + "\ud83d\ude00")
      val yaml = ContractParser.write(c)
      assert(ContractParser.parse(yaml) == c)
      assert(ContractParser.parseStream(new java.io.ByteArrayInputStream(yaml.getBytes("UTF-8"))) == c)
    }
    (0 to 1100 by 7).foreach { n =>
      val yaml = "#" + "x" * n + "\n" + "# \ud83d\ude00\ud83d\ude00\ud83d\ude00\n" * 200 + "id: p\nversion: 1.0.0\npolicies: []\n"
      assert(OrgPolicyParser.parse(yaml) != null && ContractParser.unknownKeyWarnings(yaml).size < 9)
    }
  }

  test("text written as YAML's binary is read as the text it is, as drafts were written before") {
    val yaml = ContractParser.write(contract("x")).replace("id: x", "id: !!binary |-\n  YQE=")
    assert(ContractParser.parse(yaml).id == "a\u0001")
  }

  test("a list two parts of a contract share is written twice: no YAML anchors, of which a parser takes only so many") {
    val values = List("a", "b").asJava
    val fields = (1 to 200).toList.map(i => Field(s"f$i", "string", constraints = List(FieldConstraint("oneOf", Map("values" -> values)))))
    val c = Contract("c", ContractVersion(1, 0, 0), "active", Nil, List(Dataset("o", "/o", None, Schema(fields))), Nil, Map.empty)
    val yaml = ContractParser.write(c)
    assert(!yaml.contains("*id") && !yaml.contains("&id") && ContractParser.parse(yaml) == c)
  }

  test("the contract of a job with hundreds of wide outputs, longer than SnakeYAML reads unless told to") {
    val fields = (1 to 400).toList.map(i => Field(s"a_column_with_a_long_name_$i", "decimal(38,18)", required = true, nullable = false))
    val c = Contract("c", ContractVersion(1, 0, 0), "active", Nil, (1 to 120).toList.map(i => Dataset(s"o$i", s"/out/$i", None, Schema(fields))), Nil, Map.empty)
    val yaml = ContractParser.write(c)
    assert(yaml.length > 3 * 1024 * 1024 && ContractParser.parse(yaml) == c)
  }

  test("a credential in a URL is not written, wherever the URL is, and the text around it is kept") {
    val url = "s3://key:secret@bucket/x?token=abc"
    val yaml = ContractParser.write(contract(s"see '$url' \u0001"))
    assert(!yaml.contains("secret") && !yaml.contains("abc"))
    assert(ContractParser.parse(yaml) == contract("see 's3://bucket/x' \u0001"))
  }

  test("what is written is published as it is: taking credentials out of the document again changes nothing") {
    List("s3://a@b@c/x", "s3://u:p@h/x?a=1&token=t#f", "jdbc:postgresql://h/db?user=u&password=p", "see s3://k@b, s3://k:s@b.").foreach { text =>
      val yaml = ContractParser.write(contract(text))
      assert(Locations.scrub(yaml) == yaml, text)
    }
  }

  test("numbers, whichever library they come from, and Scala's own collections") {
    val c = contract("x").copy(extensions = Map("n" -> BigDecimal("1.5"), "l" -> List(1, 2), "m" -> Map("a" -> true)))
    val back = ContractParser.parse(ContractParser.write(c)).extensions
    assert(back("n") == 1.5 && back("l") == List(1, 2).asJava && back("m") == Map("a" -> true).asJava)
  }

  test("`required` is written only when it is false, and read as true when it is absent") {
    val yaml = ContractParser.write(contract("x"))
    assert(yaml.linesIterator.count(_ == "  required: false") == 1)
    assert(ContractParser.parse(yaml).inputs.head.required == false && ContractParser.parse(yaml).outputs.head.required)
    assert(ContractParser.unknownKeyWarnings(yaml).isEmpty)
    assert(intercept[ContractParseException](ContractParser.parse(yaml.replace("  required: false", "  required: perhaps"))).getMessage.contains("required"))
  }

  test("making a dataset required, or an output not, is a breaking change; an input that no longer is asks less") {
    def changes(from: (Boolean, Boolean), to: (Boolean, Boolean)) = {
      def of(r: (Boolean, Boolean)) = { val c = contract("x"); c.copy(inputs = c.inputs.map(_.copy(required = r._1)), outputs = c.outputs.map(_.copy(required = r._2))) }
      ContractCompatibility.diff(of(from), of(to)).changes.map(c => c.path -> c.description)
    }
    assert(changes((true, true), (true, true)).isEmpty && changes((true, true), (false, true)).isEmpty && changes((false, false), (false, false)).isEmpty)
    assert(changes((false, true), (true, true)) == List("inputs.x.required" -> "Dataset 'x' is now required"))
    assert(changes((true, false), (true, true)) == List("outputs.x.required" -> "Dataset 'x' is now required"))
    assert(changes((true, true), (true, false)) == List("outputs.x.required" -> "Dataset 'x' may now be left unwritten"))
  }

  test("a quote or an escape of none, and what of an engine's CSV options a contract can declare") {
    def errors(csv: CsvOptions) = ContractValidator.validate(Contract("c", ContractVersion(1, 0, 0), "active", Nil,
      List(Dataset("o", "/o", Some("csv"), Schema(List(Field("id", "long"))), csv = Some(csv))), Nil, Map.empty)).errors
    List("", "\u0000", "'").foreach(q => assert(errors(CsvOptions(quote = Some(q), escape = Some(q))).isEmpty))
    assert(CsvText.sameCharacter("", "\u0000") && CsvText.sameCharacter("\\t", "\t") && CsvText.sameCharacter("||", "||"))
    assert(!CsvText.sameCharacter("", "\"") && !CsvText.sameCharacter("a", "b") && !CsvText.sameCharacter("||", "|") && !CsvText.sameCharacter("|", "||"))

    val fine = CsvOptions(Some("||"), Some(false), Some("latin1"), Some(""), Some("\\"), Some("NA"), Some("dd/MM/yyyy"), Some("HH:mm"))
    assert(CsvText.declarable(fine) == fine)
    val not = CsvOptions(Some(""), Some(true), Some("no-such-charset"), Some("''"), Some("\\\\"), Some(""), Some("yyyy-MM-dd #"), Some("{x}"))
    assert(errors(not).size == 6 && CsvText.declarable(not) == CsvOptions(header = Some(true), nullValue = Some("")))
    assert(errors(CsvText.declarable(not)).isEmpty)
  }
}
