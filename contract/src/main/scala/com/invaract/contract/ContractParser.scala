// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.yaml.snakeyaml.constructor.{AbstractConstruct, SafeConstructor}
import org.yaml.snakeyaml.nodes.{Node, ScalarNode, Tag}
import org.yaml.snakeyaml.reader.StreamReader
import org.yaml.snakeyaml.representer.{Represent, Representer}
import org.yaml.snakeyaml.{DumperOptions, LoaderOptions, Yaml}

import java.io.{File, FileInputStream, InputStream}
import scala.collection.JavaConverters._

/** Parses contract documents (YAML) into the Invaract contract object model.
  *
  * The parser is deliberately strict about structure it must interpret
  * (id, version, dataset locations, schema fields) and deliberately
  * permissive about everything else: unrecognized top-level keys are kept
  * under `Contract.extensions` rather than rejected, so the parser does not
  * need to track every concept the underlying standard (ODCS) defines in
  * order to accept a valid document.
  */
object ContractParser {

  def parse(yamlText: String): Contract = {
    val raw = loadMap(yamlSyntax(newSafeYaml().load[Any](YamlText.reader(yamlText))), "contract")
    parseContract(raw)
  }

  /** A YAML syntax error as a `ContractParseException`, keeping SnakeYAML's own description, which says where (line and
    * column) and what it expected. */
  private def yamlSyntax[T](load: => T): T =
    try load
    catch {
      case e: org.yaml.snakeyaml.error.YAMLException =>
        throw new ContractParseException(s"The contract is not valid YAML: ${e.getMessage.trim}", e)
    }

  def parseFile(path: String): Contract = parseFile(new File(path))

  def parseFile(file: File): Contract = {
    if (!file.exists()) {
      throw new ContractParseException(
        s"Contract file not found: ${file.getPath}. If a Spark job runs in cluster mode, ship the file with --files and name it by its file name."
      )
    }
    val stream = new FileInputStream(file)
    try {
      parseStream(stream)
    } catch {
      case e: ContractParseException => throw new ContractParseException(s"${file.getPath}: ${e.getMessage}", e)
      case e: Exception =>
        throw new ContractParseException(s"Failed to parse contract file: ${file.getPath}", e)
    } finally {
      stream.close()
    }
  }

  def parseStream(stream: InputStream): Contract = {
    val raw = loadMap(yamlSyntax(newSafeYaml().load[Any](YamlText.reader(stream))), "contract")
    parseContract(raw)
  }

  // Defense-in-depth, not a fix for a live gap: as of SnakeYAML 2.2 (the
  // version pinned above), `new Yaml()`'s default `TagInspector` already
  // rejects `!!`-tag-directed class resolution during composing, for both
  // the default `Constructor` and `SafeConstructor` alike - confirmed
  // empirically (both throw the identical
  // `ComposerException: Global tag is not allowed: ...` for a
  // `!!java.net.URL`-tagged document). SafeConstructor is used here anyway
  // because it doesn't rely on that TagInspector default staying in force
  // - it's a positive allowlist of YAML's built-in safe types
  // (maps/lists/scalars, everything a contract document legitimately
  // needs - see docs/CONTRACT_MODEL.md's "Contract Document Shape") rather
  // than a denylist that could be loosened by a future LoaderOptions change
  // anywhere on this call path. A fresh instance per call, like the
  // `new Yaml()` it replaces: SnakeYAML's `Yaml` is not thread-safe for
  // reuse across calls.
  private def newSafeYaml(): Yaml = {
    val options = new LoaderOptions()
    options.setCodePointLimit(MaxDocumentCharacters)
    new Yaml(new TextConstructor(options))
  }

  /** How long a contract can be. SnakeYAML stops at 3 million characters, which the contract of a job with a few hundred wide outputs
    * is longer than; a contract comes from whoever runs the job, so this is only what stops a file that is no contract at all. */
  private val MaxDocumentCharacters = 200 * 1000 * 1000

  /** `SafeConstructor`, reading `!!binary` as the text its bytes spell. YAML has no plain way to write a control character, and a
    * writer that does not use the escaped one (SnakeYAML, and so Invaract before it wrote its own, `write`) writes the text as
    * binary: a contract has no other use for it. */
  private final class TextConstructor(options: LoaderOptions) extends SafeConstructor(options) {
    yamlConstructors.put(Tag.BINARY, new AbstractConstruct {
      override def construct(node: Node): AnyRef =
        new String(
          java.util.Base64.getMimeDecoder.decode(node.asInstanceOf[ScalarNode].getValue),
          java.nio.charset.StandardCharsets.UTF_8
        )
    })
  }

  /** Writes text with a control character, or a line break YAML would read back as another one, in double quotes, where each is
    * escaped (`"\x01"`), so that what is read back is what was written. Everything else is written as SnakeYAML writes it. */
  private final class TextRepresenter(options: DumperOptions) extends Representer(options) {
    private val plain = representers.get(classOf[String])
    representers.put(classOf[String], new Represent {
      override def representData(data: Any): Node = {
        val text = data.toString
        if (StreamReader.isPrintable(text) && !text.exists(c => ReadBackDifferently.indexOf(c) >= 0)) plain.representData(data)
        else representScalar(Tag.STR, text, DumperOptions.ScalarStyle.DOUBLE_QUOTED)
      }
    })
  }

  /** Line breaks a YAML reader turns into another one, and the byte order mark, which it drops. */
  private val ReadBackDifferently = "\r\u0085\u2028\u2029\ufeff"

  /** Serializes `contract` back to a YAML document `parse`/`parseFile` can
    * read — the inverse of this object's parsing direction. Round-trips
    * through the same document shape `parseContract` expects: a contract
    * parsed and then written back (with no changes in between) always
    * parses again to an equal `Contract` - save for a credential a URL in it carries (`Locations.scrub`: a location's
    * `user:password@`, a signed URL's signature, a JDBC password), which is never written: what this writes is shown
    * to people, logged and committed.
    *
    * Exists for callers that build a `Contract` programmatically and need
    * to hand a human something they can save and edit — e.g. `spark-adapter`'s
    * dry-run mode (`ContractEnforcementRule.dryRun`), which infers a
    * starting-point contract from a real transformation's actual
    * inputs/outputs and needs to print it as a document a user can copy
    * into a real contract file, not just describe it in prose.
    */
  def write(contract: Contract): String = {
    val options = new DumperOptions()
    options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK)
    new Yaml(new TextRepresenter(options), options).dump(withoutCredentials(contractToJava(contract)))
  }

  /** `value` with each text in it rid of the credentials a URL in it carries, one text at a time: on the finished document, a URL is
    * followed by YAML's own quotes, escapes and line breaks. Every map and list is a new one, so the document never refers to one
    * from another place (`*id001`), which a reader has to look up and a parser allows only so many of. */
  private def withoutCredentials(value: Any): Any = value match {
    // until nothing is left to take out: a URL with two `@` is scrubbed again wherever the document is published
    case text: String => Iterator.iterate(text)(Locations.scrub).sliding(2).collectFirst { case Seq(a, b) if a == b => a }.get
    case map: java.util.Map[_, _] =>
      val copy = new java.util.LinkedHashMap[Any, Any]()
      map.asScala.foreach { case (key, v) => copy.put(withoutCredentials(key), withoutCredentials(v)) }
      copy
    case items: java.util.Collection[_] => new java.util.ArrayList[Any](items.asScala.map(withoutCredentials(_)).toSeq.asJava)
    case map: scala.collection.Map[_, _] => withoutCredentials(map.asJava)
    case items: Iterable[_]              => withoutCredentials(items.toSeq.asJava)
    case number: BigDecimal              => number.bigDecimal
    case other                           => other
  }

  // -- Contract -> YAML-dumpable Java structures --------------------------
  //
  // SnakeYAML's `Yaml.dump` already knows how to render plain
  // java.util.Map/List/String/Number/Boolean values - the exact shape
  // `loadMap`/`loadList` decode YAML *into* above. So `ContractRule.properties`
  // and `Contract.extensions` (both `Map[String, Any]` populated straight
  // from a prior `Yaml().load`, never re-typed into Scala collections
  // beyond their own top-level map - see `loadMap`'s doc) can be hollowed
  // straight back out to `java.util.Map` and handed to the dumper as-is;
  // only the parts of `Contract` that are genuine Scala case classes
  // (Dataset/Schema/Field/ContractRule's `ruleType` itself, the contract's
  // own id/version/status) need building up here.

  private def contractToJava(contract: Contract): java.util.Map[String, Any] = {
    val doc = new java.util.LinkedHashMap[String, Any]()
    doc.put("id", contract.id)
    doc.put("version", contract.version.toString)
    doc.put("status", contract.status)
    if (contract.inputs.nonEmpty) doc.put("inputs", contract.inputs.map(datasetToJava).asJava)
    contract.dataLocationPolicy.foreach(p => doc.put("dataLocationPolicy", p.toString))
    if (contract.outputs.nonEmpty) doc.put("outputs", contract.outputs.map(datasetToJava).asJava)
    if (contract.rules.nonEmpty) doc.put("rules", contract.rules.map(ruleToJava).asJava)
    if (contract.extensions.nonEmpty) doc.put("extensions", contract.extensions.asJava)
    if (contract.customRuleTypes.nonEmpty) doc.put("customRuleTypes", contract.customRuleTypes.asJava)
    doc
  }

  private def datasetToJava(dataset: Dataset): java.util.Map[String, Any] = {
    val m = new java.util.LinkedHashMap[String, Any]()
    m.put("name", dataset.name)
    m.put("location", dataset.location)
    dataset.format.foreach(m.put("format", _))
    if (dataset.schema.fields.nonEmpty) m.put("schema", schemaToJava(dataset.schema))
    dataset.saveMode.foreach(m.put("saveMode", _))
    dataset.catalog.foreach(c => m.put("catalog", catalogToJava(c)))
    dataset.description.foreach(m.put("description", _))
    dataset.datasetType.foreach(t => m.put("type", t.name))
    // An explicit empty list is meaningful ("derived from no declared
    // input"), unlike an absent key ("derived from all of them"), so this
    // is written whenever it's defined, not only when non-empty.
    dataset.derivedFrom.foreach(names => m.put("derivedFrom", names.asJava))
    dataset.partitionOverwriteMode.foreach(m.put("partitionOverwriteMode", _))
    dataset.csv.foreach(c => m.put("csv", csvToJava(c)))
    if (!dataset.required) m.put("required", Boolean.box(false)) // what an absent key does not mean
    m
  }

  private def csvToJava(csv: CsvOptions): java.util.Map[String, Any] = {
    val m = new java.util.LinkedHashMap[String, Any]()
    csv.delimiter.foreach(m.put("delimiter", _))
    csv.header.foreach(h => m.put("header", Boolean.box(h)))
    csv.encoding.foreach(m.put("encoding", _))
    csv.quote.foreach(m.put("quote", _))
    csv.escape.foreach(m.put("escape", _))
    csv.nullValue.foreach(m.put("nullValue", _))
    csv.dateFormat.foreach(m.put("dateFormat", _))
    csv.timestampFormat.foreach(m.put("timestampFormat", _))
    m
  }

  private def catalogToJava(catalog: CatalogRequirement): java.util.Map[String, Any] = {
    val m = new java.util.LinkedHashMap[String, Any]()
    m.put("required", Boolean.box(catalog.required))
    catalog.technology.foreach(m.put("technology", _))
    catalog.catalogName.foreach(m.put("catalogName", _))
    catalog.location.foreach(m.put("location", _))
    if (catalog.namespace.nonEmpty) m.put("namespace", catalog.namespace.asJava)
    catalog.table.foreach(m.put("table", _))
    m
  }

  private def schemaToJava(schema: Schema): java.util.Map[String, Any] = {
    val m = new java.util.LinkedHashMap[String, Any]()
    m.put("fields", schema.fields.map(fieldToJava).asJava)
    m
  }

  private def fieldToJava(field: Field): java.util.Map[String, Any] = {
    val m = new java.util.LinkedHashMap[String, Any]()
    m.put("name", field.name)
    m.put("type", field.fieldType)
    m.put("required", Boolean.box(field.required))
    m.put("nullable", Boolean.box(field.nullable))
    // Sorted, not insertion-order: Set's iteration order is only
    // guaranteed stable for the small literal-Set implementations Scala
    // uses up to 4 elements, so a fifth tag would make write()'s output
    // depend on hash order - sorting keeps round-tripping deterministic
    // regardless of how many tags a field carries.
    if (field.sensitivityTags.nonEmpty) m.put("sensitivityTags", field.sensitivityTags.toList.sorted.asJava)
    if (field.properties.nonEmpty) m.put("properties", field.properties.map(fieldToJava).asJava)
    if (field.constraints.nonEmpty) m.put("constraints", field.constraints.map(fieldConstraintToJava).asJava)
    if (field.partitioned) m.put("partitioned", Boolean.box(true))
    field.partitionKeyPosition.foreach(p => m.put("partitionKeyPosition", Int.box(p)))
    m
  }

  private def fieldConstraintToJava(constraint: FieldConstraint): java.util.Map[String, Any] = {
    val m = new java.util.LinkedHashMap[String, Any]()
    m.put("type", constraint.constraintType)
    m.putAll(constraint.properties.asJava)
    m
  }

  private def ruleToJava(rule: ContractRule): java.util.Map[String, Any] = {
    val m = new java.util.LinkedHashMap[String, Any]()
    m.put("type", rule.ruleType)
    m.putAll(rule.properties.asJava)
    m
  }

  private val ContractKeys = Set("id", "version", "status", "inputs", "outputs", "rules", "extensions", "customRuleTypes", "dataLocationPolicy")
  private val DatasetKeys = Set("name", "location", "format", "saveMode", "catalog", "description", "type", "derivedFrom", "schema", "partitionOverwriteMode", "csv", "required")
  private val CatalogKeys = Set("required", "technology", "catalogName", "location", "namespace", "table")
  private val SchemaKeys = Set("fields")
  private val FieldKeys = Set("name", "type", "required", "nullable", "sensitivityTags", "properties", "constraints", "partitioned", "partitionKeyPosition")

  /** Keys the Open Data Contract Standard defines that Invaract does not read. They are never reported as a typo of one
    * it does (ODCS's `roles` is not a misspelt `rules`). */
  private val OdcsKeys = Set(
    "apiVersion", "kind", "tenant", "domain", "dataProduct", "servers", "team", "roles", "support", "price",
    "slaProperties", "slaDefaultElement", "tags", "customProperties", "contractCreatedTs", "authoritativeDefinitions",
    "quality", "physicalName", "physicalType", "logicalType", "logicalTypeOptions", "businessName", "title", "unique",
    "primaryKey", "primaryKeyPosition", "classification", "examples",
    "criticalDataElement", "encryptedName", "transformSourceObjects", "transformLogic", "transformDescription",
    "dataGranularityDescription"
  )

  /** A warning for every key in the document that Invaract does not read but that is spelt close to one it does
    * (`nulable` for `nullable`, `input` for `inputs`): such a key is otherwise ignored without a word, and the setting it
    * was meant to be silently keeps its default. Other unknown keys are left alone - a contract may carry anything ODCS or
    * its authors define. A document that does not parse has no warnings here; `parse` reports why.
    */
  def unknownKeyWarnings(yamlText: String): List[ValidationIssue] = {
    def mapOf(value: Any): Map[String, Any] = value match {
      case m: java.util.Map[_, _] => m.asScala.toMap.map { case (k, v) => String.valueOf(k) -> v }
      case _                      => Map.empty
    }
    def listOf(value: Any): List[Any] = value match {
      case l: java.util.List[_] => l.asScala.toList
      case _                    => Nil
    }
    def near(path: String, raw: Map[String, Any], known: Set[String]): List[ValidationIssue] =
      raw.keys.toList.sorted.filterNot(k => known(k) || OdcsKeys(k)).flatMap { key =>
        Suggestions.closest(key, known).map { suggestion =>
          val at = if (path.isEmpty) key else s"$path.$key"
          ValidationIssue(ValidationSeverity.Warning, at, s"Unknown key '$key' is ignored. Did you mean '$suggestion'?")
        }
      }
    def fields(path: String, raw: Any): List[ValidationIssue] =
      listOf(raw).zipWithIndex.flatMap { case (item, idx) =>
        val field = mapOf(item)
        near(s"$path[$idx]", field, FieldKeys) ++ fields(s"$path[$idx].properties", field.getOrElse("properties", null))
      }
    def datasets(path: String, raw: Any): List[ValidationIssue] =
      listOf(raw).zipWithIndex.flatMap { case (item, idx) =>
        val at = s"$path[$idx]"
        val dataset = mapOf(item)
        val schema = mapOf(dataset.getOrElse("schema", null))
        near(at, dataset, DatasetKeys) ++
          near(s"$at.catalog", mapOf(dataset.getOrElse("catalog", null)), CatalogKeys) ++
          near(s"$at.schema", schema, SchemaKeys) ++
          fields(s"$at.schema.fields", schema.getOrElse("fields", null))
      }
    val root =
      try mapOf(newSafeYaml().load[Any](YamlText.reader(yamlText)))
      catch { case _: org.yaml.snakeyaml.error.YAMLException => Map.empty[String, Any] }
    near("", root, ContractKeys) ++ datasets("inputs", root.getOrElse("inputs", null)) ++ datasets("outputs", root.getOrElse("outputs", null))
  }

  private def parseContract(raw: Map[String, Any]): Contract = {
    val knownKeys = ContractKeys

    val id = requireString(raw, "id", "contract")
    val version = ContractVersion.parse(requireString(raw, "version", "contract"))
    val status = optString(raw, "status").getOrElse("active")

    val inputs = parseDatasets(raw.get("inputs"), "inputs")
    val outputs = parseDatasets(raw.get("outputs"), "outputs")
    val rules = parseRules(raw.get("rules"))

    val declaredExtensions = raw.get("extensions") match {
      case Some(m) => loadMap(m, "contract.extensions")
      case None    => Map.empty[String, Any]
    }
    // Preserve any top-level keys Invaract doesn't interpret, so contracts
    // authored against a broader standard aren't rejected outright.
    val undeclaredExtensions = raw -- knownKeys
    val extensions = undeclaredExtensions ++ declaredExtensions

    val customRuleTypes = raw.get("customRuleTypes") match {
      case Some(value) =>
        loadMap(value, "contract.customRuleTypes").map { case (ruleType, className) =>
          ruleType -> String.valueOf(className)
        }
      case None => Map.empty[String, String]
    }

    Contract(id, version, status, inputs, outputs, rules, extensions, customRuleTypes, parseDataLocationPolicy(raw, extensions))
  }

  /** The contract's `dataLocationPolicy`. Read strictly where every other unrecognised key is kept as an extension: a
    * contract that means to restrict where it runs and is silently not restricted is the one mistake this must not allow.
    * So a value that is not `<id>@<version>` is refused, and so is the key spelt another way, or put under `extensions`
    * (where a version of Invaract that does not know it would have written it back).
    */
  private def parseDataLocationPolicy(raw: Map[String, Any], extensions: Map[String, Any]): Option[DataLocationPolicyRef] = {
    extensions.keys.toList.sorted.find(k => MeansDataLocationPolicy(k.toLowerCase(java.util.Locale.ROOT).filter(_.isLetter))).foreach { key =>
      throw new ContractParseException(
        s"'$key' is not read as the contract's data location policy, so it would restrict nothing: write it as a top-level 'dataLocationPolicy: <id>@<version>'."
      )
    }
    raw.get("dataLocationPolicy").map { value =>
      DataLocationPolicyRef.parse(String.valueOf(value)).getOrElse(
        throw new ContractParseException(
          s"'dataLocationPolicy' must be '<id>@<version>' with a whole-number version, such as 'uk-cloud-restricted@1', not '$value'."
        )
      )
    }
  }

  private val MeansDataLocationPolicy = Set("datalocationpolicy", "datalocationpolicies")

  private def parseDatasets(raw: Option[Any], field: String): List[Dataset] = raw match {
    case None        => Nil
    case Some(value) => parseListOf(value, field)(parseDataset)
  }

  private def parseDataset(raw: Map[String, Any], context: String): Dataset = {
    val name = requireString(raw, "name", context)
    val location = requireString(raw, "location", context)
    val format = optString(raw, "format")
    val saveMode = optString(raw, "saveMode")
    val catalog = parseCatalog(raw, context)
    val description = optString(raw, "description")
    val datasetType = optString(raw, "type").map(parseDatasetType(_, context))
    // Absent key -> None (derived from every declared input); a present
    // key -> Some, including `derivedFrom: []` -> Some(Nil). optStringList
    // alone can't tell those two apart (both yield Nil), so presence is
    // decided separately first.
    val derivedFrom = optValue(raw, "derivedFrom").map(_ => optStringList(raw, "derivedFrom", context))
    // No `schema` declares no columns: the dataset's content is not governed (a dead-letter folder of text lines, a log
    // export), and its columns are not checked. ContractValidator warns, so it is never mistaken for a schema left out.
    val schema = raw.get("schema").fold(Schema(Nil))(schemaRaw => parseSchema(loadMap(schemaRaw, s"$context.schema"), s"$context.schema"))
    val partitionOverwriteMode = optString(raw, "partitionOverwriteMode")
    Dataset(name, location, format, schema, saveMode, catalog, description, datasetType, derivedFrom, partitionOverwriteMode, parseCsv(raw, context),
      required = optBoolean(raw, "required", context).getOrElse(true))
  }

  /** Parses a dataset's optional `type:` key — a closed three-value enum
    * (see `DatasetType`'s own doc), so an unrecognized value is rejected at
    * parse time rather than silently ignored, the same "closed enum ->
    * throw on an unrecognized value" precedent
    * `OrgPolicyParser.parseScope`/`parseMode` already establish, deliberately
    * *not* the lax "open vocabulary, never rejected" treatment `format`
    * gets (`DatasetType` is a small, fixed set the spec itself declares
    * closed for the initial implementation, unlike a storage format name).
    */
  private def parseDatasetType(raw: String, context: String): DatasetType =
    DatasetType.parse(raw).getOrElse(
      throw new ContractParseException(
        s"Invalid 'type' in $context: '$raw' (expected one of ${DatasetType.All.map(_.name).mkString(", ")})"
      )
    )

  /** Parses an optional nested `catalog:` block on a dataset — see
    * `CatalogRequirement`'s own doc for what each sub-field means. Every
    * sub-field beyond `required` is independently optional; only
    * `required` itself is mandatory *within* a present `catalog:` block
    * (a block with no `required` key is ambiguous about the one thing
    * that decides whether it gates anything, so it's rejected the same
    * way a dataset missing `schema` is, rather than silently defaulting).
    */
  private def parseCatalog(raw: Map[String, Any], context: String): Option[CatalogRequirement] =
    optValue(raw, "catalog").map { value =>
      val m = loadMap(value, s"$context.catalog")
      val catalogContext = s"$context.catalog"
      CatalogRequirement(
        required = optBoolean(m, "required", catalogContext).getOrElse(
          throw new ContractParseException(s"Missing required field 'required' in $catalogContext")
        ),
        technology = optString(m, "technology"),
        catalogName = optString(m, "catalogName"),
        location = optString(m, "location"),
        namespace = optStringList(m, "namespace", catalogContext),
        table = optString(m, "table")
      )
    }

  /** A dataset's `csv:` block. An option it does not know is an error, not ignored: a misspelt one would otherwise leave the
    * engine's default in force while the contract seems to say otherwise. Spark's `sep` is taken for `delimiter`. */
  private def parseCsv(raw: Map[String, Any], context: String): Option[CsvOptions] =
    optValue(raw, "csv").map { value =>
      val csvContext = s"$context.csv"
      val m = loadMap(value, csvContext)
      val unknown = (m.keySet -- CsvOptions.Names - "sep").toList.sorted
      if (unknown.nonEmpty)
        throw new ContractParseException(s"Unknown CSV option(s) ${unknown.mkString(", ")} in $csvContext (it takes ${CsvOptions.Names.mkString(", ")})")
      val delimiter = (optScalarText(m, "delimiter"), optScalarText(m, "sep")) match {
        case (Some(d), Some(s)) if d != s => throw new ContractParseException(s"$csvContext gives delimiter '$d' and sep '$s': give one")
        case (d, s)                       => d.orElse(s)
      }
      CsvOptions(
        delimiter = delimiter,
        header = optBoolean(m, "header", csvContext),
        encoding = optScalarText(m, "encoding"),
        quote = optScalarText(m, "quote"),
        escape = optScalarText(m, "escape"),
        nullValue = optScalarText(m, "nullValue"),
        dateFormat = optScalarText(m, "dateFormat"),
        timestampFormat = optScalarText(m, "timestampFormat")
      )
    }

  /** A key's value as its text: YAML reads `nullValue: NA` as text, `nullValue: 0` as a number, and both mean the text. */
  private def optScalarText(raw: Map[String, Any], key: String): Option[String] =
    raw.get(key).flatMap(Option(_)).map(String.valueOf)

  private def parseSchema(raw: Map[String, Any], context: String): Schema = {
    val fieldsRaw = raw.getOrElse(
      "fields",
      throw new ContractParseException(s"Missing 'fields' in $context")
    )
    Schema(parseListOf(fieldsRaw, s"$context.fields")(parseField))
  }

  private def parseField(raw: Map[String, Any], context: String): Field = {
    val name = requireString(raw, "name", context)
    val fieldType = requireString(raw, "type", context)
    val required = optBoolean(raw, "required", context).getOrElse(false)
    val nullable = optBoolean(raw, "nullable", context).getOrElse(!required)
    val sensitivityTags = optStringSet(raw, "sensitivityTags", context)

    val properties = raw.get("properties") match {
      case Some(value) => parseListOf(value, s"$context.properties")(parseField)
      case None        => Nil
    }

    val constraints = raw.get("constraints") match {
      case Some(value) => parseListOf(value, s"$context.constraints")(parseFieldConstraint)
      case None        => Nil
    }

    val partitioned = optBoolean(raw, "partitioned", context).getOrElse(false)
    // ODCS writes -1 for a field that is not a partition key
    val partitionKeyPosition = optValue(raw, "partitionKeyPosition").map {
      case n: java.lang.Integer => n.intValue
      case other                => throw new ContractParseException(s"Expected a whole number for '$context.partitionKeyPosition', got: $other")
    }.filter(_ != -1)

    Field(name, fieldType, required, nullable, properties, sensitivityTags, constraints, partitioned, partitionKeyPosition)
  }

  private def parseFieldConstraint(raw: Map[String, Any], context: String): FieldConstraint = {
    val constraintType = requireString(raw, "type", context)
    FieldConstraint(constraintType, raw - "type")
  }

  private def parseRules(raw: Option[Any]): List[ContractRule] = raw match {
    case None => Nil
    case Some(value) =>
      parseListOf(value, "rules") { (map, context) =>
        val ruleType = requireString(map, "type", context)
        ContractRule(ruleType, map - "type")
      }
  }

  // -- YAML -> Scala coercion helpers -------------------------------------

  /** Parses a YAML sequence of mappings, indexing each item's context as
    * `$context[idx]` for error messages. Shared by every list-of-object
    * field in the document (datasets, schema fields, nested properties,
    * rules).
    */
  private def parseListOf[T](raw: Any, context: String)(parseItem: (Map[String, Any], String) => T): List[T] =
    loadList(raw, context).zipWithIndex.map { case (item, idx) =>
      val itemContext = s"$context[$idx]"
      parseItem(loadMap(item, itemContext), itemContext)
    }

  private def loadMap(value: Any, context: String): Map[String, Any] = value match {
    case null => throw new ContractParseException(s"Expected a mapping for '$context', but it was empty")
    case m: java.util.Map[_, _] =>
      m.asInstanceOf[java.util.Map[String, Any]].asScala.toMap
    case other =>
      throw new ContractParseException(s"Expected a mapping for '$context', got: $other")
  }

  private def loadList(value: Any, context: String): List[Any] = value match {
    case l: java.util.List[_] => l.asScala.toList
    case other =>
      throw new ContractParseException(s"Expected a list for '$context', got: $other")
  }

  /** Looks up `key`, treating an explicit YAML `null` the same as an absent
    * key. The one coercion primitive `requireString`/`optString`/`optBoolean`
    * all build on, so "is this key present" is decided in exactly one place.
    */
  private def optValue(raw: Map[String, Any], key: String): Option[Any] =
    raw.get(key).filter(_ != null)

  private def requireString(raw: Map[String, Any], key: String, context: String): String =
    optValue(raw, key)
      .map(String.valueOf)
      .getOrElse(throw new ContractParseException(s"Missing required field '$key' in $context"))

  private def optString(raw: Map[String, Any], key: String): Option[String] =
    optValue(raw, key).map(String.valueOf)

  private def optBoolean(raw: Map[String, Any], key: String, context: String): Option[Boolean] =
    optValue(raw, key).map {
      case b: java.lang.Boolean => b.booleanValue()
      case s: String if s.trim.equalsIgnoreCase("true")  => true
      case s: String if s.trim.equalsIgnoreCase("false") => false
      case other =>
        throw new ContractParseException(s"Expected true or false for '$context.$key', got: $other")
    }

  /** Parses an optional YAML list-of-strings key into a `Set[String]`,
    * deduplicating and discarding order (a field's `sensitivityTags` is a
    * set of governance labels, not an ordered list — see `Field`'s doc).
    * An absent key yields the empty set; a present key that isn't a list of
    * strings is a parse error, the same strictness `optBoolean` applies to
    * a malformed `required`/`nullable` — deliberately not the silent
    * "malformed decodes to empty" leniency `ContractRule.stringList` uses
    * for rule properties (where "not a rule Invaract knows how to
    * interpret" and "malformed properties for one it does" are meant to
    * look identical); a schema field's own declared structure should fail
    * loudly instead.
    */
  private def optStringSet(raw: Map[String, Any], key: String, context: String): Set[String] =
    optValue(raw, key) match {
      case None => Set.empty
      case Some(value) =>
        loadList(value, s"$context.$key").map {
          case s: String => s
          case other => throw new ContractParseException(s"Expected a list of strings for '$context.$key', got: $other")
        }.toSet
    }

  /** Same coercion as `optStringSet`, but order-preserving — used for
    * `CatalogRequirement.namespace` (`["db", "schema"]`), where position
    * is meaningful (a database/schema path), unlike `sensitivityTags`'
    * unordered governance labels.
    */
  private def optStringList(raw: Map[String, Any], key: String, context: String): List[String] =
    optValue(raw, key) match {
      case None => Nil
      case Some(value) =>
        loadList(value, s"$context.$key").map {
          case s: String => s
          case other => throw new ContractParseException(s"Expected a list of strings for '$context.$key', got: $other")
        }
    }
}
