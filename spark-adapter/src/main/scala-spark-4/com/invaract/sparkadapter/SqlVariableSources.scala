package com.invaract.sparkadapter

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.SqlScriptingContextManager
import org.apache.spark.sql.catalyst.analysis.{FakeLocalCatalog, ResolvedIdentifier}
import org.apache.spark.sql.catalyst.expressions.{Alias, Cast, Coalesce, Expression, Literal, ScalarSubquery, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, Command, CreateVariable, LogicalPlan, OneRowRelation, Project, SetVariable}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern.VARIABLE_REFERENCE

import scala.collection.mutable
import scala.util.Try

/** Where the values of a session's SQL variables came from (docs/SPARK_ADAPTER.md, "SQL variables on Spark 4").
  *
  * A plan that uses a variable names it and holds its value, and nothing says which table gave that value. So this follows every
  * statement that gives a variable one, and `inlined` puts the query it came from where the variable is used: a write is then
  * checked, traced and fingerprinted as if the job had written that query in it.
  *
  * What a variable's value is, as far as this is concerned, is every query it may have come from. Where that is not certain, all of
  * them count: a write can be refused for a table its variable did not come from, and never pass with one unseen.
  *
  * One per rule, which is one per session, as `CheckpointRegistry`, which holds it.
  *
  * @param seesEveryUse whether `EagerStatements.checkFirst`'s rule is in the session, without which a use of a variable can go unseen.
  *   If not, nothing is followed, and `SqlVariables.refusal` refuses what would give a variable a table's value.
  */
private[sparkadapter] final class SqlVariableSources(seesEveryUse: Boolean) {
  import SqlVariableSources._

  private val ofSession = new Scope
  // a script's own variables and queries, for as long as Spark keeps the script's
  private val ofScripts = new java.util.WeakHashMap[AnyRef, Scope]

  private def script: Option[Scope] =
    SqlScriptingContextManager.get().map(s => ofScripts.computeIfAbsent(s.getVariableManager, _ => new Scope))

  /** Called with every analysed plan, before it runs. Marks each variable `plan` uses with where its value came from, and takes note
    * of what `plan` will do to variables. */
  def observe(plan: LogicalPlan): Unit =
    if (!seesEveryUse) usesIn(plan).foreach(_.setTagValue(UseTag, NoTable))
    else if (!lost)
      // What a statement did to variables, and nothing here knows of, would make every later answer wrong: from then on no use of a
      // variable is said to be followed, and a write that has one is refused.
      try follow(plan)
      catch {
        case e: Throwable =>
          lost = plan.isInstanceOf[SetVariable] || plan.isInstanceOf[CreateVariable] || SqlScriptingContextManager.get().isDefined
          throw e
      }

  @volatile private var lost = false

  private def follow(plan: LogicalPlan): Unit = {
    val uses = usesIn(plan)
    // almost every plan is another, and sessions analyse in parallel: none waits for the lock to look for variables in it
    if (uses.nonEmpty || plan.isInstanceOf[Command] || SqlScriptingContextManager.get().isDefined) follow(plan, uses)
  }

  private def follow(plan: LogicalPlan, uses: Seq[VariableReference]): Unit = synchronized {
    val inScript = script
    def scopeOf(local: Boolean): Scope = if (local) inScript.getOrElse(ofSession) else ofSession
    def variable(v: VariableReference) = scopeOf(v.catalog == FakeLocalCatalog).variable(nameOf(v))
    // The first plan a use is seen in has the value the use has: the variable may be set again before a DataFrame is written.
    uses.foreach(v => if (v.getTagValue(UseTag).isEmpty) variable(v).sourcesOf(v).foreach(v.setTagValue(UseTag, _)))
    plan match {
      case set: SetVariable =>
        val targets = set.targetVariables.collect { case v: VariableReference => v }
        // another shape is not known here: left unmarked, and what it sets has no source announced, so both are refused
        if (targets.size == set.targetVariables.size && targets.size == set.sourceQuery.output.size) {
          targets.zip(set.sourceQuery.output).foreach { case (target, column) =>
            val query = Project(Seq(column), set.sourceQuery)
            // A FOR loop sets its variables, named as its query's columns, to each row's values as constants
            val fromLoop =
              if (target.catalog == FakeLocalCatalog && usesIn(query).isEmpty) inScript.toList.flatMap(_.queriesWith(target.identifier.name)) else Nil
            variable(target).willBe(union(sourcesOf(query) :: fromLoop))
          }
          set.setTagValue(FollowedTag, ())
        }
      case create: CreateVariable =>
        val names = create.names.collect { case name: ResolvedIdentifier => name }
        if (names.size == create.names.size) {
          val sources = sourcesOf(Project(Seq(Alias(create.defaultExpr.child, "default")()), OneRowRelation()))
          names.foreach(n => scopeOf(n.catalog == FakeLocalCatalog).variable(nameOf(n.identifier.toString)).willBe(sources))
          create.setTagValue(FollowedTag, ())
        }
      case asked: LostVariables => if (!usesUnfollowed(asked)) asked.setTagValue(FollowedTag, ())
      case _: Command           => ()
      case query                => inScript.foreach(_.add(query))
    }
  }

  /** `plan` with each variable that has a value from a table replaced by the queries it came from. */
  def inlined(plan: LogicalPlan): LogicalPlan = plan match {
    case _: SetVariable | _: CreateVariable | _: LostVariables => plan
    case _ if !usesIn(plan).exists(hasTables) => plan
    case _ =>
      AnalysisHelper.allowInvokingTransformsInAnalyzer {
        plan
          .transformAllExpressionsWithSubqueries {
            case v: VariableReference if hasTables(v) => v.getTagValue(UseTag).get.expression(v)
          }
          .transformUp {
            case node if queriesHeldBy(node).exists(usesIn(_).exists(hasTables)) =>
              CheckpointRegistry.withReplaced(node, queriesHeldBy(node).map(q => q -> inlined(q)))
          }
      }
  }
}

private[sparkadapter] object SqlVariableSources {

  def in(session: SparkSession): SqlVariableSources = new SqlVariableSources(EagerStatements.checkedFirst(session))

  /** On a use of a variable (`VariableReference`): where the value it has came from. Without it, that is not known. */
  private val UseTag = new TreeNodeTag[Sources]("invaract.variableSources")

  /** On a statement: what it does to variables is followed, so it need not be refused. */
  private val FollowedTag = new TreeNodeTag[Unit]("invaract.variableFollowed")

  def isFollowed(statement: LogicalPlan): Boolean = statement.getTagValue(FollowedTag).isDefined

  /** Whether `plan`, as `inlined` leaves it, uses a variable whose value may have come from a table. */
  def usesUnfollowed(plan: LogicalPlan): Boolean = !usesIn(plan).forall(hasNoTable)

  private def hasNoTable(use: VariableReference): Boolean = use.getTagValue(UseTag).exists(_.queries.isEmpty)
  private def hasTables(use: VariableReference): Boolean = use.getTagValue(UseTag).exists(_.queries.nonEmpty)

  private def nameOf(v: VariableReference): String = nameOf(v.identifier.toString)
  private def nameOf(identifier: String): String = identifier.toLowerCase(java.util.Locale.ROOT)

  /** The queries `node` holds outside its children, whether or not it says so (`innerChildren`): the outer command of a `CREATE TABLE AS
    * SELECT` does, and Delta's `MERGE` does not. */
  private def queriesHeldBy(node: LogicalPlan): Seq[LogicalPlan] =
    (node.innerChildren.iterator ++ node.productIterator).collect { case q: LogicalPlan if !node.children.exists(_ eq q) => q }.toSeq.distinctBy(System.identityHashCode)

  /** Every use of a variable in `plan`, its subqueries and the queries its nodes hold. */
  private def usesIn(plan: LogicalPlan): Seq[VariableReference] = {
    val own =
      if (!plan.containsPattern(VARIABLE_REFERENCE)) Nil
      else plan.collectWithSubqueries { case node => node.expressions.flatMap(_.collect { case v: VariableReference => v }) }.flatten
    own ++ plan.collect { case node => queriesHeldBy(node) }.flatten.flatMap(usesIn)
  }

  /** One-column queries a value came from.
    *
    * @param computed the value was computed from theirs, and is not one of theirs as it was
    */
  private final case class Sources(queries: List[Query], computed: Boolean) {
    def expression(v: VariableReference): Expression =
      if (queries.size == 1 && !computed) ScalarSubquery(CheckpointRegistry.renewed(queries.head.plan))
      else Coalesce(queries.map(q => Cast(ScalarSubquery(CheckpointRegistry.renewed(q.plan)), v.dataType)) :+ Literal(null, v.dataType))
  }

  /** A query. Two are the same source when they differ only in constants: a loop runs one query with another value each time. */
  private final class Query(val plan: LogicalPlan) {
    lazy val key: Any = keyOf(plan)
    override def equals(other: Any): Boolean = other match { case q: Query => q.key == key; case _ => false }
    override def hashCode: Int = key.hashCode
  }

  private def keyOf(plan: LogicalPlan): Any = AnalysisHelper.allowInvokingTransformsInAnalyzer {
    val own = withoutVariables(plan)
    // a default and not null: some constants are part of what an expression is, a struct's field names among them
    Try(own.transformAllExpressionsWithSubqueries { case l: Literal => Literal.default(l.dataType) }.canonicalized).getOrElse(own.canonicalized)
  }

  // The variables a source uses are sources of their own, or constants: neither is looked at again.
  private def withoutVariables(plan: LogicalPlan): LogicalPlan =
    if (!plan.containsPattern(VARIABLE_REFERENCE)) plan
    else
      AnalysisHelper.allowInvokingTransformsInAnalyzer {
        plan.transformAllExpressionsWithSubqueries { case v: VariableReference => Literal(null, v.dataType) }
      }

  private val NoTable = Sources(Nil, computed = false)

  /** All of `sources` together, each `None` when it is not known, and then so is the whole. */
  private def union(sources: List[Option[Sources]]): Option[Sources] =
    if (sources.contains(None)) None
    else Some(Sources(sources.flatten.flatMap(_.queries).distinct, computed = sources.flatten.exists(_.computed)))

  /** Where the value of `query`'s one column comes from: the query, if it reads a table, and what the variables it uses came from. */
  private def sourcesOf(query: Project): Option[Sources] = {
    val own = withoutVariables(query)
    val itself = if (SqlVariables.readsATable(own)) List(new Query(own)) else Nil
    val uses = usesIn(query).toList.map(_.getTagValue(UseTag))
    union(uses).map { ofUses =>
      // `SET y = x`: y has x's value, as it is
      val isCopy = itself.isEmpty && query.exists { case Project(Seq(Alias(_: VariableReference, _)), _: OneRowRelation) => true; case _ => false }
      if (ofUses.queries.isEmpty) Sources(itself, computed = false)
      else Sources((itself ++ ofUses.queries).distinct, computed = !isCopy || ofUses.computed)
    }
  }

  /** The variables a session, or a script, has declared, and for a script the queries it has run. */
  private final class Scope {
    private val variables = mutable.HashMap.empty[String, Variable]
    private val queries = mutable.LinkedHashMap.empty[Any, LogicalPlan]

    def variable(name: String): Variable = variables.getOrElseUpdate(name, new Variable)

    def add(query: LogicalPlan): Unit = {
      val uses = usesIn(query)
      // one with no table in it gives a loop's row nothing to follow
      if (SqlVariables.readsATable(query) || !uses.forall(hasNoTable)) queries.getOrElseUpdate((keyOf(query), uses.map(_.getTagValue(UseTag)).toSet), query)
    }

    /** Where the column called `name` comes from in each query that has one. */
    def queriesWith(name: String): List[Option[Sources]] =
      queries.values.toList.flatMap(q => q.output.filter(_.name.equalsIgnoreCase(name)).map(c => sourcesOf(Project(Seq(c), q))))
  }

  /** One variable. A statement that sets it is seen before it runs, and may then fail, or only be explained. Spark gives a variable a
    * new definition each time it is set, and that is how the next use tells whether it was. */
  private final class Variable {
    private var definition: AnyRef = _
    private var sources = Option.empty[Sources]
    private var announced = List.empty[Option[Sources]]

    def willBe(next: Option[Sources]): Unit = if (!announced.contains(next)) announced = next :: announced

    /** `None` when it was set by nothing seen here. */
    def sourcesOf(use: VariableReference): Option[Sources] = {
      if (use.varDef ne definition) {
        // by one of the statements announced since, and which is not known
        sources = if (announced.isEmpty) None else union(announced)
        definition = use.varDef
        announced = Nil
      }
      sources
    }
  }
}
