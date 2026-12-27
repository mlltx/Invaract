package com.invaract.sparkadapter

import com.invaract.verification.UnverifiableOperation
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{ExpressionWithUnresolvedIdentifier, FakeLocalCatalog, ResolvedIdentifier, UnresolvedAttribute, UnresolvedExecuteImmediate, UnresolvedInlineTable}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical.{Command, CreateVariable, LeafNode, LocalRelation, LogicalPlan, OneRowRelation, Project, Range, SetVariable}

/** Which statements about SQL variables are refused (docs/SPARK_ADAPTER.md, "SQL variables on Spark 4").
  *
  * A variable can carry a table's data to a write, so where each one's value came from is followed (`SqlVariableSources`). Refused is what
  * cannot be: a statement that puts a variable's value in place of its name before any check sees it, when that value may have come
  * from a table; and in a session where variables are not followed, whatever could give one a table's data.
  */
private[sparkadapter] object SqlVariables {
  def refusal(plan: LogicalPlan): Option[UnverifiableOperation] = plan match {
    case followed if SqlVariableSources.isFollowed(followed) => None
    case set: SetVariable if readsATable(set.sourceQuery)    => Some(notFollowed("SET VARIABLE"))
    case declare: CreateVariable if declare.exists { case ResolvedIdentifier(FakeLocalCatalog, _) => true; case _ => false } =>
      Some(notFollowed("DECLARE in a SQL script"))
    case lost: LostVariables =>
      Some(
        UnverifiableOperation(
          lost.statement,
          s"${lost.statement} uses a variable whose value came from a table, and Spark runs it with the value in place of the variable, so " +
            "Invaract cannot see where the value came from",
          lost.remedy
        )
      )
    case _ => None
  }

  /** Whether `plan` is one of this object's own that has nothing to refuse. */
  def isHarmless(plan: LogicalPlan): Boolean = plan.isInstanceOf[LostVariables] && refusal(plan).isEmpty

  /** Of a write that uses a variable, when where its value came from is not known. */
  val Unfollowed: UnverifiableOperation = UnverifiableOperation(
    "SQL variable",
    "this write uses a SQL variable, and Invaract could not tell where its value came from",
    "Put the query the variable was set from in the write itself, as a subquery or a join."
  )

  private def notFollowed(statement: String) = UnverifiableOperation(
    statement,
    s"$statement can bring a table's data to a write as a constant, and Invaract cannot follow variables in this session",
    "Install Invaract with ContractEnforcementRule.install(extensions, rule) in place of extensions.injectCheckRule(rule), or with " +
      "spark.plugins; or put the query in the write itself, as a subquery or a join."
  )

  def readsATable(query: LogicalPlan): Boolean =
    query.collectWithSubqueries {
      case leaf: LeafNode if !leaf.isInstanceOf[OneRowRelation] && !leaf.isInstanceOf[LocalRelation] && !leaf.isInstanceOf[Range] => leaf
    }.nonEmpty

  /** The parts of `statement`, as it was written, that Spark runs with variables' values in place of the variables: what `EXECUTE
    * IMMEDIATE` is given, and the rows of a `VALUES`. */
  def lostIn(statement: LogicalPlan, session: SparkSession): Seq[LostVariables] = statement.collectWithSubqueries {
    case e: UnresolvedExecuteImmediate =>
      LostVariables("EXECUTE IMMEDIATE", variablesIn(e.sqlStmtStr +: e.args, session), "Write the statement out in place of EXECUTE IMMEDIATE, and use the variable in it.")
    case t: UnresolvedInlineTable =>
      LostVariables("VALUES", variablesIn(t.rows.flatten, session), "Use SELECT in place of VALUES: INSERT INTO t SELECT x, not INSERT INTO t VALUES (x).")
  }.filter(_.uses.nonEmpty)

  /** The variables in `written`, which Spark has not looked at yet: it is asked what they are. */
  private def variablesIn(written: Seq[Expression], session: SparkSession): Seq[VariableReference] =
    written.filter(_.exists(e => e.isInstanceOf[UnresolvedAttribute] || e.isInstanceOf[ExpressionWithUnresolvedIdentifier])) match {
      case Nil => Nil
      case named =>
        val values = session.sessionState.analyzer.execute(Project(named.map(Alias(_, "value")()), OneRowRelation()))
        values.expressions.flatMap(_.collect { case v: VariableReference => v })
    }
}

/** What `EagerStatements` has the check rules asked about, before Spark runs a statement in which the values of `uses` take their place.
  * It is never run itself. */
private[sparkadapter] final case class LostVariables(statement: String, uses: Seq[VariableReference], remedy: String) extends LeafNode with Command {
  override def output: Seq[Attribute] = Nil
}
