package com.invaract.sparkadapter

import com.invaract.verification.UnverifiableOperation
import org.apache.spark.sql.catalyst.analysis.{FakeLocalCatalog, ResolvedIdentifier}
import org.apache.spark.sql.catalyst.plans.logical.{CreateVariable, LeafNode, LocalRelation, LogicalPlan, OneRowRelation, Range, SetVariable}

/** Which statements about SQL variables are refused. A plan that uses a variable holds only its value, so a value that came from
  * a table reaches a write with nothing to say so: no undeclared input, no lineage. Declaring a session variable, dropping one, and
  * setting one to a value that no table gave are safe; Spark allows no query in a variable's default.
  */
private[sparkadapter] object SqlVariables {
  def refusal(plan: LogicalPlan): Option[UnverifiableOperation] = plan match {
    case set: SetVariable if readsATable(set.sourceQuery) =>
      Some(
        UnverifiableOperation(
          "SET VARIABLE",
          "SET VARIABLE takes its value from a table, and once a write uses the variable Invaract cannot see where the value came from",
          "Put the query in the write itself, as a subquery or a join, so that it is checked against the contract."
        )
      )
    // A script's FOR loop declares variables too, for each row of its query, and sets them to that row's values as constants:
    // nothing tells those from variables the script declares.
    case declare: CreateVariable if declare.exists { case ResolvedIdentifier(FakeLocalCatalog, _) => true; case _ => false } =>
      Some(
        UnverifiableOperation(
          "DECLARE in a SQL script",
          "a SQL script's variables, and the row of its FOR loops, can carry a table's rows into a write as constants, so Invaract " +
            "cannot see where they came from",
          "Run the script's statements one at a time from the job. DECLARE VARIABLE outside a script is allowed."
        )
      )
    case _ => None
  }

  private def readsATable(query: LogicalPlan): Boolean =
    query.collectWithSubqueries {
      case leaf: LeafNode if !leaf.isInstanceOf[OneRowRelation] && !leaf.isInstanceOf[LocalRelation] && !leaf.isInstanceOf[Range] => leaf
    }.nonEmpty
}
