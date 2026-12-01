// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

/** One node's columns, looked up by name as an engine resolves a reference to one: the same name, else the one name
  * equal to it ignoring case (`AMOUNT` for `amount`; with names that differ only in case, as a case-sensitive engine
  * allows, only the exact name matches). The first column of a name is the one it names.
  *
  * Built once per node and kept for the walk (`Lineage`'s trace, the fingerprint's resolution): looking a name up
  * by scanning the node's columns, once per reference, made a table of a thousand columns cost a million comparisons
  * per walk (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, "Performance").
  */
private[invaract] final class NameIndex[A](entries: List[A], nameOf: A => String) {
  private val first: Map[String, A] =
    entries.foldLeft(Map.empty[String, A]) { (m, e) => if (m.contains(nameOf(e))) m else m.updated(nameOf(e), e) }

  // every distinct name under its fold: the names a reference could equal ignoring case
  private val byFold: Map[String, List[String]] = first.keys.toList.groupBy(NameIndex.fold)

  /** The name a reference to `name` means, if any. */
  def matching(name: String): Option[String] =
    if (first.contains(name)) Some(name)
    else byFold.getOrElse(NameIndex.fold(name), Nil).filter(_.equalsIgnoreCase(name)) match {
      case only :: Nil => Some(only)
      case _           => None
    }

  /** The column a reference to `name` means, if any. */
  def named(name: String): Option[A] = matching(name).flatMap(first.get)

  /** The first column named exactly `name`, if any: for a walk whose rule matches names exactly (`PropertyAnalysis`). */
  def exactly(name: String): Option[A] = first.get(name)
}

private[invaract] object NameIndex {

  /** `s` with each code point upper-cased then lower-cased: two strings `equalsIgnoreCase` holds equal have the same
    * fold (it compares them a code point at a time the same way), so a name's equals ignoring case are among the names
    * of its fold, and `equalsIgnoreCase` still decides which. */
  def fold(s: String): String = {
    val sb = new java.lang.StringBuilder(s.length)
    s.codePoints().forEach(cp => sb.appendCodePoint(Character.toLowerCase(Character.toUpperCase(cp))))
    sb.toString
  }

  /** The columns of `columns` by their names. */
  def of(columns: List[NamedExpr]): NameIndex[NamedExpr] = new NameIndex[NamedExpr](columns, _.name)
}
