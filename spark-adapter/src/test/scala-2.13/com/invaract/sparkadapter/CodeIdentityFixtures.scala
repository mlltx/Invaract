package com.invaract.sparkadapter

/** What `CodeIdentitySpec` needs written or pinned differently for each Scala version: this is 2.13's, and `scala-2.12` has
  * the same members for 2.12. */
private[sparkadapter] object CodeIdentityFixtures {

  /** Says it holds `Int.MaxValue` elements: walking it would never end. */
  val hugeSet: Set[Int] = new scala.collection.immutable.Set[Int] {
    def contains(e: Int): Boolean = true
    def incl(e: Int): Set[Int] = this
    def excl(e: Int): Set[Int] = this
    def iterator: Iterator[Int] = Iterator.continually(1)
    override def size: Int = Int.MaxValue
  }

  /** Says it holds `Int.MaxValue` entries, as `hugeSet`. */
  val hugeMap: Map[Int, Int] = new scala.collection.immutable.Map[Int, Int] {
    def get(k: Int): Option[Int] = Some(1)
    def updated[V1 >: Int](k: Int, v: V1): Map[Int, V1] = this
    def removed(k: Int): Map[Int, Int] = this
    def iterator: Iterator[(Int, Int)] = Iterator.continually((1, 1))
    override def size: Int = Int.MaxValue
  }

  /** The pinned identities that follow the Scala compiler or library: the same functions have others on 2.12. */
  val compilerIdentities: Map[String, String] = Map(
    "library-object" -> "jvm:4a7e47d3a22e976ecaa5bcbe2288fe3cb336b40acf74e71ad65e47959a50f7e3",
    "nested-lambda" -> "jvm:fb8e0ea8ed90bd4de88fd253745ed9898d39bc2595a1932ff28cc4fa4b6c5005",
    "objects" -> "jvm:a920543e7d4654069b494c34010ffe56861c742e037e081f804238e3f9b90f0a"
  )
}
