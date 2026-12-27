package com.invaract.sparkadapter

/** What `CodeIdentitySpec` needs written or pinned differently for each Scala version: this is 2.12's, and `scala-2.13` has
  * the same members for 2.13. */
private[sparkadapter] object CodeIdentityFixtures {

  /** Says it holds `Int.MaxValue` elements: walking it would never end. */
  val hugeSet: Set[Int] = new scala.collection.immutable.Set[Int] {
    def contains(e: Int): Boolean = true
    def +(e: Int): Set[Int] = this
    def -(e: Int): Set[Int] = this
    def iterator: Iterator[Int] = Iterator.continually(1)
    override def size: Int = Int.MaxValue
  }

  /** Says it holds `Int.MaxValue` entries, as `hugeSet`. */
  val hugeMap: Map[Int, Int] = new scala.collection.immutable.Map[Int, Int] {
    def get(k: Int): Option[Int] = Some(1)
    def +[V1 >: Int](kv: (Int, V1)): Map[Int, V1] = this
    def -(k: Int): Map[Int, Int] = this
    def iterator: Iterator[(Int, Int)] = Iterator.continually((1, 1))
    override def size: Int = Int.MaxValue
  }

  /** The pinned identities that follow the Scala compiler or library: the same functions have others on 2.13. */
  val compilerIdentities: Map[String, String] = Map(
    "library-object" -> "jvm:6aa2260bdda2bed5328f4e06514fbf98e448db7643fcf6824ae0fd397ba77f30",
    "nested-lambda" -> "jvm:394cf37d3bea5874df8e3d95f885b7e77df1f3e3e9e2bd586b48f5fdda533678",
    "objects" -> "jvm:d58cb1ae4ac9d7e2ff09fb6c0efad8be15a7cfb8039e223e8f90e0eed2b16d3e"
  )
}
