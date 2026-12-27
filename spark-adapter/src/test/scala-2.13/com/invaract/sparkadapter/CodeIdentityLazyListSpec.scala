package com.invaract.sparkadapter

import org.scalatest.funsuite.AnyFunSuite

/** `LazyList` is Scala 2.13's lazy sequence, beside the `Stream` it deprecates, which `CodeIdentitySpec` covers. */
class CodeIdentityLazyListSpec extends AnyFunSuite {

  test("a captured LazyList that may be infinite is never forced: the function is unidentified, at once") {
    val naturals = LazyList.from(1)
    val started = System.nanoTime()
    assert(CodeIdentity.ofJvmFunction((i: Int) => naturals(i)).isEmpty)
    naturals.take(3).toList
    assert(CodeIdentity.ofJvmFunction((i: Int) => naturals(i)).isEmpty, "read in part")
    assert((System.nanoTime() - started) / 1e9 < 5)
  }

  test("a captured LazyList read to its end is data, by value") {
    def identityOf(items: Int*) = {
      val forced = LazyList.from(items).force
      CodeIdentity.ofJvmFunction((i: Int) => forced(i))
    }
    assert(identityOf(1, 2, 3).isDefined)
    assert(identityOf(1, 2, 3) == identityOf(1, 2, 3) && identityOf(1, 2, 3) != identityOf(1, 2, 4))
  }
}
