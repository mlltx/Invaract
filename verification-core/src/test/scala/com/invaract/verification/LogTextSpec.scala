package com.invaract.verification

import org.scalatest.funsuite.AnyFunSuite

class LogTextSpec extends AnyFunSuite {

  test("a line break of any kind is written out, so the text stays on one line") {
    assert(LogText.oneLine("orders\nERROR forged") == "orders\\nERROR forged")
    assert(LogText.oneLine("orders\rERROR forged") == "orders\\rERROR forged")
    assert(LogText.oneLine("a\r\nb\n\nc") == "a\\r\\nb\\n\\nc")
  }

  test("text with no line break is unchanged") {
    assert(LogText.oneLine("") == "")
    assert(LogText.oneLine("contract orders@1.0.0: a\tb \\n c") == "contract orders@1.0.0: a\tb \\n c")
  }
}
