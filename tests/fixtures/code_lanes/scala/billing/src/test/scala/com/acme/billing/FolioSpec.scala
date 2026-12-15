package com.acme.billing

import org.scalatest.funsuite.AnyFunSuite

class FolioSpec extends AnyFunSuite {
  test("blank") {
    assert(Folio.blank(7).amountDue == 0)
  }
}
