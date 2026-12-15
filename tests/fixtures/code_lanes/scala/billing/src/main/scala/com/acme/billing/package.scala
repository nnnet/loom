package com.acme

package object billing {
  def toPence(amount: BigDecimal): Long = (amount * 100).toLong
}
