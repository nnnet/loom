package com.acme.billing

import com.acme.billing.legacy.Daybook

/** One line of a folio. */
final case class FolioLine(sku: String, pence: Long)

case class Folio(id: Long, lines: List[FolioLine]) extends Chargeable with Serializable:
  def amountDue: Long = lines.map(_.pence).sum
  def postTo(book: Daybook): Unit = book.recordEntry(id.toString, amountDue.toInt)

object Folio:
  def blank(id: Long): Folio = Folio(id, Nil)
  def folioOf(id: Long, lines: FolioLine*): Folio = Folio(id, lines.toList)
