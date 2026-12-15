package com.acme.billing

trait Chargeable:
  def amountDue: Long

enum FolioState:
  case Open, Settled

opaque type Pence = Long

class Cashier(clock: java.time.Clock) {
  def this() = this(java.time.Clock.systemUTC())
  def chargeFolio(f: Folio): FolioState = {
    val due = f.amountDue
    if (due > 0) settleFolio(f) else FolioState.Open
  }
  private def settleFolio(f: Folio): FolioState = FolioState.Settled
}

extension (f: Folio) def hasNoLines: Boolean = f.lines.isEmpty
