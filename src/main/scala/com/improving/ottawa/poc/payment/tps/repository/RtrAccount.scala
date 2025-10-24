package com.improving.ottawa.poc.payment.tps.repository

object RtrAccount {

  def accounts(): Seq[String] = Seq(
    "RBC_1111",
    "CIBC_2222",
    "SCOTIA_3333",
    "TD_4444",
    "BMO_5555"
  )
}
