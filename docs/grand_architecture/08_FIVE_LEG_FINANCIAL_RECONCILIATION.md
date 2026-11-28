# RFC 08: Five-Leg End-of-Day Financial Conservation & Reconciliation Engine

> **Status**: Ratified & Implemented  
> **Implementation**: `dbt_telcopay/models/quarantine/audit_eod_reconciliation.sql`, `audit_eod_latest.sql`, `dbt_telcopay/models/gold/gold_reconciliation_summary.sql`

---

## 1. The Five Financial Legs

Every settlement date (`settlement_date`) is audited across 5 independent financial sources:

1. **Leg 1: PostgreSQL Double-Entry Ledger (`stg_ledger_postings`)**:
   - `leg1_ledger_revenue_idr`: Net credits to Revenue accounts `4110` (`TelcoPay`) and `4115` (`VoucherHub`).
   - `leg1_ledger_cogs_hpp_idr`: Net debits to COGS account `5110`.
   - `leg1_ledger_net_cash_idr`: Net cash movement across `1111` (`BNV`) and `1112` (`FCSB`).
2. **Leg 2: ClickHouse Gold Lakehouse (`gold_daily_revenue`)**:
   - `leg2_gold_revenue_idr`: Sum of `gross_revenue_idr` across `TELCOPAY` and `VOUCHERHUB`.
   - `leg2_gold_cogs_hpp_idr`: Sum of `wholesale_cost_hpp_idr`.
3. **Leg 3: `CoreTelco Carrier` SFTP Settlement (`stg_biller_settlement`)**:
   - `leg3_biller_deducted_hpp_idr`: Sum of `deducted_hpp_idr` for `biller_status IN ('SETTLED', 'SUCCESS')`.
4. **Leg 4: Corporate Bank Statements (`stg_bank_mutations`)**:
   - `leg4_bank_partner_topup_cr_idr`: Sum of `CR` mutations (`PARTNER_TOPUP`) across `BNV` and `FCSB`.
   - `leg4_bank_biller_replenish_db_idr`: Sum of `DB` mutations (`BILLER_REPLENISH`) across `BNV` and `FCSB`.
   - `leg4_bank_net_cash_idr`: Net bank cash (`CR - DB`).
5. **Leg 5: Confirmed Upstream Carrier Replenishments (`raw.master_biller_topup_confirmations`)**:
   - `leg5_confirmed_biller_topup_idr`: Sum of `confirmed_topup_idr`.

## 2. Four Mathematical Conservation Equations

$$\begin{aligned}
V_1 &= \text{leg1\_ledger\_revenue\_idr} - \text{leg2\_gold\_revenue\_idr} = 0.00 \\
V_2 &= \text{leg2\_gold\_cogs\_hpp\_idr} - \text{leg3\_biller\_deducted\_hpp\_idr} = 0.00 \\
V_3 &= \text{leg1\_ledger\_net\_cash\_idr} - \text{leg4\_bank\_net\_cash\_idr} = 0.00 \\
V_4 &= \text{leg4\_bank\_biller\_replenish\_db\_idr} - \text{leg5\_confirmed\_biller\_topup\_idr} = 0.00
\end{aligned}$$

If $V_1 = V_2 = V_3 = V_4 = 0.00$, `recon_status` is `'RECONCILED'`; otherwise `'CRITICAL_VARIANCE'`.
