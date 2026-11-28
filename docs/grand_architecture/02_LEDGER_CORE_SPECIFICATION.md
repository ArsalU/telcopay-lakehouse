# RFC 02: Double-Entry Financial Ledger Core & 16-Account Telecom COA

> **Status**: Ratified & Implemented  
> **Implementation**: `ledger/migrations/001_initial_ledger_schema.sql`, `ledger/common/posting.py`, `ledger/client.py`

---

## 1. Accounting Invariants

Every financial event in **TelcoPay Lakehouse** is recorded in an immutable PostgreSQL Double-Entry Ledger enforcing 4 non-negotiable invariants:

1. **Zero-Sum Journal Conservation**:
   $$\sum_{i \in \text{DEBIT}} \text{amount}_i - \sum_{j \in \text{CREDIT}} \text{amount}_j = 0.00 \text{ IDR}$$
   Enforced both in Python (`verify_zero_sum` in `ledger/common/posting.py`) and at the PostgreSQL transaction commit boundary via `DEFERRABLE INITIALLY DEFERRED` constraint trigger `trg_enforce_zero_sum_journal`.
2. **Strictly Positive Posting Amounts**: `CHECK (amount > 0)` on `public.postings`.
3. **Append-Only Immutability**: `BEFORE UPDATE OR DELETE` triggers on `journal_entries` and `postings` reject any mutation with SQLSTATE `55000`. Corrections require an offsetting reversal entry (`reverse_entry`).
4. **Idempotent Posting**: `journal_entries.idempotency_key` (`UNIQUE NOT NULL`) guarantees replay safety.

## 2. Sixteen-Account Telecom & Clearing Chart of Accounts (COA)

| Account Code | Account Name | Type | Normal Balance | Clearing Role |
| :--- | :--- | :--- | :--- | :--- |
| `1111` | Cash in Bank - Bank Nusantara Virtual (BNV) | `ASSET` | `DEBIT` | BNV partner deposits & carrier wires |
| `1112` | Cash in Bank - First Commercial Settlement Bank (FCSB) | `ASSET` | `DEBIT` | FCSB partner deposits & carrier wires |
| `1120` | Accounts Receivable - B2B Partners | `ASSET` | `DEBIT` | Postpaid B2B settlement receivables |
| `1131` | Prepaid Biller Deposit - CoreTelco Carrier | `ASSET` | `DEBIT` | Upstream CoreTelco inventory float |
| `1132` | Prepaid Biller Deposit - CellWave Direct Carrier | `ASSET` | `DEBIT` | Upstream CellWave inventory float |
| `1140` | Digital Voucher Inventory Pool | `ASSET` | `DEBIT` | VoucherHub stock pool |
| `2111` | Unearned Partner Deposit Liability - TelcoPay | `LIABILITY` | `CREDIT` | TelcoPay partner prepaid float |
| `2112` | Unearned Reseller Deposit Liability - VoucherHub | `LIABILITY` | `CREDIT` | VoucherHub reseller prepaid float |
| `2120` | Accounts Payable - Upstream Carriers | `LIABILITY` | `CREDIT` | Carrier settlement payables |
| `2130` | Value-Added Tax (PPN) Payable | `LIABILITY` | `CREDIT` | Statutory VAT liability |
| `2190` | Unreconciled Clearing Suspense Account | `LIABILITY` | `CREDIT` | EOD variance suspense |
| `3110` | Clearing House Retained Earnings | `EQUITY` | `CREDIT` | Accumulated clearing equity |
| `4110` | Gross Digital Product Revenue - TelcoPay | `REVENUE` | `CREDIT` | TelcoPay gross sales (`Leg 1`) |
| `4115` | Gross Digital Product Revenue - VoucherHub | `REVENUE` | `CREDIT` | VoucherHub gross sales (`Leg 1`) |
| `5110` | Wholesale Carrier Cost of Goods Sold (HPP) | `EXPENSE` | `DEBIT` | Carrier wholesale HPP (`Leg 1`) |
| `5120` | Partner Rebate & Switching Fee Expense | `EXPENSE` | `DEBIT` | Partner fee expense |

## 3. Canonical 4-Line Telco Sale Clearing Posting

For every fulfilled sale (`gross_sell_amount`, `wholesale_cost_hpp`):
- **Leg A (Liability Drawdown & Revenue Recognition)**:
  - `DEBIT 2111` (or `2112` for `VOUCHERHUB`): `gross_sell_amount`
  - `CREDIT 4110` (or `4115` for `VOUCHERHUB`): `gross_sell_amount`
- **Leg B (COGS Recognition & Carrier Float Consumption)**:
  - `DEBIT 5110`: `wholesale_cost_hpp`
  - `CREDIT 1131` (or `1132` for `CELLWAVE`): `wholesale_cost_hpp`
