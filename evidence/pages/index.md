# TelcoPay Lakehouse: Financial & Telecom Clearing Analytics

> **Status**: Production Reference Lakehouse (5-Source Financial & Telecom Clearing)  
> **Architecture**: Double-Entry Ledger + Ed25519 Cryptographic DMZ + ClickHouse OLAP + 6-Zone Dagster

This report summarizes daily transaction volume, gross revenue vs carrier wholesale margin (`net_margin_idr`), and automated End-of-Day (`EOD`) settlement conservation across all five source systems so finance and operations stakeholders can verify zero unaccounted variance at a glance.

---

## Executive Overview

```sql overview_totals
SELECT
    COUNT(*) AS settlement_days,
    SUM(gold_transaction_count) AS total_gold_transactions,
    SUM(total_gross_revenue_idr) AS total_gross_revenue_idr,
    SUM(open_breaks_count) AS total_open_breaks,
    SUM(input_quarantine_count + transform_quarantine_count) AS total_quarantined_rows
FROM lakehouse.pipeline_health
```

<BigValue data={overview_totals} value=settlement_days title="Clearing Days"/>
<BigValue data={overview_totals} value=total_gold_transactions title="Gold Transactions"/>
<BigValue data={overview_totals} value=total_gross_revenue_idr title="Gross Revenue (IDR)" fmt="num0"/>
<BigValue data={overview_totals} value=total_open_breaks title="Open Recon Breaks"/>

---

## Live Daily Clearing Health

```sql daily_overview
SELECT
    settlement_date,
    gold_transaction_count,
    total_gross_revenue_idr,
    total_net_margin_idr,
    input_quarantine_count,
    transform_quarantine_count,
    open_breaks_count,
    recon_status
FROM lakehouse.pipeline_health
ORDER BY settlement_date
```

<DataTable data={daily_overview}/>

---

## Navigation & Evidence Pages

| Page | Description | Core Sources |
| :--- | :--- | :--- |
| [Pipeline Health](/pipeline_health) | Daily volume, manifest lifecycle, and data quality tier tracking | `lakehouse.pipeline_health`, `lakehouse.manifest_summary` |
| [5-Leg Reconciliation](/reconciliation) | Declarative EOD clearing conservation and break management | `lakehouse.recon_summary`, `lakehouse.recon_breaks` |
| [Fault Injection Matrix](/dirt_oracle) | Ground-truth fault injection (27 fault classes), detection gates, and self-healing DLQ | `lakehouse.dirt_matrix` |
| [Benchmarks](/benchmarks) | Concurrency, memory profiles, and query execution receipts | `lakehouse.benchmarks` |
