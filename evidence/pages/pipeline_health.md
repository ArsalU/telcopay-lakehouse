# Pipeline Health & Data Quality Observability

> **Source**: `lakehouse.pipeline_health` & `lakehouse.manifest_summary`  
> **Frequency**: Continuous / Daily EOD Clearing Cadence

---

## Daily Operational Health Summary

```sql pipeline_health_daily
SELECT
    settlement_date,
    gold_transaction_count,
    total_gross_revenue_idr,
    total_net_margin_idr,
    input_quarantine_count,
    transform_quarantine_count,
    open_breaks_count,
    aged_breaks_critical_count,
    recon_status,
    last_reconciled_at
FROM lakehouse.pipeline_health
ORDER BY settlement_date
```

<DataTable data={pipeline_health_daily}/>

---

## Ingestion Manifest State Distribution

```sql manifest_states
SELECT
    source,
    status,
    file_count
FROM lakehouse.manifest_summary
ORDER BY source, status
```

<DataTable data={manifest_states}/>

---

## Daily Revenue by Organization & Product Mix

```sql daily_org_mix
SELECT
    transaction_date,
    organization_code,
    SUM(transaction_count) AS tx_count,
    SUM(gross_revenue_idr) AS gross_revenue_idr,
    SUM(net_margin_idr) AS net_margin_idr
FROM lakehouse.gold_daily_revenue
GROUP BY transaction_date, organization_code
ORDER BY transaction_date, organization_code
```

<DataTable data={daily_org_mix}/>
