# Benchmark Receipts & Resource Budgets

> **Hardware Target**: GCP `e2-medium` (2 vCPU, 4.00 GB RAM, Ubuntu 24.04 LTS)  
> **Source Document**: `docs/benchmarks/phase3.md`

---

## Measured Stress Test Receipts (350,000 Rows Across 7 Days, 50,000 Rows/Day)

```sql benchmark_metrics
SELECT
    metric,
    value,
    "limit",
    status
FROM lakehouse.benchmarks
```

<DataTable data={benchmark_metrics}/>

---

## Memory Allocation Summary (`e2-medium` 4 GB Physical Limit)

- **ClickHouse Server**: `1,850 MB` cgroup limit (`1,120 MB` full stress / `540 MB` incremental query peak, under `1,665 MB` XML memory guard)
- **PostgreSQL 16**: `450 MB` cgroup limit (`280 MB` peak stress)
- **Dagster Daemon & Web**: `450 MB` cgroup limit (`320 MB` peak stress, tag concurrency `heavy_dbt: 1`, `eod_promote: 1`)
- **MinIO S3 / DLT Ingestion**: `300 MB` cgroup limit (`180 MB` peak stress)
- **FastAPI Master API & SFTP**: `250 MB` cgroup limit (`140 MB` peak stress)
- **Total Container Peaks**: **~2,340 MB** within the **3,830 MB** cgroup ceiling; `dbt` stays strictly `threads: 1` (Guardrail G-01).
