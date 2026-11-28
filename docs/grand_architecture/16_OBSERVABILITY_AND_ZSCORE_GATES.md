# RFC 16: Statistical Observability & Dynamic Z-Score Anomaly Gates

> **Status**: Ratified & Implemented  
> **Implementation**: `dbt_telcopay/models/quarantine/observability_gate.sql`, `telcopay_orchestration/assets/monitoring.py`

---

## 1. Rolling Statistical Z-Score Gate (`quarantine.observability_gate`)

Static volume thresholds fail on weekends and payday spikes. `observability_gate.sql` computes rolling mean and population standard deviation (`stddevPop`) across daily transaction volume and gross revenue per `organization_code`:

$$Z_{\text{vol}} = \frac{N_t - \mu_N}{\sigma_N}, \quad Z_{\text{rev}} = \frac{R_t - \mu_R}{\sigma_R}$$

- $|Z| > 3.0$: `CRITICAL_ANOMALY`
- $2.0 < |Z| \le 3.0$: `WARNING`
- $|Z| \le 2.0$: `NORMAL`

## 2. Dagster Asset Checks (`monitoring.py`)

`telcopay_pipeline_metrics` is guarded by 4 automated `@asset_check` definitions:
1. `quarantine_rate_check`: Fails if `(Gate 1 + Gate 2) / Raw Total > 5%`.
2. `revenue_integrity_check`: Asserts zero rows with `rev_inppn < 0` or `rev_exppn < 0`.
3. `organization_code_non_null_check`: Asserts 100% of gold rows belong to `('TELCOPAY', 'VOUCHERHUB')`.
4. `five_leg_reconciliation_check`: Asserts `recon_status == 'RECONCILED'` across all evaluated settlement dates.
