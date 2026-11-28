# Fault Injection & Data Quality Coverage Matrix

> **Verification**: `tests/test_dirt_oracle.py`  
> **Catalog**: `generator/corruptor/expected_outcomes.yaml`

---

## Fault Matrix Summary

```sql fault_summary
SELECT
    COUNT(*) AS total_fault_classes,
    COUNT(CASE WHEN expected_outcome = 'REJECT_FILE' THEN 1 END) AS reject_file_count,
    COUNT(CASE WHEN expected_outcome LIKE 'QUARANTINE:%' THEN 1 END) AS quarantine_count,
    COUNT(CASE WHEN expected_outcome = 'AUTO_HEAL' THEN 1 END) AS auto_heal_count,
    COUNT(CASE WHEN expected_outcome = 'ALERT_ONLY' THEN 1 END) AS alert_only_count,
    COUNT(CASE WHEN expected_outcome = 'NO_EFFECT' THEN 1 END) AS no_effect_count
FROM lakehouse.dirt_matrix
```

<BigValue data={fault_summary} value=total_fault_classes title="Registered Fault Classes"/>
<BigValue data={fault_summary} value=reject_file_count title="Tier-1 Rejections"/>
<BigValue data={fault_summary} value=quarantine_count title="Row Quarantines"/>
<BigValue data={fault_summary} value=auto_heal_count title="Auto-Healed"/>

---

## 27 Pre-Registered Fault Classes (`expected_outcomes.yaml`)

```sql dirt_matrix_rows
SELECT
    fault_id,
    level,
    description,
    expected_outcome,
    reason_code,
    handling_layer
FROM lakehouse.dirt_matrix
ORDER BY level, fault_id
```

<DataTable data={dirt_matrix_rows} search=true rows=30/>
