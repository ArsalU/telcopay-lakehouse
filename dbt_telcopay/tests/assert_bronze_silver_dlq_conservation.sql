/*
  assert_bronze_silver_dlq_conservation.sql
  ==========================================
  Singular test asserting strict Conservation of Transactions (Phase 2.3):
  For every transaction_date:
    distinct_bronze_tx = silver_enriched + gate1_input_failures + gate2_transformation_failures
*/

WITH bronze_daily AS (
    SELECT
        transaction_date,
        count(DISTINCT tx_id) AS bronze_count
    FROM (
        SELECT transaction_date, tx_id FROM {{ ref('stg_transactions') }}
        UNION ALL
        SELECT transaction_date, tx_id FROM {{ ref('stg_voucherhub_transactions') }}
    )
    GROUP BY transaction_date
),

gate1_daily AS (
    SELECT
        transaction_date,
        count(DISTINCT tx_id) AS gate1_count
    FROM {{ ref('input_failures') }}
    GROUP BY transaction_date
),

gate2_daily AS (
    SELECT
        transaction_date,
        count(DISTINCT tx_id) AS gate2_count
    FROM {{ ref('transformation_failures') }}
    GROUP BY transaction_date
),

silver_daily AS (
    SELECT
        transaction_date,
        count(DISTINCT tx_id) AS silver_count
    FROM {{ ref('int_transactions_enriched') }}
    WHERE enrichment_status = 'ENRICHED'
    GROUP BY transaction_date
)

SELECT
    b.transaction_date,
    b.bronze_count,
    coalesce(s.silver_count, 0) AS silver_count,
    coalesce(g1.gate1_count, 0) AS gate1_count,
    coalesce(g2.gate2_count, 0) AS gate2_count,
    b.bronze_count - (coalesce(s.silver_count, 0) + coalesce(g1.gate1_count, 0) + coalesce(g2.gate2_count, 0)) AS diff
FROM bronze_daily b
LEFT JOIN silver_daily s ON b.transaction_date = s.transaction_date
LEFT JOIN gate1_daily g1 ON b.transaction_date = g1.transaction_date
LEFT JOIN gate2_daily g2 ON b.transaction_date = g2.transaction_date
WHERE diff != 0
