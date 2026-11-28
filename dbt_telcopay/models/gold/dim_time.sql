{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='(date_key)',
        tags=['5_gold_marts']
    )
}}

/*
  dim_time.sql - Conformed Calendar Date Dimension
  ================================================
*/

WITH calendar_dates AS (
    SELECT
        addDays(toDate('2024-01-01'), number) AS date_key
    FROM numbers(1827)
)

SELECT
    date_key,
    date_key                                                                AS full_date,
    toYear(date_key)                                                        AS year,
    toQuarter(date_key)                                                     AS quarter,
    toMonth(date_key)                                                       AS month,
    dateName('month', date_key)                                             AS month_name,
    toDayOfMonth(date_key)                                                  AS day_of_month,
    toDayOfWeek(date_key)                                                   AS day_of_week,
    if(toDayOfWeek(date_key) IN (6, 7), toUInt8(1), toUInt8(0))             AS is_weekend
FROM calendar_dates
