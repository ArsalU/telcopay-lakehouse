{% macro recon_tolerance_expr() %}
toDecimal64({{ var('recon_tolerance_idr', 0.01) }}, 2)
{% endmacro %}


{% macro recon_leg_comparison(leg_id, left_model, right_model, join_key, left_measure_expr, right_measure_expr) %}
/*
  recon_leg_comparison macro
  ==========================
  Dynamically compares left and right models grouped by join_key,
  computing left value, right value, and deterministic variance.
*/
WITH left_agg AS (
    SELECT
        {{ join_key }} AS join_key,
        toDecimal64({{ left_measure_expr }}, 2) AS left_value
    FROM {{ ref(left_model) }}
    GROUP BY {{ join_key }}
),

right_agg AS (
    SELECT
        {{ join_key }} AS join_key,
        toDecimal64({{ right_measure_expr }}, 2) AS right_value
    FROM {{ ref(right_model) }}
    GROUP BY {{ join_key }}
),

combined_keys AS (
    SELECT join_key FROM left_agg
    UNION DISTINCT
    SELECT join_key FROM right_agg
)

SELECT
    '{{ leg_id }}' AS leg_id,
    k.join_key AS settlement_date,
    coalesce(l.left_value, toDecimal64(0, 2)) AS left_value,
    coalesce(r.right_value, toDecimal64(0, 2)) AS right_value,
    toDecimal64(coalesce(l.left_value, toDecimal64(0, 2)) - coalesce(r.right_value, toDecimal64(0, 2)), 2) AS variance_idr
FROM combined_keys k
LEFT JOIN left_agg l ON k.join_key = l.join_key
LEFT JOIN right_agg r ON k.join_key = r.join_key
{% endmacro %}


{% macro recon_leg(
    leg_id,
    left_model,
    right_model,
    join_key,
    left_measure_expr,
    right_measure_expr,
    left_label='left_value',
    right_label='right_value',
    direction_left='LEFT_SURPLUS',
    direction_right='RIGHT_SURPLUS',
    reason_code='AMOUNT_MISMATCH',
    left_key=none,
    right_key=none,
    left_where=none,
    right_where=none,
    left_is_source=false,
    right_is_source=false,
    source_schema='raw',
    right_dedup_key=none,
    right_dedup_val=none,
    grain_key='ALL',
    only_breaks=true
) %}
/*
  recon_leg macro (Declarative Break Extractor)
  =============================================
  Evaluates a single reconciliation leg between left_model and right_model
  using the shared {{ var('recon_tolerance_idr', 0.01) }} tolerance threshold.
*/
SELECT
    k.join_key                                                              AS settlement_date,
    '{{ leg_id }}'                                                          AS leg_id,
    '{{ grain_key }}'                                                       AS grain_key,
    coalesce(l.left_val, toDecimal64(0, 2))                                 AS left_value,
    coalesce(r.right_val, toDecimal64(0, 2))                                AS right_value,
    toDecimal64(
        coalesce(l.left_val, toDecimal64(0, 2)) - coalesce(r.right_val, toDecimal64(0, 2)),
        2
    )                                                                       AS variance_idr,
    if(
        coalesce(l.left_val, toDecimal64(0, 2)) - coalesce(r.right_val, toDecimal64(0, 2)) > 0,
        '{{ direction_left }}',
        '{{ direction_right }}'
    )                                                                       AS direction_label,
    '{{ reason_code }}'                                                     AS reason_code
FROM (
    SELECT {{ left_key or join_key }} AS join_key
    FROM {% if left_is_source %}{{ source(source_schema, left_model) }}{% else %}{{ ref(left_model) }}{% endif %}
    {% if left_where %}WHERE {{ left_where }}{% endif %}
    GROUP BY {{ left_key or join_key }}

    UNION DISTINCT

    SELECT {{ right_key or join_key }} AS join_key
    FROM {% if right_is_source %}{{ source(source_schema, right_model) }}{% else %}{{ ref(right_model) }}{% endif %}
    {% if right_where %}WHERE {{ right_where }}{% endif %}
    GROUP BY {{ right_key or join_key }}
) k
LEFT JOIN (
    SELECT
        {{ left_key or join_key }} AS join_key,
        toDecimal64({{ left_measure_expr }}, 2) AS left_val
    FROM {% if left_is_source %}{{ source(source_schema, left_model) }}{% else %}{{ ref(left_model) }}{% endif %}
    {% if left_where %}WHERE {{ left_where }}{% endif %}
    GROUP BY {{ left_key or join_key }}
) l ON k.join_key = l.join_key
LEFT JOIN (
    {% if right_dedup_key %}
    SELECT
        join_key,
        toDecimal64(SUM(dedup_val), 2) AS right_val
    FROM (
        SELECT
            {{ right_key or join_key }} AS join_key,
            {{ right_dedup_key }},
            toDecimal64(argMax({{ right_dedup_val }}, _loaded_at), 2) AS dedup_val
        FROM {% if right_is_source %}{{ source(source_schema, right_model) }}{% else %}{{ ref(right_model) }}{% endif %}
        {% if right_where %}WHERE {{ right_where }}{% endif %}
        GROUP BY {{ right_key or join_key }}, {{ right_dedup_key }}
    )
    GROUP BY join_key
    {% else %}
    SELECT
        {{ right_key or join_key }} AS join_key,
        toDecimal64({{ right_measure_expr }}, 2) AS right_val
    FROM {% if right_is_source %}{{ source(source_schema, right_model) }}{% else %}{{ ref(right_model) }}{% endif %}
    {% if right_where %}WHERE {{ right_where }}{% endif %}
    GROUP BY {{ right_key or join_key }}
    {% endif %}
) r ON k.join_key = r.join_key
{% if only_breaks %}
WHERE abs(
    toDecimal64(
        coalesce(l.left_val, toDecimal64(0, 2)) - coalesce(r.right_val, toDecimal64(0, 2)),
        2
    )
) > {{ recon_tolerance_expr() }}
{% endif %}
{% endmacro %}
