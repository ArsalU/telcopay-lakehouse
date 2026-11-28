{% macro generate_pattern_rules(partner_name_col='tx.partner_name') %}
{#
  generate_pattern_rules.sql - Compile-time Pattern Rules Generator for 6-Level Waterfall
  Reads `pattern_rules` seed ordered by priority ASC, rule_id ASC and emits ClickHouse
  condition-value pairs for use inside a `multiIf(...)` expression.
#}
{% if execute %}
    {% set query %}
        SELECT
            rule_id,
            priority,
            match_column,
            pattern_type,
            pattern_value,
            target_tier
        FROM {{ ref('pattern_rules') }}
        ORDER BY priority ASC, rule_id ASC
    {% endset %}
    {% set results = run_query(query) %}
    {% if results and results.rows | length > 0 %}
        {% for row in results %}
            positionCaseInsensitive({{ partner_name_col }}, '{{ row["pattern_value"] }}') > 0, '{{ row["target_tier"] }}',
        {% endfor %}
    {% else %}
        positionCaseInsensitive({{ partner_name_col }}, 'SHOPAGORA') > 0, 'BUCKET_ECOMMERCE',
        positionCaseInsensitive({{ partner_name_col }}, 'POCKETPAY') > 0, 'BUCKET_EWALLET',
        positionCaseInsensitive({{ partner_name_col }}, 'QUICKSWITCH') > 0, 'BUCKET_FINTECH',
        positionCaseInsensitive({{ partner_name_col }}, 'SKYBOOK') > 0, 'BUCKET_OTA',
        positionCaseInsensitive({{ partner_name_col }}, 'MINIMART') > 0, 'BUCKET_MODERN_CHANNEL',
        positionCaseInsensitive({{ partner_name_col }}, 'SWITCHNET') > 0, 'BUCKET_SWITCHING_B2B',
        positionCaseInsensitive({{ partner_name_col }}, 'KOPERASI MITRA') > 0, 'BUCKET_COOPERATIVE',
        positionCaseInsensitive({{ partner_name_col }}, 'VOUCHERKIOSK') > 0, 'BUCKET_SERVER_TIER_1',
        positionCaseInsensitive({{ partner_name_col }}, 'VOUCHERKOSK') > 0, 'BUCKET_SERVER_TIER_1',
    {% endif %}
{% else %}
    positionCaseInsensitive({{ partner_name_col }}, 'SHOPAGORA') > 0, 'BUCKET_ECOMMERCE',
    positionCaseInsensitive({{ partner_name_col }}, 'POCKETPAY') > 0, 'BUCKET_EWALLET',
    positionCaseInsensitive({{ partner_name_col }}, 'QUICKSWITCH') > 0, 'BUCKET_FINTECH',
    positionCaseInsensitive({{ partner_name_col }}, 'SKYBOOK') > 0, 'BUCKET_OTA',
    positionCaseInsensitive({{ partner_name_col }}, 'MINIMART') > 0, 'BUCKET_MODERN_CHANNEL',
    positionCaseInsensitive({{ partner_name_col }}, 'SWITCHNET') > 0, 'BUCKET_SWITCHING_B2B',
    positionCaseInsensitive({{ partner_name_col }}, 'KOPERASI MITRA') > 0, 'BUCKET_COOPERATIVE',
    positionCaseInsensitive({{ partner_name_col }}, 'VOUCHERKIOSK') > 0, 'BUCKET_SERVER_TIER_1',
    positionCaseInsensitive({{ partner_name_col }}, 'VOUCHERKOSK') > 0, 'BUCKET_SERVER_TIER_1',
{% endif %}
{% endmacro %}
