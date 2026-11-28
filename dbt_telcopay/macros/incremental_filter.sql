{% macro incremental_date_filter(date_col) %}
{% if is_incremental() %}
  {% set start_date = var('start_date', none) %}
  {% set end_date = var('end_date', none) %}
  {% set exec_date = var('execution_date', none) %}
  {% set lookback_days = var('lookback_days', none) %}
  {% if start_date is not none and end_date is not none %}
    AND {{ date_col }} >= toDate('{{ start_date }}') AND {{ date_col }} <= toDate('{{ end_date }}')
  {% elif exec_date is not none %}
    AND {{ date_col }} = toDate('{{ exec_date }}')
  {% else %}
    AND {{ date_col }} >= dateSub(day, {{ var('lookback_days', 3) if lookback_days is none else lookback_days }}, greatest((SELECT max(transaction_date) FROM {{ source('raw', 'transactions') }}), toDate('1970-01-10')))
  {% endif %}
{% endif %}
{% endmacro %}

{% macro incremental_where_clause(date_col) %}
{% if is_incremental() %}
  {% set start_date = var('start_date', none) %}
  {% set end_date = var('end_date', none) %}
  {% set exec_date = var('execution_date', none) %}
  {% set lookback_days = var('lookback_days', none) %}
  {% if start_date is not none and end_date is not none %}
    WHERE {{ date_col }} >= toDate('{{ start_date }}') AND {{ date_col }} <= toDate('{{ end_date }}')
  {% elif exec_date is not none %}
    WHERE {{ date_col }} = toDate('{{ exec_date }}')
  {% else %}
    WHERE {{ date_col }} >= dateSub(day, {{ var('lookback_days', 3) if lookback_days is none else lookback_days }}, greatest((SELECT max(transaction_date) FROM {{ source('raw', 'transactions') }}), toDate('1970-01-10')))
  {% endif %}
{% endif %}
{% endmacro %}

{% macro select_source_transactions(model_ref, source_system_expr='source_system', is_deleted_expr='toUInt8(0)') %}
SELECT
    tx_id,
    transaction_id,
    reference_number,
    transaction_timestamp,
    transaction_date,
    organization_code,
    partner_id,
    partner_name,
    customer_id,
    customer_name,
    biller_code,
    msisdn,
    product_code,
    product_name,
    product_category,
    amount,
    customer_price,
    hpp,
    wholesale_cost_hpp,
    mitra_fee,
    status_code,
    status,
    source_sheet_status,
    source_file_origin,
    voucher_code,
    ledger_journal_id,
    {{ source_system_expr }} AS source_system,
    {{ is_deleted_expr }} AS is_deleted,
    _source_file,
    _source_row,
    _file_sha256,
    _ingested_at,
    _source_version,
    _loaded_at
FROM {{ model_ref }}
WHERE {{ gate1_predicate() }}
{{ incremental_date_filter('transaction_date') }}
{% endmacro %}
