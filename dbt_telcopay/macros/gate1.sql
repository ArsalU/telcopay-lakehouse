{% macro gate1_predicate(alias=none) %}
{%- set p = (alias ~ '.') if alias else '' -%}
{{ p }}tx_id != ''
  AND {{ p }}amount > 0
  AND {{ p }}customer_price > 0
  AND {{ p }}product_code != ''
  AND {{ p }}organization_code != ''
  AND {{ p }}source_sheet_status = 'SUCCESS'
  AND {{ p }}transaction_date > toDate('1970-01-01')
{%- endmacro %}
