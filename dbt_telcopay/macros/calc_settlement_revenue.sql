{% macro calc_settlement_rev_inppn_raw(
    type_mitra='type_mitra',
    type_bisnis='type_bisnis',
    is_special_customer='is_special_customer',
    special_harga_jual='special_harga_jual',
    product_id='product_id',
    amount_map='amount_map',
    transaction_count='transaction_count',
    total_gross_amount='total_gross_amount',
    total_customer_price='total_customer_price'
) %}
    multiIf(
        {{ is_special_customer }} AND {{ type_bisnis }} != 'SWITCHING',
        toDecimal64({{ transaction_count }}, 2) * toDecimal64({{ special_harga_jual }}, 2),

        {{ type_bisnis }} = 'SWITCHING',
        multiIf(
            {{ type_mitra }} = 'SWITCHING',
            toDecimal64({{ transaction_count }}, 2) * toDecimal64({{ var('switching_default_fee', 30.0) }}, 2),

            {{ product_id }} IN ('{{ var("switching_passthrough_product_codes", ["OM", "TL"]) | join("', '") }}'),
            toDecimal64({{ total_gross_amount }}, 2),

            {{ amount_map }} > 0,
            toDecimal64({{ transaction_count }}, 2) * toDecimal64({{ amount_map }}, 2),

            toDecimal64({{ total_gross_amount }}, 2)
        ),

        toDecimal64({{ total_customer_price }}, 2)
    )
{% endmacro %}

{% macro calc_settlement_rev_exppn(rev_inppn_col='rev_inppn_raw', pajak='pajak', date_col='transaction_date') %}
    round(
        multiIf(
            {{ pajak }} IN ('TK1', 'PPN_11', 'PPN_12'),
            multiIf(
                {{ date_col }} >= toDate('{{ var("ppn_12_effective_date", "2025-01-01") }}'),
                toFloat64({{ rev_inppn_col }}) / (1.0 + {{ var("ppn_12_rate", 0.12) }}),

                {{ date_col }} >= toDate('2022-04-01'),
                toFloat64({{ rev_inppn_col }}) / (1.0 + {{ var("default_ppn_rate", 0.11) }}),

                toFloat64({{ rev_inppn_col }}) / 1.10
            ),
            toFloat64({{ rev_inppn_col }})
        ),
        2
    )
{% endmacro %}
