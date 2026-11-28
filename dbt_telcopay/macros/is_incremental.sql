{# Overriding dbt-core's default is_incremental() macro to safely handle unit tests on ClickHouse #}
{% macro is_incremental() %}
    {#-- do not run introspective queries in parsing or unit tests where this.schema is undefined #}
    {% if not execute or this.schema is undefined or not this.schema %}
        {{ return(False) }}
    {% else %}
        {% set relation = adapter.get_relation(this.database, this.schema, this.table) %}
        {{ return(relation is not none
                  and relation.type == 'table'
                  and model.config.materialized == 'incremental'
                  and not should_full_refresh()) }}
    {% endif %}
{% endmacro %}
