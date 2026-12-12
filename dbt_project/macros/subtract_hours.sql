{# Cross-database macro to subtract hours from a timestamp expression.
   Handles the dialect difference between Snowflake (DATEADD) and DuckDB (INTERVAL). #}

{% macro subtract_hours(timestamp_expr, hours) %}
    {%- if target.type == 'snowflake' -%}
        dateadd(hour, -{{ hours }}, {{ timestamp_expr }})
    {%- else -%}
        ({{ timestamp_expr }} - interval '{{ hours }} hours')
    {%- endif -%}
{% endmacro %}
