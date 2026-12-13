-- Use the schema name as written (staging, marts) instead of dbt's default
-- "<target schema>_<custom schema>" (public_staging), to match sql/init.sql.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name if custom_schema_name else target.schema }}
{%- endmacro %}
