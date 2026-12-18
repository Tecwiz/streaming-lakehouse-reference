{#- Use the configured schema name as-is (staging, marts) instead of prefixing it with the target schema.
    Fabric Warehouse names are case-sensitive, so they stay in lower case. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim | lower }}
    {%- endif -%}
{%- endmacro %}
