{#-
  The few expressions that differ between Snowflake and DuckDB, so the same models run on both
  (ADR 0009). Each macro dispatches on the adapter; anything else falls back to the Snowflake form.
-#}

{% macro ts_tz(expr) -%}
    {{ return(adapter.dispatch('ts_tz', 'streaming_lakehouse')(expr)) }}
{%- endmacro %}
{% macro default__ts_tz(expr) -%} to_timestamp_tz({{ expr }}) {%- endmacro %}
{% macro duckdb__ts_tz(expr) -%} cast({{ expr }} as timestamptz) {%- endmacro %}

{% macro money(expr) -%}
    {{ return(adapter.dispatch('money', 'streaming_lakehouse')(expr)) }}
{%- endmacro %}
{% macro default__money(expr) -%} cast({{ expr }} as number(18, 2)) {%- endmacro %}
{% macro duckdb__money(expr) -%} cast({{ expr }} as decimal(18, 2)) {%- endmacro %}

{% macro day_of(expr) -%}
    {{ return(adapter.dispatch('day_of', 'streaming_lakehouse')(expr)) }}
{%- endmacro %}
{% macro default__day_of(expr) -%} to_date({{ expr }}) {%- endmacro %}
{% macro duckdb__day_of(expr) -%} cast({{ expr }} as date) {%- endmacro %}

{% macro hours_before(hours, expr) -%}
    {{ return(adapter.dispatch('hours_before', 'streaming_lakehouse')(hours, expr)) }}
{%- endmacro %}
{% macro default__hours_before(hours, expr) -%} dateadd(hour, -{{ hours }}, {{ expr }}) {%- endmacro %}
{% macro duckdb__hours_before(hours, expr) -%} ({{ expr }} - interval {{ hours }} hour) {%- endmacro %}

{% macro minutes_between(start_expr, end_expr) -%}
    {{ return(adapter.dispatch('minutes_between', 'streaming_lakehouse')(start_expr, end_expr)) }}
{%- endmacro %}
{% macro default__minutes_between(start_expr, end_expr) -%} datediff(minute, {{ start_expr }}, {{ end_expr }}) {%- endmacro %}
{% macro duckdb__minutes_between(start_expr, end_expr) -%} date_diff('minute', {{ start_expr }}, {{ end_expr }}) {%- endmacro %}
