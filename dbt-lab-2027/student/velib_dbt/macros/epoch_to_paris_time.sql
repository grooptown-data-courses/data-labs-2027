{#
  epoch_to_paris_time(column): epoch seconds (an integer, as in the GBFS feed) -> local Paris date-time.

  Why a macro? The SQL is NOT the same in every warehouse. dbt picks the right version for the
  current target with adapter.dispatch():
    - bigquery__...  for BigQuery   (timestamp_seconds + DATETIME in a time zone)
    - default__...   for everything else: DuckDB and PostgreSQL both understand this one
  The result is a date-time WITHOUT time zone (DuckDB TIMESTAMP, BigQuery DATETIME, PostgreSQL timestamp),
  in Paris local time, like the Day 1 PySpark lab (session time zone Europe/Paris).
#}
{% macro epoch_to_paris_time(epoch_seconds) -%}
    {{ return(adapter.dispatch('epoch_to_paris_time', 'velib_dbt')(epoch_seconds)) }}
{%- endmacro %}

{% macro default__epoch_to_paris_time(epoch_seconds) -%}
    (to_timestamp({{ epoch_seconds }}) at time zone 'Europe/Paris')
{%- endmacro %}

{% macro bigquery__epoch_to_paris_time(epoch_seconds) -%}
    datetime(timestamp_seconds({{ epoch_seconds }}), 'Europe/Paris')
{%- endmacro %}
