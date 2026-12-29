{#
  Rows a snapshot holds as current that are gone from its source: each one a deletion the
  snapshot is about to record. A few are clients leaving; many at once is a broken extract.
  Say how many is too many with warn_if and error_if on the test.
#}
{% test still_in_source(model, column_name, snapshot) %}
{%- set held = adapter.get_relation(database=target.database, schema=target.schema, identifier=snapshot) if execute else none -%}
{%- if held is none %}
-- No snapshot yet, so nothing can be lost.
SELECT 1 AS {{ column_name }} WHERE false
{%- else %}
SELECT held.{{ column_name }}
FROM {{ held }} AS held
WHERE held.dbt_valid_to >= to_timestamp('9999-12-31')
  AND NOT EXISTS (SELECT 1 FROM {{ model }} AS now WHERE now.{{ column_name }} = held.{{ column_name }})
{%- endif %}
{% endtest %}
