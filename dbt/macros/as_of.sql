{#
  The day a run is for, as SQL: the var as_of if it's given (Airflow passes {{ ds }}, so a
  backfill checks its own day), otherwise today.
#}
{% macro as_of() -%}
  {%- if var('as_of', none) -%} to_date('{{ var("as_of") }}') {%- else -%} current_date() {%- endif -%}
{%- endmacro %}
