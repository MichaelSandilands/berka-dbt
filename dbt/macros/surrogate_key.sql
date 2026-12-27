{#- A star's key for a business key: the same md5 Lab 01 used, so the two stars agree. -#}
{% macro surrogate_key(column) -%}
    md5(CAST({{ column }} AS STRING))
{%- endmacro %}
