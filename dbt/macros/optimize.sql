{# Post-hook for large gold tables: compact files and co-locate by common filter columns. #}
{% macro optimize_table(zorder_cols=[]) -%}
  {%- if zorder_cols | length > 0 -%}
    optimize {{ this }} zorder by ({{ zorder_cols | join(', ') }})
  {%- else -%}
    optimize {{ this }}
  {%- endif -%}
{%- endmacro %}
