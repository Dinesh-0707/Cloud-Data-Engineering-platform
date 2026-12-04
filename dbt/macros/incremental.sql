{#
  Incremental filter with a lookback window for late-arriving rows:
      <source_column> >= max(<target_column>) in {{ this }} - N days
  Used with incremental_strategy='merge', so the re-processed overlap is upserted, not
  duplicated. For out-of-order backfills older than the window, run --full-refresh.
#}
{% macro incremental_lookback(source_column, target_column=none, days=var('incremental_lookback_days')) -%}
  {%- if is_incremental() -%}
    {{ source_column }} >= (
      select coalesce(max({{ target_column or source_column }}), timestamp'1900-01-01')
             - interval {{ days }} days
      from {{ this }}
    )
  {%- else -%}
    true
  {%- endif -%}
{%- endmacro %}
