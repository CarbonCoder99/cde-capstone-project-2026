{#
  Source timestamps are UTC (TIMESTAMP_NTZ). Business questions ("lunch peak", "which day did the
  order fall on", "which contract applied") are about LOCAL Lisbon time, which also handles the
  October clock change. These macros convert before extracting anything.
#}
{% macro local_ts(column) -%}
    convert_timezone('UTC', '{{ var("local_timezone") }}', {{ column }})
{%- endmacro %}

{% macro local_hour(column) -%}
    extract(hour from {{ local_ts(column) }})
{%- endmacro %}

{% macro local_date(column) -%}
    cast({{ local_ts(column) }} as date)
{%- endmacro %}