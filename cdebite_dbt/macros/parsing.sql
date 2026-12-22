{#
  Parsing helpers for the Google Sheets staging models. Sheets arrive as TEXT (exactly as the
  cell is displayed), so typing happens here.

  Principle: NEVER GUESS. Each macro accepts only a small, explicit set of formats. A value that
  matches none becomes NULL, and a not_null test on the parsed column then fails loudly. That is
  far safer than silently mis-reading an ambiguous date such as 03/04/2026.
#}

{# trim whitespace; empty string -> NULL #}
{% macro clean_text(column) -%}
    nullif(trim({{ column }}), '')
{%- endmacro %}

{# ISO timestamps (space or T separator, optional fraction, optional trailing Z) or a bare date.
   Result is TIMESTAMP_NTZ and is treated as UTC, like every other timestamp in the platform. #}
{% macro parse_timestamp(column) -%}
    coalesce(
        try_to_timestamp_ntz(trim({{ column }}), 'YYYY-MM-DD HH24:MI:SS.FF'),
        try_to_timestamp_ntz(trim({{ column }}), 'YYYY-MM-DD HH24:MI:SS'),
        try_to_timestamp_ntz(trim({{ column }}), 'YYYY-MM-DD"T"HH24:MI:SS.FF'),
        try_to_timestamp_ntz(trim({{ column }}), 'YYYY-MM-DD"T"HH24:MI:SS'),
        try_to_timestamp_ntz(trim({{ column }}), 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
        try_to_timestamp_ntz(trim({{ column }}), 'YYYY-MM-DD HH24:MI'),
        try_to_timestamp_ntz(trim({{ column }}), 'YYYY-MM-DD')
    )
{%- endmacro %}

{# ISO date only #}
{% macro parse_date(column) -%}
    try_to_date(trim({{ column }}), 'YYYY-MM-DD')
{%- endmacro %}

{# Decimal numbers. Strips currency symbols and spaces; accepts a comma OR a dot as the decimal
   mark ('1,5' and '1.5'). A thousands separator ('1,200.50') fails to parse on purpose. #}
{% macro parse_decimal(column) -%}
    try_to_decimal(replace(regexp_replace(trim({{ column }}), '[^0-9,.-]', ''), ',', '.'), 18, 6)
{%- endmacro %}