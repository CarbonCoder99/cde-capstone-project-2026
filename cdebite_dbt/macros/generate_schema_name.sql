{#
  By default dbt builds schema names like <target_schema>_<custom_schema> (e.g. STAGING_MARTS).
  We want the custom schema used exactly as written, so models land in STAGING, INTERMEDIATE
  and MARTS: the schemas Terraform created and granted access to.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}