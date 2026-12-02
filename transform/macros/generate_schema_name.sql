{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name == 'staging' -%}
    telco_pulse_staging
  {%- elif custom_schema_name == 'marts' -%}
    telco_pulse_marts
  {%- else -%}
    {{ target.schema }}
  {%- endif -%}
{%- endmacro %}
