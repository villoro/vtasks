{#
  Same naming as dbt's default (`<target schema>_<custom schema>`) except for the `lightdash` target, which has to
  declare a non-empty schema but must point at the same schemas production writes to (`_marts__books`, ...).
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'lightdash' and custom_schema_name is not none -%}
        _{{ custom_schema_name | trim }}
    {%- else -%}
        {{ default__generate_schema_name(custom_schema_name, node) }}
    {%- endif -%}
{%- endmacro %}
