{#
  on-run-end hook: let `role` use every schema built in this run whose name ends with
  `suffix`. Table-level SELECT comes from the +grants config on the models.
#}
{% macro grant_schema_usage(schemas, suffix, role) -%}
    {%- for schema in schemas if schema.endswith(suffix) -%}
        grant usage on schema {{ adapter.quote(schema) }} to {{ adapter.quote(role) }};
    {%- endfor -%}
{%- endmacro %}
