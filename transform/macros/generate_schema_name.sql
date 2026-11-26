{#
  Schema for every node: <tenant>_<layer>, e.g. demo_alpha_marts.
  The tenant comes from --vars '{tenant: ...}' and is validated here because it
  becomes part of an SQL identifier. Models must set a layer schema (+schema in
  dbt_project.yml); other nodes (tests) fall back to <tenant>_audit.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set tenant = plumber_tenant() -%}
    {%- if custom_schema_name is none -%}
        {%- if node.resource_type == 'model' -%}
            {{ exceptions.raise_compiler_error(
                "Model " ~ node.name ~ " has no layer schema. Put it under staging/, "
                ~ "intermediate/ or marts/, or set +schema.") }}
        {%- endif -%}
        {{ tenant }}_audit
    {%- else -%}
        {{ tenant }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}


{#- The validated tenant id. Same rule as pipelines/src/plumber/tenants.py. -#}
{% macro plumber_tenant() -%}
    {%- set tenant = var('tenant', none) -%}
    {%- if tenant is none -%}
        {{ exceptions.raise_compiler_error(
            "No tenant. Run: dbt build --vars '{tenant: <id>}' (or: just dbt <id>)") }}
    {%- endif -%}
    {%- set tenant = tenant | string -%}
    {%- if not modules.re.match('^[a-z][a-z0-9_]{1,30}$', tenant) or tenant.startswith('pg_') -%}
        {{ exceptions.raise_compiler_error("Invalid tenant id: " ~ tenant) }}
    {%- endif -%}
    {{- tenant -}}
{%- endmacro %}
