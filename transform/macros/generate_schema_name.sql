-- What: Overrides dbt's built-in generate_schema_name so every node's schema is
--   <tenant>_<layer> (e.g. football_research_gold), and defines plumber_tenant(), which reads
--   and validates the tenant var.
-- Why: One dbt project serves every tenant without copies; the tenant var chosen per run decides
--   where everything lands (docs/adr/0005-multi-tenancy.md, docs/adr/0012-medallion-schemas.md).
--   dbt's default would give <profile schema>_<custom schema>, i.e. public_gold for every
--   tenant. The tenant id ends up inside SQL identifiers, so it is validated here even though
--   plumber.tenants already validated it: dbt can also be run by hand with any --vars.
--   The layer is validated too: models may only build Silver or Gold (dlt owns Bronze), and
--   data tests use the technical audit schema.
-- Component: dbt, at parse/compile time for every model and test, wherever dbt runs: image
--   build (dbt parse with tenant manifest_build), Dagster's dbt_models asset in the dagster-code
--   container, and just dbt in the pipelines container. Produces the <tenant>_silver,
--   <tenant>_gold and <tenant>_audit schemas in the warehouse; Cube reads <tenant>_gold.
-- Used by: dbt itself, for every node (dbt calls a project macro named generate_schema_name in
--   place of its own). The +schema values in dbt_project.yml (silver, gold, audit) arrive here
--   as custom_schema_name.
-- Uses: var('tenant') (passed as --vars by pipelines/src/plumber/transform.py dbt_vars and
--   definitions.py), modules.re, exceptions.raise_compiler_error. The id rule must match
--   TENANT_ID_PATTERN and the pg_ check in pipelines/src/plumber/tenants.py, and the model
--   layers must match its Layer minus bronze; pipelines/tests/test_tenant_id_rule.py checks both.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {#- The output of this macro is the schema name itself, so every tag and comment here trims
        whitespace; any stray character would end up in the name. -#}
    {%- set model_layers = ['silver', 'gold'] -%}
    {%- set tenant = plumber_tenant() -%}
    {%- set layer = none if custom_schema_name is none else custom_schema_name | trim -%}
    {%- if node.resource_type == 'model' -%}
        {#- A model must belong to a dbt-built layer; fail loudly rather than build it in the
            wrong schema. Bronze is written by dlt only. -#}
        {%- if layer not in model_layers -%}
            {{ exceptions.raise_compiler_error(
                "Model " ~ node.name ~ " has layer schema " ~ (layer or "none")
                ~ ". Models go under models/silver/ or models/gold/ (dbt never writes Bronze).") }}
        {%- endif -%}
        {{ tenant }}_{{ layer }}
    {%- elif layer is none or layer == 'audit' -%}
        {#- Data tests (+schema audit) and any other node without a layer use the technical
            <tenant>_audit schema. -#}
        {{ tenant }}_audit
    {%- else -%}
        {{ exceptions.raise_compiler_error(
            "Node " ~ node.name ~ " has unsupported schema " ~ layer ~ " (only audit).") }}
    {%- endif -%}
{%- endmacro %}


{#- The validated tenant id. Same rule as pipelines/src/plumber/tenants.py. -#}
{#- Also called by generate_schema_name above. Fails the whole run if the var is missing,
    does not match ^[a-z][a-z0-9_]{1,30}$, or starts with pg_ (reserved by Postgres). -#}
{% macro plumber_tenant() -%}
    {%- set tenant = var('tenant', none) -%}
    {%- if tenant is none -%}
        {{ exceptions.raise_compiler_error(
            "No tenant. Run: dbt build --vars '{tenant: <id>}' (or: just dbt <id>)") }}
    {%- endif -%}
    {#- --vars may parse a value as a number or bool; compare it as text. The pattern below is
        checked against tenants.py by pipelines/tests/test_tenant_id_rule.py. -#}
    {%- set tenant = tenant | string -%}
    {%- if not modules.re.match('^[a-z][a-z0-9_]{1,30}$', tenant) or tenant.startswith('pg_') -%}
        {{ exceptions.raise_compiler_error("Invalid tenant id: " ~ tenant) }}
    {%- endif -%}
    {{- tenant -}}
{%- endmacro %}
