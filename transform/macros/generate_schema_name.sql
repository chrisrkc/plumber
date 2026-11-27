-- What: Overrides dbt's built-in generate_schema_name so every node's schema is
--   <tenant>_<layer> (e.g. demo_alpha_marts), and defines plumber_tenant(), which reads and
--   validates the tenant var.
-- Why: One dbt project serves every tenant without copies; the tenant var chosen per run decides
--   where everything lands (docs/adr/0005-multi-tenancy.md, docs/adr/0007-modelling-dbt.md,
--   Tenancy). dbt's default would give <profile schema>_<custom schema>, i.e. public_marts for
--   every tenant. The tenant id ends up inside SQL identifiers, so it is validated here even
--   though plumber.tenants already validated it: dbt can also be run by hand with any --vars.
-- Component: dbt, at parse/compile time for every model and test, wherever dbt runs: image
--   build (dbt parse with tenant manifest_build), Dagster's dbt_models asset in the dagster-code
--   container, and just dbt in the pipelines container. Produces the <tenant>_staging,
--   <tenant>_intermediate and <tenant>_marts schemas in the warehouse; Cube reads
--   <tenant>_marts (semantic/model/cubes/*.yml build the same name from the JWT tenant).
-- Used by: dbt itself, for every node (dbt calls a project macro named generate_schema_name in
--   place of its own). The +schema values in dbt_project.yml (staging, intermediate, marts,
--   audit) arrive here as custom_schema_name.
-- Uses: var('tenant') (passed as --vars by pipelines/src/plumber/transform.py dbt_vars and
--   definitions.py), modules.re, exceptions.raise_compiler_error. The id rule must match
--   TENANT_ID_PATTERN and the pg_ check in pipelines/src/plumber/tenants.py.
--
-- Schema for every node: <tenant>_<layer>, e.g. demo_alpha_marts.
-- The tenant comes from --vars '{tenant: ...}' and is validated here because it
-- becomes part of an SQL identifier. Models must set a layer schema (+schema in
-- dbt_project.yml). Data tests get +schema audit there too, so they take the second branch
-- and land in <tenant>_audit; any other node with no +schema (none exist in v0) falls back
-- to <tenant>_audit in the first branch.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {#- The output of this macro is the schema name itself, so every tag and comment here trims
        whitespace; any stray character would end up in the name. -#}
    {%- set tenant = plumber_tenant() -%}
    {%- if custom_schema_name is none -%}
        {#- No +schema: a non-model node falls back to <tenant>_audit (data tests never get
            here; they have +schema audit), but a model must belong to a layer, so fail loudly
            rather than build it in the wrong schema. -#}
        {%- if node.resource_type == 'model' -%}
            {{ exceptions.raise_compiler_error(
                "Model " ~ node.name ~ " has no layer schema. Put it under staging/, "
                ~ "intermediate/ or marts/, or set +schema.") }}
        {%- endif -%}
        {{ tenant }}_audit
    {%- else -%}
        {#- e.g. tenant demo_alpha + layer marts -> demo_alpha_marts. -#}
        {{ tenant }}_{{ custom_schema_name | trim }}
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
