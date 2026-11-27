-- What: Macro that returns one GRANT USAGE ON SCHEMA statement for every schema built in the
--   current run whose name ends with a given suffix.
-- Why: Postgres needs two privileges to read a table: USAGE on its schema and SELECT on the
--   table. The +grants config in dbt_project.yml covers SELECT on the mart tables; this covers
--   the schema. dbt creates the <tenant>_marts schemas itself (the Postgres bootstrap doesn't),
--   so the grant has to come from dbt too (docs/adr/0007-modelling-dbt.md, Access).
-- Component: dbt, as the on-run-end hook in dbt_project.yml, run as the plumber role after every
--   dbt build in the dagster-code container (Dagster) or the pipelines container (just dbt).
--   The result is that the cube service, connecting as cube_reader, can read <tenant>_marts and
--   nothing else.
-- Used by: dbt_project.yml, on-run-end, called as grant_schema_usage(schemas, '_marts',
--   'cube_reader').
-- Uses: dbt's on-run-end context variable `schemas` (schemas built in this run) and
--   adapter.quote to quote identifiers. The role must already exist
--   (infra/postgres/init/01-init.sql creates cube_reader).
--
-- on-run-end hook: let `role` use every schema built in this run whose name ends with
-- `suffix`. Table-level SELECT comes from the +grants config on the models.
{% macro grant_schema_usage(schemas, suffix, role) -%}
    {#- Only marts: staging, intermediate and audit schemas stay invisible to cube_reader. -#}
    {%- for schema in schemas if schema.endswith(suffix) -%}
        {#- Quoted, so the names go into the SQL as identifiers. -#}
        grant usage on schema {{ adapter.quote(schema) }} to {{ adapter.quote(role) }};
    {%- endfor -%}
{%- endmacro %}
