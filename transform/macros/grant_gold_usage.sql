-- What: Macro that returns a GRANT USAGE ON SCHEMA statement for this run's tenant Gold schema
--   (<tenant>_gold), if the run built into it, and nothing otherwise.
-- Why: Postgres needs two privileges to read a table: USAGE on its schema and SELECT on the
--   table. The +grants config in dbt_project.yml covers SELECT on the Gold tables; this covers
--   the schema. dbt creates <tenant>_gold itself (the Postgres bootstrap doesn't), so the grant
--   has to come from dbt too. Only the exact Gold schema name is granted, never a suffix match,
--   so Bronze, Silver and audit stay unreadable to cube_reader
--   (docs/adr/0012-medallion-schemas.md, Access).
-- Component: dbt, as the on-run-end hook in dbt_project.yml, run as the plumber role after every
--   dbt build in the dagster-code container (Dagster) or the pipelines container (just dbt).
--   With no Gold models the statement list is empty and the hook does nothing.
-- Used by: dbt_project.yml, on-run-end, called as grant_gold_usage(schemas, 'cube_reader').
-- Uses: dbt's on-run-end context variable `schemas` (schemas built in this run),
--   plumber_tenant() from generate_schema_name.sql, and adapter.quote to quote identifiers. The
--   role must already exist (infra/postgres/init/01-init.sql creates cube_reader).
{% macro grant_gold_usage(schemas, role) -%}
    {%- set gold = plumber_tenant() ~ '_gold' -%}
    {%- if gold in schemas -%}
        {#- Quoted, so the names go into the SQL as identifiers. -#}
        grant usage on schema {{ adapter.quote(gold) }} to {{ adapter.quote(role) }};
    {%- endif -%}
{%- endmacro %}
