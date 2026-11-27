-- What: Staging view stg_dummy__customers: one row per customer from the raw dummy_customers
--   table, with explicit names and types.
-- Why: Staging rule: one model per source table, rename and cast only, no business logic
--   (AGENTS.md, docs/adr/0007-modelling-dbt.md). Downstream models read this view, never raw,
--   so a change in the raw table only has to be handled here.
-- Component: dbt; built as a view in <tenant>_staging (dbt_project.yml) by Dagster's dbt_models
--   asset in the dagster-code container (asset key staging/stg_dummy__customers, group staging)
--   or by just dbt in the pipelines container. Not readable by Cube (no grants on staging).
-- Used by: int_invoices_joined_to_jobs.sql and dim_customers.sql (ref), the relationships test
--   on stg_dummy__jobs.customer_id (_dummy__models.yml), the unit test in
--   _intermediate__models.yml.
-- Uses: source('dummy', 'customers') = <tenant>_raw.dummy_customers (_dummy__sources.yml),
--   loaded by dlt from pipelines/src/plumber/sources/dummy.py.
-- Explicit column list: downstream models see only these, never extra columns dlt adds to raw
-- tables (such as _dlt_load_id). Casts restate the types the dlt source declares.
select
    customer_id::bigint          as customer_id,
    customer_name::text          as customer_name,
    -- residential or commercial (tested in _dummy__models.yml).
    segment::text                as segment,
    county::text                 as county,
    created_date::date           as created_date
from {{ source('dummy', 'customers') }}
