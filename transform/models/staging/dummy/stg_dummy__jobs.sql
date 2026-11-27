-- What: Staging view stg_dummy__jobs: one row per job from the raw dummy_jobs table, with
--   explicit names and types.
-- Why: Staging rule: one model per source table, rename and cast only, no business logic
--   (AGENTS.md, docs/adr/0007-modelling-dbt.md). Downstream models read this view, never raw.
-- Component: dbt; built as a view in <tenant>_staging (dbt_project.yml) by Dagster's dbt_models
--   asset in the dagster-code container (asset key staging/stg_dummy__jobs, group staging) or by
--   just dbt in the pipelines container. Not readable by Cube (no grants on staging).
-- Used by: int_invoices_joined_to_jobs.sql and dim_customers.sql (ref), the relationships test
--   on stg_dummy__invoices.job_id (_dummy__models.yml), the unit test in
--   _intermediate__models.yml.
-- Uses: source('dummy', 'jobs') = <tenant>_raw.dummy_jobs (_dummy__sources.yml), loaded by dlt
--   from pipelines/src/plumber/sources/dummy.py.
-- Explicit column list: downstream models see only these, never extra columns dlt adds to raw
-- tables. Casts restate the types the dlt source declares (money is decimal(12, 2)).
select
    job_id::bigint                  as job_id,
    -- Links the job to stg_dummy__customers (relationships test in _dummy__models.yml).
    customer_id::bigint             as customer_id,
    -- e.g. boiler_service or rewire; carried through to fct_invoices and Cube's job_type.
    job_type::text                  as job_type,
    -- Renamed from the generic `status` so it can't clash with invoice_status after joins.
    status::text                    as job_status,
    -- EUR, excluding VAT. The quote; what was invoiced is in stg_dummy__invoices.
    quoted_net_amount::numeric(12, 2) as quoted_net_amount,
    created_date::date              as created_date,
    -- Null until the job is completed.
    completed_date::date            as completed_date
from {{ source('dummy', 'jobs') }}
