-- What: Singular dbt data test: compares dim_customers with the raw dummy tables it summarises
--   (customers, jobs, invoices). Returns one row, showing both sides, if any total differs.
-- Why: dim_customers aggregates jobs and invoices per customer and joins them back with left
--   joins. A wrong join key, a lost customer or a double-counted invoice would change the
--   totals without breaking any key test. This is the dbt counterpart of
--   assert_fct_invoices_reconcile_to_source.sql for the customer mart; the smoke test checks
--   the customer count too, but only this test runs on every dbt build.
-- Component: dbt; runs in `dbt build` after dim_customers is built, in Dagster's dbt_models
--   asset (dagster-code container) or `just dbt` (pipelines container). Reads <tenant>_marts
--   and <tenant>_raw; writes nothing.
-- Used by: dbt (every .sql file under tests/ is a singular test, see test-paths in
--   dbt_project.yml).
-- Uses: ref('dim_customers'), source('dummy', 'customers'), source('dummy', 'jobs') and
--   source('dummy', 'invoices') (_dummy__sources.yml).
-- coalesce: sum() over no rows is null, and a comparison with null is never true, which would
-- hide a mismatch.
with mart as (
    select
        count(*)                                as customers,
        coalesce(sum(job_count), 0)             as jobs,
        coalesce(sum(invoice_count), 0)         as invoices,
        coalesce(sum(lifetime_net_invoiced), 0) as net
    from {{ ref('dim_customers') }}
),

raw as (
    select
        (select count(*) from {{ source('dummy', 'customers') }})   as customers,
        (select count(*) from {{ source('dummy', 'jobs') }})        as jobs,
        (select count(*) from {{ source('dummy', 'invoices') }})    as invoices,
        (select coalesce(sum(net_amount), 0) from {{ source('dummy', 'invoices') }}) as net
)

-- Both CTEs are one row each, so the cross join is one row, returned only on a mismatch.
select
    mart.customers as mart_customers, raw.customers as raw_customers,
    mart.jobs      as mart_jobs,      raw.jobs      as raw_jobs,
    mart.invoices  as mart_invoices,  raw.invoices  as raw_invoices,
    mart.net       as mart_net,       raw.net       as raw_net
from mart cross join raw
where mart.customers <> raw.customers
   or mart.jobs <> raw.jobs
   or mart.invoices <> raw.invoices
   or mart.net <> raw.net
