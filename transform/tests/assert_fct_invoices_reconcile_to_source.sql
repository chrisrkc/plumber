-- What: Singular dbt data test: compares the invoice count and total net amount in fct_invoices
--   with the raw dummy_invoices table. Returns a row (and so fails) when they differ.
-- Why: Generic tests check columns one model at a time; they can't see rows dropped by an inner
--   join or duplicated by a fan-out somewhere between raw and the mart. This end-to-end check
--   does (docs/adr/0007-modelling-dbt.md, Tests). It protects the invoiced_revenue metric:
--   Cube sums fct_invoices.net_amount, so the mart total must equal raw.
-- Component: dbt; runs in `dbt build` after fct_invoices is built, in Dagster's dbt_models asset
--   (dagster-code container) or `just dbt` (pipelines container). Reads <tenant>_raw and
--   <tenant>_marts; writes nothing. scripts/smoke/smoke_test.py makes a similar check from
--   outside dbt (row counts, and Cube's total against SQL on raw).
-- Used by: dbt (every .sql file under tests/ is a singular test, see test-paths in
--   dbt_project.yml).
-- Uses: ref('fct_invoices'), source('dummy', 'invoices') (_dummy__sources.yml).
-- Fails if the mart has lost or duplicated invoices or money compared with the raw data,
-- e.g. through a join that drops or fans out rows.
-- coalesce: sum() over no rows is null, and a comparison with null is never true, which would
-- hide a mismatch.
with mart as (
    select count(*) as invoices, coalesce(sum(net_amount), 0) as net
    from {{ ref('fct_invoices') }}
),

raw as (
    select count(*) as invoices, coalesce(sum(net_amount), 0) as net
    from {{ source('dummy', 'invoices') }}
)

-- One row in, one row out: both CTEs are single aggregates. The row is returned only when
-- the counts or the totals differ, and it shows both sides.
select mart.invoices as mart_invoices, raw.invoices as raw_invoices,
       mart.net as mart_net, raw.net as raw_net
from mart cross join raw
where mart.invoices <> raw.invoices or mart.net <> raw.net
