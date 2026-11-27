-- What: Singular dbt data test: returns every invoice in fct_invoices whose paid flag and
--   payment date disagree. Any returned row fails the test.
-- Why: is_paid comes from the status (invoice_status = paid) while days_to_pay comes from
--   paid_date (int_invoices_joined_to_jobs.sql). If the two ever disagreed, a paid invoice
--   would have no days_to_pay, or an unpaid one would have a payment date, and metrics built on
--   either column would quietly differ. This keeps them in step, and checks that nothing is
--   paid before it was issued (days_to_pay is never negative).
-- Component: dbt; runs in `dbt build` after fct_invoices is built, in Dagster's dbt_models asset
--   (dagster-code container) or `just dbt` (pipelines container). Reads <tenant>_marts; writes
--   nothing.
-- Used by: dbt (every .sql file under tests/ is a singular test, see test-paths in
--   dbt_project.yml).
-- Uses: ref('fct_invoices').
select
    invoice_id,
    invoice_status,
    is_paid,
    paid_date,
    days_to_pay
from {{ ref('fct_invoices') }}
-- A paid invoice must have a payment date, an unpaid one must not, and payment can't come
-- before the invoice was issued.
where (is_paid and paid_date is null)
   or (not is_paid and paid_date is not null)
   or days_to_pay < 0
