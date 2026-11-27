-- What: Intermediate view int_invoices_joined_to_jobs: every invoice with its job's customer and
--   type, the customer's segment and county, and derived payment fields (is_paid, days_to_pay).
-- Why: Joins and business logic belong in the intermediate layer (AGENTS.md, dbt layers;
--   docs/adr/0007-modelling-dbt.md), so both marts share one definition of "an invoice with its
--   attributes" instead of repeating the joins.
-- Component: dbt; built as a view in <tenant>_intermediate (dbt_project.yml) by Dagster's
--   dbt_models asset in the dagster-code container (asset key
--   intermediate/int_invoices_joined_to_jobs, group intermediate, checked by
--   pipelines/tests/test_definitions.py) or by just dbt in the pipelines container. Not readable
--   by Cube (no grants on intermediate).
-- Used by: marts/fct_invoices.sql and marts/dim_customers.sql (ref). Tests and the unit test
--   are in _intermediate__models.yml.
-- Uses: ref('stg_dummy__invoices'), ref('stg_dummy__jobs'), ref('stg_dummy__customers').
-- One row per invoice, with its job and customer attributes.
-- Invoices -> jobs and jobs -> customers are many-to-one, so this never fans out.
-- A job can have more than one invoice (the dummy source bills large jobs as a deposit plus a
-- final invoice); the grain stays the invoice. The unique test on invoice_id and
-- tests/assert_fct_invoices_reconcile_to_source.sql check that no row is duplicated or lost.

with invoices as (
    select * from {{ ref('stg_dummy__invoices') }}
),

jobs as (
    select * from {{ ref('stg_dummy__jobs') }}
),

customers as (
    select * from {{ ref('stg_dummy__customers') }}
)

select
    invoices.invoice_id,
    invoices.invoice_number,
    invoices.job_id,
    -- Invoices don't carry a customer; it comes from the job.
    jobs.customer_id,
    jobs.job_type,
    -- Prefixed with customer_ so they read clearly once joined to invoice columns.
    customers.segment                               as customer_segment,
    customers.county                                as customer_county,
    invoices.issued_date,
    invoices.due_date,
    invoices.paid_date,
    invoices.invoice_status,
    -- Derived from the status, not from paid_date; tests/assert_paid_status_matches_paid_date.sql
    -- checks the two agree.
    invoices.invoice_status = 'paid'                as is_paid,
    -- date - date is an integer number of days in Postgres; null while paid_date is null.
    invoices.paid_date - invoices.issued_date       as days_to_pay,
    invoices.net_amount,
    invoices.vat_rate,
    invoices.vat_amount,
    invoices.gross_amount
from invoices
-- Inner joins: an invoice with no matching job or customer would be dropped. The relationships
-- tests in staging/dummy/_dummy__models.yml fail the build before that can happen unnoticed.
inner join jobs on jobs.job_id = invoices.job_id
inner join customers on customers.customer_id = jobs.customer_id
