-- What: Mart table dim_customers: one row per customer, with segment and county and lifetime
--   totals (job count, invoice count, first invoice date, net amount invoiced in EUR).
-- Why: Marts are the only tables the semantic layer reads (AGENTS.md;
--   docs/adr/0007-modelling-dbt.md). This is the customer dimension that invoices join to in
--   Cube, so metrics can be sliced by customer segment and county.
-- Component: dbt builds it as a table in <tenant>_marts (dbt_project.yml), with SELECT granted to
--   cube_reader, via Dagster's dbt_models asset in the dagster-code container (asset key
--   marts/dim_customers, group marts) or just dbt in the pipelines container. The cube service
--   reads it as cube_reader: semantic/model/cubes/customers.yml (customer_id, segment, county),
--   exposed as customers_segment and customers_county in the finance view.
-- Used by: semantic/model/cubes/customers.yml; the relationships test on
--   fct_invoices.customer_id and the tests on dim_customers in _marts__models.yml;
--   scripts/smoke/smoke_test.py (row count must equal raw dummy_customers).
-- Uses: ref('stg_dummy__customers'), ref('stg_dummy__jobs'), ref('int_invoices_joined_to_jobs').
-- One row per customer, with lifetime invoicing totals.
-- The job and invoice totals are aggregated to one row per customer before joining, so the
-- left joins below can't multiply customer rows.

with customers as (
    select * from {{ ref('stg_dummy__customers') }}
),

-- Jobs in any status, including quoted and cancelled ones.
jobs as (
    select customer_id, count(*) as job_count
    from {{ ref('stg_dummy__jobs') }}
    group by customer_id
),

-- From the intermediate model, which already carries customer_id from the job.
invoices as (
    select
        customer_id,
        count(*)            as invoice_count,
        min(issued_date)    as first_invoice_date,
        -- EUR, excluding VAT; paid and unpaid invoices alike.
        sum(net_amount)     as lifetime_net_invoiced
    from {{ ref('int_invoices_joined_to_jobs') }}
    group by customer_id
)

select
    customers.customer_id,
    customers.customer_name,
    customers.segment,
    customers.county,
    customers.created_date,
    -- Customers with no jobs or invoices get 0, not null.
    coalesce(jobs.job_count, 0)                     as job_count,
    coalesce(invoices.invoice_count, 0)             as invoice_count,
    -- Stays null for a customer who has never been invoiced.
    invoices.first_invoice_date,
    -- Wider than the per-invoice numeric(12, 2), since it sums many invoices.
    coalesce(invoices.lifetime_net_invoiced, 0)::numeric(14, 2) as lifetime_net_invoiced
from customers
-- Left joins keep every customer, with or without jobs and invoices.
left join jobs on jobs.customer_id = customers.customer_id
left join invoices on invoices.customer_id = customers.customer_id
