-- One row per customer, with lifetime invoicing totals.

with customers as (
    select * from {{ ref('stg_dummy__customers') }}
),

jobs as (
    select customer_id, count(*) as job_count
    from {{ ref('stg_dummy__jobs') }}
    group by customer_id
),

invoices as (
    select
        customer_id,
        count(*)            as invoice_count,
        min(issued_date)    as first_invoice_date,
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
    coalesce(jobs.job_count, 0)                     as job_count,
    coalesce(invoices.invoice_count, 0)             as invoice_count,
    invoices.first_invoice_date,
    coalesce(invoices.lifetime_net_invoiced, 0)::numeric(14, 2) as lifetime_net_invoiced
from customers
left join jobs on jobs.customer_id = customers.customer_id
left join invoices on invoices.customer_id = customers.customer_id
