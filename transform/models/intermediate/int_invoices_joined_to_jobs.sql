-- One row per invoice, with its job and customer attributes.
-- Invoices -> jobs and jobs -> customers are many-to-one, so this never fans out.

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
    jobs.customer_id,
    jobs.job_type,
    customers.segment                               as customer_segment,
    customers.county                                as customer_county,
    invoices.issued_date,
    invoices.due_date,
    invoices.paid_date,
    invoices.invoice_status,
    invoices.invoice_status = 'paid'                as is_paid,
    invoices.paid_date - invoices.issued_date       as days_to_pay,
    invoices.net_amount,
    invoices.vat_rate,
    invoices.vat_amount,
    invoices.gross_amount
from invoices
inner join jobs on jobs.job_id = invoices.job_id
inner join customers on customers.customer_id = jobs.customer_id
