-- One row per invoice. The fact table behind the invoiced revenue metric.

select
    invoice_id,
    invoice_number,
    job_id,
    customer_id,
    job_type,
    issued_date,
    due_date,
    paid_date,
    invoice_status,
    is_paid,
    days_to_pay,
    net_amount,
    vat_rate,
    vat_amount,
    gross_amount
from {{ ref('int_invoices_joined_to_jobs') }}
