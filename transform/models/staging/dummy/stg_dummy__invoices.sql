select
    invoice_id::bigint              as invoice_id,
    invoice_number::text            as invoice_number,
    job_id::bigint                  as job_id,
    issued_date::date               as issued_date,
    due_date::date                  as due_date,
    paid_date::date                 as paid_date,
    status::text                    as invoice_status,
    net_amount::numeric(12, 2)      as net_amount,
    vat_rate::numeric(5, 4)         as vat_rate,
    vat_amount::numeric(12, 2)      as vat_amount,
    gross_amount::numeric(12, 2)    as gross_amount
from {{ source('dummy', 'invoices') }}
