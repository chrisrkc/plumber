select
    job_id::bigint                  as job_id,
    customer_id::bigint             as customer_id,
    job_type::text                  as job_type,
    status::text                    as job_status,
    quoted_net_amount::numeric(12, 2) as quoted_net_amount,
    created_date::date              as created_date,
    completed_date::date            as completed_date
from {{ source('dummy', 'jobs') }}
