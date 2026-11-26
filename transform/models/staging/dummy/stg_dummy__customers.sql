select
    customer_id::bigint          as customer_id,
    customer_name::text          as customer_name,
    segment::text                as segment,
    county::text                 as county,
    created_date::date           as created_date
from {{ source('dummy', 'customers') }}
