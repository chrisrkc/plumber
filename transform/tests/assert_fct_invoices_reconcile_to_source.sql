-- Fails if the mart has lost or duplicated invoices or money compared with the raw data,
-- e.g. through a join that drops or fans out rows.
with mart as (
    select count(*) as invoices, coalesce(sum(net_amount), 0) as net
    from {{ ref('fct_invoices') }}
),

raw as (
    select count(*) as invoices, coalesce(sum(net_amount), 0) as net
    from {{ source('dummy', 'invoices') }}
)

select mart.invoices as mart_invoices, raw.invoices as raw_invoices,
       mart.net as mart_net, raw.net as raw_net
from mart cross join raw
where mart.invoices <> raw.invoices or mart.net <> raw.net
