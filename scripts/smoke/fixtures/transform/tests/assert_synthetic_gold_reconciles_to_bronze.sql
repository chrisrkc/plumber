-- Fixture only: Gold has exactly the Bronze observations and the same total amount (no rows
-- dropped or fanned out by the join). Returns a row only on a mismatch.
with bronze as (
    select count(*) as n, coalesce(sum(amount), 0) as total
    from {{ source('synthetic', 'observations') }}
),
gold as (
    select count(*) as n, coalesce(sum(amount), 0) as total
    from {{ ref('fct_synthetic_observations') }}
)
select bronze.n, gold.n, bronze.total, gold.total
from bronze cross join gold
where bronze.n <> gold.n or bronze.total <> gold.total
