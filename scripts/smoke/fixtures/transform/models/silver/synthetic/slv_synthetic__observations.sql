{{ plumber_model(requires_sources=['synthetic']) }}
-- Fixture only: one Silver row per synthetic observation (rename and cast).
-- Copied into test images by pipelines/Dockerfile; see ../../bronze/synthetic/_synthetic__sources.yml.
select
    observation_id::bigint as observation_id,
    item_id::bigint as item_id,
    observed_on::date as observed_on,
    amount::numeric(12, 2) as amount
from {{ source('synthetic', 'observations') }}
