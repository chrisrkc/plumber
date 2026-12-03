{{ plumber_model(requires_sources=['synthetic']) }}
-- Fixture only: one Silver row per synthetic item (rename and cast).
-- Copied into test images by pipelines/Dockerfile; see ../../bronze/synthetic/_synthetic__sources.yml.
select
    item_id::bigint as item_id,
    item_name::text as item_name,
    category::text as category
from {{ source('synthetic', 'items') }}
