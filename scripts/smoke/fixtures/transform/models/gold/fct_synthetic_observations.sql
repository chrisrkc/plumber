{{ plumber_model(requires_sources=['synthetic']) }}
-- Fixture only: synthetic observations with their item's category, read by the fixture Cube
-- model (scripts/smoke/fixtures/semantic/model/). Built in <tenant>_gold; cube_reader gets
-- SELECT through the production gold +grants config.
select
    o.observation_id,
    o.item_id,
    i.category,
    o.observed_on,
    o.amount
from {{ ref('slv_synthetic__observations') }} as o
join {{ ref('slv_synthetic__items') }} as i using (item_id)
