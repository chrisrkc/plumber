{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 39 (class D): empirical null -> 0 research variants (R-SEM-13). The proposed empirical
-- variants are NOT activated (activation pending an explicit decision): this table has its
-- typed schema and no rows. The standard baseline (observed values, saves_clean R-SEM-01,
-- passes inference R-SEM-04/05) is in slv_football__player_measurements, never here. No
-- applied flag or alternate value is published for an inactive variant.
-- Grain (when a variant is activated): variant_id x player observation x field.
select
    null::text as row_key,
    null::text as derivation_rule,
    null::text as variant_id,
    null::text as activation_status,
    null::bigint as fixture_id,
    null::text as version_id,
    null::integer as team_block_ordinal,
    null::integer as player_ordinal,
    null::text as field,
    null::numeric as variant_value,
    null::jsonb as contributors,
    null::text as input_set_hash
-- the population a variant would read (player measurements); no row while none is active
from {{ ref('slv_football__player_measurements') }}
where false
