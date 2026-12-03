{{ plumber_model(requires_sources=['api_football']) }}
-- Model 8 (class S): one row per lineup slot: lineups[lineup_team_ordinal].startXI[] (section
-- start_xi) or .substitutes[] (section bench), slot_ordinal = array position. Grain key:
-- version_id + lineup_team_ordinal + section + slot_ordinal. A positive player id is a
-- source-qualified reference (player_ref, provider api_football); 0, negative, null, absent
-- or malformed ids stay unresolved observations (R-ID-02/03, R-VAL-04): never merged, never
-- matched by name or shirt number. Position and grid are raw attributes; grid is held.
with details as (
    {{ plumber_versions('api_football', 'fixture_detail') }}
),

blocks as (
    select d.*, b.value as block, b.ordinality - 1 as lineup_team_ordinal
    from details as d
    cross join lateral jsonb_array_elements({{ api_array("(d.payload -> 'lineups')") }})
        with ordinality as b(value, ordinality)
),

slots as (
    select b.*, sec.section, s.value as slot, s.ordinality - 1 as slot_ordinal
    from blocks as b
    cross join (values ('start_xi', 'startXI'), ('bench', 'substitutes')) as sec(section, array_key)
    cross join lateral jsonb_array_elements({{ api_array("(b.block -> sec.array_key)") }})
        with ordinality as s(value, ordinality)
)

select
    version_id,
    lineup_team_ordinal,
    section,
    slot_ordinal,
    {{ plumber_key_id('source_record_key') }} as fixture_id,
    {{ plumber_json_typed("(block #> '{team,id}')", 'integer') }} as team_id,
    slot #> '{player,id}' as slot_player_id_raw,
    {{ plumber_ref("(slot #> '{player,id}')") }} as slot_player_ref,
    {{ plumber_ref_state("(slot #> '{player,id}')") }} as identity_state,
    'api_football'::text as player_ref_provider,
    {{ plumber_json_typed("(slot #> '{player,name}')", 'text') }} as slot_player_name,
    {{ plumber_json_typed("(slot #> '{player,number}')", 'integer') }} as shirt_number,
    {{ plumber_json_state("(slot -> 'player')", 'number', 'integer') }} as shirt_number_state,
    {{ plumber_json_typed("(slot #> '{player,pos}')", 'text') }} as nominal_position,
    {{ plumber_json_typed("(slot #> '{player,grid}')", 'text') }} as grid_raw,
    case when jsonb_typeof(slot -> 'player') = 'object' then 'shape_ok' else 'player_block_invalid' end
        as slot_shape_state,
    provider, source_record_type, source_scope_key, source_record_key, payload_hash,
    version_first_observed_at, record_last_checked_at, record_check_state
from slots
