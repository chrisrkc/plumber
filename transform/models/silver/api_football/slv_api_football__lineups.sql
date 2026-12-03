{{ plumber_model(requires_sources=['api_football']) }}
-- Model 7 (class S): one row per lineup team block of the current fixture detail
-- (lineups[lineup_team_ordinal]). Grain key: version_id + lineup_team_ordinal. Formation and
-- coach are descriptive; the startXI / substitutes arrays are described by shape and size
-- (slots in model 8). A block for a team not in the fixture is flagged (R-ID-11); two blocks
-- for one team are flagged (team_block_count), never merged.
with details as (
    {{ plumber_versions('api_football', 'fixture_detail') }}
),

blocks as (
    select d.*, b.value as block, b.ordinality - 1 as lineup_team_ordinal,
           {{ plumber_json_typed("(b.value #> '{team,id}')", 'integer') }} as team_id,
           {{ plumber_json_typed("(d.payload #> '{teams,home,id}')", 'integer') }} as fixture_home_team_id,
           {{ plumber_json_typed("(d.payload #> '{teams,away,id}')", 'integer') }} as fixture_away_team_id
    from details as d
    cross join lateral jsonb_array_elements({{ api_array("(d.payload -> 'lineups')") }})
        with ordinality as b(value, ordinality)
)

select
    version_id,
    lineup_team_ordinal,
    {{ plumber_key_id('source_record_key') }} as fixture_id,
    team_id,
    {{ plumber_json_state("(block -> 'team')", 'id', 'integer') }} as team_id_state,
    case when team_id is null then 'unknown'
         when team_id in (fixture_home_team_id, fixture_away_team_id) then 'in_fixture'
         else 'not_in_fixture' end as team_in_fixture,
    count(*) over (partition by version_id, team_id) as team_block_count,
    {{ plumber_json_typed("(block -> 'formation')", 'text') }} as formation_raw,
    block #> '{coach,id}' as coach_id_raw,
    {{ plumber_ref("(block #> '{coach,id}')") }} as coach_ref,
    {{ plumber_ref_state("(block #> '{coach,id}')") }} as coach_identity_state,
    {{ plumber_json_typed("(block #> '{coach,name}')", 'text') }} as coach_name,
    {{ api_feed_state('block', 'startXI') }} as start_xi_state,
    {{ api_array_length("(block -> 'startXI')") }} as start_xi_count,
    {{ api_feed_state('block', 'substitutes') }} as bench_state,
    {{ api_array_length("(block -> 'substitutes')") }} as bench_count,
    provider, source_record_type, source_scope_key, source_record_key, payload_hash,
    version_first_observed_at, record_last_checked_at, record_check_state
from blocks
