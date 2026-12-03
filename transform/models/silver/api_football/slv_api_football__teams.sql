{{ plumber_model(requires_sources=['api_football']) }}
-- Model 2 (class S): one row per current team record of an API-Football team list
-- (team x competition-season, from the list's scope league=<id>/season=<year>). Grain key:
-- source_scope_key + source_record_key; the semantic key team_id + competition_id +
-- season_year is checked by team_key_count (duplicates flagged, never merged). Names and
-- codes are descriptive attributes, never keys (R-ID-08).
with teams as (
    {{ plumber_versions('api_football', 'team') }}
)

select
    source_scope_key,
    source_record_key,
    version_id,
    {{ plumber_json_typed("(payload #> '{team,id}')", 'integer') }} as team_id,
    {{ plumber_json_state("(payload -> 'team')", 'id', 'integer') }} as team_id_state,
    {{ plumber_key_shape('source_record_key') }} as record_key_shape,
    {{ plumber_int_or_null(plumber_scope_part('source_scope_key', 'league')) }} as competition_id,
    {{ plumber_int_or_null(plumber_scope_part('source_scope_key', 'season')) }} as season_year,
    {{ plumber_json_typed("(payload #> '{team,name}')", 'text') }} as team_name,
    {{ plumber_json_typed("(payload #> '{team,code}')", 'text') }} as team_code,
    {{ plumber_json_typed("(payload #> '{team,country}')", 'text') }} as team_country,
    {{ plumber_json_typed("(payload #> '{team,founded}')", 'integer') }} as team_founded_year,
    {{ plumber_json_typed("(payload #> '{team,national}')", 'boolean') }} as team_is_national,
    -- Not registered: kept raw and held.
    payload -> 'venue' as venue_raw,
    count(*) over (partition by {{ plumber_json_typed("(payload #> '{team,id}')", 'integer') }},
                   source_scope_key) as team_key_count,
    provider, source_record_type, version_seq, version_change, payload_hash,
    version_snapshot_id, version_first_observed_at, record_last_checked_at,
    record_last_check_snapshot_id, record_check_state
from teams
