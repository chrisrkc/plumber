{{ plumber_model(requires_sources=['api_football']) }}
-- Model 1 (class S): one row per season entry of each current API-Football league record
-- (competition x season). Grain key: version_id + season_ordinal (the array position); the
-- semantic key competition_id + season_year is checked by competition_season_key_count
-- (a repeated season year is flagged, never merged). Absent league records are excluded
-- (history stays in Bronze versions).
with leagues as (
    {{ plumber_versions('api_football', 'league') }}
),

seasons as (
    select l.*, s.value as season, s.ordinality - 1 as season_ordinal
    from leagues as l
    cross join lateral jsonb_array_elements({{ api_array("(l.payload -> 'seasons')") }})
        with ordinality as s(value, ordinality)
),

typed as (
    select
        s.*,
        {{ plumber_json_typed("(s.payload #> '{league,id}')", 'integer') }} as competition_id,
        {{ plumber_json_typed("(s.season -> 'year')", 'integer') }} as season_year,
        {{ plumber_json_state('s.season', 'year', 'integer') }} as season_year_state
    from seasons as s
)

select
    version_id,
    season_ordinal,
    competition_id,
    {{ plumber_key_id('source_record_key') }} as record_key_competition_id,
    season_year,
    season_year_state,
    {{ plumber_json_typed("(payload #> '{league,name}')", 'text') }} as competition_name,
    {{ plumber_json_typed("(payload #> '{league,type}')", 'text') }} as competition_type,
    {{ plumber_json_typed("(payload #> '{country,name}')", 'text') }} as country_name,
    {{ plumber_json_typed("(payload #> '{country,code}')", 'text') }} as country_code,
    {{ plumber_json_typed("(season -> 'start')", 'date_iso') }} as season_start_date,
    {{ plumber_json_state('season', 'start', 'date_iso') }} as season_start_date_state,
    {{ plumber_json_typed("(season -> 'end')", 'date_iso') }} as season_end_date,
    {{ plumber_json_state('season', 'end', 'date_iso') }} as season_end_date_state,
    {{ plumber_json_typed("(season -> 'current')", 'boolean') }} as season_current_flag,
    {{ plumber_json_typed("(season #> '{coverage,fixtures,events}')", 'boolean') }} as coverage_events,
    {{ plumber_json_typed("(season #> '{coverage,fixtures,lineups}')", 'boolean') }} as coverage_lineups,
    {{ plumber_json_typed("(season #> '{coverage,fixtures,statistics_fixtures}')", 'boolean') }}
        as coverage_fixture_statistics,
    {{ plumber_json_typed("(season #> '{coverage,fixtures,statistics_players}')", 'boolean') }}
        as coverage_player_statistics,
    -- Provider claims about other endpoints: kept raw, not interpreted (use_status raw_only).
    case when jsonb_typeof(season -> 'coverage') = 'object'
        then (season -> 'coverage') - 'fixtures' end as coverage_other_raw,
    count(*) over (partition by competition_id, season_year) as competition_season_key_count,
    provider, source_record_type, source_scope_key, source_record_key, version_seq,
    version_change, payload_hash, version_snapshot_id, version_first_observed_at,
    record_last_checked_at, record_last_check_snapshot_id, record_check_state
from typed
