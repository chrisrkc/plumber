{{ plumber_model(requires_sources=['api_football']) }}
-- Model 6 (class S): one row per team statistic observation of the current fixture detail:
-- statistics[team_block_ordinal].statistics[stat_ordinal]. Grain key: version_id +
-- team_block_ordinal + stat_ordinal (version-scoped observation key, R-ID-01). The semantic
-- key fixture_id + team_id + stat_type is a shape check (stat_key_count > 1 is flagged, never
-- deduplicated). Registered types get their typed target, unit and definition/use status;
-- an unregistered type is kept raw as 'unregistered:<slug>' with no typed value (raw_only).
-- A team block for a team not in the fixture is flagged (R-ID-11, team_in_fixture false).
with details as (
    {{ plumber_versions('api_football', 'fixture_detail') }}
),

blocks as (
    select d.*, b.value as block, b.ordinality - 1 as team_block_ordinal
    from details as d
    cross join lateral jsonb_array_elements({{ api_array("(d.payload -> 'statistics')") }})
        with ordinality as b(value, ordinality)
),

stats as (
    select b.*, s.value as stat, s.ordinality - 1 as stat_ordinal
    from blocks as b
    cross join lateral jsonb_array_elements({{ api_array("(b.block -> 'statistics')") }})
        with ordinality as s(value, ordinality)
),

registry as (
    select * from {{ plumber_registry_values(api_team_stat_registry(),
        ['provider_type', 'stat_type', 'typed_target', 'unit', 'value_kind', 'definition_status', 'use_status']) }}
),

typed as (
    select
        s.*,
        {{ plumber_key_id('s.source_record_key') }} as fixture_id,
        {{ plumber_json_typed("(s.block #> '{team,id}')", 'integer') }} as team_id,
        {{ plumber_json_typed("(s.stat -> 'type')", 'text') }} as stat_type_raw,
        s.stat -> 'value' as stat_value_raw,
        {{ plumber_json_typed("(s.payload #> '{teams,home,id}')", 'integer') }} as fixture_home_team_id,
        {{ plumber_json_typed("(s.payload #> '{teams,away,id}')", 'integer') }} as fixture_away_team_id
    from stats as s
)

select
    t.version_id,
    t.team_block_ordinal,
    t.stat_ordinal,
    t.fixture_id,
    t.team_id,
    {{ plumber_json_state("(t.block -> 'team')", 'id', 'integer') }} as team_id_state,
    case when t.team_id is null then 'unknown'
         when t.team_id in (t.fixture_home_team_id, t.fixture_away_team_id) then 'in_fixture'
         else 'not_in_fixture' end as team_in_fixture,
    t.stat_type_raw,
    coalesce(r.stat_type,
             'unregistered:' || coalesce(lower(regexp_replace(t.stat_type_raw, '[^A-Za-z0-9]+', '_', 'g')),
                                         'missing_type')) as stat_type,
    t.stat_value_raw,
    case r.typed_target
        when 'integer' then {{ plumber_json_typed('t.stat_value_raw', 'integer') }}::numeric
        when 'percent' then {{ plumber_json_typed('t.stat_value_raw', 'percent') }}
        when 'numeric' then {{ plumber_json_typed('t.stat_value_raw', 'numeric') }}
    end as stat_value,
    case r.typed_target
        when 'integer' then {{ plumber_json_state('t.stat', 'value', 'integer') }}
        when 'percent' then {{ plumber_json_state('t.stat', 'value', 'percent') }}
        when 'numeric' then {{ plumber_json_state('t.stat', 'value', 'numeric') }}
        else {{ plumber_json_state('t.stat', 'value', 'text') }}
    end as stat_value_state,
    coalesce(r.typed_target, 'jsonb') as typed_target,
    coalesce(r.unit, 'unknown') as unit,
    coalesce(r.value_kind, 'measure') as value_kind,
    coalesce(r.definition_status, 'unknown') as definition_status,
    coalesce(r.use_status, 'raw_only') as use_status,
    (r.stat_type is not null) as is_registered,
    count(*) over (partition by t.version_id, t.team_id, t.stat_type_raw) as stat_key_count,
    t.provider, t.source_record_type, t.source_scope_key, t.source_record_key, t.payload_hash,
    t.version_first_observed_at, t.record_last_checked_at, t.record_check_state
from typed as t
left join registry as r on r.provider_type = t.stat_type_raw
