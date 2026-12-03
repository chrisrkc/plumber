{{ plumber_model(requires_sources=['api_football']) }}
-- Model 3 (class D): one row per API-Football fixture id, merging the current fixture list
-- record and the current fixture detail record per attribute (R-SRC-01 v2, contract 3.2):
--   - competition, season, round, teams: list; detail only when the list record is missing
--     (detail_only); a detail disagreement is flagged, a team disagreement held for review.
--   - kickoff, status, referee, venue: the record with the later successful check
--     (record_last_checked_at, unchanged checks included; a tie goes to the detail; an unknown
--     check time never outranks a known one). The other value stays in model 4.
--   - scores: detail; list scores only when the detail is missing (score_source
--     fixture_list). Played scores are held when the newer list's status class differs from
--     the detail's (detail_older_than_list), when newer list goals differ from the detail's,
--     or when the record is absent from the current list.
--   - a record absent from the latest complete list is kept (detail retained) and held.
-- Lineage (R-LIN-04): row_key, derivation_rule, contributors (one object per source version
-- used, the list absence transition and every other current list record with the same fixture
-- id included, each with its record key, check basis, check time and check snapshot), input_set_hash (sha256 of the sorted contributor version ids) and
-- input_observation_fingerprint (also over the checks that decided recency: an unchanged
-- recheck can change the result without a new version); no payload hash of its own.
-- oldest_contributor_last_checked_at is null when any contributor's check time is unknown.
-- Version time and check time are separate clocks.
with list_all as (
    select *, {{ plumber_key_id('source_record_key') }} as fixture_id
    from ({{ plumber_versions('api_football', 'fixture', current_only=true, include_absent=true) }}) as v
),

list_ranked as (
    select *,
        count(*) over (partition by fixture_id) as list_record_count,
        row_number() over (partition by fixture_id
                           order by record_last_checked_at desc nulls last, version_id) as list_rank
    from list_all
    where fixture_id is not null and not is_absent_transition
),

list_current as (
    select * from list_ranked where list_rank = 1
),

-- Every other current list record with the same fixture id (another scope): not used for any
-- value, but it decides multiple_list_records / list_record_count and the ranking, so it is a
-- contributor (role api_list_candidate) with its own version and check.
list_others as (
    select * from list_ranked where list_rank > 1
),

list_absent_versions as (
    select distinct on (a.fixture_id) a.fixture_id, a.version_id as list_absent_version_id,
           a.version_first_observed_at as list_absent_since,
           a.source_scope_key as list_absent_scope_key,
           a.source_record_key as list_absent_record_key
    from list_all as a
    where a.fixture_id is not null and a.is_absent_transition
      and not exists (select 1 from list_current as c where c.fixture_id = a.fixture_id)
    order by a.fixture_id, a.version_first_observed_at desc, a.version_id
),

-- An absence is evidence too: a complete list snapshot without the record established it, and
-- every later complete snapshot of that list re-confirms it (a reappearance would end it). Its
-- check time is therefore the scope's last complete check, never a record check.
list_absent as (
    select la.*,
           sc.scope_last_complete_check_at as list_absent_last_confirmed_at,
           sc.scope_last_complete_snapshot_id as list_absent_last_confirmed_snapshot_id
    from list_absent_versions as la
    left join {{ ref('slv_api_football__scope_checks') }} as sc
        on sc.source_record_type = 'fixture' and sc.source_scope_key = la.list_absent_scope_key
),

detail_current as (
    select *, {{ plumber_key_id('source_record_key') }} as fixture_id
    from ({{ plumber_versions('api_football', 'fixture_detail') }}) as v
),

ids as (
    select fixture_id from list_current
    union
    select fixture_id from detail_current where fixture_id is not null
),

joined as (
    select
        i.fixture_id,
        l.version_id as list_version_id,
        l.payload_hash as list_payload_hash,
        l.source_scope_key as list_source_scope_key,
        l.source_record_key as list_source_record_key,
        l.version_first_observed_at as list_version_first_observed_at,
        l.record_last_checked_at as list_record_last_checked_at,
        l.record_last_check_snapshot_id as list_record_last_check_snapshot_id,
        coalesce(l.list_record_count, 0) as list_record_count,
        la.list_absent_version_id,
        la.list_absent_since,
        la.list_absent_scope_key,
        la.list_absent_record_key,
        la.list_absent_last_confirmed_at,
        la.list_absent_last_confirmed_snapshot_id,
        d.version_id as detail_version_id,
        d.payload_hash as detail_payload_hash,
        d.source_scope_key as detail_source_scope_key,
        d.source_record_key as detail_source_record_key,
        d.version_first_observed_at as detail_version_first_observed_at,
        d.record_last_checked_at as detail_record_last_checked_at,
        d.record_last_check_snapshot_id as detail_record_last_check_snapshot_id,
        d.payload as detail_payload,
        l.payload as list_payload
    from ids as i
    left join list_current as l on l.fixture_id = i.fixture_id
    left join detail_current as d on d.fixture_id = i.fixture_id
    left join list_absent as la on la.fixture_id = i.fixture_id
),

attrs as (
    select
        j.*,
        {{ api_fixture_attrs('j.list_payload', 'l_') }},
        {{ api_fixture_attrs('j.detail_payload', 'd_') }}
    from joined as j
),

decided as (
    select
        a.*,
        case
            when a.list_version_id is null then 'detail'
            when a.detail_version_id is null then 'list'
            when a.list_record_last_checked_at is null then 'detail'
            when a.detail_record_last_checked_at is null then 'list'
            when a.list_record_last_checked_at > a.detail_record_last_checked_at then 'list'
            else 'detail'
        end as recency_source,
        case
            when a.list_version_id is not null then 'current'
            when a.list_absent_version_id is not null then 'absent_from_current_list'
            else 'missing'
        end as list_record_state,
        case when a.detail_version_id is not null then 'current' else 'missing' end
            as detail_record_state
    from attrs as a
),

resolved_base as (
    select
        d.*,
        -- list-precedence attributes
        case when d.list_version_id is not null then 'list' else 'detail' end as scope_source,
        -- check-recency attributes
        case when d.recency_source = 'list' then d.l_status_class else d.d_status_class end
            as status_class
    from decided as d
),

-- One row per contributor: the current list record, every other current list record with
-- the same fixture id (api_list_candidate), the list absence transition (no payload, so no
-- payload hash), the current detail record. check_basis names the clock that stands for its
-- last successful check.
contributor_rows as (
    select r.fixture_id, c.*
    from resolved_base as r
    cross join lateral (
        select 'api_list' as role, 'fixture' as source_record_type,
               r.list_source_scope_key as source_scope_key,
               r.list_source_record_key as source_record_key, r.list_version_id as version_id,
               r.list_payload_hash as payload_hash,
               'record_last_successful_check' as check_basis,
               r.list_record_last_checked_at as last_checked_at,
               r.list_record_last_check_snapshot_id as last_check_snapshot_id
        where r.list_version_id is not null
        union all
        select 'api_list_absent', 'fixture', r.list_absent_scope_key, r.list_absent_record_key,
               r.list_absent_version_id, null, 'scope_last_complete_check',
               r.list_absent_last_confirmed_at, r.list_absent_last_confirmed_snapshot_id
        where r.list_absent_version_id is not null
        union all
        select 'api_detail', 'fixture_detail', r.detail_source_scope_key,
               r.detail_source_record_key, r.detail_version_id,
               r.detail_payload_hash, 'record_last_successful_check',
               r.detail_record_last_checked_at, r.detail_record_last_check_snapshot_id
        where r.detail_version_id is not null
    ) as c
    union all
    select o.fixture_id, 'api_list_candidate', 'fixture', o.source_scope_key, o.source_record_key,
           o.version_id, o.payload_hash, 'record_last_successful_check',
           o.record_last_checked_at, o.record_last_check_snapshot_id
    from list_others as o
    join resolved_base as r on r.fixture_id = o.fixture_id
),

lineage as (
    select
        fixture_id,
        jsonb_agg(jsonb_build_object(
            'role', role, 'provider', 'api_football', 'source_record_type', source_record_type,
            'source_scope_key', source_scope_key, 'source_record_key', source_record_key,
            'version_id', version_id, 'payload_hash', payload_hash, 'check_basis', check_basis,
            'last_checked_at', last_checked_at, 'last_check_snapshot_id', last_check_snapshot_id)
            order by role, source_scope_key, version_id) as contributors,
        array_agg(source_scope_key order by source_scope_key)
            filter (where role in ('api_list', 'api_list_candidate')) as list_candidate_scope_keys,
        -- R-LIN-04: the set of contributing value versions (absence transition included).
        {{ plumber_sha256("string_agg(version_id, ',' order by version_id)") }} as input_set_hash,
        -- All inputs of the derivation: the versions plus the successful checks that decided
        -- recency. An unchanged recheck changes this, not input_set_hash.
        {{ plumber_sha256("string_agg(role || '|' || version_id || '|' || coalesce(last_check_snapshot_id, '?') || '|' || coalesce(extract(epoch from last_checked_at)::text, '?'), ',' order by role, source_scope_key, version_id)") }}
            as input_observation_fingerprint,
        count(*) as contributor_count,
        count(*) filter (where last_checked_at is null) as unknown_required_contributor_count,
        case when count(*) filter (where last_checked_at is null) > 0 then null
             else min(last_checked_at) end as oldest_contributor_last_checked_at
    from contributor_rows
    group by fixture_id
),

resolved as (
    select b.*, g.contributors, g.list_candidate_scope_keys, g.input_set_hash,
           g.input_observation_fingerprint,
           g.contributor_count, g.unknown_required_contributor_count,
           g.oldest_contributor_last_checked_at
    from resolved_base as b
    join lineage as g on g.fixture_id = b.fixture_id
)

select
    r.fixture_id,
    'fx:' || r.fixture_id as row_key,
    'R-SRC-01@2'::text as derivation_rule,

    -- scope, round and teams (list precedence)
    case when r.scope_source = 'list' then r.l_competition_id else r.d_competition_id end as competition_id,
    case when r.scope_source = 'list' then r.l_season_year else r.d_season_year end as season_year,
    case when r.scope_source = 'list' then r.l_round_raw else r.d_round_raw end as round_raw,
    {{ api_round_class("(case when r.scope_source = 'list' then r.l_round_raw else r.d_round_raw end)") }} as round_class,
    {{ api_round_number("(case when r.scope_source = 'list' then r.l_round_raw else r.d_round_raw end)") }} as round_number,
    case
        when r.list_version_id is null then 'detail_only'
        when r.detail_version_id is null then 'list_only'
        when (r.l_competition_id, r.l_season_year, r.l_round_raw)
             is not distinct from (r.d_competition_id, r.d_season_year, r.d_round_raw) then 'agree'
        else 'disagree'
    end as scope_outcome,
    case when r.scope_source = 'list' then r.l_home_team_id else r.d_home_team_id end as home_team_id,
    case when r.scope_source = 'list' then r.l_away_team_id else r.d_away_team_id end as away_team_id,
    case when r.scope_source = 'list' then r.l_home_team_name else r.d_home_team_name end as home_team_name,
    case when r.scope_source = 'list' then r.l_away_team_name else r.d_away_team_name end as away_team_name,
    case
        when r.list_version_id is null then 'detail_only'
        when r.detail_version_id is null then 'list_only'
        when (r.l_home_team_id, r.l_away_team_id)
             is not distinct from (r.d_home_team_id, r.d_away_team_id) then 'agree'
        else 'held_for_review'
    end as teams_outcome,
    r.d_home_winner_raw as home_winner_raw,
    r.d_away_winner_raw as away_winner_raw,

    -- kickoff, status, referee, venue (later successful check)
    r.recency_source,
    case when r.recency_source = 'list' then r.l_kickoff_utc else r.d_kickoff_utc end as kickoff_utc,
    case when r.recency_source = 'list' then r.l_kickoff_utc_state else r.d_kickoff_utc_state end
        as kickoff_utc_state,
    'unknown_scheduled_or_actual'::text as kickoff_meaning,
    case when r.recency_source = 'list' then r.l_kickoff_date_raw else r.d_kickoff_date_raw end
        as kickoff_date_raw,
    case when r.recency_source = 'list' then r.l_source_timezone_label else r.d_source_timezone_label end
        as source_timezone_label,
    case
        when r.list_version_id is null then 'detail_only'
        when r.detail_version_id is null then 'list_only'
        when (r.l_kickoff_utc, r.l_kickoff_date_raw, r.l_source_timezone_label)
             is not distinct from (r.d_kickoff_utc, r.d_kickoff_date_raw, r.d_source_timezone_label)
            then 'agree'
        else 'disagree'
    end as kickoff_outcome,
    case when r.recency_source = 'list' then r.l_status_short else r.d_status_short end as status_short,
    case when r.recency_source = 'list' then r.l_status_long else r.d_status_long end as status_long,
    r.status_class,
    case when r.recency_source = 'list' then r.l_status_elapsed else r.d_status_elapsed end as status_elapsed,
    case when r.recency_source = 'list' then r.l_status_extra else r.d_status_extra end as status_extra,
    case
        when r.list_version_id is null then 'detail_only'
        when r.detail_version_id is null then 'list_only'
        when r.recency_source = 'list' and r.l_status_class is distinct from r.d_status_class
            then 'detail_older_than_list'
        when (r.l_status_short, r.l_status_long, r.l_status_elapsed, r.l_status_extra)
             is not distinct from (r.d_status_short, r.d_status_long, r.d_status_elapsed, r.d_status_extra)
            then 'agree'
        else 'disagree'
    end as status_outcome,
    {{ api_status_class("(case when r.recency_source = 'list' then r.l_status_short else r.d_status_short end)") }}
        in ('unseen_code', 'unknown_missing') as status_held,
    case when r.recency_source = 'list' then r.l_referee_name_raw else r.d_referee_name_raw end
        as referee_name_raw,
    case
        when r.list_version_id is null then 'detail_only'
        when r.detail_version_id is null then 'list_only'
        when r.l_referee_name_raw is not distinct from r.d_referee_name_raw then 'agree'
        else 'disagree'
    end as referee_outcome,
    case when r.recency_source = 'list' then r.l_venue_id else r.d_venue_id end as venue_id,
    case when r.recency_source = 'list' then r.l_venue_name else r.d_venue_name end as venue_name,
    case when r.recency_source = 'list' then r.l_venue_city else r.d_venue_city end as venue_city,
    case
        when r.list_version_id is null then 'detail_only'
        when r.detail_version_id is null then 'list_only'
        when (r.l_venue_id, r.l_venue_name, r.l_venue_city)
             is not distinct from (r.d_venue_id, r.d_venue_name, r.d_venue_city) then 'agree'
        else 'disagree'
    end as venue_outcome,

    -- scores (detail precedence)
    case when r.detail_version_id is not null then 'fixture_detail' else 'fixture_list' end as score_source,
    coalesce(r.detail_version_id, r.list_version_id) as score_version_id,
    (r.detail_version_id is null) as detail_missing,
    -- Whole-fixture holds only (every score period): absence from the current list, or a newer
    -- list status class than the detail's. Disagreements of single score blocks are period-
    -- qualified in model 5 (score_comparison / period_hold_reason), so a half-time conflict
    -- never holds full time.
    case
        when r.list_record_state = 'absent_from_current_list' then 'absent_from_current_list'
        when r.list_version_id is not null and r.detail_version_id is not null
             and r.recency_source = 'list' and r.l_status_class is distinct from r.d_status_class
            then 'detail_older_than_list'
    end as score_hold_reason,
    case
        when r.list_version_id is null then 'list_missing'
        when r.detail_version_id is null then 'detail_missing'
        -- the same JSON values (an absent key is SQL null, never equal to a JSON value)
        when (r.list_payload #> '{goals,home}', r.list_payload #> '{goals,away}')
             is not distinct from (r.detail_payload #> '{goals,home}', r.detail_payload #> '{goals,away}')
            then 'agree'
        -- the same exact integers in another lossless encoding (1 and "1")
        when r.l_goals_home is not null and r.l_goals_away is not null
             and (r.l_goals_home, r.l_goals_away) = (r.d_goals_home, r.d_goals_away)
            then 'agree_equivalent_encoding'
        else 'disagree'
    end as goals_outcome,

    -- feeds (detail only; no detail = feed unavailable)
    {%- for feed in ['events', 'lineups', 'statistics', 'players'] %}
    {{ api_feed_state('r.detail_payload', feed) }} as {{ feed }}_feed_state,
    {{ api_array_length("(r.detail_payload -> '" ~ feed ~ "')") }} as {{ feed }}_count,
    {%- endfor %}

    -- source record states and contributors
    r.list_record_state,
    r.detail_record_state,
    r.list_record_count,
    (r.list_record_count > 1) as multiple_list_records,
    r.list_candidate_scope_keys,
    r.list_version_id, r.list_payload_hash, r.list_source_scope_key,
    r.list_version_first_observed_at, r.list_record_last_checked_at,
    r.list_record_last_check_snapshot_id,
    r.list_absent_version_id, r.list_absent_since, r.list_absent_last_confirmed_at,
    r.detail_version_id, r.detail_payload_hash, r.detail_source_scope_key,
    r.detail_version_first_observed_at, r.detail_record_last_checked_at,
    r.detail_record_last_check_snapshot_id,
    r.contributors,
    r.input_set_hash,
    r.input_observation_fingerprint,
    r.contributor_count,
    r.unknown_required_contributor_count,
    r.oldest_contributor_last_checked_at
from resolved as r
