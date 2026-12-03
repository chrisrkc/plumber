{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 27 (class D): current fixture links, the current rows of the link history (model 28):
-- one per current API-Football fixture (link_id lnk:<fixture_id>; the API fixture id anchors
-- the match, R-MATCH-01) and one per current Football-Data match record without an
-- established API link (lnk:fd/...). link_state:
--   linked           an established pair (revalidation_state new_link, revalidated,
--                    cleared_after_revalidation or current_disagreement with its reason)
--   api_only         no FD counterpart (link_reason no_fd_counterpart, no_mapped_fd_scope);
--                    informational, not an error and not a missing result
--   fd_only          an FD record without an API counterpart (unmatched teams or scope,
--                    orientation_reversed, date_disagrees, no_api_candidate, ...)
--   ambiguous        more than one candidate on either side
--   held_for_review  identity changed, record absent, ambiguous API identity, reassignment
-- Diagnostics never change a link (R-MATCH-06): date (API UTC date vs FD Date), kickoff time
-- (API kickoff_utc vs the FD clock under the labelled Europe/London assumption) and scores
-- (API regulation vs FD full time), each with its own outcome.
-- Lineage: the API fixture's contributors (model 3: list, detail, absence, other list
-- candidates), the FD match record, the crosswalk contributors of both FD names, the scope
-- map, every candidate's contributors, the complete-scope checks a negative result depends on
-- (FD match scope for api_only, API fixture list scope for fd_only), and for an established
-- link the observations of its establishing evaluation (roles origin_*, with their checks
-- then): a retained link keeps the proof it was established on next to the current evidence.
with hist as (
    select * from {{ ref('slv_football__fixture_link_history') }}
    where is_current
),

fx as (
    select * from {{ ref('slv_api_football__fixtures') }}
),

fdm as (
    select * from {{ ref('slv_football_data__matches') }}
),

xw as (
    select * from {{ ref('slv_football__team_crosswalk') }}
),

csm as (
    select * from {{ ref('slv_football__competition_scopes') }}
),

scores as (
    select fixture_id, score_period, score_home, score_away, score_home_state, score_away_state
    from {{ ref('slv_api_football__fixture_scores') }}
    where score_period = 'regulation'
),

links as (
    select h.*
    from hist as h
    join fx on fx.fixture_id = h.fixture_id
    where h.link_kind = 'api_anchor'
    union all
    select h.*
    from hist as h
    join fdm on fdm.fd_scope_key = h.fd_scope_key and fdm.fd_record_key = h.fd_record_key
    where h.link_kind = 'fd_record' and h.link_state <> 'linked_to_api'
),

enriched as (
    select
        l.*,
        fx.kickoff_utc as api_kickoff_utc,
        fx.home_team_id as source_home_team_id,
        fx.away_team_id as source_away_team_id,
        fx.competition_id as source_competition_id,
        fx.season_year as source_season_year,
        fx.status_short as api_status_short,
        m.fd_home_team_name, m.fd_away_team_name, m.fd_date as fd_current_date,
        m.fd_local_time, m.fd_clock_assumption_state, m.fd_kickoff_utc_assumed_london,
        m.fd_ft_home_goals, m.fd_ft_away_goals, m.fd_ft_home_goals_state, m.fd_ft_away_goals_state,
        m.version_id as fd_current_version_id,
        s.score_home as api_regulation_home, s.score_away as api_regulation_away,
        s.score_home_state as api_regulation_home_state, s.score_away_state as api_regulation_away_state
    from links as l
    left join fx on fx.fixture_id = l.fixture_id and l.link_kind = 'api_anchor'
    left join fdm as m on m.fd_scope_key = l.fd_scope_key and m.fd_record_key = l.fd_record_key
    left join scores as s on s.fixture_id = l.fixture_id and l.link_kind = 'api_anchor'
),

diag as (
    select e.*,
        case
            when e.fd_record_key is null or e.link_kind <> 'api_anchor' then 'not_comparable'
            when e.fd_current_version_id is null or e.api_kickoff_utc is null
              or e.fd_current_date is null then 'not_comparable'
            when (e.api_kickoff_utc at time zone 'UTC')::date = e.fd_current_date then 'date_agrees'
            else 'date_differs'
        end as date_diagnostic,
        case when e.api_kickoff_utc is not null and e.fd_kickoff_utc_assumed_london is not null
             and e.link_kind = 'api_anchor'
            then (extract(epoch from (e.fd_kickoff_utc_assumed_london - e.api_kickoff_utc)) / 60)::numeric
        end as fd_vs_api_kickoff_diff_min,
        case
            when e.link_kind <> 'api_anchor' or e.fd_record_key is null
              or e.api_kickoff_utc is null or e.fd_kickoff_utc_assumed_london is null then 'not_comparable'
            when e.api_kickoff_utc = e.fd_kickoff_utc_assumed_london then 'time_agrees'
            else 'time_differs'
        end as time_diagnostic,
        -- every missing side (no current FD row, no score row, an invalid or missing value) is
        -- not_comparable, never a difference (a NULL state must not fall through NOT IN)
        case
            when e.link_kind <> 'api_anchor' or e.fd_record_key is null then 'not_comparable'
            when e.fd_current_version_id is null then 'not_comparable'
            when e.api_status_short is distinct from 'FT' then 'not_comparable'
            when coalesce(e.api_regulation_home_state, 'missing') not in ('zero', 'positive')
              or coalesce(e.api_regulation_away_state, 'missing') not in ('zero', 'positive')
              or coalesce(e.fd_ft_home_goals_state, 'missing') not in ('zero', 'positive')
              or coalesce(e.fd_ft_away_goals_state, 'missing') not in ('zero', 'positive') then 'not_comparable'
            when (e.api_regulation_home, e.api_regulation_away) = (e.fd_ft_home_goals, e.fd_ft_away_goals)
                then 'score_agrees'
            else 'score_differs'
        end as score_diagnostic
    from enriched as e
),

-- contributors ---------------------------------------------------------------------------
xw_rows as (
    select x.fd_scope_key, x.fd_team_name, c.*
    from xw as x
    cross join lateral {{ plumber_contributors_of('x.contributors') }}
),

fx_rows as (
    select f.fixture_id, c.*
    from fx as f
    cross join lateral {{ plumber_contributors_of('f.contributors') }}
),

candidate_fixtures as (
    -- API fixtures an unlinked FD record was compared with (every candidate kind), and the
    -- link's own fixture
    select d.row_key, d.fixture_id from diag as d where d.fixture_id is not null
    union
    select d.row_key, k
    from diag as d
    cross join lateral unnest(coalesce(d.compared_fixture_ids, array[]::bigint[])) as k
),

candidate_fd as (
    -- FD records an API link was compared with, and the link's own FD record
    select d.row_key, d.fd_scope_key, d.fd_record_key from diag as d where d.fd_record_key is not null
    union
    select d.row_key, split_part(k, '|', 1), substr(k, strpos(k, '|') + 1)
    from diag as d
    cross join lateral unnest(coalesce(d.candidate_keys, array[]::text[])) as k
    where d.link_kind = 'api_anchor'
    union
    select d.row_key, k ->> 0, k ->> 1
    from diag as d
    cross join lateral jsonb_array_elements(coalesce(d.compared_fd_keys, '[]'::jsonb)) as k
),

contributor_rows as (
    select cf.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from candidate_fixtures as cf
    join fx_rows as c on c.fixture_id = cf.fixture_id
    union all
    select cd.row_key, 'fd_match', m.provider, m.source_record_type, m.source_scope_key,
           m.source_record_key, m.version_id, m.payload_hash, 'record_last_successful_check',
           m.record_last_checked_at, rc.record_last_check_snapshot_id
    from candidate_fd as cd
    join fdm as m on m.fd_scope_key = cd.fd_scope_key and m.fd_record_key = cd.fd_record_key
    left join {{ ref('slv_football_data__record_checks') }} as rc
        on rc.source_record_type = m.source_record_type and rc.source_scope_key = m.source_scope_key
        and rc.source_record_key = m.source_record_key
    union all
    select cd.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from candidate_fd as cd
    join fdm as m on m.fd_scope_key = cd.fd_scope_key and m.fd_record_key = cd.fd_record_key
    join xw_rows as x
        on x.fd_scope_key = m.fd_scope_key and x.fd_team_name in (m.fd_home_team_name, m.fd_away_team_name)
    union all
    -- api_only / no FD counterpart: the mapped FD scopes' complete checks; no mapped scope:
    -- the scope map register's contributors (its complete read, via the scope map rows)
    select d.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from diag as d
    join csm as s on s.competition_id = d.competition_id and s.season_year = d.season_year
    cross join lateral {{ plumber_contributors_of('s.contributors') }}
    where d.link_kind = 'api_anchor' and d.link_state = 'api_only'
    union all
    select d.row_key, 'scope_map_register_scope', 'reference', 'competition_scopes',
           'competition_scopes', null, null, null, 'scope_last_complete_check',
           sc.scope_last_complete_check_at, sc.scope_last_complete_snapshot_id
    from diag as d
    left join {{ ref('slv_reference__scope_checks') }} as sc on sc.source_record_type = 'competition_scopes'
    where d.link_kind = 'api_anchor' and d.link_reason = 'no_mapped_fd_scope'
    union all
    -- fd_only: the API fixture list scope of the mapped competition-season
    select d.row_key, 'api_fixture_scope', 'api_football', 'fixture',
           'league=' || d.competition_id || '/season=' || d.season_year, null, null, null,
           'scope_last_complete_check', sc.scope_last_complete_check_at, sc.scope_last_complete_snapshot_id
    from diag as d
    left join {{ ref('slv_api_football__scope_checks') }} as sc
        on sc.source_record_type = 'fixture'
        and sc.source_scope_key = 'league=' || d.competition_id || '/season=' || d.season_year
    where d.link_kind = 'fd_record' and d.competition_id is not null
    union all
    -- an established link keeps the proof of its establishment: the observations (with their
    -- checks then) of the history row that established it
    select d.row_key, (select string_agg('origin_' || x, '+' order by x) from unnest(string_to_array(c.role, '+')) as x), c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from diag as d
    join {{ ref('slv_football__fixture_link_history') }} as h
        on h.link_id = d.link_id and h.valid_from = d.established_at
    cross join lateral {{ plumber_contributors_of('h.contributors') }}
    where d.established_at is not null
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    d.link_id,
    d.link_id as row_key,
    d.row_key as history_row_key,
    'R-MATCH-04@1'::text as derivation_rule,
    d.link_kind,
    d.fixture_id,
    d.fd_scope_key,
    d.fd_record_key,
    d.link_state,
    d.link_reason,
    d.revalidation_state,
    d.established_at,
    d.valid_from as state_since,
    d.history_seq,
    d.api_identity_state,
    d.list_record_count,
    d.competition_id,
    d.season_year,
    d.api_home_team_id,
    d.api_away_team_id,
    d.fd_mapped_home_team_id,
    d.fd_mapped_away_team_id,
    d.home_mapping_state,
    d.away_mapping_state,
    d.fd_eligibility,
    d.candidate_count,
    d.candidate_keys,
    d.compared_fixture_ids,
    d.compared_fd_keys,
    -- the link evaluation used the same identity attributes as the current source model
    ((d.link_kind <> 'api_anchor')
     or (d.competition_id, d.season_year, d.api_home_team_id, d.api_away_team_id)
        is not distinct from (d.source_competition_id, d.source_season_year,
                              d.source_home_team_id, d.source_away_team_id)) as api_attributes_consistent,
    d.fd_home_team_name,
    d.fd_away_team_name,
    d.kickoff_date_utc as api_kickoff_date_utc,
    d.api_kickoff_utc,
    d.fd_current_date as fd_date,
    d.fd_local_time,
    d.fd_clock_assumption_state,
    d.fd_kickoff_utc_assumed_london,
    d.date_diagnostic,
    d.fd_vs_api_kickoff_diff_min,
    d.time_diagnostic,
    d.score_diagnostic,
    d.fd_current_version_id as fd_version_id,
    d.list_version_id,
    d.detail_version_id,
    d.scope_map_version_id,
    d.home_alias_version_id,
    d.away_alias_version_id,
    d.home_alias_reviewer,
    d.home_alias_reviewed_at,
    d.away_alias_reviewer,
    d.away_alias_reviewed_at,
    g.contributors,
    g.input_set_hash,
    g.input_observation_fingerprint,
    g.contributor_count,
    g.unknown_required_contributor_count,
    g.oldest_contributor_last_checked_at
from diag as d
left join lineage as g on g.row_key = d.row_key
