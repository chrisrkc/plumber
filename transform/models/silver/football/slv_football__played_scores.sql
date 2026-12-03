{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 30 (class D): the played score, one row per conformed fixture x score period of the
-- API fixture score (model 5): halftime, regulation, after_extra_time_cumulative (AET/PEN),
-- extratime_raw (meaning unverified, held) and shootout (shootout penalties, never goals:
-- counts_as_goals is false). API is primary (R-RESULT-01): the API value is the played value,
-- never overwritten; Football-Data is a provider-qualified comparison for the periods it has
-- (HT -> halftime, FT -> regulation) of a linked fixture and is never a fallback (R-RESULT-12).
-- cross_provider_comparison (R-RESULT-02), separating non-comparable concepts and statuses
-- from real conflicts:
--   agree / disagree                both valid typed values of the same concept
--   single_source_api               no established link (no FD counterpart to compare)
--   not_applicable_no_fd_period     FD has no such period
--   not_comparable_status           not a completed match (scheduled, awarded, abandoned,
--                                   unseen status)
--   not_comparable_concept          FD full time of an AET/PEN match vs API regulation (FD's
--                                   concept for extra-time matches is not established)
--   not_comparable_missing_value    an API or FD value missing or invalid (never read as 0)
-- An unexplained disagreement is held for this period only (R-RESULT-03, R-RESULT-07: a
-- half-time conflict holds only half-time uses); a regulation disagreement whose FD value
-- equals a verified official result is explained (explained_official_aligned, R-RESULT-06).
-- played_value_use: usable, or the first reason it is not: not_applicable, held_definition,
-- not_played_scheduled, not_ordinary_performance (awarded/abandoned: facts kept, never
-- ordinary completed performance), unknown_status, unknown_value (missing/invalid API value;
-- no fallback), held_source_conflict (list/detail evidence, model 5), held_cross_provider.
-- outcome is given only for a usable goals period.
-- Lineage: the score value version, the conformed fixture's contributors (model 3 context,
-- link, classification, discrepancies) and, when used for an explanation, the official
-- evidence contributors.
with s as (
    select * from {{ ref('slv_api_football__fixture_scores') }}
),

cfx as (
    select * from {{ ref('slv_football__fixtures') }}
),

lnk as (
    select l.fixture_id, m.fd_ft_home_goals, m.fd_ft_away_goals, m.fd_ft_home_goals_state,
           m.fd_ft_away_goals_state, m.fd_ht_home_goals, m.fd_ht_away_goals,
           m.fd_ht_home_goals_state, m.fd_ht_away_goals_state, m.fd_ft_home_goals_raw,
           m.fd_ft_away_goals_raw, m.fd_ht_home_goals_raw, m.fd_ht_away_goals_raw
    from {{ ref('slv_football__fixture_links') }} as l
    join {{ ref('slv_football_data__matches') }} as m
        on m.fd_scope_key = l.fd_scope_key and m.fd_record_key = l.fd_record_key
    where l.link_kind = 'api_anchor' and l.link_state = 'linked'
),

official as (
    select fixture_id, official_home, official_away, contributors, row_key
    from {{ ref('slv_football__official_results') }}
    where evidence_state = 'verified' and concept = 'official_result'
),

base as (
    select
        s.fixture_id,
        s.score_period,
        'cfp:' || s.fixture_id || '/' || s.score_period as row_key,
        s.score_path,
        s.score_home_raw, s.score_home, s.score_home_state,
        s.score_away_raw, s.score_away, s.score_away_state,
        s.unit,
        (s.unit = 'goals' and s.score_period <> 'shootout') as counts_as_goals,
        s.definition_status,
        s.use_status,
        s.period_applicability,
        s.score_source,
        s.score_comparison as source_score_comparison,
        s.period_hold_reason,
        s.score_hold_reason,
        s.is_held as source_is_held,
        case
            when s.score_home_state in ('zero', 'positive') and s.score_away_state in ('zero', 'positive') then 'valid'
            when s.score_home_state in ('null', 'absent_key', 'blank')
              or s.score_away_state in ('null', 'absent_key', 'blank') then 'missing'
            else 'invalid'
        end as api_value_state,
        c.status_short, c.status_class, c.status_eligibility, c.performance_use_state,
        c.round_category, c.regular_comparison_state, c.home_away_use, c.link_state,
        c.contributors as fixture_contributors,
        case s.score_period when 'halftime' then l.fd_ht_home_goals when 'regulation' then l.fd_ft_home_goals end as fd_home,
        case s.score_period when 'halftime' then l.fd_ht_away_goals when 'regulation' then l.fd_ft_away_goals end as fd_away,
        case s.score_period when 'halftime' then l.fd_ht_home_goals_state when 'regulation' then l.fd_ft_home_goals_state end as fd_home_state,
        case s.score_period when 'halftime' then l.fd_ht_away_goals_state when 'regulation' then l.fd_ft_away_goals_state end as fd_away_state,
        case s.score_period when 'halftime' then l.fd_ht_home_goals_raw when 'regulation' then l.fd_ft_home_goals_raw end as fd_home_raw,
        case s.score_period when 'halftime' then l.fd_ht_away_goals_raw when 'regulation' then l.fd_ft_away_goals_raw end as fd_away_raw,
        (l.fixture_id is not null) as fd_linked,
        s.version_id, s.provider, s.source_record_type, s.source_scope_key, s.source_record_key,
        s.payload_hash, s.record_last_checked_at
    from s
    join cfx as c on c.fixture_id = s.fixture_id
    left join lnk as l on l.fixture_id = s.fixture_id
),

compared as (
    select b.*,
        case
            when b.score_period not in ('halftime', 'regulation') then 'not_applicable_no_fd_period'
            when not b.fd_linked then 'single_source_api'
            when b.status_class not in ('completed_regulation', 'completed_after_extra_time',
                                        'completed_after_shootout') then 'not_comparable_status'
            when b.score_period = 'regulation' and b.status_class <> 'completed_regulation'
                then 'not_comparable_concept'
            when b.api_value_state is distinct from 'valid'
              or coalesce(b.fd_home_state, 'missing') not in ('zero', 'positive')
              or coalesce(b.fd_away_state, 'missing') not in ('zero', 'positive') then 'not_comparable_missing_value'
            when (b.score_home, b.score_away) = (b.fd_home, b.fd_away) then 'agree'
            else 'disagree'
        end as cross_provider_comparison
    from base as b
),

explained as (
    select c.*,
        o.row_key as official_row_key,
        o.contributors as official_contributors,
        case
            when c.cross_provider_comparison <> 'disagree' then null
            when c.score_period = 'regulation' and o.fixture_id is not null
             and (o.official_home, o.official_away) = (c.fd_home, c.fd_away)
                then 'explained_official_aligned'
            else 'held_unexplained_disagreement'
        end as cross_provider_state
    from compared as c
    left join (
        -- one verified official result per fixture (conflicting ones are held upstream)
        select distinct on (fixture_id) * from official order by fixture_id, row_key
    ) as o on o.fixture_id = c.fixture_id and c.score_period = 'regulation'
),

decided as (
    select e.*,
        case
            when e.period_applicability = 'not_applicable_established' then 'not_applicable'
            when e.use_status = 'held_definition' then 'held_definition'
            when e.status_class = 'scheduled' then 'not_played_scheduled'
            when e.status_class in ('awarded', 'abandoned') then 'not_ordinary_performance'
            when e.status_class not in ('completed_regulation', 'completed_after_extra_time',
                                        'completed_after_shootout') then 'unknown_status'
            when e.api_value_state <> 'valid' then 'unknown_value'
            when e.source_is_held then 'held_source_conflict'
            when e.cross_provider_state = 'held_unexplained_disagreement' then 'held_cross_provider'
            else 'usable'
        end as played_value_use
    from explained as e
),

contributor_rows as (
    select d.row_key, 'score_value' as role, d.provider, d.source_record_type, d.source_scope_key,
           d.source_record_key, d.version_id, d.payload_hash,
           'record_last_successful_check' as check_basis, d.record_last_checked_at as last_checked_at,
           rc.record_last_check_snapshot_id as last_check_snapshot_id
    from decided as d
    left join {{ ref('slv_api_football__record_checks') }} as rc
        on rc.source_record_type = d.source_record_type and rc.source_scope_key = d.source_scope_key
        and rc.source_record_key = d.source_record_key
    union all
    select d.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from decided as d
    cross join lateral {{ plumber_contributors_of('d.fixture_contributors') }}
    union all
    select d.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from decided as d
    cross join lateral {{ plumber_contributors_of('d.official_contributors') }}
    where d.cross_provider_state = 'explained_official_aligned'
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    d.fixture_id,
    d.score_period,
    d.row_key,
    'R-RESULT-01@1'::text as derivation_rule,
    d.score_path,
    'api_football'::text as played_value_provider,
    d.score_home_raw, d.score_home, d.score_home_state,
    d.score_away_raw, d.score_away, d.score_away_state,
    d.api_value_state,
    d.unit,
    d.counts_as_goals,
    d.definition_status,
    d.use_status,
    d.period_applicability,
    d.score_source,
    d.source_score_comparison,
    d.period_hold_reason,
    d.score_hold_reason,
    d.source_is_held,
    d.status_short,
    d.status_class,
    d.status_eligibility,
    d.performance_use_state,
    d.round_category,
    d.regular_comparison_state,
    d.home_away_use,
    d.link_state,
    d.fd_linked,
    d.fd_home_raw, d.fd_home, d.fd_home_state,
    d.fd_away_raw, d.fd_away, d.fd_away_state,
    d.cross_provider_comparison,
    d.cross_provider_state,
    d.official_row_key,
    d.played_value_use,
    case when d.played_value_use = 'usable' and d.counts_as_goals then
        case when d.score_home > d.score_away then 'home_win'
             when d.score_home < d.score_away then 'away_win'
             else 'draw' end
    end as outcome,
    -- played_value_use says whether the played value itself is usable; it is not an approval
    -- of ordinary completed performance or of home/away uses. outcome_use_state is the gate for
    -- standard uses of this period's oriented outcome: usable only when the value is usable,
    -- the fixture's performance_use_state is eligible (an open or unknown status discrepancy
    -- and source holds excluded) and home/away use is not restricted (orientation).
    case
        when d.played_value_use <> 'usable' then d.played_value_use
        when d.performance_use_state not like 'eligible%' then d.performance_use_state
        when d.home_away_use <> 'usable' then d.home_away_use
        when not d.counts_as_goals then 'not_a_goal_period'
        else 'usable'
    end as outcome_use_state,
    d.version_id as score_version_id,
    g.contributors,
    g.input_set_hash,
    g.input_observation_fingerprint,
    g.contributor_count,
    g.unknown_required_contributor_count,
    g.oldest_contributor_last_checked_at
from decided as d
join lineage as g on g.row_key = d.row_key
