{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 35 (class D): team recorded-event counts, one row per API fixture x fixture team (home,
-- away) x team counting rule (standard and held; macros/plumber_events.sql; research-only rules
-- are in slv_research__event_count_variants). Grain key: row_key
-- 'ec:<fixture_id>/<team_id>/<count_rule_id>' (period_scope is part of the rule and a column).
-- value / value_status, first matching condition wins:
--   not_applicable_established  ET rule on an FT fixture, SO rule on an FT/AET fixture
--   unknown_status_not_completed  the fixture's status is not completed
--   held_fixture_<state>        the shared use context holds ordinary performance use (status
--                               dispute, ambiguous identity, absence, team disagreement, newer
--                               list status): the recorded events stay, the count is not used
-- team_side is an ORIENTED label: side_use carries the fixture's home_away_use, so an
-- orientation restriction constrains home/away uses while the team-keyed count itself stays.
--   held_rule                   the rule's definition/attribution is not established
--   unknown_<feed reason>       the events feed is not usable (slv_football__event_feeds)
--   held_malformed_event        the feed has an event that is not an object
--   held_unrecognized_detail    an event of the rule's type has an unrecognised detail
--   held_team_unknown           a matching event has no / another team (both teams held)
--   held_own_goal_exception     a goal rule and an own goal with exception_uncertain
--   unknown_period              a matching event's period is unknown/inconsistent/ambiguous
--                               for this scope (the count is unknown, never partial)
--   recorded_count              the count of matching events of the team in the period;
--                               recorded 0 is not proof that no real-world event occurred
-- Raw counts keep identical representations and rescinded cards; adjusted_rescinded rules
-- exclude rescinded cards. Shootout-marked events never enter REG/ET counts. Unresolved actors
-- still count for their team (R-EVENT-11). Event team role is the raw event team.
-- provider_counter_comparison (R-EVENT-15): for the raw whole-match card rules (REG_ET) the
-- team's own statistics counter (Yellow Cards, Red Cards; usable, single row) beside the
-- event-derived count: agree / disagree / not_comparable_<reason>; both kept, no correction.
-- Lineage: the feed row's contributors (fixture list/detail, league coverage record, feed
-- evidence rows), and for compared rows the team statistic row's contributors.
with feeds as (
    select * from {{ ref('slv_football__event_feeds') }}
),

fx as (
    select fixture_id, home_team_id, away_team_id from {{ ref('slv_api_football__fixtures') }}
),

ev as (
    select * from {{ ref('slv_football__event_observations') }}
),

teams as (
    select fixture_id, home_team_id as team_id, 'home' as team_side from fx where home_team_id is not null
    union all
    select fixture_id, away_team_id, 'away' from fx where away_team_id is not null
),

rules as (
    select * from {{ football_count_rules_values(subjects=['team'], statuses=['standard', 'held']) }}
),

matches as (
    -- events matching a rule's type and detail (unrecognised details are checked separately)
    select r.count_rule_id, e.*
    from rules as r
    join ev as e
        on e.event_type = r.event_type
        and (r.event_details is null or e.event_detail_raw = any(r.event_details))
        and not (r.variant = 'adjusted_rescinded' and e.rescinded_card)
),

agg as (
    select t.fixture_id, t.team_id, t.team_side, r.count_rule_id,
        count(m.row_key) filter (where m.event_team_id = t.team_id
                                 and m.period_assignment = any(case r.period_scope
                                      when 'REG' then array['PER-REG'] when 'ET' then array['PER-ET']
                                      when 'REG_ET' then array['PER-REG', 'PER-ET'] when 'SO' then array['PER-SO'] end))
            as matched_events,
        bool_or(m.row_key is not null and m.event_team_in_fixture is distinct from 'in_fixture') as team_unknown_event,
        bool_or(r.period_scope = any(m.hold_scopes)) as period_hold,
        bool_or(m.own_goal_convention = 'exception_uncertain') as own_goal_exception,
        count(m.row_key) filter (where m.period_assignment = 'shootout_marker_outside_pen') as marker_outside_pen_events
    from teams as t
    cross join rules as r
    left join matches as m on m.fixture_id = t.fixture_id and m.count_rule_id = r.count_rule_id
    group by 1, 2, 3, 4
),

feed_flags as (
    select e.fixture_id,
           bool_or(e.event_class = 'malformed') as malformed_event,
           bool_or(e.event_class = 'unrecognized_goal_detail') as unrecognized_goal,
           bool_or(e.event_class = 'unrecognized_card_detail') as unrecognized_card
    from ev as e group by 1
),

rows_out as (
    select
        'ec:' || a.fixture_id || '/' || a.team_id || '/' || r.count_rule_id as row_key,
        r.count_rule_id || '@1' as derivation_rule,
        a.fixture_id, a.team_id, a.team_side, coalesce(u.home_away_use, 'context_missing') as side_use,
        r.count_rule_id, r.measure, r.variant, r.period_scope,
        r.rule_status, fd.status_short, fd.status_class, fd.feed_state,
        case
            when r.period_scope = 'ET' and fd.status_short not in ('AET', 'PEN')
                 and fd.status_class = 'completed_regulation' then 'not_applicable_established'
            when r.period_scope = 'SO' and fd.status_short is distinct from 'PEN'
                 and fd.status_class in ('completed_regulation', 'completed_after_extra_time') then 'not_applicable_established'
            when fd.status_class not in ('completed_regulation', 'completed_after_extra_time', 'completed_after_shootout')
              or fd.status_class is null then 'unknown_status_not_completed'
            -- the shared use context: a status dispute or a source hold blocks the count use
            when not coalesce(u.performance_eligible, false)
                then 'held_fixture_' || coalesce(u.performance_use_state, 'context_missing')
            when r.rule_status = 'held' then 'held_rule'
            when fd.feed_state not in ('usable', 'usable_empty_verified') then fd.feed_state
            when coalesce(ff.malformed_event, false) then 'held_malformed_event'
            when r.event_type = 'Goal' and coalesce(ff.unrecognized_goal, false) then 'held_unrecognized_detail'
            when r.event_type = 'Card' and coalesce(ff.unrecognized_card, false) then 'held_unrecognized_detail'
            when coalesce(a.team_unknown_event, false) then 'held_team_unknown'
            when r.event_type = 'Goal' and coalesce(a.own_goal_exception, false) then 'held_own_goal_exception'
            when coalesce(a.period_hold, false) then 'unknown_period'
            else 'recorded_count'
        end as value_status,
        a.matched_events,
        a.marker_outside_pen_events,
        fd.row_key as feed_row_key,
        u.performance_use_state as fixture_performance_use
    from agg as a
    join rules as r on r.count_rule_id = a.count_rule_id
    join feeds as fd on fd.fixture_id = a.fixture_id
    left join {{ ref('slv_football__fixture_use_context') }} as u on u.fixture_id = a.fixture_id
    left join feed_flags as ff on ff.fixture_id = a.fixture_id
),

team_counters as (
    select fixture_id, team_id, stat_type, count(*) as stat_rows,
           min(stat_value) filter (where stat_use = 'usable') as stat_value,
           min(row_key) as team_row_key
    from {{ ref('slv_football__team_measurements') }}
    where stat_type in ('yellow_cards', 'red_cards')
    group by 1, 2, 3
),

final as (
    select o.*, case when o.value_status = 'recorded_count' then o.matched_events end as value,
        case when o.count_rule_id not in ('ECR-T-YELLOW-RAW-REG_ET', 'ECR-T-RED-RAW-REG_ET') then null
             when o.value_status <> 'recorded_count' then 'not_comparable_event_count_' || o.value_status
             when tc.stat_rows is null then 'not_comparable_no_team_counter'
             when tc.stat_rows > 1 then 'not_comparable_multiple_team_counter_rows'
             when tc.stat_value is null then 'not_comparable_counter_not_usable'
             when tc.stat_value = o.matched_events then 'agree'
             else 'disagree'
        end as provider_counter_comparison,
        case when o.count_rule_id in ('ECR-T-YELLOW-RAW-REG_ET', 'ECR-T-RED-RAW-REG_ET') then tc.stat_value end
            as provider_counter_value,
        case when o.count_rule_id in ('ECR-T-YELLOW-RAW-REG_ET', 'ECR-T-RED-RAW-REG_ET') then tc.team_row_key end
            as provider_counter_row_key
    from rows_out as o
    left join team_counters as tc
        on tc.fixture_id = o.fixture_id and tc.team_id = o.team_id
        and tc.stat_type = case when o.count_rule_id like 'ECR-T-YELLOW-%' then 'yellow_cards' else 'red_cards' end
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from final as o
    join feeds as f on f.row_key = o.feed_row_key
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from final as o
    join {{ ref('slv_football__fixture_use_context') }} as uc on uc.fixture_id = o.fixture_id
    cross join lateral {{ plumber_contributors_of('uc.contributors', 'x') }}
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from final as o
    join {{ ref('slv_football__team_measurements') }} as t
        on t.fixture_id = o.fixture_id and t.team_id = o.team_id and o.provider_counter_row_key is not null
        and t.stat_type = case when o.count_rule_id like 'ECR-T-YELLOW-%' then 'yellow_cards' else 'red_cards' end
    cross join lateral {{ plumber_contributors_of('t.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from final as o
join lineage as g on g.row_key = o.row_key
