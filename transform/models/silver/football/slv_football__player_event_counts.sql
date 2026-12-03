{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 36 (class D): player recorded-event counts, one row per participation row (model 32:
-- fixture x team x resolved provider player) x player counting rule (standard and held). Grain
-- key: row_key 'epc:<fixture_id>/<team_id or unknown>/<player_ref>/<count_rule_id>'.
-- value_status as model 35 (status, held rule, feed, malformed, unrecognised detail, period
-- hold, shared use context hold: held_fixture_<state>) plus person attribution (R-ID-09, R-EVENT-11): held_actor_team_role when any matching
-- event of this player has player_team_differs / player_team_unknown (no reassignment), or the
-- participation row is a membership conflict. Events with an unresolved actor never create a
-- person count. Own-goal and assist person counts are held rules (attribution not
-- established). Raw vs adjusted_rescinded counts are separate rules.
-- provider_counter_comparison (R-EVENT-15, R-VAL-07): for the raw whole-match rules (goals,
-- yellow, red; REG_ET) the player's own statistics counter (goals.total, cards.yellow,
-- cards.red of his single statistics row, when usable) beside the event-derived count: agree /
-- disagree / not_comparable_<reason>; both kept, nothing corrected.
-- Lineage: the participation row's contributors plus the fixture's event feed contributors.
-- Work shared by the rules of one player unit is done once: events are counted per fixture,
-- player and rule before the unit x rule expansion, and the contributors (the same for every
-- rule) are aggregated once per unit and joined to each rule row.
with ev as (
    select row_key, fixture_id, event_type, event_class, event_detail_raw, event_player_ref,
           event_assist_ref, rescinded_card, period_assignment, hold_scopes, actor_team_role
    from {{ ref('slv_football__event_observations') }}
),

rules as (
    select * from {{ football_count_rules_values(subjects=['player'], statuses=['standard', 'held']) }}
),

feed_flags as (
    select e.fixture_id,
           bool_or(e.event_class = 'malformed') as malformed_event,
           bool_or(e.event_class = 'unrecognized_goal_detail') as unrecognized_goal,
           bool_or(e.event_class = 'unrecognized_card_detail') as unrecognized_card
    from ev as e group by 1
),

match_counts as (
    select e.fixture_id, e.event_player_ref, r.count_rule_id,
        count(e.row_key) filter (where e.period_assignment = any(case r.period_scope
                                      when 'REG' then array['PER-REG'] when 'ET' then array['PER-ET']
                                      when 'REG_ET' then array['PER-REG', 'PER-ET'] end))
            as matched_events,
        bool_or(e.actor_team_role <> 'consistent') as actor_role_hold,
        bool_or(r.period_scope = any(e.hold_scopes)) as period_hold
    from rules as r
    join ev as e
        on e.event_type = r.event_type
        and (r.event_details is null or e.event_detail_raw = any(r.event_details))
        and (not r.assist_required or e.event_assist_ref is not null)
        and not (r.variant = 'adjusted_rescinded' and e.rescinded_card)
    where e.event_player_ref is not null
    group by 1, 2, 3
),

-- one row per distinct participation identity; participation_rows is 1 unless that identity is
-- duplicated, and the counts multiply by it so a duplicate stays visible
part_units as (
    select row_key as part_row_key, fixture_id, team_id, player_ref, membership_conflict,
           count(*) as participation_rows
    from {{ ref('slv_football__player_participation') }}
    group by 1, 2, 3, 4, 5
),

counters as (
    select fixture_id, team_id, player_ref, count(*) as stat_rows,
           min(goals_total) filter (where goals_total_use = 'usable') as goals_total,
           min(cards_yellow) filter (where cards_yellow_use = 'usable') as cards_yellow,
           min(cards_red) filter (where cards_red_use = 'usable') as cards_red
    from {{ ref('slv_football__player_measurements') }}
    where player_ref is not null
    group by 1, 2, 3
),

-- everything about a player unit that no rule changes
units as (
    select
        -- the row_key of every rule row of the unit, without its rule id
        'epc:' || p.fixture_id || '/' || coalesce(p.team_id::text, 'unknown') || '/' || p.player_ref as unit_key,
        p.part_row_key, p.fixture_id, p.team_id, p.player_ref, p.membership_conflict, p.participation_rows,
        fd.row_key as feed_row_key, fd.status_short, fd.status_class, fd.feed_state,
        u.performance_eligible, u.performance_use_state,
        ff.malformed_event, ff.unrecognized_goal, ff.unrecognized_card,
        c.stat_rows, c.goals_total, c.cards_yellow, c.cards_red
    from part_units as p
    join {{ ref('slv_football__event_feeds') }} as fd on fd.fixture_id = p.fixture_id
    left join {{ ref('slv_football__fixture_use_context') }} as u on u.fixture_id = p.fixture_id
    left join feed_flags as ff on ff.fixture_id = p.fixture_id
    left join counters as c
        on c.fixture_id = p.fixture_id and c.team_id is not distinct from p.team_id and c.player_ref = p.player_ref
),

rows_out as (
    select
        n.unit_key,
        n.unit_key || '/' || r.count_rule_id as row_key,
        r.count_rule_id || '@1' as derivation_rule,
        n.part_row_key, n.fixture_id, n.team_id, n.player_ref, 'api_football'::text as player_ref_provider,
        r.count_rule_id, r.measure, r.variant, r.period_scope, r.rule_status,
        n.status_short, n.status_class, n.feed_state,
        case
            when r.period_scope = 'ET' and n.status_short not in ('AET', 'PEN')
                 and n.status_class = 'completed_regulation' then 'not_applicable_established'
            when n.status_class not in ('completed_regulation', 'completed_after_extra_time', 'completed_after_shootout')
              or n.status_class is null then 'unknown_status_not_completed'
            -- the shared use context: a status dispute or a source hold blocks the count use
            when not coalesce(n.performance_eligible, false)
                then 'held_fixture_' || coalesce(n.performance_use_state, 'context_missing')
            when r.rule_status = 'held' then 'held_rule'
            when n.feed_state not in ('usable', 'usable_empty_verified') then n.feed_state
            when coalesce(n.malformed_event, false) then 'held_malformed_event'
            when r.event_type = 'Goal' and coalesce(n.unrecognized_goal, false) then 'held_unrecognized_detail'
            when r.event_type = 'Card' and coalesce(n.unrecognized_card, false) then 'held_unrecognized_detail'
            when n.membership_conflict or coalesce(m.actor_role_hold, false) then 'held_actor_team_role'
            when coalesce(m.period_hold, false) then 'unknown_period'
            else 'recorded_count'
        end as value_status,
        coalesce(m.matched_events, 0) * n.participation_rows as matched_events,
        n.feed_row_key,
        n.performance_use_state as fixture_performance_use,
        n.stat_rows, n.goals_total, n.cards_yellow, n.cards_red
    from units as n
    cross join rules as r
    left join match_counts as m
        on m.fixture_id = n.fixture_id and m.event_player_ref = n.player_ref
        and m.count_rule_id = r.count_rule_id
),

final as (
    select o.unit_key, o.row_key, o.derivation_rule, o.part_row_key, o.fixture_id, o.team_id, o.player_ref,
        o.player_ref_provider, o.count_rule_id, o.measure, o.variant, o.period_scope, o.rule_status,
        o.status_short, o.status_class, o.feed_state, o.value_status, o.matched_events, o.feed_row_key,
        o.fixture_performance_use,
        case when o.value_status = 'recorded_count' then o.matched_events end as value,
        case when o.count_rule_id not in ('ECR-P-GOAL-RAW-REG_ET', 'ECR-P-YELLOW-RAW-REG_ET', 'ECR-P-RED-RAW-REG_ET')
                 then null
             when o.value_status <> 'recorded_count' then 'not_comparable_event_count_' || o.value_status
             when o.stat_rows is null then 'not_comparable_no_statistics_row'
             when o.stat_rows > 1 then 'not_comparable_multiple_statistics_rows'
             when (case o.count_rule_id when 'ECR-P-GOAL-RAW-REG_ET' then o.goals_total
                        when 'ECR-P-YELLOW-RAW-REG_ET' then o.cards_yellow else o.cards_red end) is null
                 then 'not_comparable_counter_not_usable'
             when (case o.count_rule_id when 'ECR-P-GOAL-RAW-REG_ET' then o.goals_total
                        when 'ECR-P-YELLOW-RAW-REG_ET' then o.cards_yellow else o.cards_red end) = o.matched_events
                 then 'agree'
             else 'disagree'
        end as provider_counter_comparison,
        case o.count_rule_id when 'ECR-P-GOAL-RAW-REG_ET' then o.goals_total
             when 'ECR-P-YELLOW-RAW-REG_ET' then o.cards_yellow
             when 'ECR-P-RED-RAW-REG_ET' then o.cards_red end as provider_counter_value
    from rows_out as o
),

lineage_inputs as (
    select distinct unit_key, part_row_key, feed_row_key, fixture_id from units
),

contributor_rows as (
    select i.unit_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from lineage_inputs as i
    join {{ ref('slv_football__player_participation') }} as p on p.row_key = i.part_row_key
    cross join lateral {{ plumber_contributors_of('p.contributors', 'x') }}
    union all
    select i.unit_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from lineage_inputs as i
    join {{ ref('slv_football__event_feeds') }} as f on f.row_key = i.feed_row_key
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
    union all
    select i.unit_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from lineage_inputs as i
    join {{ ref('slv_football__fixture_use_context') }} as uc on uc.fixture_id = i.fixture_id
    cross join lateral {{ plumber_contributors_of('uc.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows', 'unit_key') }}
)

select o.row_key, o.derivation_rule, o.part_row_key, o.fixture_id, o.team_id, o.player_ref, o.player_ref_provider,
       o.count_rule_id, o.measure, o.variant, o.period_scope, o.rule_status, o.status_short, o.status_class,
       o.feed_state, o.value_status, o.matched_events, o.feed_row_key, o.fixture_performance_use, o.value,
       o.provider_counter_comparison, o.provider_counter_value,
       g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from final as o
join lineage as g on g.unit_key = o.unit_key
