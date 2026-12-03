{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Classified event observations (class D; input of models 35-37, R-EVENT-01..17, R-ID-09/10):
-- one row per event observation of the current fixture detail (model 9), identical
-- representations kept as separate rows (R-EVENT-01/02). Grain key: row_key
-- 'ev:<fixture_id>/<version_id>/<event_ordinal>'. Columns:
--   period_assignment (R-EVENT-16/17; observed time shapes, not certified):
--     shootout_marker on a PEN fixture -> SO; marker elsewhere -> shootout_marker_outside_pen
--     (excluded from every count, flagged); elapsed null -> period_unknown;
--     elapsed <= 90 -> REG (45+x and 90+x included); 91..120 on AET/PEN -> ET;
--     elapsed > 90 on FT, or > 120 -> period_inconsistent; a PEN fixture's unmarked Goal at
--     120+extra -> period_ambiguous. hold_scopes: the period scopes whose counts become unknown
--     (not partial) when this event matches a rule.
--   event_class: goal classes (normal_goal, own_goal, penalty_goal, missed_penalty,
--     unrecognized_goal_detail), card classes (yellow, red, unrecognized_card_detail), subst,
--     var, other. Missed penalties are never goals.
--   team attribution: the raw event team (in_fixture / unknown / not_in_fixture), never
--     reassigned; actor_team_role (R-ID-09): consistent / player_team_differs /
--     player_team_unknown from the participation of the resolved actor (model 32).
--   own_goal_convention (R-ID-10): an own goal whose actor plays for the event team is
--     exception_uncertain (observed convention: event team = benefiting team), else
--     matches_observed_convention / actor_unresolved; never certified.
--   rescinded_card: comments = 'Rescinded Card' (raw counts keep it; adjusted exclude it).
--   substitution_direction (R-PART-06, a labelled inference, never minutes): player in the
--     start XI and assist on the bench of the event team -> inferred_outgoing_player_incoming_assist;
--     anything else (both, neither, reversed, unresolved) -> direction_unresolved.
--   feed_state of the fixture (R-EVENT-14): usable (events array non-empty, coverage_events not
--     false, completed status), usable_empty_verified (reviewed feed evidence row), else
--     unknown_<reason>; not repeated per event (see the count models).
-- Lineage: the fixture's API contributors (list and current detail with their checks).
with ev as (
    select * from {{ ref('slv_api_football__events') }}
),

fx as (
    select fixture_id, status_short, status_class, home_team_id, away_team_id, contributors
    from {{ ref('slv_api_football__fixtures') }}
),

part as (
    select fixture_id, player_ref, array_agg(distinct team_id) filter (where team_id is not null) as teams
    from {{ ref('slv_football__player_participation') }}
    group by 1, 2
),

lineup_roles as (
    select fixture_id, team_id, player_ref, lineup_role
    from {{ ref('slv_football__player_participation') }}
),

classified as (
    select
        e.*,
        f.status_short as fixture_status_short, f.status_class as fixture_status_class,
        case
            when e.event_type = 'Goal' then
                case e.event_detail_raw when 'Normal Goal' then 'normal_goal' when 'Own Goal' then 'own_goal'
                     when 'Penalty' then 'penalty_goal' when 'Missed Penalty' then 'missed_penalty'
                     else 'unrecognized_goal_detail' end
            when e.event_type = 'Card' then
                case e.event_detail_raw when 'Yellow Card' then 'yellow' when 'Red Card' then 'red'
                     else 'unrecognized_card_detail' end
            when e.event_type = 'subst' then 'subst'
            when e.event_type = 'Var' then 'var'
            when e.event_shape_state <> 'shape_ok' then 'malformed'
            else 'other'
        end as event_class,
        case
            when e.shootout_marker and f.status_short = 'PEN' then 'PER-SO'
            when e.shootout_marker then 'shootout_marker_outside_pen'
            when e.elapsed_minute is null then 'period_unknown'
            when e.elapsed_minute < 0 then 'period_inconsistent'
            when e.elapsed_minute <= 90 then 'PER-REG'
            when f.status_short = 'PEN' and e.event_type = 'Goal' and e.elapsed_minute = 120
                 and coalesce(e.extra_minute, 0) > 0 then 'period_ambiguous'
            when f.status_short in ('AET', 'PEN') and e.elapsed_minute <= 120 then 'PER-ET'
            else 'period_inconsistent'
        end as period_assignment,
        coalesce(e.event_type = 'Card' and e.event_comments_raw = 'Rescinded Card', false) as rescinded_card,
        case
            when e.event_player_ref is null then 'actor_unresolved'
            when p.teams is null then 'player_team_unknown'
            when cardinality(p.teams) > 1 then 'player_team_unknown'
            when e.event_team_id is null then 'player_team_unknown'
            when p.teams[1] = e.event_team_id then 'consistent'
            else 'player_team_differs'
        end as actor_team_role
    from ev as e
    left join fx as f on f.fixture_id = e.fixture_id
    left join part as p on p.fixture_id = e.fixture_id and p.player_ref = e.event_player_ref
),

directed as (
    select c.*,
        case when c.event_type <> 'subst' then null
             when lp.lineup_role = 'starter' and la.lineup_role = 'bench_listed'
                 then 'inferred_outgoing_player_incoming_assist'
             else 'direction_unresolved' end as substitution_direction
    from classified as c
    left join lineup_roles as lp
        on lp.fixture_id = c.fixture_id and lp.team_id = c.event_team_id and lp.player_ref = c.event_player_ref
    left join lineup_roles as la
        on la.fixture_id = c.fixture_id and la.team_id = c.event_team_id and la.player_ref = c.event_assist_ref
),

rows_out as (
    select
        'ev:' || c.fixture_id || '/' || c.version_id || '/' || c.event_ordinal as row_key,
        'R-EVENT-16@1'::text as derivation_rule,
        c.fixture_id, c.version_id, c.event_ordinal, c.event_shape_state,
        c.fixture_status_short, c.fixture_status_class,
        c.elapsed_minute, c.elapsed_minute_state, c.extra_minute, c.extra_minute_state,
        c.event_type, c.event_detail_raw, c.event_comments_raw, c.event_class,
        c.shootout_marker, c.period_assignment,
        case c.period_assignment
            when 'period_unknown' then array['REG', 'ET', 'REG_ET', 'SO']
            when 'period_ambiguous' then array['ET', 'REG_ET']
            when 'period_inconsistent' then
                case when c.fixture_status_short in ('AET', 'PEN') then array['ET', 'REG_ET']
                     else array['REG', 'REG_ET'] end
            else array[]::text[]
        end as hold_scopes,
        c.event_team_id, c.event_team_in_fixture,
        c.event_player_ref, c.event_player_identity_state, c.event_assist_ref,
        c.actor_team_role,
        case when c.event_class <> 'own_goal' then 'not_own_goal'
             when c.actor_team_role = 'actor_unresolved' then 'actor_unresolved'
             when c.actor_team_role = 'consistent' then 'exception_uncertain'
             when c.actor_team_role = 'player_team_differs' then 'matches_observed_convention'
             else 'actor_team_unknown' end as own_goal_convention,
        c.rescinded_card,
        c.substitution_direction,
        c.event_fingerprint,
        c.identical_representation_count
    from directed as c
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join fx as f on f.fixture_id = o.fixture_id
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
