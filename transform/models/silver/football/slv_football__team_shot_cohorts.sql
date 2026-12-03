{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Player shot reconciliation cohort (class D; R-SEM-06, dataset shot_cohort): one row per API
-- fixture x team with a team statistics block in the current detail. Grain key: row_key
-- 'ft:<fixture_id>/<team_id>'. It records WHICH team arithmetic the players' shots.total sum
-- matched, as a cohort marker for the held cross-cohort shot policy (R-SEM-07); it is not a
-- definition of shots.total and changes no value or use gate.
--   player_sum            sum of the typed shots.total of every player observation of the team
--                         (anonymous observations included: the team figure covers every
--                         player); only when the components are complete
--   components_complete   every observation of the team has exactly one statistics row
--                         (shape_ok) and a typed zero/positive shots.total; a null, absent,
--                         invalid or cast-failed component makes the comparison not_comparable
--                         (null is never read as 0: the empirical null->0 variants are inactive)
--   team_total            Total Shots; team_on_plus_off = Shots on Goal + Shots off Goal (both
--                         typed); team_blocked = Blocked Shots (descriptive)
--   cohort_outcome        team_on_plus_off (sum = on + off, not total) | team_total (sum =
--                         total, not on + off) | both (equal to both, e.g. no blocked shots) |
--                         neither | not_comparable_<reason>: fixture_not_completed,
--                         team_not_in_fixture, team_rows_ambiguous, team_shots_unobserved,
--                         components_incomplete, no_components
-- Population = team-fixture rows; eligible (completed fixture, team in the fixture, a single
-- row per team shot measure, an observed team total or on/off pair); evaluated = eligible with
-- complete components. Values are compared exactly (integers), never adjusted.
-- Lineage: the team shot rows' contributors (model team_measurements) and the distinct
-- contributors of the team's player measurement rows.
with tm as (
    select * from {{ ref('slv_football__team_measurements') }}
    where stat_type in ('total_shots', 'shots_on_goal', 'shots_off_goal', 'blocked_shots')
),

team_blocks as (
    select fixture_id, team_id, min(status_class) as status_class, bool_and(team_in_fixture = 'in_fixture') as in_fixture,
        max(stat_key_count) as max_rows_per_measure,
        max(stat_value) filter (where stat_type = 'total_shots' and stat_value_state in ('zero', 'positive')) as team_total,
        max(stat_value) filter (where stat_type = 'shots_on_goal' and stat_value_state in ('zero', 'positive')) as team_on,
        max(stat_value) filter (where stat_type = 'shots_off_goal' and stat_value_state in ('zero', 'positive')) as team_off,
        max(stat_value) filter (where stat_type = 'blocked_shots' and stat_value_state in ('zero', 'positive')) as team_blocked
    from tm
    where team_id is not null
    group by 1, 2
),

pm as (
    select * from {{ ref('slv_football__player_measurements') }}
),

components as (
    select fixture_id, team_id, count(*) as component_count,
           count(*) filter (where stats_shape_state = 'shape_ok' and shots_total_state in ('zero', 'positive')) as typed_components,
           count(*) filter (where player_ref is null) as unresolved_component_count,
           sum(shots_total) filter (where stats_shape_state = 'shape_ok' and shots_total_state in ('zero', 'positive')) as typed_sum
    from pm
    where team_id is not null
    group by 1, 2
),

rows_out as (
    select
        'ft:' || t.fixture_id || '/' || t.team_id as row_key,
        'R-SEM-06@1'::text as derivation_rule,
        t.fixture_id, t.team_id, t.status_class,
        coalesce(t.in_fixture, false) as team_in_fixture_all, t.max_rows_per_measure,
        t.team_total, t.team_on, t.team_off,
        case when t.team_on is not null and t.team_off is not null then t.team_on + t.team_off end as team_on_plus_off,
        t.team_blocked,
        coalesce(c.component_count, 0) as component_count,
        coalesce(c.typed_components, 0) as typed_component_count,
        coalesce(c.unresolved_component_count, 0) as unresolved_component_count,
        (coalesce(c.component_count, 0) > 0 and c.typed_components = c.component_count) as components_complete,
        case when coalesce(c.component_count, 0) > 0 and c.typed_components = c.component_count then c.typed_sum end
            as player_sum
    from team_blocks as t
    left join components as c on c.fixture_id = t.fixture_id and c.team_id = t.team_id
),

classified as (
    select o.*,
        (o.status_class in ('completed_regulation', 'completed_after_extra_time', 'completed_after_shootout')
         and o.team_in_fixture_all and o.max_rows_per_measure = 1
         and (o.team_total is not null or o.team_on_plus_off is not null)) as cohort_eligible,
        case
            when o.status_class is null
              or o.status_class not in ('completed_regulation', 'completed_after_extra_time', 'completed_after_shootout')
                then 'not_comparable_fixture_not_completed'
            when not o.team_in_fixture_all then 'not_comparable_team_not_in_fixture'
            when o.max_rows_per_measure is distinct from 1 then 'not_comparable_team_rows_ambiguous'
            when o.team_total is null and o.team_on_plus_off is null then 'not_comparable_team_shots_unobserved'
            when o.component_count = 0 then 'not_comparable_no_components'
            when not o.components_complete then 'not_comparable_components_incomplete'
            when o.player_sum = o.team_total and o.player_sum = o.team_on_plus_off then 'both'
            when o.player_sum = o.team_on_plus_off then 'team_on_plus_off'
            when o.player_sum = o.team_total then 'team_total'
            else 'neither'
        end as cohort_outcome
    from rows_out as o
),

player_contrib as (
    select distinct p.fixture_id, p.team_id, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from pm as p
    cross join lateral {{ plumber_contributors_of('p.contributors', 'x') }}
    where p.team_id is not null
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join tm as t on t.fixture_id = o.fixture_id and t.team_id = o.team_id
    cross join lateral {{ plumber_contributors_of('t.contributors', 'x') }}
    union all
    select o.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key, c.source_record_key,
           c.version_id, c.payload_hash, c.check_basis, c.last_checked_at, c.last_check_snapshot_id
    from rows_out as o
    join player_contrib as c on c.fixture_id = o.fixture_id and c.team_id = o.team_id
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.row_key, o.derivation_rule, o.fixture_id, o.team_id, o.status_class,
       o.team_total, o.team_on, o.team_off, o.team_on_plus_off, o.team_blocked,
       o.component_count, o.typed_component_count, o.unresolved_component_count,
       o.components_complete, o.player_sum, o.cohort_eligible,
       o.cohort_outcome,
       g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from classified as o
join lineage as g on g.row_key = o.row_key
