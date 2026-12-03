{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Structural completeness monitoring on regular membership (class D; R-SCOPE-05, dataset
-- structural_pairs): one row per competition-season of the current conformed fixtures (model
-- 29). Grain key: row_key 'cs:<competition_id>/<season_year>'. Flags only: no fixture is
-- invented, reversed or removed, and nothing here certifies an external league table or
-- schedule (that reconciliation stays backlog).
--   regular membership    the distinct teams of the competition-season's REGULAR fixtures
--                         (round_category regular, model 29); teams that only appear in
--                         non-regular rounds or in a league team list do not inflate n
--   expected_pairs        n(n-1) oriented (home, away) pairs: an internal structural
--                         expectation of a double round robin over the observed members, not a
--                         competition rule (a format with more meetings shows repeated pairs)
--   missing_pairs / repeated_pairs  exact oriented pairs (home_team_id, away_team_id) with no
--                         regular fixture / with more than one, as JSON arrays
--   irregular_rounds      (round_number, team_id) with more than one regular fixture
--   structure_flags       pair_missing, pair_repeated, round_irregular (any combination), or
--                         pairs_complete; null when not evaluated
--   evaluation_state      evaluated | not_evaluable_list_scope_not_complete (the API fixture list
--                         of the competition-season has no valid complete check: the list may
--                         be partial) | not_evaluable_unknown_membership (a regular fixture
--                         without both team ids) | not_eligible_no_regular_fixtures
-- Lineage: the contributors of every conformed fixture of the competition-season (regular and
-- non-regular: counts, classification and exclusion depend on all of them, including the
-- round-classification rows or the register's complete read) and the fixture-list scope check.
with fx as (
    select * from {{ ref('slv_football__fixtures') }}
),

seasons as (
    select competition_id, season_year,
           count(*) as fixture_count,
           count(*) filter (where round_category = 'regular') as regular_fixture_count,
           count(*) filter (where round_category = 'regular' and (home_team_id is null or away_team_id is null))
               as regular_fixtures_unknown_teams
    from fx
    where competition_id is not null and season_year is not null
    group by 1, 2
),

reg as (
    select * from fx
    where round_category = 'regular' and competition_id is not null and season_year is not null
      and home_team_id is not null and away_team_id is not null
),

members as (
    select competition_id, season_year, team_id
    from (select competition_id, season_year, home_team_id as team_id from reg
          union select competition_id, season_year, away_team_id from reg) as t
),

member_counts as (
    select competition_id, season_year, count(*) as member_count from members group by 1, 2
),

observed_pairs as (
    select competition_id, season_year, home_team_id, away_team_id, count(*) as fixtures
    from reg
    group by 1, 2, 3, 4
),

expected as (
    select h.competition_id, h.season_year, h.team_id as home_team_id, a.team_id as away_team_id
    from members as h
    join members as a on a.competition_id = h.competition_id and a.season_year = h.season_year
        and a.team_id <> h.team_id
),

pair_flags as (
    select e.competition_id, e.season_year,
           jsonb_agg(jsonb_build_array(e.home_team_id, e.away_team_id) order by e.home_team_id, e.away_team_id)
               filter (where p.fixtures is null) as missing_pairs,
           count(*) filter (where p.fixtures is null) as missing_pair_count
    from expected as e
    left join observed_pairs as p using (competition_id, season_year, home_team_id, away_team_id)
    group by 1, 2
),

repeats as (
    select competition_id, season_year,
           jsonb_agg(jsonb_build_array(home_team_id, away_team_id, fixtures) order by home_team_id, away_team_id)
               as repeated_pairs,
           count(*) as repeated_pair_count
    from observed_pairs
    where fixtures > 1
    group by 1, 2
),

team_rounds as (
    select competition_id, season_year, round_number, team_id, count(*) as fixtures
    from (select competition_id, season_year, round_number, home_team_id as team_id from reg
          union all select competition_id, season_year, round_number, away_team_id from reg) as t
    where round_number is not null
    group by 1, 2, 3, 4
),

round_flags as (
    select competition_id, season_year,
           jsonb_agg(jsonb_build_array(round_number, team_id, fixtures) order by round_number, team_id) as irregular_rounds,
           count(*) as irregular_round_count
    from team_rounds
    where fixtures > 1
    group by 1, 2
),

list_checks as (
    select source_scope_key, scope_last_complete_check_at, scope_last_complete_snapshot_id
    from {{ ref('slv_api_football__scope_checks') }}
    where source_record_type = 'fixture'
),

rows_out as (
    select
        'cs:' || s.competition_id || '/' || s.season_year as row_key,
        'R-SCOPE-05@1'::text as derivation_rule,
        s.competition_id, s.season_year, s.fixture_count, s.regular_fixture_count,
        coalesce(m.member_count, 0) as regular_member_count,
        case when m.member_count is not null then m.member_count * (m.member_count - 1) end as expected_pairs,
        coalesce(pf.missing_pair_count, 0) as missing_pair_count,
        coalesce(pf.missing_pairs, '[]'::jsonb) as missing_pairs,
        coalesce(r.repeated_pair_count, 0) as repeated_pair_count,
        coalesce(r.repeated_pairs, '[]'::jsonb) as repeated_pairs,
        coalesce(rf.irregular_round_count, 0) as irregular_round_count,
        coalesce(rf.irregular_rounds, '[]'::jsonb) as irregular_rounds,
        'league=' || s.competition_id || '/season=' || s.season_year as list_scope_key,
        lc.scope_last_complete_check_at as list_scope_last_complete_check_at,
        lc.scope_last_complete_snapshot_id as list_scope_last_complete_snapshot_id,
        case
            when s.regular_fixture_count = 0 then 'not_eligible_no_regular_fixtures'
            when lc.scope_last_complete_check_at is null then 'not_evaluable_list_scope_not_complete'
            when s.regular_fixtures_unknown_teams > 0 then 'not_evaluable_unknown_membership'
            else 'evaluated'
        end as evaluation_state
    from seasons as s
    left join member_counts as m using (competition_id, season_year)
    left join pair_flags as pf using (competition_id, season_year)
    left join repeats as r using (competition_id, season_year)
    left join round_flags as rf using (competition_id, season_year)
    left join list_checks as lc on lc.source_scope_key = 'league=' || s.competition_id || '/season=' || s.season_year
),

flagged as (
    select o.*,
        case when o.evaluation_state <> 'evaluated' then null
             else coalesce(nullif(array_remove(array[
                      case when o.missing_pair_count > 0 then 'pair_missing' end,
                      case when o.repeated_pair_count > 0 then 'pair_repeated' end,
                      case when o.irregular_round_count > 0 then 'round_irregular' end], null), '{}'),
                  array['pairs_complete'])
        end as structure_flags
    from rows_out as o
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    -- every conformed fixture of the competition-season (regular or not): the totals, the
    -- regular classification and the exclusion of non-regular fixtures all depend on them, and
    -- each conformed row's contributors include its round-classification evidence
    join fx as f on f.competition_id = o.competition_id and f.season_year = o.season_year
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
    union all
    select o.row_key, 'api_fixture_list_scope_check', 'api_football', 'fixture', o.list_scope_key, null, null, null,
           'scope_last_complete_check', o.list_scope_last_complete_check_at, o.list_scope_last_complete_snapshot_id
    from rows_out as o
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.row_key, o.derivation_rule, o.competition_id, o.season_year, o.fixture_count,
       o.regular_fixture_count, o.regular_member_count, o.expected_pairs,
       o.missing_pair_count, o.missing_pairs, o.repeated_pair_count, o.repeated_pairs,
       o.irregular_round_count, o.irregular_rounds, o.list_scope_key,
       o.list_scope_last_complete_check_at, o.evaluation_state, o.structure_flags,
       g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from flagged as o
join lineage as g on g.row_key = o.row_key
