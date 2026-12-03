{# Current descriptive projection only. Does not publish immutable assessment snapshots. #}
{% macro plumber_fixture_outcome(fixtures_relation, scores_relation) %}
with evaluated as (
    select
        'api_football:fixture:' || f.fixture_id::text || '/regulation' as outcome_key,
        'api_football:fixture:' || f.fixture_id::text as fixture_key,
        'api_football:competition:' || f.competition_id::text as competition_key,
        f.season_year,
        'api_football:team:' || f.home_team_id::text as home_team_key,
        'api_football:team:' || f.away_team_id::text as away_team_key,
        f.home_team_name, f.away_team_name, f.kickoff_utc,
        f.row_key as fixture_lineage_key, s.row_key as score_lineage_key,
        'current-evidence:' || md5('fixture-outcome@1|' || f.fixture_id::text || '|regulation|' || f.input_observation_fingerprint
            || '|' || coalesce(s.input_observation_fingerprint, '<no-regulation-score>')) as evidence_id,
        case
            when f.regular_comparison_state is distinct from 'included_regular' then 'scope_not_eligible'
            when f.status_class is distinct from 'completed_regulation' then 'not_completed_regulation'
            when f.home_away_use is distinct from 'usable' then 'orientation_not_usable'
            when s.row_key is null then 'missing_regulation_score'
            when s.played_value_use is distinct from 'usable' then 'played_score_not_usable'
            when s.outcome_use_state is distinct from 'usable' then 'outcome_not_usable'
            when s.counts_as_goals is distinct from true or s.unit is distinct from 'goals' then 'not_goal_measurement'
            when s.score_home is null or s.score_away is null or s.score_home < 0 or s.score_away < 0
                then 'invalid_goal_value'
            when s.outcome not in ('home_win', 'draw', 'away_win') or s.outcome is null
                then 'unknown_outcome'
            else 'eligible'
        end as eligibility_state,
        s.score_home, s.score_away, s.outcome,
        case when f.oldest_contributor_last_checked_at is not null
               and s.oldest_contributor_last_checked_at is not null
             then least(f.oldest_contributor_last_checked_at, s.oldest_contributor_last_checked_at)
        end as evidence_oldest_checked_at
    from {{ fixtures_relation }} as f
    left join {{ scores_relation }} as s
        on s.fixture_id = f.fixture_id and s.score_period = 'regulation'
)
select
    outcome_key, fixture_key, competition_key, season_year,
    home_team_key, away_team_key, home_team_name, away_team_name, kickoff_utc,
    'regulation'::text as score_period,
    'retrospective'::text as analysis_kind,
    'current_rebuild'::text as projection_kind,
    'fixture-outcome@1'::text as definition_version,
    fixture_lineage_key, score_lineage_key, evidence_id, evidence_oldest_checked_at,
    eligibility_state,
    (eligibility_state = 'eligible') as is_eligible,
    case when eligibility_state = 'eligible' then score_home end as home_goals,
    case when eligibility_state = 'eligible' then score_away end as away_goals,
    case when eligibility_state = 'eligible' then score_home + score_away end as total_goals,
    case when eligibility_state = 'eligible' then outcome end as outcome
from evaluated
{% endmacro %}
