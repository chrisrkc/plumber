{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 38 (class D): provider team figure beside the identified-player rollup (R-SEM-02/08,
-- R-PART-09/10), one row per API fixture x team of a team statistic row x compared measure x
-- comparison dataset. Grain key: row_key
-- 'cmp:<fixture_id>/<team_id>/<period>/<measure>/<comparison_dataset>'. Only the same
-- provider, fixture, team, period (the provider's whole recorded match for both sides), measure,
-- unit and definition are compared (comparison_dataset api_player_rollup); Football-Data
-- figures are never a fallback or a comparison input here. Columns:
--   population_count     the team's player observations in the current detail (anonymous
--                        included); keeper-only measures count the keeper-context
--                        observations (nominal keeper or verified emergency keeper)
--   identified_count / unresolved_count  resolved provider references vs not (never merged)
--   observed_count / observed_sum   usable observed values of IDENTIFIED rows only;
--                        inferred_count / inferred_sum likewise (saves_clean inferred 0,
--                        passes.accuracy inferred completed count), kept apart; missing_count:
--                        identified rows without a usable value
--   unresolved_known_count / unresolved_known_sum  usable values of unresolved (anonymous)
--                        observations: shown separately, NEVER added to the identified total,
--                        so the identified gap stays visible (R-SEM-08)
--   identified_sum       observed_sum + inferred_sum of identified rows;
--                        difference_unattributed = team value - identified_sum (never allocated)
--   membership_conflict_count  identified rows of an id listed for both teams (explicit; the
--                        comparison is then incomplete)
--   comparison_outcome   agrees | differs (complete coverage only) | incomplete (unresolved,
--                        missing or membership-conflict contributors: the difference is shown,
--                        never attributed) | unknown_team_value | not_comparable_<reason> (a
--                        source hold of the fixture in the shared use context, team value held,
--                        the player field's definition/cohort held, pair not established)
--   comparison_basis     observed_only | includes_inferred | inferred_from_this_team_value
--                        (a saves inference made from this very team 0: agreement by
--                        construction, never an independent verification)
-- Lineage: the team statistic row's contributors (fixture list/detail, its registry row and
-- assessed-scope rows) and the distinct contributors of the team's player measurement rows.
{%- set pairs = [
    ('goalkeeper_saves', 'saves_clean', 'saves', true, 'established'),
    ('total_shots', 'shots_total', 'shots', false, 'established'),
    ('shots_on_goal', 'shots_on', 'shots', false, 'established'),
    ('offsides', 'offsides', 'count', false, 'established'),
    ('yellow_cards', 'cards_yellow', 'cards', false, 'established'),
    ('red_cards', 'cards_red', 'cards', false, 'established'),
    ('total_passes', 'passes_total', 'passes', false, 'established'),
    ('passes_accurate', 'passes_completed_inferred', 'passes', false, 'established'),
    ('fouls', 'fouls_committed', 'count', false, 'pair_not_established')] %}
with tm as (
    select * from {{ ref('slv_football__team_measurements') }}
),

pm as (
    select * from {{ ref('slv_football__player_measurements') }}
),

pairs as (
    select * from (values
    {%- for t, p, unit, keeper, pair_state in pairs %}
        ('{{ t }}', '{{ p }}', '{{ unit }}', {{ 'true' if keeper else 'false' }}, '{{ pair_state }}'){% if not loop.last %},{% endif %}
    {%- endfor %}
    ) as x(team_stat_type, player_field, unit, keeper_only, pair_state)
),

player_values as (
    {%- for t, p, unit, keeper, pair_state in pairs %}
    select fixture_id, team_id, '{{ t }}'::text as team_stat_type, player_ref, keeper_context, appearance_state,
           (appearance_state = 'held_membership_conflict') as membership_conflict,
        {%- if p == 'saves_clean' %}
           saves_clean as v,
           case saves_clean_status when 'observed' then 'observed' when 'inferred_zero' then 'inferred'
                else saves_clean_status end as v_use
        {%- elif p == 'passes_completed_inferred' %}
           passes_completed_inferred as v,
           case when passes_completed_inferred is not null then 'inferred' else passes_completed_inferred_status end as v_use
        {%- else %}
           {{ p }} as v,
           case when {{ p }}_use = 'usable' then 'observed' else {{ p }}_use end as v_use
        {%- endif %}
    from pm
    {%- if not loop.last %}
    union all
    {%- endif %}
    {%- endfor %}
),

player_agg as (
    select v.fixture_id, v.team_id, v.team_stat_type,
        count(*) filter (where not x.keeper_only or v.keeper_context) as population_count,
        count(*) filter (where (not x.keeper_only or v.keeper_context) and v.player_ref is not null) as identified_count,
        count(*) filter (where v.player_ref is null) as unresolved_count,
        count(*) filter (where (not x.keeper_only or v.keeper_context) and v.player_ref is not null
                         and v.v_use = 'observed') as observed_count,
        sum(v.v) filter (where (not x.keeper_only or v.keeper_context) and v.player_ref is not null
                         and v.v_use = 'observed') as observed_sum,
        count(*) filter (where (not x.keeper_only or v.keeper_context) and v.player_ref is not null
                         and v.v_use = 'inferred') as inferred_count,
        sum(v.v) filter (where (not x.keeper_only or v.keeper_context) and v.player_ref is not null
                         and v.v_use = 'inferred') as inferred_sum,
        count(*) filter (where v.player_ref is null and v.v_use in ('observed', 'inferred')) as unresolved_known_count,
        sum(v.v) filter (where v.player_ref is null and v.v_use in ('observed', 'inferred')) as unresolved_known_sum,
        count(*) filter (where (not x.keeper_only or v.keeper_context) and v.player_ref is not null
                         and v.membership_conflict) as membership_conflict_count,
        count(*) filter (where (not x.keeper_only or v.keeper_context) and v.player_ref is not null
                         and v.v_use not in ('observed', 'inferred')) as missing_count,
        array_agg(distinct v.v_use) filter (where (not x.keeper_only or v.keeper_context)
                                             and v.v_use not in ('observed', 'inferred')) as missing_reasons
    from player_values as v
    join pairs as x on x.team_stat_type = v.team_stat_type
    group by 1, 2, 3
),

team_rows as (
    select t.*, count(*) over (partition by t.fixture_id, t.team_id, t.stat_type) as rows_for_measure,
           row_number() over (partition by t.fixture_id, t.team_id, t.stat_type
                              order by t.team_block_ordinal, t.stat_ordinal) as measure_rank
    from tm as t
    where t.stat_type in (select team_stat_type from pairs)
),

rows_out as (
    select
        'cmp:' || t.fixture_id || '/' || t.team_id || '/whole_recorded_match/' || t.stat_type || '/api_player_rollup' as row_key,
        'R-SEM-08@1+R-SEM-02@1'::text as derivation_rule,
        t.fixture_id, t.team_id, 'whole_recorded_match'::text as period, t.stat_type as measure,
        x.player_field, x.unit, 'api_player_rollup'::text as comparison_dataset, 'api_football'::text as provider,
        x.keeper_only,
        t.stat_value as team_value, t.stat_value_state as team_value_state, t.stat_use as team_value_use,
        coalesce(a.population_count, 0) as population_count,
        coalesce(a.identified_count, 0) as identified_count,
        coalesce(a.unresolved_count, 0) as unresolved_count,
        case when coalesce(a.unresolved_count, 0) = 0 then 'complete_ids' else 'incomplete_ids' end
            as team_fixture_id_coverage,
        coalesce(a.observed_count, 0) as observed_count,
        a.observed_sum,
        coalesce(a.inferred_count, 0) as inferred_count,
        a.inferred_sum,
        coalesce(a.missing_count, 0) as missing_count,
        a.missing_reasons,
        coalesce(a.unresolved_known_count, 0) as unresolved_known_count,
        a.unresolved_known_sum,
        coalesce(a.membership_conflict_count, 0) as membership_conflict_count,
        coalesce(a.observed_sum, 0) + coalesce(a.inferred_sum, 0) as identified_sum,
        uc.source_hold_reason as fixture_source_hold_reason,
        uc.performance_use_state as fixture_performance_use,
        case when t.stat_value is not null and t.stat_use = 'usable'
             then t.stat_value - (coalesce(a.observed_sum, 0) + coalesce(a.inferred_sum, 0)) end as difference_unattributed,
        case
            when uc.source_hold_reason is not null then 'not_comparable_source_hold_' || uc.source_hold_reason
            when t.rows_for_measure > 1 then 'not_comparable_team_rows_ambiguous'
            when t.team_in_fixture <> 'in_fixture' then 'not_comparable_team_not_in_fixture'
            when x.pair_state <> 'established' then 'not_comparable_' || x.pair_state
            when t.stat_use like 'unknown_%' then 'unknown_team_value'
            when t.stat_use <> 'usable' then 'not_comparable_team_' || t.stat_use
            when exists (select 1 from unnest(coalesce(a.missing_reasons, array[]::text[])) as r
                         where r like 'held_%' and r not like 'held_shape%')
                then 'not_comparable_player_field_held'
            when coalesce(a.unresolved_count, 0) > 0 or coalesce(a.missing_count, 0) > 0
              or coalesce(a.membership_conflict_count, 0) > 0
              or coalesce(a.population_count, 0) = 0 then 'incomplete'
            when coalesce(a.observed_sum, 0) + coalesce(a.inferred_sum, 0) = t.stat_value then 'agrees'
            else 'differs'
        end as comparison_outcome,
        case
            when x.team_stat_type = 'goalkeeper_saves' and coalesce(a.inferred_count, 0) > 0 then 'inferred_from_this_team_value'
            when coalesce(a.inferred_count, 0) > 0 then 'includes_inferred'
            else 'observed_only'
        end as comparison_basis,
        t.row_key as team_row_key
    from team_rows as t
    join pairs as x on x.team_stat_type = t.stat_type
    left join player_agg as a on a.fixture_id = t.fixture_id and a.team_id = t.team_id and a.team_stat_type = t.stat_type
    left join {{ ref('slv_football__fixture_use_context') }} as uc on uc.fixture_id = t.fixture_id
    where t.team_id is not null and t.measure_rank = 1  -- several rows: one comparison row, not comparable
),

-- the distinct contributors of the team's player measurement rows (one set per team-fixture)
player_contrib as (
    select distinct p.fixture_id, p.team_id, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from pm as p
    cross join lateral {{ plumber_contributors_of('p.contributors', 'x') }}
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join tm as t on t.fixture_id = o.fixture_id and t.team_id = o.team_id and t.stat_type = o.measure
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

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
