{{ plumber_model(requires_sources=['api_football']) }}
-- Model 5 (class S value, with derived context): one row per fixture x score period. The
-- score values come from one source version, the fixture's score version (current detail,
-- else current list record; model 3 score_source), whose parent tuple the row carries. Periods
-- stay distinct (R-RESULT-04): halftime = score.halftime, regulation = score.fulltime,
-- after_extra_time_cumulative = goals.* only for AET/PEN, extratime_raw = score.extratime
-- (meaning unverified: held_definition), shootout = score.penalty (unit shootout_penalties,
-- never goals; R-RESULT-05). period_applicability is not_applicable_established only from an
-- established status (FT: no extra time or shootout; AET: no shootout); otherwise unknown.
-- Source conflict evidence is period-qualified: score_comparison compares this period's block
-- in the current list record and the current detail record, side by side as present/value:
--   agree                       the same JSON values (an absent key is never equal to any
--                               value, including a string that spells 'absent_key')
--   agree_equivalent_encoding   different JSON, the same exact integers on both sides (1 and
--                               "1" are both lossless integer inputs): not a disagreement
--   disagree                    anything else (a value against an absent, null or invalid
--                               one included; invalid values are never read as 0)
--   list_missing / detail_missing
-- When the list record had the later successful check and its block disagrees,
-- period_hold_reason = newer_list_differs (the detail value is kept, held until a newer
-- detail): only that period, so a half-time conflict never holds full time. Whole-fixture
-- holds from model 3 (score_hold_reason: absence from the current list, newer list status
-- class) stay separate; is_held combines both. Values are never altered.
-- Use eligibility depends on more than the value version: the list record, the absence
-- transition, other list candidates and their checks decide recency and holds. Those are the
-- contributors of the fixture's model 3 row; context_row_key names it and the context_*
-- columns carry its value-version set hash, observation fingerprint and freshness, so a score
-- row's lineage closes over everything that controls its use (normalised contributors:
-- slv_lineage__football_contributors).
with fixtures as (
    select fixture_id, row_key as context_row_key, score_source, score_version_id,
           score_hold_reason, recency_source, list_version_id, detail_version_id,
           status_class as fixture_status_class,
           input_set_hash as context_input_set_hash,
           input_observation_fingerprint as context_input_observation_fingerprint,
           contributor_count as context_contributor_count,
           unknown_required_contributor_count as context_unknown_required_contributor_count,
           oldest_contributor_last_checked_at as context_oldest_contributor_last_checked_at
    from {{ ref('slv_api_football__fixtures') }}
),

versions as (
    {{ plumber_versions('api_football', 'fixture_detail') }}
    union all
    {{ plumber_versions('api_football', 'fixture') }}
),

score_versions as (
    select f.*, v.provider, v.source_record_type, v.source_scope_key, v.source_record_key,
           v.payload_hash, v.version_first_observed_at, v.record_last_checked_at, v.payload,
           l.payload as list_payload, d.payload as detail_payload,
           {{ plumber_json_typed("(v.payload #> '{fixture,status,short}')", 'text') }} as version_status_short
    from fixtures as f
    join versions as v on v.version_id = f.score_version_id
    left join versions as l on l.version_id = f.list_version_id
    left join versions as d on d.version_id = f.detail_version_id
),

periods as (
    select s.*, p.score_period, p.score_path, p.block_path, p.unit, p.definition_status,
           p.use_status
    from score_versions as s
    cross join (values
        ('halftime', 'score.halftime', '{score,halftime}', 'goals', 'provider_stated', 'standard'),
        ('regulation', 'score.fulltime', '{score,fulltime}', 'goals', 'provider_stated', 'standard'),
        ('after_extra_time_cumulative', 'goals', '{goals}', 'goals', 'provider_stated', 'standard'),
        ('extratime_raw', 'score.extratime', '{score,extratime}', 'goals', 'unknown', 'held_definition'),
        ('shootout', 'score.penalty', '{score,penalty}', 'shootout_penalties', 'provider_stated', 'standard')
    ) as p(score_period, score_path, block_path, unit, definition_status, use_status)
    where p.score_period <> 'after_extra_time_cumulative'
       or s.version_status_short in ('AET', 'PEN')
),

blocks as (
    select p.*,
        p.payload #> p.block_path::text[] as block,
        -- SQL null = the key (or its block) is absent; a JSON null is the jsonb value null
        p.list_payload #> (p.block_path::text[] || array['home']) as l_home_raw,
        p.list_payload #> (p.block_path::text[] || array['away']) as l_away_raw,
        p.detail_payload #> (p.block_path::text[] || array['home']) as d_home_raw,
        p.detail_payload #> (p.block_path::text[] || array['away']) as d_away_raw
    from periods as p
),

compared as (
    select b.*,
        case
            when b.list_payload is null then 'list_missing'
            when b.detail_payload is null then 'detail_missing'
            when (b.l_home_raw, b.l_away_raw) is not distinct from (b.d_home_raw, b.d_away_raw)
                then 'agree'
            when {{ plumber_json_typed('b.l_home_raw', 'integer') }} is not null
             and {{ plumber_json_typed('b.l_away_raw', 'integer') }} is not null
             and ({{ plumber_json_typed('b.l_home_raw', 'integer') }}, {{ plumber_json_typed('b.l_away_raw', 'integer') }})
                 = ({{ plumber_json_typed('b.d_home_raw', 'integer') }}, {{ plumber_json_typed('b.d_away_raw', 'integer') }})
                then 'agree_equivalent_encoding'
            else 'disagree'
        end as score_comparison
    from blocks as b
)

select
    fixture_id,
    score_period,
    score_path,
    {{ plumber_get('block', 'home') }} as score_home_raw,
    {{ plumber_json_typed(plumber_get('block', 'home'), 'integer') }} as score_home,
    {{ plumber_json_state('block', 'home', 'integer') }} as score_home_state,
    {{ plumber_get('block', 'away') }} as score_away_raw,
    {{ plumber_json_typed(plumber_get('block', 'away'), 'integer') }} as score_away,
    {{ plumber_json_state('block', 'away', 'integer') }} as score_away_state,
    unit,
    definition_status,
    use_status,
    case
        when score_period in ('halftime', 'regulation', 'after_extra_time_cumulative') then 'applicable'
        when version_status_short = 'PEN' then 'applicable'
        when version_status_short = 'AET' and score_period = 'extratime_raw' then 'applicable'
        when version_status_short = 'AET' and score_period = 'shootout' then 'not_applicable_established'
        when version_status_short = 'FT' then 'not_applicable_established'
        else 'unknown_status'
    end as period_applicability,
    version_status_short,
    fixture_status_class,
    score_source,
    score_comparison,
    -- the list's side of this period, present flag and raw value per side, kept as evidence
    case when score_comparison in ('disagree', 'agree_equivalent_encoding') then
        jsonb_build_object('home_present', l_home_raw is not null, 'home', l_home_raw,
                           'away_present', l_away_raw is not null, 'away', l_away_raw)
    end as list_score_pair_raw,
    case when score_comparison = 'disagree' and recency_source = 'list' then 'newer_list_differs'
    end as period_hold_reason,
    score_hold_reason,
    (score_hold_reason is not null
     or (score_comparison = 'disagree' and recency_source = 'list')) as is_held,
    score_version_id as version_id,
    provider, source_record_type, source_scope_key, source_record_key, payload_hash,
    version_first_observed_at, record_last_checked_at,
    -- eligibility context (model 3 row of the fixture)
    context_row_key,
    context_input_set_hash,
    context_input_observation_fingerprint,
    context_contributor_count,
    context_unknown_required_contributor_count,
    context_oldest_contributor_last_checked_at
from compared
