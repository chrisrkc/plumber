{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Normalised contributors of the football derived rows (R-LIN-04; part of catalogue model 41,
-- the api_football + football_data + reference set):
-- one row per derived row x distinct contributor, for the merged API fixtures (model 3), the
-- score rows' eligibility context (model 5: its value version plus the context contributors of
-- its fixture), the competition scope map, the crosswalk, the current links, the link
-- history, the conformed fixtures, played scores, official results, the cross-provider team
-- statistic comparisons (R-RESULT-10) and the structural pair monitoring (R-SCOPE-05). Grain key:
-- derived_model + row_key + contributor_seq; an observation (provider, record, version or scope,
-- with its exact check) appears once per derived row (tested), roles merged; the same version
-- under two different checks is two observations.
-- Every derived model carries the same contributor schema in its `contributors` column
-- (macros/plumber_lineage.sql), so this is a plain union; nothing is joined that could
-- multiply rows.
with derived as (
    select 'slv_api_football__fixtures'::text as derived_model, row_key, contributors
    from {{ ref('slv_api_football__fixtures') }}
    union all
    select 'slv_football__competition_scopes', row_key, contributors
    from {{ ref('slv_football__competition_scopes') }}
    union all
    select 'slv_football__team_crosswalk', row_key, contributors
    from {{ ref('slv_football__team_crosswalk') }}
    union all
    select 'slv_football__fixture_links', row_key, contributors
    from {{ ref('slv_football__fixture_links') }}
    union all
    select 'slv_football__fixture_link_history', row_key, contributors
    from {{ ref('slv_football__fixture_link_history') }}
    union all
    select 'slv_football__fixtures', row_key, contributors
    from {{ ref('slv_football__fixtures') }}
    union all
    select 'slv_football__played_scores', row_key, contributors
    from {{ ref('slv_football__played_scores') }}
    union all
    select 'slv_football__official_results', row_key, contributors
    from {{ ref('slv_football__official_results') }}
    union all
    select 'slv_football__team_stat_comparisons', row_key, contributors
    from {{ ref('slv_football__team_stat_comparisons') }}
    union all
    select 'slv_football__structural_pairs', row_key, contributors
    from {{ ref('slv_football__structural_pairs') }}
),

score_rows as (
    -- model 5 is a source-version row (its parent tuple is its value origin); its use also
    -- depends on its fixture's model 3 context, listed here so the closure is explicit
    select 'slv_api_football__fixture_scores'::text as derived_model,
           'fs:' || s.fixture_id || '/' || s.score_period as row_key,
           c.role, c.provider, c.source_record_type, c.source_scope_key, c.source_record_key,
           c.version_id, c.payload_hash, c.check_basis, c.last_checked_at, c.last_check_snapshot_id
    from {{ ref('slv_api_football__fixture_scores') }} as s
    join {{ ref('slv_api_football__fixtures') }} as f on f.row_key = s.context_row_key
    cross join lateral {{ plumber_contributors_of('f.contributors') }}
),

score_values as (
    select 'slv_api_football__fixture_scores'::text as derived_model,
           'fs:' || s.fixture_id || '/' || s.score_period as row_key,
           'score_value' as role, s.provider, s.source_record_type, s.source_scope_key, s.source_record_key,
           s.version_id, s.payload_hash, 'record_last_successful_check' as check_basis,
           s.record_last_checked_at as last_checked_at,
           rc.record_last_check_snapshot_id as last_check_snapshot_id
    from {{ ref('slv_api_football__fixture_scores') }} as s
    left join {{ ref('slv_api_football__record_checks') }} as rc
        on rc.source_record_type = s.source_record_type and rc.source_scope_key = s.source_scope_key
        and rc.source_record_key = s.source_record_key
),

score_lineage as (
    -- the shared helper: identical observations merged, different checks of one version kept
    select 'slv_api_football__fixture_scores'::text as derived_model, l.row_key, l.contributors
    from ({{ plumber_lineage('(select row_key, role, provider, source_record_type, source_scope_key, source_record_key, version_id, payload_hash, check_basis, last_checked_at, last_check_snapshot_id from score_rows union all select row_key, role, provider, source_record_type, source_scope_key, source_record_key, version_id, payload_hash, check_basis, last_checked_at, last_check_snapshot_id from score_values)') }}) as l
)

select
    d.derived_model,
    d.row_key,
    c.contributor_seq,
    c.role,
    c.provider,
    c.source_record_type,
    c.source_scope_key,
    c.source_record_key,
    c.version_id,
    c.payload_hash,
    c.check_basis,
    c.last_checked_at,
    c.last_check_snapshot_id
from (select * from derived union all select * from score_lineage) as d
cross join lateral (
    select x.*, e.ordinality as contributor_seq
    from jsonb_array_elements(case when jsonb_typeof(d.contributors) = 'array' then d.contributors
                                   else '[]'::jsonb end) with ordinality as e(value, ordinality)
    cross join lateral jsonb_to_record(e.value) as x(
        role text, provider text, source_record_type text, source_scope_key text,
        source_record_key text, version_id text, payload_hash text, check_basis text,
        last_checked_at timestamptz, last_check_snapshot_id text)
) as c
