{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Conformed competition scope map (class D): one row per Football-Data scope (division/season
-- start) observed in Football-Data or named by the competition_scopes register, with the API
-- competition-season it maps to. The mapping is explicit (a reviewed register row), never
-- inferred from team overlap, scores or configuration order. mapping_state:
--   mapped                  one valid active reviewed row, scope key = division/season start,
--                           season start = API season year, positive competition id, and no
--                           other valid row maps another FD scope to the same competition-season
--   no_mapping_row          the register has no row for this FD scope (links stay fd_only)
--   retired / invalid_value / inconsistent_scope_key / season_mismatch / unreviewed /
--   register_not_active / ambiguous_target / duplicate_rows   reviewable, never used
-- Evaluated with the same as-of chain as the crosswalk and the link history
-- (macros/plumber_football.sql) at the latest evaluation point (the current state).
-- Lineage: the register row and its declaration, the FD match scope check, the API fixture
-- list scope check of the mapped competition-season (and, without a row, the register's own
-- complete-read check that establishes there is none).
with {{ football_asof(all_points=false) }},

fd_scopes as (
    select source_scope_key as fd_scope_key, scope_last_complete_check_at,
           scope_last_complete_snapshot_id
    from {{ ref('slv_football_data__scope_checks') }}
    where source_record_type = 'match'
),

api_scopes as (
    select source_scope_key, scope_last_complete_check_at, scope_last_complete_snapshot_id
    from {{ ref('slv_api_football__scope_checks') }}
    where source_record_type = 'fixture'
),

keys as (
    select fd_scope_key from fd_scopes
    union
    select fd_scope_key from fa_scope_map
),

reg as (
    select * from {{ ref('slv_reference__competition_scopes') }}
),

ref_rc as (
    select * from {{ ref('slv_reference__record_checks') }}
),

ref_sc as (
    select * from {{ ref('slv_reference__scope_checks') }}
    where source_record_type = 'competition_scopes'
),

base as (
    select
        k.fd_scope_key,
        coalesce(m.mapping_state, 'no_mapping_row') as mapping_state,
        m.row_validity,
        m.register_row_count,
        m.version_id as register_version_id,
        m.declaration_version_id as register_declaration_version_id,
        r.competition_id as register_competition_id,
        r.season_year as register_season_year,
        r.fd_division, r.fd_season_start, r.mapping_version, r.mapping_status,
        r.reviewer, r.reviewed_at, r.evidence_ref, r.register_state,
        case when m.mapping_state = 'mapped' then m.competition_id end as competition_id,
        case when m.mapping_state = 'mapped' then m.season_year end as season_year,
        (fs.fd_scope_key is not null) as fd_scope_observed,
        p.eval_at as evaluated_at
    from keys as k
    cross join fa_eval_times as p
    left join fa_scope_map as m on m.fd_scope_key = k.fd_scope_key
    left join fd_scopes as fs on fs.fd_scope_key = k.fd_scope_key
    left join reg as r on r.version_id = m.version_id
),

with_api as (
    select b.*,
        'league=' || b.competition_id || '/season=' || b.season_year as api_fixture_scope_key,
        (a.source_scope_key is not null) as api_scope_observed
    from base as b
    left join api_scopes as a
        on a.source_scope_key = 'league=' || b.competition_id || '/season=' || b.season_year
),

contributor_rows as (
    -- every register row for this FD scope (two or more: duplicate_rows, none used) and the
    -- declaration they were read under, each with its read as of the evaluation point
    select 'csm:' || w.fd_scope_key as row_key, 'scope_map_row' as role, 'reference' as provider,
           s.register_name as source_record_type, s.scope_key as source_scope_key,
           s.record_key as source_record_key, s.version_id, s.payload_hash,
           'record_last_successful_check' as check_basis, s.last_checked_at,
           s.last_check_snapshot_id
    from with_api as w
    join fa_scope_state as s on s.fd_scope_key = w.fd_scope_key and s.eval_at = w.evaluated_at
    union all
    select 'csm:' || w.fd_scope_key, 'scope_map_declaration', 'reference', rc.source_record_type,
           rc.source_scope_key, rc.source_record_key, rc.current_version_id, rc.current_payload_hash,
           'record_last_successful_check', rc.record_last_checked_at, rc.record_last_check_snapshot_id
    from with_api as w
    join ref_rc as rc
        on rc.source_record_type = 'manifest' and rc.source_record_key = 'competition_scopes'
        and rc.current_version_id is not null
    where w.register_row_count > 0
    union all
    -- no row: established by the register's last complete read
    select 'csm:' || w.fd_scope_key, 'scope_map_register_scope', 'reference', 'competition_scopes',
           'competition_scopes', null, null, null, 'scope_last_complete_check',
           sc.scope_last_complete_check_at, sc.scope_last_complete_snapshot_id
    from with_api as w
    left join ref_sc as sc on true
    where coalesce(w.register_row_count, 0) = 0
    union all
    select 'csm:' || w.fd_scope_key, 'fd_match_scope', 'football_data', 'match', w.fd_scope_key,
           null, null, null, 'scope_last_complete_check', fs.scope_last_complete_check_at,
           fs.scope_last_complete_snapshot_id
    from with_api as w
    join fd_scopes as fs on fs.fd_scope_key = w.fd_scope_key
    union all
    select 'csm:' || w.fd_scope_key, 'api_fixture_scope', 'api_football', 'fixture',
           w.api_fixture_scope_key, null, null, null, 'scope_last_complete_check',
           a.scope_last_complete_check_at, a.scope_last_complete_snapshot_id
    from with_api as w
    left join api_scopes as a on a.source_scope_key = w.api_fixture_scope_key
    where w.mapping_state = 'mapped'
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    w.fd_scope_key,
    'csm:' || w.fd_scope_key as row_key,
    'R-MATCH-04@1'::text as derivation_rule,
    w.mapping_state,
    w.row_validity,
    w.register_row_count,
    w.competition_id,
    w.season_year,
    w.register_competition_id,
    w.register_season_year,
    w.fd_division,
    w.fd_season_start,
    w.mapping_version,
    w.mapping_status,
    w.reviewer,
    w.reviewed_at,
    w.evidence_ref,
    w.register_state,
    w.register_version_id,
    w.register_declaration_version_id,
    w.fd_scope_observed,
    w.api_fixture_scope_key,
    w.api_scope_observed,
    w.evaluated_at,
    g.contributors,
    g.input_set_hash,
    g.input_observation_fingerprint,
    g.contributor_count,
    g.unknown_required_contributor_count,
    g.oldest_contributor_last_checked_at
from with_api as w
join lineage as g on g.row_key = 'csm:' || w.fd_scope_key
