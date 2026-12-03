{{ plumber_model(requires_sources=['football_data']) }}
-- Model 11b (class D, source-conformed): Football-Data internal consistency flags (R-RESULT-11): one row per current FD match
-- record (model 11). Grain key: row_key 'fdc:<fd_scope_key>/<h16(fd_record_key)>'. Flags only
-- (validity counterexamples), every value kept as observed:
--   target_exceeds_shots   home or away shots on target > shots (HST > HS, AST > AS)
--   ftr_inconsistent       the full-time result letter disagrees with FTHG/FTAG
--   ht_exceeds_ft          a half-time goal count exceeds the full-time one
-- Comparisons need both values typed (zero/positive); otherwise not_comparable. No threshold,
-- no correction.
-- Lineage: the FD match version with its successful check.
with m as (
    select * from {{ ref('slv_football_data__matches') }}
),

stats as (
    select fd_scope_key, fd_record_key,
           max(value) filter (where source_header = 'HS' and value_state in ('zero', 'positive')) as hs,
           max(value) filter (where source_header = 'AS' and value_state in ('zero', 'positive')) as as_,
           max(value) filter (where source_header = 'HST' and value_state in ('zero', 'positive')) as hst,
           max(value) filter (where source_header = 'AST' and value_state in ('zero', 'positive')) as ast
    from {{ ref('slv_football_data__team_stats') }}
    group by 1, 2
),

rows_out as (
    select
        'fdc:' || m.fd_scope_key || '/' || left({{ plumber_sha256('m.fd_record_key') }}, 16) as row_key,
        'R-RESULT-11@1'::text as derivation_rule,
        m.fd_scope_key, m.fd_record_key, m.version_id,
        case when (s.hs is null or s.hst is null) and (s.as_ is null or s.ast is null) then 'not_comparable'
             when s.hst > s.hs or s.ast > s.as_ then 'target_exceeds_shots'
             else 'ok' end as shots_check,
        case when m.fd_ft_home_goals is null or m.fd_ft_away_goals is null or m.fd_ft_result_raw is null
                 then 'not_comparable'
             when m.fd_ft_result_raw not in ('H', 'D', 'A') then 'ftr_unrecognized'
             when m.fd_ft_result_raw = case when m.fd_ft_home_goals > m.fd_ft_away_goals then 'H'
                                            when m.fd_ft_home_goals < m.fd_ft_away_goals then 'A' else 'D' end
                 then 'ok'
             else 'ftr_inconsistent' end as ftr_check,
        case when m.fd_ht_home_goals is null or m.fd_ht_away_goals is null
               or m.fd_ft_home_goals is null or m.fd_ft_away_goals is null then 'not_comparable'
             when m.fd_ht_home_goals > m.fd_ft_home_goals or m.fd_ht_away_goals > m.fd_ft_away_goals
                 then 'ht_exceeds_ft'
             else 'ok' end as ht_ft_check,
        m.provider, m.source_record_type, m.source_scope_key, m.source_record_key, m.payload_hash,
        m.record_last_checked_at
    from m
    left join stats as s on s.fd_scope_key = m.fd_scope_key and s.fd_record_key = m.fd_record_key
),

contributor_rows as (
    select o.row_key, 'fd_match' as role, o.provider, o.source_record_type, o.source_scope_key,
           o.source_record_key, o.version_id, o.payload_hash, 'record_last_successful_check' as check_basis,
           o.record_last_checked_at as last_checked_at, rc.record_last_check_snapshot_id as last_check_snapshot_id
    from rows_out as o
    left join {{ ref('slv_football_data__record_checks') }} as rc
        on rc.source_record_type = o.source_record_type and rc.source_scope_key = o.source_scope_key
        and rc.source_record_key = o.source_record_key
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.row_key, o.derivation_rule, o.fd_scope_key, o.fd_record_key, o.version_id,
       o.shots_check, o.ftr_check, o.ht_ft_check,
       g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
