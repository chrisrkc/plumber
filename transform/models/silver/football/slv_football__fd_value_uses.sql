{{ plumber_model(requires_sources=['football_data', 'reference']) }}
-- Football-Data registered value uses (class D; standard use of models 13 and 14 under the
-- private field registry, R-REG-01@2, R-ODDS-01..09, R-SEM-09): one row per current FD match
-- version x registered team-statistic header (model 13) or odds price header present in the
-- file (model 14). Grain key: row_key 'fdv:<fd_scope_key>/<h16(fd_record_key)>/<version_id>/<source_header>'.
-- The source value, raw value and state are model 13/14's, unchanged. value_use is the gate of
-- the registry row bound to the header (macros/plumber_registry.sql): predicate (provider,
-- record type, fd_season_start of the FD scope, fd_header_present = the header is in the
-- version's file: a CSV row carries every header of its file, so absent_key means the header
-- is absent), allowed and usable states, use_status (standard / benchmark_restricted / ...).
-- An odds price is a decimal price; price_validity (<= 1 flagged, R-ODDS-07) and the
-- benchmark/Pinnacle flags stay as in model 14 and are separate from value_use. An Asian
-- handicap price also carries line_use, the gate of its phase's line header (AHh pre-closing,
-- AHCh closing; R-ODDS-03). Nothing is filled across providers (R-SEM-09).
-- Lineage: the FD match version with its successful check, and the bound registry row(s)
-- (price/measure row and, for Asian handicap prices, the line row) with their declaration.
with odds as (
    select * from {{ ref('slv_football_data__odds') }}
),

stats as (
    select * from {{ ref('slv_football_data__team_stats') }}
),

rf as (
    select * from {{ ref('slv_football__registry_fields') }}
    where provider = 'football_data' and binding_state = 'bound'
),

rf_one as (
    select distinct on (source_path) *
    from rf
    order by source_path, register_row_active desc, registry_id, version_id
),

vals as (
    select o.version_id, o.fd_scope_key, o.fd_record_key, o.source_header, 'price'::text as value_kind,
           o.price_raw as value_raw, o.price as value, o.price_state as value_state,
           o.price_validity, o.price_kind, o.market, o.selection, o.phase, o.bookmaker_family,
           o.excluded_from_default_benchmarks, o.benchmark_role,
           o.line_header, o.line, o.line_state,
           o.provider, o.source_record_type, o.source_scope_key, o.source_record_key, o.payload_hash,
           o.record_last_checked_at
    from odds as o
    union all
    select s.version_id, s.fd_scope_key, s.fd_record_key, s.source_header, 'measure',
           s.value_raw, s.value, s.value_state,
           null, null, null, null, null, null, null, null, null, null, null,
           s.provider, s.source_record_type, s.source_scope_key, s.source_record_key, s.payload_hash,
           s.record_last_checked_at
    from stats as s
),

rows_out as (
    select
        'fdv:' || v.fd_scope_key || '/' || left({{ plumber_sha256('v.fd_record_key') }}, 16) || '/' || v.version_id
            || '/' || v.source_header as row_key,
        'R-REG-01@2'::text as derivation_rule,
        v.*,
        case when v.fd_scope_key ~ '/[0-9]{4}$' then substring(v.fd_scope_key from '/([0-9]{4})$')::int end as fd_season_start,
        r.registry_id, r.version_id as registry_version_id, r.field_gate_state, r.use_status as registry_use_status,
        {{ football_registry_use('r', 'v.value_state',
             football_registry_scope_ok('r', "'football_data'", "'match'", 'null',
                 "(case when v.fd_scope_key ~ '/[0-9]{4}$' then substring(v.fd_scope_key from '/([0-9]{4})$')::int end)",
                 'null', "(v.value_state <> 'absent_key' and r.pred_fd_header = v.source_header)")) }} as value_use,
        rl.registry_id as line_registry_id, rl.version_id as line_registry_version_id,
        case when v.line_header is null then 'not_applicable'
             else {{ football_registry_use('rl', 'v.line_state',
                  football_registry_scope_ok('rl', "'football_data'", "'match'", 'null',
                      "(case when v.fd_scope_key ~ '/[0-9]{4}$' then substring(v.fd_scope_key from '/([0-9]{4})$')::int end)",
                      'null', "(v.line_state <> 'absent_key' and rl.pred_fd_header = v.line_header)")) }}
        end as line_use
    from vals as v
    left join rf_one as r on r.source_path = v.source_header
    left join rf_one as rl on rl.source_path = v.line_header
),

contributor_rows as (
    select o.row_key, 'fd_match' as role, o.provider, o.source_record_type, o.source_scope_key,
           o.source_record_key, o.version_id, o.payload_hash, 'record_last_successful_check' as check_basis,
           o.record_last_checked_at as last_checked_at, rc.record_last_check_snapshot_id as last_check_snapshot_id
    from rows_out as o
    left join {{ ref('slv_football_data__record_checks') }} as rc
        on rc.source_record_type = o.source_record_type and rc.source_scope_key = o.source_scope_key
        and rc.source_record_key = o.source_record_key
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join rf as r on r.version_id in (o.registry_version_id, o.line_registry_version_id)
    cross join lateral {{ plumber_contributors_of('r.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
