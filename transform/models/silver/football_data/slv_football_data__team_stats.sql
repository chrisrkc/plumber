{{ plumber_model(requires_sources=['football_data']) }}
-- Model 13 (class S): one row per current FD match x side x registered measure header (HS,
-- AS, HST, AST, HF, AF, HC, AC, HY, AY, HR, AR, HxG, AxG). Every registered header gets a row,
-- so a header missing from the file (state absent_key) is distinct from a blank cell (blank)
-- and from an observed zero (R-ODDS-09 / R-VAL-01). Values stay provider-qualified: no
-- cross-provider fill or averaging (R-RESULT-10, R-SEM-09).
with matches as (
    {{ plumber_versions('football_data', 'match') }}
),

registry as (
    select * from {{ plumber_registry_values(fd_team_stat_registry(),
        ['source_header', 'side', 'measure', 'typed_target', 'unit', 'value_kind', 'definition_status']) }}
)

select
    m.source_scope_key as fd_scope_key,
    m.source_record_key as fd_record_key,
    r.side,
    r.measure,
    m.version_id,
    r.source_header,
    m.payload -> r.source_header as value_raw,
    case r.typed_target
        when 'integer' then {{ plumber_json_typed('(m.payload -> r.source_header)', 'integer') }}::numeric
        else {{ plumber_json_typed('(m.payload -> r.source_header)', 'numeric') }}
    end as value,
    case r.typed_target
        when 'integer' then {{ plumber_value_state('(m.payload -> r.source_header)', 'integer') }}
        else {{ plumber_value_state('(m.payload -> r.source_header)', 'numeric') }}
    end as value_state,
    r.typed_target, r.unit, r.value_kind, r.definition_status,
    'standard'::text as use_status,
    m.provider, m.source_record_type, m.source_scope_key, m.source_record_key, m.payload_hash,
    m.version_first_observed_at, m.record_last_checked_at, m.record_check_state
from matches as m
cross join registry as r
