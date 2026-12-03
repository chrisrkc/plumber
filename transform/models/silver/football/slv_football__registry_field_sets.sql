{{ plumber_model(requires_sources=['reference']) }}
-- Registry field sets (class D; explicit parent relation of the registry closure, R-LIN-04):
-- one row per (bound Silver model, registry field rule) membership. Grain key: set_key +
-- member_row_key. A derived row that applies every field gate of a model carries
-- registry_field_set_key = 'rfs:<bound model>' and registry_rows_hash = set_hash: the
-- members (slv_football__registry_fields rows, each with its own contributors: register row,
-- declaration, checks) are listed here exactly, so the closure is reproducible
-- (set_hash = sha256 of the comma-joined sorted distinct member version ids), never an
-- opaque hash. Held members are members too (their hold decides the gate).
with rf as (
    select row_key, version_id, bound_model, field_gate_state, registry_id
    from {{ ref('slv_football__registry_fields') }}
    where binding_state = 'bound'
),

hashes as (
    select bound_model,
           {{ plumber_sha256("coalesce(string_agg(distinct version_id, ',' order by version_id), '')") }} as set_hash,
           count(*) as member_count
    from rf
    group by bound_model
)

select
    'rfs:' || r.bound_model as set_key,
    r.row_key as member_row_key,
    r.version_id as member_version_id,
    r.registry_id,
    r.field_gate_state,
    r.bound_model,
    h.set_hash,
    h.member_count
from rf as r
join hashes as h on h.bound_model = r.bound_model
