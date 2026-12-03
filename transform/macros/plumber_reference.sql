-- What: reference_register(register, columns): the source-conformed Silver rows of one private
--   reference register (ADR 0019): every current (not absent) row of the register in Bronze,
--   with its cells (raw, typed, state; enum validity), its exact parent tuple, and the
--   declaration it was observed under, compared with the active manifest:
--     active manifest     = the latest valid manifest snapshot (a refused or unreadable
--                           manifest leaves the previous one active)
--     active declaration  = that snapshot's declaration record for the register
--     observed declaration = the declaration recorded with the row's last successful check
--   register_state: active | removed_from_manifest | held_declaration_changed |
--   held_schema_incompatible | held_check_unknown | no_manifest. Only `active` rows may be used
--   as private mappings (is_active). A register removed from the manifest keeps its rows
--   current in Bronze (nothing proves them absent), but they are not active here. A changed
--   declaration (schema version, key, columns, completeness) holds the rows read under the old
--   one until a successful read under the new declaration; old rows are never relabelled.
--   Declaration and manifest versions are columns, so a manifest-only change is visible even
--   when every cell's payload version is unchanged.
-- Why: R-REF-01/02, R-MATCH-10, Codex review of the reference source (removed registers and
--   manifest-only changes). Register values never appear in public files: this macro only
--   names generic columns.
-- Component: dbt macro (Postgres SQL).
-- Used by: models/silver/reference/slv_reference__<register>.sql.
-- Uses: source('reference', ...), ref('slv_reference__record_checks'), plumber_values.sql.
-- `columns`: list of (csv column, silver column, typed target, required, allowed values or
-- none). Required columns must be declared in the active declaration.

{#- The WHEN branches of a register row's state (CASE ... END around them): the manifest is
    read, the register is declared in it, the row's last successful read used exactly that
    declaration, and the declaration has every required column. Shared by the current register
    models and the audit's reconstruction of a row's usability as of a past observation
    (macros/football_audit.sql), so both apply one contract. -#}
{% macro reference_register_state_cases(manifest_present, active_declaration, observed_declaration, required) -%}
            when not ({{ manifest_present }}) then 'no_manifest'
            when {{ active_declaration }} is null then 'removed_from_manifest'
            when {{ observed_declaration }} is null then 'held_check_unknown'
            when {{ observed_declaration }} <> {{ active_declaration }} then 'held_declaration_changed'
            {%- if required %}
            when not coalesce(({{ active_declaration }} -> 'columns') ?& array[{% for c in required %}'{{ c }}'{% if not loop.last %}, {% endif %}{% endfor %}], false)
                then 'held_schema_incompatible'
            {%- endif %}
            else 'active'
{%- endmacro %}


{#- `<col>_valid` of an enum column of a register row payload (null when the value is missing). -#}
{% macro reference_enum_valid(payload, csv_col, allowed) -%}
    (case when {{ plumber_json_typed(plumber_get(payload, csv_col), 'text') }} is null then null
          else {{ plumber_json_typed(plumber_get(payload, csv_col), 'text') }}
               in ({% for a in allowed %}'{{ a }}'{% if not loop.last %}, {% endif %}{% endfor %})
     end)
{%- endmacro %}


{% macro reference_register(register, columns) -%}
{%- set names = [] -%}
{%- set required = [] -%}
{%- for c in columns -%}
    {%- do names.append(c[0]) -%}
    {%- if c[3] %}{% do required.append(c[0]) %}{% endif -%}
{%- endfor -%}
with snapshots as (
    select snapshot_id, fetched_at, sha256, logical_key, valid, params, labels
    from {{ source('reference', 'snapshots') }}
),

active_manifest as (
    select snapshot_id, fetched_at, sha256
    from snapshots
    where valid and logical_key = 'manifest'
    order by fetched_at desc, snapshot_id desc
    limit 1
),

active_declaration as (
    select r.record_key as register_name, p.payload as declaration,
           v.version_id as declaration_version_id,
           v.observed_at as declaration_version_first_observed_at
    from {{ source('reference', 'records') }} as r
    join active_manifest as m on m.snapshot_id = r.snapshot_id
    join {{ source('reference', 'payloads') }} as p on p.payload_hash = r.payload_hash
    left join {{ source('reference', 'versions') }} as v
        on v.record_type = 'manifest' and v.scope_key = 'manifest'
        and v.record_key = r.record_key and v.is_current
    where r.record_type = 'manifest' and r.record_key = '{{ register }}'
),

rows as (
    {{ plumber_versions('reference', register) }}
),

observed as (
    select
        r.*,
        -- Recorded by the acquisition as canonical JSON; anything Postgres can't read as jsonb
        -- leaves the observed declaration unknown (row held), never a failed build.
        s.params ->> 'declaration' as observed_declaration_raw,
        case when pg_input_is_valid(s.params ->> 'declaration', 'jsonb')
             then (s.params ->> 'declaration')::jsonb end as observed_declaration,
        s.labels ->> 'schema_version' as observed_schema_version_raw,
        s.labels ->> 'manifest_sha256' as observed_manifest_sha256
    from rows as r
    left join snapshots as s on s.snapshot_id = r.record_last_check_snapshot_id
),

stated as (
    select
        o.*,
        d.declaration as active_declaration,
        d.declaration_version_id,
        d.declaration_version_first_observed_at,
        m.snapshot_id as active_manifest_snapshot_id,
        m.sha256 as active_manifest_sha256,
        m.fetched_at as active_manifest_checked_at,
        case
            {{ reference_register_state_cases('m.snapshot_id is not null', 'd.declaration', 'o.observed_declaration', required) }}
        end as register_state
    from observed as o
    left join active_manifest as m on true
    left join active_declaration as d on true
)

select
    source_record_key as register_row_key,
    version_id,
    '{{ register }}'::text as register_name,
    register_state,
    (register_state = 'active') as is_active,
    {%- for csv_col, col, target, req, allowed in columns %}
    {{ plumber_field('payload', csv_col, col, target) }},
    {%- if allowed %}
    {{ reference_enum_valid('payload', csv_col, allowed) }} as {{ col }}_valid,
    {%- endif %}
    {%- endfor %}
    case when jsonb_typeof(payload) = 'object'
        then nullif(payload - array[{% for n in names %}'{{ n }}'{% if not loop.last %}, {% endif %}{% endfor %}]::text[], '{}'::jsonb)
    end as extra_columns_raw,
    -- Schema versions are unbounded positive integers in the manifest (StrictInt >= 1): kept as
    -- exact numeric, so any accepted version is representable; the raw label and the whole
    -- declarations stay as they were recorded.
    observed_schema_version_raw,
    {{ plumber_json_typed('to_jsonb(observed_schema_version_raw)', 'numeric') }} as observed_schema_version,
    {{ plumber_json_typed("(active_declaration -> 'schema_version')", 'numeric') }} as active_schema_version,
    observed_declaration,
    active_declaration,
    (observed_declaration is distinct from active_declaration) as declaration_differs,
    observed_manifest_sha256,
    declaration_version_id,
    declaration_version_first_observed_at,
    active_manifest_snapshot_id,
    active_manifest_sha256,
    active_manifest_checked_at,
    provider, source_record_type, source_scope_key, source_record_key, version_seq,
    version_change, payload_hash, version_snapshot_id, version_first_observed_at,
    record_last_checked_at, record_last_check_snapshot_id, record_check_state
from stated
{%- endmacro %}
