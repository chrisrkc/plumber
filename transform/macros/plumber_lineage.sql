-- What: Derived-row (class D) lineage macros shared by the conformed Silver models:
--     plumber_contributor(...)        one contributor object (jsonb) in the stable schema
--     plumber_contributors_of(expr)   the contributor rows of a parent's `contributors` jsonb
--     plumber_lineage(rows, key)      per derived row: contributors (deduplicated, ordered),
--                                     input_set_hash, input_observation_fingerprint,
--                                     contributor_count, unknown_required_contributor_count,
--                                     oldest_contributor_last_checked_at
-- Contributor schema (every key always present, so a later lineage table is a plain union):
--   role, provider, source_record_type, source_scope_key, source_record_key, version_id,
--   payload_hash, check_basis, last_checked_at, last_check_snapshot_id.
--   A value version (provider or reference row, a register declaration) has its version_id and
--   payload_hash; an absence transition has a version_id and no payload hash; a scope
--   contributor (a complete scope check that a negative or uniqueness result depends on) has
--   neither, only its check. check_basis names the clock of last_checked_at.
-- Why: R-LIN-04 (docs/contracts/silver-cleaning.md): deterministic identity and exact
--   contributors, no fabricated payload hash; the value-version set (input_set_hash, version ids
--   only) is distinct from the full observation fingerprint (also the checks that decided the
--   result); a required contributor with an unknown check time makes the derived freshness
--   unknown (null) and is counted. Identical observations reached through several parents are
--   merged into one entry (roles joined with '+'), so joins never multiply rows; the same version
--   under different checks stays separate, never mixed into a check tuple that didn't exist.
-- Component: dbt macros (Postgres SQL).
-- Used by: models/silver/football/*.sql, models/silver/lineage/*.sql.
-- Uses: plumber_sha256 (macros/plumber_values.sql).

{% macro plumber_contributor(role, provider, record_type, scope_key, record_key, version_id,
                             payload_hash, check_basis, last_checked_at, last_check_snapshot_id) -%}
    jsonb_build_object(
        'role', ({{ role }})::text, 'provider', ({{ provider }})::text,
        'source_record_type', ({{ record_type }})::text,
        'source_scope_key', ({{ scope_key }})::text, 'source_record_key', ({{ record_key }})::text,
        'version_id', ({{ version_id }})::text, 'payload_hash', ({{ payload_hash }})::text,
        'check_basis', ({{ check_basis }})::text, 'last_checked_at', {{ last_checked_at }},
        'last_check_snapshot_id', ({{ last_check_snapshot_id }})::text)
{%- endmacro %}


{#- Rows (role ... last_check_snapshot_id) of a contributors jsonb array expression, as a
    lateral relation named `alias`. -#}
{% macro plumber_contributors_of(expr, alias='c') -%}
    jsonb_to_recordset(case when jsonb_typeof({{ expr }}) = 'array' then {{ expr }} else '[]'::jsonb end)
        as {{ alias }}(role text, provider text, source_record_type text, source_scope_key text,
             source_record_key text, version_id text, payload_hash text, check_basis text,
             last_checked_at timestamptz, last_check_snapshot_id text)
{%- endmacro %}


{#- Aggregate contributor rows (a relation or subquery with `key` and the contributor
    columns) into the lineage columns, one row per key.
    An observation is a contributor identity plus its check: (provider, record type, scope,
    record key, version, payload hash, check basis, check time, check snapshot). Identical
    observations reached through several parents are one entry (roles joined with '+'); the
    same version observed under different checks (e.g. a link's establishing check and its
    current one) stays as separate entries, each with its own exact check tuple.
    input_set_hash: the distinct value versions only. input_observation_fingerprint: every
    observation, each encoded as a JSON array (collision-safe for keys containing any
    delimiter), sorted; roles are labels and not part of it. -#}
{% macro plumber_lineage(rows, key='row_key') -%}
select
    {{ key }},
    jsonb_agg({{ plumber_contributor('role', 'provider', 'source_record_type', 'source_scope_key',
                                     'source_record_key', 'version_id', 'payload_hash',
                                     'check_basis', 'last_checked_at', 'last_check_snapshot_id') }}
              order by observation_text) as contributors,
    {{ plumber_sha256("coalesce(string_agg(distinct version_id, ',' order by version_id) filter (where version_id is not null), '')") }}
        as input_set_hash,
    {{ plumber_sha256("jsonb_agg(observation order by observation_text)::text") }}
        as input_observation_fingerprint,
    count(*) as contributor_count,
    count(*) filter (where last_checked_at is null) as unknown_required_contributor_count,
    case when count(*) filter (where last_checked_at is null) > 0 then null
         else min(last_checked_at) end as oldest_contributor_last_checked_at
from (
    select o.*, o.observation::text as observation_text
    from (
        select {{ key }}, provider, source_record_type, source_scope_key, source_record_key,
               version_id, payload_hash, check_basis, last_checked_at, last_check_snapshot_id,
               string_agg(distinct role, '+' order by role) as role,
               jsonb_build_array(provider, source_record_type, source_scope_key,
                                 source_record_key, version_id, payload_hash, check_basis,
                                 to_char(last_checked_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                                 last_check_snapshot_id) as observation
        from {{ rows }} as contributor_rows
        group by {{ key }}, provider, source_record_type, source_scope_key, source_record_key,
                 version_id, payload_hash, check_basis, last_checked_at, last_check_snapshot_id
    ) as o
) as observations
group by {{ key }}
{%- endmacro %}
