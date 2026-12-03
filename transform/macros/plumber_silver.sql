-- What: Bronze-ledger macros shared by the source-conformed Silver models of every cached
--   source (ADR 0017 tables <source>_{fetches,snapshots,payloads,records,versions}):
--     plumber_record_checks(source)  one row per source record: last / first successful check
--                                    (valid snapshots whose records include it, partial
--                                    included) and its current version (absent included)
--     plumber_scope_checks(source)   one row per record_type|scope_key: last complete check
--                                    (valid snapshots whose covers include the scope), last
--                                    valid check (complete covers, including empty ones, and
--                                    partial memberships), and failed attempts of the same
--                                    logical key as the last complete check (attribution
--                                    limited to that key, stated in failure_attribution)
--     plumber_versions(source, record_type, current_only, include_absent)
--                                    version rows with their payload and S-class lineage
--                                    columns, joined to the source's record checks model
-- Why: R-LIN-01..03 (docs/contracts/silver-cleaning.md): every source-observation row carries
--   its exact parent tuple; record-level and scope-level freshness are separate clocks;
--   failed fetches and replays never advance freshness; an absent transition has no payload
--   (payload_hash null) and is kept in history but not in current models. A record whose
--   check time can't be established (e.g. its snapshot was later re-parsed invalid) has a
--   null check time: unknown, never filled from another clock.
-- Component: dbt macros (Postgres SQL).
-- Used by: models/silver/<source>/slv_<source>__record_checks / __scope_checks and every
--   model that reads versions.
-- Uses: source('<source>', ...) declarations in models/bronze/<source>/.

{% macro plumber_record_checks(source_name) -%}
with valid_snapshots as (
    select snapshot_id from {{ source(source_name, 'snapshots') }} where valid
),

checks as (
    select r.record_type, r.scope_key, r.record_key, r.snapshot_id, r.fetched_at,
           r.payload_hash, r.key_collision
    from {{ source(source_name, 'records') }} as r
    join valid_snapshots as s on s.snapshot_id = r.snapshot_id
),

agg as (
    select record_type, scope_key, record_key,
           max(fetched_at) as record_last_checked_at,
           min(fetched_at) as record_first_checked_at,
           count(*) as successful_check_count,
           coalesce(bool_or(key_collision), false) as key_collision_seen
    from checks
    group by 1, 2, 3
),

last_check as (
    select distinct on (record_type, scope_key, record_key)
           record_type, scope_key, record_key,
           snapshot_id as record_last_check_snapshot_id,
           payload_hash as record_last_check_payload_hash
    from checks
    order by record_type, scope_key, record_key, fetched_at desc, snapshot_id desc
),

current_versions as (
    select record_type, scope_key, record_key, version_id, version_seq, change, payload_hash,
           observed_at
    from {{ source(source_name, 'versions') }}
    where is_current
)

select
    '{{ source_name }}'::text as provider,
    coalesce(a.record_type, v.record_type) as source_record_type,
    coalesce(a.scope_key, v.scope_key) as source_scope_key,
    coalesce(a.record_key, v.record_key) as source_record_key,
    a.record_last_checked_at,
    l.record_last_check_snapshot_id,
    l.record_last_check_payload_hash,
    a.record_first_checked_at,
    coalesce(a.successful_check_count, 0) as successful_check_count,
    coalesce(a.key_collision_seen, false) as key_collision_seen,
    v.version_id as current_version_id,
    v.version_seq as current_version_seq,
    v.change as current_change,
    v.payload_hash as current_payload_hash,
    v.observed_at as current_version_first_observed_at,
    coalesce(v.change = 'absent', false) as is_absent,
    case when a.record_last_checked_at is null then 'unknown' else 'known' end
        as record_check_state
from agg as a
left join last_check as l
    on l.record_type = a.record_type and l.scope_key = a.scope_key
    and l.record_key = a.record_key
full outer join current_versions as v
    on v.record_type = a.record_type and v.scope_key = a.scope_key
    and v.record_key = a.record_key
{%- endmacro %}


{% macro plumber_scope_checks(source_name) -%}
with snapshots as (
    select snapshot_id, fetched_at, logical_key, covers
    from {{ source(source_name, 'snapshots') }}
    where valid
),

complete as (
    select s.snapshot_id, s.fetched_at, s.logical_key, c.value #>> '{}' as cover
    from snapshots as s
    cross join lateral jsonb_array_elements(
        case when jsonb_typeof(s.covers) = 'array' then s.covers else '[]'::jsonb end) as c
),

complete_agg as (
    select distinct on (cover)
           cover, snapshot_id as scope_last_complete_snapshot_id,
           fetched_at as scope_last_complete_check_at,
           logical_key as scope_last_complete_logical_key
    from complete
    order by cover, fetched_at desc, snapshot_id desc
),

complete_count as (
    select cover, count(*) as complete_check_count from complete group by 1
),

-- A valid check of a scope: a valid snapshot with member rows in it (partial views included)
-- or a valid snapshot covering it (complete, possibly with no rows: a header-only register is
-- an authoritative check of an empty scope).
valid_agg as (
    select cover, max(fetched_at) as scope_last_valid_check_at
    from (
        select r.record_type || '|' || r.scope_key as cover, r.fetched_at
        from {{ source(source_name, 'records') }} as r
        join snapshots as s on s.snapshot_id = r.snapshot_id
        union all
        select cover, fetched_at from complete
    ) as checks
    group by 1
),

scopes as (
    select cover from complete_agg
    union
    select cover from valid_agg
),

failures as (
    select logical_key, fetched_at
    from {{ source(source_name, 'fetches') }}
    where outcome not in ('ok', 'partial')
)

select
    '{{ source_name }}'::text as provider,
    split_part(sc.cover, '|', 1) as source_record_type,
    substr(sc.cover, strpos(sc.cover, '|') + 1) as source_scope_key,
    c.scope_last_complete_check_at,
    c.scope_last_complete_snapshot_id,
    c.scope_last_complete_logical_key,
    coalesce(n.complete_check_count, 0) as complete_check_count,
    va.scope_last_valid_check_at,
    -- Failed attempts can be attributed only through the logical key of the scope's last
    -- complete snapshot (a failed fetch has no parsed body, so no covered scope). They are
    -- therefore counts for that key only, not for every request that may have touched the
    -- scope (e.g. a later detail batch with another key); with no complete check the
    -- attribution is unknown and the counts are null, never zero.
    case when c.scope_last_complete_logical_key is null then 'unknown_no_complete_check'
         else 'same_logical_key_only' end as failure_attribution,
    (select max(f.fetched_at) from failures as f
     where f.logical_key = c.scope_last_complete_logical_key) as same_key_last_failed_check_at,
    case when c.scope_last_complete_logical_key is not null then
        (select count(*) from failures as f
         where f.logical_key = c.scope_last_complete_logical_key
           and f.fetched_at > c.scope_last_complete_check_at) end
        as same_key_failed_checks_since_complete,
    case when c.scope_last_complete_check_at is null then 'never_complete' else 'complete_seen' end
        as scope_check_state
from scopes as sc
left join complete_agg as c on c.cover = sc.cover
left join complete_count as n on n.cover = sc.cover
left join valid_agg as va on va.cover = sc.cover
{%- endmacro %}


{#- Version rows of one record type with payload and lineage columns. -#}
{% macro plumber_versions(source_name, record_type, current_only=true, include_absent=false) -%}
select
    v.version_id,
    '{{ source_name }}'::text as provider,
    v.record_type as source_record_type,
    v.scope_key as source_scope_key,
    v.record_key as source_record_key,
    v.version_seq,
    v.change as version_change,
    v.payload_hash,
    v.snapshot_id as version_snapshot_id,
    v.observed_at as version_first_observed_at,
    v.valid_to as version_valid_to,
    v.is_current as is_current_version,
    (v.change = 'absent') as is_absent_transition,
    rc.record_last_checked_at,
    rc.record_last_check_snapshot_id,
    rc.record_check_state,
    p.payload
from {{ source(source_name, 'versions') }} as v
left join {{ source(source_name, 'payloads') }} as p on p.payload_hash = v.payload_hash
left join {{ ref('slv_' ~ source_name ~ '__record_checks') }} as rc
    on rc.source_record_type = v.record_type and rc.source_scope_key = v.scope_key
    and rc.source_record_key = v.record_key
where v.record_type = '{{ record_type }}'
{%- if current_only %} and v.is_current{% endif %}
{%- if not include_absent %} and v.change <> 'absent'{% endif %}
{%- endmacro %}


{#- `<n>` from a key part '<name>=<n>' of a scope key such as 'league=<id>/season=<year>', as
    bigint, else null. -#}
{% macro plumber_scope_part(scope_key, name) -%}
    (case when substring({{ scope_key }} from '(?:^|/){{ name }}=([0-9]{1,18})(?:/|$)') is not null
        then substring({{ scope_key }} from '(?:^|/){{ name }}=([0-9]{1,18})(?:/|$)')::bigint end)
{%- endmacro %}


{#- A record key that is a plain provider id ('123'), as bigint; null for positional
    ('pos:3') or collision-suffixed ('123#2') keys, which stay held. -#}
{% macro plumber_key_id(record_key) -%}
    (case when {{ record_key }} ~ '^[0-9]{1,18}$' then ({{ record_key }})::bigint end)
{%- endmacro %}

{% macro plumber_key_shape(record_key) -%}
    (case when {{ record_key }} ~ '^[0-9]{1,18}$' then 'provider_id'
          when {{ record_key }} like 'pos:%' then 'positional'
          when {{ record_key }} ~ '#[0-9]+$' then 'collision_suffix'
          else 'other' end)
{%- endmacro %}
