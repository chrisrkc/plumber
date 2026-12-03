{{ plumber_model(requires_sources=['api_football']) }}
-- Normalised contributors of the API-Football-only derived rows (R-LIN-04; part of catalogue
-- model 41, the api_football set): the cross-version event matches (R-EVENT-13). One row per derived row x distinct contributor
-- observation. Grain key: derived_model + row_key + contributor_seq. A plain union of each
-- model's `contributors` column; no absent source is read.
{%- set models = ['slv_api_football__event_version_matches'] %}
with derived as (
    {%- for m in models %}
    select '{{ m }}'::text as derived_model, row_key, contributors from {{ ref(m) }}
    {%- if not loop.last %}
    union all
    {%- endif %}
    {%- endfor %}
)

select d.derived_model, d.row_key,
       c.ordinality as contributor_seq,
       c.value ->> 'role' as role, c.value ->> 'provider' as provider,
       c.value ->> 'source_record_type' as source_record_type,
       c.value ->> 'source_scope_key' as source_scope_key,
       c.value ->> 'source_record_key' as source_record_key,
       c.value ->> 'version_id' as version_id, c.value ->> 'payload_hash' as payload_hash,
       c.value ->> 'check_basis' as check_basis,
       (c.value ->> 'last_checked_at')::timestamptz as last_checked_at,
       c.value ->> 'last_check_snapshot_id' as last_check_snapshot_id
from derived as d
cross join lateral jsonb_array_elements(
    case when jsonb_typeof(d.contributors) = 'array' then d.contributors else '[]'::jsonb end)
    with ordinality as c(value, ordinality)
