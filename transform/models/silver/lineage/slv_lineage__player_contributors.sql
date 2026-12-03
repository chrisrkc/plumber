{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Normalised contributors of the participation, measurement and event derived rows (R-LIN-04;
-- part of catalogue model 41 for the api_football + reference models): one row per derived row
-- x distinct contributor observation. Grain key: derived_model + row_key + contributor_seq.
-- A plain union of each model's `contributors` column (macros/plumber_lineage.sql schema), so
-- nothing is joined that could multiply rows and no absent source is read. The player
-- measurement rows' registry gates are an explicit parent relation: each measurement row's
-- edge to its registry field set is in slv_lineage__player_parents, the set's member rows in
-- slv_lineage__registry_parents and each member's contributors in
-- slv_lineage__registry_contributors (exact rows and versions; registry_rows_hash is only a
-- reproducible check value of that member list, never a substitute for it).
{%- set models = ['slv_football__player_participation', 'slv_football__player_roles',
                  'slv_football__team_measurements', 'slv_football__player_measurements',
                  'slv_football__player_team_seasons', 'slv_football__event_observations',
                  'slv_football__event_feeds', 'slv_football__team_event_counts',
                  'slv_football__player_event_counts', 'slv_football__card_candidates',
                  'slv_football__team_rollup_comparisons', 'slv_football__fixture_use_context',
                  'slv_football__team_shot_cohorts', 'slv_research__event_count_variants',
                  'slv_research__null_zero_variants'] %}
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
