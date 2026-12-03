{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Parent relations of the player measurement rows (R-LIN-04; part of catalogue model 41, the
-- api_football + reference set): one row per measurement row x parent derived row. Grain key:
-- derived_model + row_key + parent_seq. Relations:
--   registry_field_set  the registry field set whose member gates the row applies
--                       (registry_field_set_key; members in slv_lineage__registry_parents,
--                       their contributors in slv_lineage__registry_contributors)
--   use_context         the fixture's shared per-use context row
--                       (slv_football__fixture_use_context; its contributors are also
--                       flattened into the measurement row's own contributors)
with pm as (
    select row_key, fixture_id, registry_field_set_key
    from {{ ref('slv_football__player_measurements') }}
),

edges as (
    select p.row_key, 'registry_field_set'::text as relation,
           'slv_football__registry_field_sets'::text as parent_model, p.registry_field_set_key as parent_row_key
    from pm as p
    where p.registry_field_set_key is not null
    union all
    select p.row_key, 'use_context', 'slv_football__fixture_use_context', u.row_key
    from pm as p
    join {{ ref('slv_football__fixture_use_context') }} as u on u.fixture_id = p.fixture_id
)

select 'slv_football__player_measurements'::text as derived_model, e.row_key,
       row_number() over (partition by e.row_key order by e.relation, e.parent_row_key) as parent_seq,
       e.relation, e.parent_model, e.parent_row_key, null::text as parent_version_id
from edges as e
