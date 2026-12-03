{{ plumber_model(requires_sources=['reference']) }}
-- Parent relations of the registry field sets (R-LIN-04; part of catalogue model 41, the
-- reference set): one row per field set x member registry field rule. Grain key:
-- derived_model + row_key + parent_seq. A derived row that applies every field gate of a model
-- names its set (registry_field_set_key; edge in slv_lineage__player_parents); the set's
-- members are listed here exactly (registry rule row and version), and each member's own
-- contributors (register row, declaration, checks) are in slv_lineage__registry_contributors.
-- An exact, compact closure: no opaque hash stands in for the members.
select
    'slv_football__registry_field_sets'::text as derived_model,
    s.set_key as row_key,
    row_number() over (partition by s.set_key order by s.member_row_key) as parent_seq,
    'set_member'::text as relation,
    'slv_football__registry_fields'::text as parent_model,
    s.member_row_key as parent_row_key,
    s.member_version_id as parent_version_id
from {{ ref('slv_football__registry_field_sets') }} as s
