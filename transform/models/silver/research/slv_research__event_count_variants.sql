{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 40 (class D): event count research variants (R-EVENT-04, R-SEM-13). One row per
-- research-only counting rule (macros/plumber_events.sql status research_inactive: exact
-- duplicate elimination). Grain key: row_key 'ecv:<count_rule_id>'. The variant is a named,
-- INACTIVE research option: activation_status inactive_held, no count is computed or published
-- (value is always null) and the standard count tables never use it. Activating it needs an
-- explicit decision and a new rule version.
-- population_fixture_count: the fixtures whose team event counts the variant would apply to
-- (the population is declared even though nothing is computed, R-PART-09).
-- Lineage: none (a rule catalogue row, no value derived from a source observation).
select
    'ecv:' || r.count_rule_id as row_key,
    r.count_rule_id || '@1' as derivation_rule,
    r.count_rule_id, r.subject, r.measure, r.variant, r.period_scope,
    'inactive_held'::text as activation_status,
    null::bigint as value,
    false as applied,
    '[]'::jsonb as contributors,
    {{ plumber_sha256("''") }} as input_set_hash,
    0::bigint as contributor_count,
    (select count(distinct fixture_id) from {{ ref('slv_football__team_event_counts') }}) as population_fixture_count
from (select * from {{ football_count_rules_values(subjects=['team', 'player'], statuses=['research_inactive']) }}) as r
