{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 47 (class A) of the api_football + football_data + reference audit set: plumber.audit DatasetImpactRow per scope x
-- persisted resolution x rule selection (R-AUDIT-03): all_rules, the literal category filter
-- exclude_inferred_and_source_changes, one literal selection per category, and declared_rules
-- (the dataset's explicit rule list; rules without an entry or coverage in a scope are
-- rules_not_in_scope). The DISTINCT UNION of affected records, never a sum of per-rule counts;
-- overlap shown separately; no selection is an error-only or quality view. Grain key:
-- scope_id + rule_selection_id + resolution.
with pops as (
    select * from {{ ref('slv_audit__api_fd_ref__populations') }}
),

scope_entries as (
    {{ plumber_audit_scope_entries(ref('slv_audit__api_fd_ref__entries'), 'pops') }}
),

selections as (
    {{ plumber_audit_selections('api_fd_ref') }}
),

impact as (
    {{ plumber_audit_dataset_impact('pops', ref('slv_audit__api_fd_ref__coverage'), 'scope_entries', 'selections') }}
)

select i.scope_id, i.tenant, i.dataset, i.grain, i.as_of, i.segment,
       i.selection_id as rule_selection_id, i.resolution, i.rules, i.rules_not_in_scope,
       i.rules_with_partial_or_unknown_coverage, i.audit_entries, i.affected_records,
       i.rule_affected_total, i.records_with_multiple_rules, i.population_records, i.impact_pct,
       i.impact_status, i.source_last_checked, i.membership_checked,
       p.scope_kind, 'api_fd_ref'::text as audit_set, null::text as payload_hash,
       p.build_as_of, p.build_run_id, p.build_started_at
from impact as i
join pops as p on p.scope_id = i.scope_id
