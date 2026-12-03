{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 46 (class A) of the api_football + football_data + reference audit set: plumber.audit RuleImpactRow per scope x
-- rule x persisted resolution (macros/plumber_audit.sql plumber_audit_rule_impact; equal to
-- the library's rows over the same populations, coverage and logical entries, checked in the
-- smoke stack). Every covered rule has a row, also with no finding; rates are null with a
-- status for a zero or unknown denominator. Grain key: scope_id + rule_id + rule_version +
-- resolution.
with pops as (
    select * from {{ ref('slv_audit__api_fd_ref__populations') }}
),

scope_entries as (
    {{ plumber_audit_scope_entries(ref('slv_audit__api_fd_ref__entries'), 'pops') }}
),

impact as (
    {{ plumber_audit_rule_impact('pops', ref('slv_audit__api_fd_ref__coverage'), 'scope_entries') }}
)

select i.*, p.scope_kind, 'api_fd_ref'::text as audit_set, null::text as payload_hash,
       p.build_as_of, p.build_run_id, p.build_started_at
from impact as i
join pops as p on p.scope_id = i.scope_id
