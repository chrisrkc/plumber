{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 45 (class A) of the api_football + football_data + reference audit set: one row per scope x rule: eligible,
-- evaluated and not-evaluable record counts from the explicit assessments (null = unknown,
-- never a silent 0; a declared rule with no record in its whole or history scope is a known
-- 0), the rule's population / eligible / evaluated / finding definitions, and
-- history_availability (reconstructed_from_versioned_inputs or not_derivable: no resolved
-- history is claimed where none is provable). Grain key: scope_id + rule_id + rule_version.
{{ plumber_audit_coverage('api_fd_ref') }}
