{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 44 (class A) of the api_football + football_data + reference audit set: one row per audit scope (tenant, dataset,
-- grain, as_of = build_as_of, segment): the whole dataset, each drill-down segment
-- (competition-season, FD scope, record type), each field segment of field-level rules, and
-- the reconstructed-history scope of datasets with derivable history. population_records is
-- the count of explicit members (slv_audit__api_fd_ref__population_members); source_last_checked is
-- the oldest last successful check of the members' required contributors and null when any is
-- unknown (unknown_freshness_records counts them), never a build, replay or query time.
-- resolutions: the persisted resolution of the scope (current scopes: open; history: resolved).
-- Grain key: scope_id. No payload hash (R-LIN-05).
{{ plumber_audit_populations('api_fd_ref') }}
