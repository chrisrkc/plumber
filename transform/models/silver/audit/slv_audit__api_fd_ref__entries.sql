{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 42 (class A) of the api_football + football_data + reference audit set: one row per affected record x rule x
-- resolution (open: current evaluation; resolved: reconstructed from versioned inputs). Record
-- ids are grain-correct (version-scoped observation ids, stable entity ids, collision-safe
-- fingerprints of exact identity tuples); facet_details lists the logical entries (one per
-- field or outcome: several entries, one affected record). Rule, version, category, outcome,
-- handling, condition_since (+ basis: never a query time) and build provenance; no raw provider
-- value or payload. Grain key: entry_id.
{{ plumber_audit_entries('api_fd_ref') }}
