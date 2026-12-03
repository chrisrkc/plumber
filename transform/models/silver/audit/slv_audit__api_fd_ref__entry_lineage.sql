{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 43 (class A) of the api_football + football_data + reference audit set: one row per entry x parent: the exact
-- Bronze source version (provider, record type, scope, record key, version, payload hash) of a
-- source-level record, or the derived row (model + row_key) whose contributors are in the
-- slv_lineage__* models (model 41), or the aggregate key of an aggregate record.
-- Grain key: entry_id + contributor_seq.
{{ plumber_audit_entry_lineage('api_fd_ref') }}
