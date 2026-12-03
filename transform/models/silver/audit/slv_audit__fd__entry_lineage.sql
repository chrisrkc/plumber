{{ plumber_model(requires_sources=['football_data']) }}
-- Model 43 (class A) of the football_data audit set: one row per entry x parent: the exact
-- Bronze source version (provider, record type, scope, record key, version, payload hash) of a
-- source-level record, or the derived row (model + row_key) whose contributors are in the
-- slv_lineage__* models (model 41), or the aggregate key of an aggregate record.
-- Grain key: entry_id + contributor_seq.
{{ plumber_audit_entry_lineage('fd') }}
