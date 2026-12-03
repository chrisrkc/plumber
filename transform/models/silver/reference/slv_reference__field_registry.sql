{{ plumber_model(requires_sources=['reference']) }}
-- Reference register field_registry (class S). The private field registry of the tenant (F-REF-08, docs/contracts/silver-cleaning.md); enums validated.
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('field_registry', [
    ('registry_id', 'registry_id', 'text', true, none),
    ('registry_version', 'registry_version', 'integer', true, none),
    ('provider', 'registry_provider', 'text', true, none),
    ('record_type', 'registry_record_type', 'text', false, none),
    ('source_path', 'source_path', 'text', true, none),
    ('alias_family', 'alias_family', 'text', false, none),
    ('silver_model', 'silver_model', 'text', false, none),
    ('silver_column', 'silver_column', 'text', false, none),
    ('typed_target', 'typed_target', 'text', true, ['integer', 'bigint', 'numeric', 'text', 'boolean', 'date', 'time', 'timestamptz', 'jsonb']),
    ('unit', 'unit', 'text', true, ['none', 'count', 'goals', 'shots', 'passes', 'saves', 'cards', 'minutes', 'percent', 'decimal_odds', 'goals_handicap', 'model_estimate_unverified_scale', 'rating_unverified_scale', 'calendar_date', 'local_clock_time', 'utc_instant', 'epoch_seconds', 'year', 'unknown']),
    ('value_kind', 'value_kind', 'text', true, ['key', 'attribute', 'descriptive', 'measure', 'model_estimate', 'price', 'line']),
    ('allowed_states', 'allowed_states', 'text', false, none),
    ('usable_states', 'usable_states', 'text', false, none),
    ('definition_status', 'definition_status', 'text', true, ['provider_stated', 'provider_model_estimate', 'inferred_from_reconciliation', 'uninterpreted', 'unknown', 'platform_defined', 'provider_claim']),
    ('use_status', 'use_status', 'text', true, ['standard', 'descriptive_only', 'key_only', 'held_definition', 'held_cohort', 'role_restricted', 'inferred', 'benchmark_restricted', 'raw_only']),
    ('scope_predicate', 'scope_predicate', 'text', false, none),
    ('relationship_rules', 'relationship_rules', 'text', false, none),
    ('evidence_ref', 'evidence_ref', 'text', false, none),
    ('inventory_ref', 'inventory_ref', 'text', false, none),
    ('note', 'note', 'text', false, none)
]) }}
