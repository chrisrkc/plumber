{{ plumber_model(requires_sources=['reference']) }}
-- Reference register feed_evidence (class S). Reviewed feed evidence, e.g. a verified usable empty events feed (F-REF-07, R-EVENT-14); empty by default.
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('feed_evidence', [
    ('fixture_id', 'fixture_id', 'bigint', true, none),
    ('feed', 'feed', 'text', true, none),
    ('state', 'evidence_state', 'text', true, ['usable_empty_verified']),
    ('evidence_ref', 'evidence_ref', 'text', false, none),
    ('reviewer', 'reviewer', 'text', false, none)
]) }}
