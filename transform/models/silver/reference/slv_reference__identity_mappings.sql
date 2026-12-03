{{ plumber_model(requires_sources=['reference']) }}
-- Reference register identity_mappings (class S). Player identity mapping candidates and reviews; only verified mappings may later change person attribution (F-REF-04, R-ID-05).
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('identity_mappings', [
    ('candidate_id', 'candidate_id', 'text', true, none),
    ('source_player_id', 'source_player_id', 'bigint', true, none),
    ('target_player_id', 'target_player_id', 'bigint', true, none),
    ('scope', 'mapping_scope', 'text', false, none),
    ('state', 'mapping_state', 'text', true, ['candidate_unverified', 'verified', 'rejected']),
    ('evidence_ref', 'evidence_ref', 'text', false, none),
    ('counter_evidence_ref', 'counter_evidence_ref', 'text', false, none),
    ('reviewer', 'reviewer', 'text', false, none),
    ('reviewed_at', 'reviewed_at', 'date_iso', false, none)
]) }}
