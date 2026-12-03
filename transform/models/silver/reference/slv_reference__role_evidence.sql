{{ plumber_model(requires_sources=['reference']) }}
-- Reference register role_evidence (class S). Reviewed performed-role evidence, e.g. an emergency goalkeeper (F-REF-05, R-PART-11).
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('role_evidence', [
    ('fixture_id', 'fixture_id', 'bigint', true, none),
    ('team_id', 'team_id', 'integer', true, none),
    ('player_ref', 'player_ref', 'bigint', true, none),
    ('performed_role', 'performed_role', 'text', true, ['emergency_gk']),
    ('from_minute', 'from_minute', 'integer', false, none),
    ('evidence_ref', 'evidence_ref', 'text', false, none),
    ('reviewer', 'reviewer', 'text', false, none)
]) }}
