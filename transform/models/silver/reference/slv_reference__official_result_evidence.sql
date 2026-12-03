{{ plumber_model(requires_sources=['reference']) }}
-- Reference register official_result_evidence (class S). Official result evidence; only authority_verified evidence may make a result official later (F-REF-03, R-RESULT-08).
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('official_result_evidence', [
    ('evidence_id', 'evidence_id', 'text', true, none),
    ('fixture_id', 'fixture_id', 'bigint', true, none),
    ('concept', 'concept', 'text', true, ['official_result', 'score_at_interruption']),
    ('home', 'official_home', 'integer', false, none),
    ('away', 'official_away', 'integer', false, none),
    ('authority', 'authority', 'text', false, none),
    ('evidence_level', 'evidence_level', 'text', true, ['authority_verified', 'secondary_report']),
    ('effective_date', 'effective_date', 'date_iso', false, none),
    ('case_ref', 'case_ref', 'text', false, none),
    ('reviewer', 'reviewer', 'text', false, none)
]) }}
