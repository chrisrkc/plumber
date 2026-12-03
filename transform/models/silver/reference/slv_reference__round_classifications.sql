{{ plumber_model(requires_sources=['reference']) }}
-- Reference register round_classifications (class S). Reviewed classification of one exact API round label within one competition-season (R-SCOPE-01): a label is never classified outside the competition-season it is reviewed for (a generic label such as a final is not inferred elsewhere). Applied in slv_football__fixtures.
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('round_classifications', [
    ('competition_id', 'competition_id', 'integer', true, none),
    ('season_year', 'season_year', 'integer', true, none),
    ('round_raw', 'round_raw', 'text', true, none),
    ('round_class', 'round_class', 'text', true, ['regular', 'non_regular']),
    ('classification_version', 'classification_version', 'text', true, none),
    ('status', 'classification_status', 'text', true, ['active', 'retired']),
    ('reviewer', 'reviewer', 'text', true, none),
    ('reviewed_at', 'reviewed_at', 'date_iso', true, none),
    ('evidence_ref', 'evidence_ref', 'text', false, none)
]) }}
