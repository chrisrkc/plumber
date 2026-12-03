{{ plumber_model(requires_sources=['reference']) }}
-- Reference register assessed_scopes (class S). Competition-seasons covered by a named assessment (F-REF-06); assessed_at must be an ISO instant with an offset.
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('assessed_scopes', [
    ('scope_set', 'scope_set', 'text', true, none),
    ('competition_id', 'competition_id', 'integer', true, none),
    ('season_year', 'season_year', 'integer', true, none),
    ('assessed_at', 'assessed_at', 'timestamptz_iso', false, none)
]) }}
