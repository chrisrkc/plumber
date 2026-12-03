{{ plumber_model(requires_sources=['reference']) }}
-- Reference register competition_scopes (class S). Reviewed map of a Football-Data scope (division/season start, as in its source scope key) to an API-Football competition-season (R-MATCH-02/04 scope condition). Validity (positive competition id, scope key = division/season start, season start = season year, one active mapping per competition-season, reviewed) is applied in slv_football__competition_scopes.
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('competition_scopes', [
    ('fd_scope_key', 'fd_scope_key', 'text', true, none),
    ('fd_division', 'fd_division', 'text', true, none),
    ('fd_season_start', 'fd_season_start', 'integer', true, none),
    ('competition_id', 'competition_id', 'integer', true, none),
    ('season_year', 'season_year', 'integer', true, none),
    ('mapping_version', 'mapping_version', 'text', true, none),
    ('status', 'mapping_status', 'text', true, ['active', 'retired']),
    ('reviewer', 'reviewer', 'text', true, none),
    ('reviewed_at', 'reviewed_at', 'date_iso', true, none),
    ('evidence_ref', 'evidence_ref', 'text', false, none)
]) }}
