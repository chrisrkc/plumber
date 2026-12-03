{{ plumber_model(requires_sources=['reference']) }}
-- Reference register team_aliases (class S). Reviewed FD team name to API team id aliases per FD scope (F-REF-01, R-MATCH-03).
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('team_aliases', [
    ('fd_scope_key', 'fd_scope_key', 'text', true, none),
    ('fd_team_name', 'fd_team_name', 'text', true, none),
    ('api_team_id', 'api_team_id', 'integer', true, none),
    ('alias_version', 'alias_version', 'text', false, none),
    ('status', 'alias_status', 'text', true, ['active', 'retired']),
    ('reviewer', 'reviewer', 'text', false, none),
    ('reviewed_at', 'reviewed_at', 'date_iso', false, none),
    ('evidence_ref', 'evidence_ref', 'text', false, none)
]) }}
