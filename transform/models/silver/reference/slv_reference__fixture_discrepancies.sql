{{ plumber_model(requires_sources=['reference']) }}
-- Reference register fixture_discrepancies (class S). Reviewed fixture attribute discrepancies (F-REF-02, R-SCOPE-06).
-- One row per current row of the register (grain key: version_id; register_row_key is
-- the row key). Only is_active rows may be used (macros/plumber_reference.sql: rows of
-- a register removed from the manifest, or read under an older declaration, are held).
-- Columns are the generic register schema; the values are private tenant data.
{{ reference_register('fixture_discrepancies', football_discrepancy_register_columns()) }}
