{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
{{ config(materialized='view') }}
-- Audit assessments of the api_football + football_data + reference audit set (a view; docs/contracts/audit.md, ADR 0022):
-- one row per declared rule x record of its dataset (x field or outcome facet), with explicit
-- eligible / evaluated / not-evaluable membership, the outcome and the finding flag. This is
-- the membership behind the coverage counts (model 45) and the entries (model 42); it is a
-- view so the per-record x rule relation is never stored twice. Catalogue:
-- macros/football_audit.sql; engine: macros/plumber_audit.sql.
{{ plumber_audit_assessments('api_fd_ref') }}
