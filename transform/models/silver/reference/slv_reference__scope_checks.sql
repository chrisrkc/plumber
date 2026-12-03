{{ plumber_model(requires_sources=['reference']) }}
-- One row per reference record_type|scope_key: last complete check (valid snapshots covering the
-- scope), last valid check (partial included), failed attempts of the same logical key after
-- the last complete check (R-LIN-03, F-LIN-07/10, model 17). Separate from record checks.
{{ plumber_scope_checks('reference') }}
