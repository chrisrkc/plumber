{{ plumber_model(requires_sources=['api_football']) }}
-- One row per api_football source record: last and first successful check (valid snapshots whose
-- records include it, partial ones included) and its current version, absent included
-- (R-LIN-03, model 16). An unknown check time stays null (record_check_state = unknown).
{{ plumber_record_checks('api_football') }}
