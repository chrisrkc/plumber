{{ plumber_model(requires_sources=['football_data']) }}
-- One row per football_data source record: last and first successful check (valid snapshots whose
-- records include it, partial ones included) and its current version, absent included
-- (R-LIN-03, model 16). An unknown check time stays null (record_check_state = unknown).
{{ plumber_record_checks('football_data') }}
