{{ plumber_model(requires_sources=['api_football']) }}
{{ config(materialized='view') }}
-- Population members of the api_football audit set (a view): one row per record of each audit
-- dataset's population (record source + record id at the dataset's grain, version, drill-down
-- segment, freshness of its required contributors). The explicit membership behind model 44
-- (populations); every entry's record is a member (tested).
{{ plumber_audit_members('api') }}
