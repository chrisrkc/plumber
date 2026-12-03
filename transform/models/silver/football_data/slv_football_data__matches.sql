{{ plumber_model(requires_sources=['football_data']) }}
-- Model 11 (class S): the current version of every Football-Data match record still present
-- (absent records excluded; history in model 12). Grain key: fd_scope_key + fd_record_key
-- (division/season + HomeTeam|AwayTeam as the file keys it; positional and collision keys
-- are kept and flagged, never merged). Team names are FD's own text, matched to API teams only
-- by the later crosswalk (R-MATCH-02/03).
select *
from {{ ref('slv_football_data__match_versions') }}
where is_current_version and not is_absent_transition
