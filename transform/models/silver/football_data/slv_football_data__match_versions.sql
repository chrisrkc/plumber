{{ plumber_model(requires_sources=['football_data']) }}
-- Model 12 (class S): every version of every Football-Data match record, absent and
-- reappeared transitions included (R-LIN-02). Grain key: version_id. An absent transition has
-- no payload (payload_hash and attributes null). The source clock (Date, Time) is kept as it
-- arrived; the London-assumed instant is a labelled candidate, never a replacement (R-TIME-02).
-- Research timing labels (R-TIME-04/05, macros/plumber_time.sql), per version, against the
-- FD clock under the labelled Europe/London assumption (kickoff_basis): observed_vs_kickoff;
-- research_availability is retrospective_association at or after the assumed kickoff and
-- otherwise unknown: an assumed clock never verifies a pre-decision observation.
with versions as (
    {{ plumber_versions('football_data', 'match', current_only=false, include_absent=true) }}
),

rows_out as (
select
    version_id,
    source_scope_key as fd_scope_key,
    source_record_key as fd_record_key,
    case when source_record_key like 'line:%' then 'positional'
         when source_record_key ~ '#[0-9]+$' then 'collision_suffix'
         else 'team_pair' end as record_key_shape,
    provider, source_record_type, source_scope_key, source_record_key,
    version_seq, version_change, payload_hash, (payload_hash is not null) as payload_present,
    version_snapshot_id, version_first_observed_at, version_valid_to, is_current_version,
    is_absent_transition, record_last_checked_at, record_check_state,
    {{ fd_match_columns('payload', 'source_scope_key') }}
from versions
)

select
    o.*,
    case when o.fd_kickoff_utc_assumed_london is not null then 'fd_clock_europe_london_assumed' end
        as kickoff_basis,
    {{ football_observed_vs_kickoff('o.version_first_observed_at', 'o.fd_kickoff_utc_assumed_london', 'o.payload_present') }}
        as observed_vs_kickoff,
    {{ football_research_availability('o.version_first_observed_at', 'o.fd_kickoff_utc_assumed_london', 'o.payload_present', 'false') }}
        as research_availability
from rows_out as o
