{{ plumber_model(requires_sources=['api_football']) }}
-- Model 4 (class S): every version of every API-Football fixture list record and fixture
-- detail record, absent and reappeared transitions included (R-LIN-02). Grain key:
-- version_id. An absent transition has no payload: payload_hash and every attribute are null
-- and payload_present is false. Feeds (events, lineups, statistics, players) are described
-- by their array shape and length, never assumed.
-- Research timing labels (R-TIME-04/05, macros/plumber_time.sql), per version, against the
-- fixture's current canonical kickoff (model 3 kickoff_utc, API UTC; kickoff_basis names it):
--   observed_vs_kickoff     observed_before_kickoff / observed_after_kickoff of the version's
--                           first observation; not_applicable for an absence transition or a
--                           fixture without a kickoff instant (never forced into after-match)
--   research_availability   verified_pre_decision (first observed strictly before the kickoff
--                           cutoff), retrospective_association (at or after it), unknown (no
--                           payload, no kickoff, no observation time). Backfilled history is
--                           never certified point-in-time; no lag is assumed.
with versions as (
    {{ plumber_versions('api_football', 'fixture', current_only=false, include_absent=true) }}
    union all
    {{ plumber_versions('api_football', 'fixture_detail', current_only=false, include_absent=true) }}
),

rows_out as (
select
    version_id,
    {{ plumber_key_id('source_record_key') }} as fixture_id,
    {{ plumber_key_shape('source_record_key') }} as record_key_shape,
    provider,
    source_record_type,
    source_scope_key,
    source_record_key,
    version_seq,
    version_change,
    payload_hash,
    (payload_hash is not null) as payload_present,
    version_snapshot_id,
    version_first_observed_at,
    version_valid_to,
    is_current_version,
    is_absent_transition,
    record_last_checked_at,
    record_check_state,
    {{ api_fixture_attrs('payload') }},
    {{ api_round_class(plumber_json_typed("(payload #> '{league,round}')", 'text')) }} as round_class,
    {{ api_round_number(plumber_json_typed("(payload #> '{league,round}')", 'text')) }} as round_number,
    {%- for feed in ['events', 'lineups', 'statistics', 'players'] %}
    case when source_record_type = 'fixture_detail' and payload is not null
        then {{ api_feed_state('payload', feed) }} end as {{ feed }}_feed_state,
    {{ api_array_length("(payload -> '" ~ feed ~ "')") }} as {{ feed }}_count,
    {%- endfor %}
    payload #> '{score,halftime}' as score_halftime_raw,
    payload #> '{score,fulltime}' as score_fulltime_raw,
    payload #> '{score,extratime}' as score_extratime_raw,
    payload #> '{score,penalty}' as score_penalty_raw
from versions
)

select
    o.*,
    f.kickoff_utc as kickoff_cutoff_utc,
    case when f.kickoff_utc is not null then 'api_kickoff_utc_current' end as kickoff_basis,
    {{ football_observed_vs_kickoff('o.version_first_observed_at', 'f.kickoff_utc', 'o.payload_present') }}
        as observed_vs_kickoff,
    {{ football_research_availability('o.version_first_observed_at', 'f.kickoff_utc', 'o.payload_present', 'true') }}
        as research_availability
from rows_out as o
left join {{ ref('slv_api_football__fixtures') }} as f on f.fixture_id = o.fixture_id
