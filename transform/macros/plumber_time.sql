-- What: Research timing labels of a source value version (R-TIME-04, R-TIME-05):
--     football_observed_vs_kickoff(observed_at, kickoff, present)
--         observed_before_kickoff | observed_after_kickoff | not_applicable
--     football_research_availability(observed_at, cutoff, present, cutoff_verifiable)
--         verified_pre_decision | retrospective_association | unknown
-- Why: docs/contracts/silver-cleaning.md (timing labels). A value is known to the platform from
--   its version's first observation (Bronze versions.observed_at), never from the time a
--   provider says it was published, a rebuild, a replay or a query. A version that carries no
--   payload (an absence transition) or has no kickoff instant is not forced into an
--   after-match flag (not_applicable). verified_pre_decision needs a defined decision cutoff
--   on a verified clock and a first observation strictly before it; the only cutoff defined in
--   Silver is the match kickoff, so a cutoff from an assumed clock (Football-Data's local time
--   under the labelled Europe/London assumption) never verifies anything (unknown), while an
--   observation at or after that assumed kickoff is retrospective (the conservative label:
--   it claims less availability, never more). A value unchanged across versions is labelled
--   per version: the label of a later version under-claims, never over-claims, availability.
--   assumed_lagged_availability is part of the agreed vocabulary but is never assigned here:
--   Silver makes no lag assumption.
-- Component: dbt macros (Postgres SQL).
-- Used by: models/silver/api_football/slv_api_football__fixture_versions.sql,
--   models/silver/football_data/slv_football_data__match_versions.sql.
-- Uses: nothing.

{% macro football_observed_vs_kickoff(observed_at, kickoff, present) -%}
    (case when not coalesce({{ present }}, false) or {{ kickoff }} is null or {{ observed_at }} is null
              then 'not_applicable'
          when {{ observed_at }} < {{ kickoff }} then 'observed_before_kickoff'
          else 'observed_after_kickoff' end)
{%- endmacro %}


{% macro football_research_availability(observed_at, cutoff, present, cutoff_verifiable) -%}
    (case when not coalesce({{ present }}, false) or {{ cutoff }} is null or {{ observed_at }} is null
              then 'unknown'
          when {{ observed_at }} >= {{ cutoff }} then 'retrospective_association'
          when {{ cutoff_verifiable }} then 'verified_pre_decision'
          else 'unknown' end)
{%- endmacro %}
