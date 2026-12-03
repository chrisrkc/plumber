{{ plumber_model(requires_sources=['api_football']) }}
-- Model 9 (class S): one row per event observation of the current fixture detail,
-- events[event_ordinal]. Grain key: version_id + event_ordinal (R-EVENT-01): repeated
-- identical events stay separate rows; identical_representation_count flags them (R-EVENT-02),
-- nothing is deduplicated. Time is relative (elapsed, extra, ordinal; R-TIME-03): no wall-clock
-- instant is derived. Event team (raw role) and player identity are separate (R-ID-09);
-- anonymous actors stay unresolved. 'Substitution N' details are raw text, never ordinals
-- (R-EVENT-08). shootout_marker is the observed comment pattern, not a certified period.
with details as (
    {{ plumber_versions('api_football', 'fixture_detail') }}
),

events as (
    select d.*, e.value as event, e.ordinality - 1 as event_ordinal,
           {{ plumber_json_typed("(d.payload #> '{teams,home,id}')", 'integer') }} as fixture_home_team_id,
           {{ plumber_json_typed("(d.payload #> '{teams,away,id}')", 'integer') }} as fixture_away_team_id
    from details as d
    cross join lateral jsonb_array_elements({{ api_array("(d.payload -> 'events')") }})
        with ordinality as e(value, ordinality)
)

select
    version_id,
    event_ordinal,
    {{ plumber_key_id('source_record_key') }} as fixture_id,
    case when jsonb_typeof(event) = 'object' then 'shape_ok' else 'invalid' end as event_shape_state,
    {{ plumber_field("(event -> 'time')", 'elapsed', 'elapsed_minute', 'integer') }},
    {{ plumber_field("(event -> 'time')", 'extra', 'extra_minute', 'integer') }},
    {{ plumber_json_typed("(event #> '{team,id}')", 'integer') }} as event_team_id,
    {{ plumber_json_state("(event -> 'team')", 'id', 'integer') }} as event_team_id_state,
    case when {{ plumber_json_typed("(event #> '{team,id}')", 'integer') }} is null then 'unknown'
         when {{ plumber_json_typed("(event #> '{team,id}')", 'integer') }}
              in (fixture_home_team_id, fixture_away_team_id) then 'in_fixture'
         else 'not_in_fixture' end as event_team_in_fixture,
    {{ plumber_json_typed("(event #> '{team,name}')", 'text') }} as event_team_name,
    event #> '{player,id}' as event_player_id_raw,
    {{ plumber_ref("(event #> '{player,id}')") }} as event_player_ref,
    {{ plumber_ref_state("(event #> '{player,id}')") }} as event_player_identity_state,
    {{ plumber_json_typed("(event #> '{player,name}')", 'text') }} as event_player_name,
    event #> '{assist,id}' as event_assist_id_raw,
    {{ plumber_ref("(event #> '{assist,id}')") }} as event_assist_ref,
    {{ plumber_ref_state("(event #> '{assist,id}')") }} as event_assist_identity_state,
    {{ plumber_json_typed("(event #> '{assist,name}')", 'text') }} as event_assist_name,
    {{ plumber_json_typed("(event -> 'type')", 'text') }} as event_type,
    {{ plumber_json_typed("(event -> 'detail')", 'text') }} as event_detail_raw,
    {{ plumber_json_typed("(event -> 'comments')", 'text') }} as event_comments_raw,
    coalesce({{ plumber_json_typed("(event -> 'comments')", 'text') }} = 'Penalty Shootout', false)
        as shootout_marker,
    md5(event::text) as event_fingerprint,
    count(*) over (partition by version_id, md5(event::text)) as identical_representation_count,
    provider, source_record_type, source_scope_key, source_record_key, payload_hash,
    version_first_observed_at, record_last_checked_at, record_check_state
from events
