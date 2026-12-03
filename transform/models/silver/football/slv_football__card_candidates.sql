{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 37 (class D): card candidates, one row per resolved event actor x fixture x raw event
-- team with at least one card event in the current detail (R-EVENT-06/07/10). Grain key:
-- row_key 'cc:<fixture_id>/<event team or unknown>/<player_ref>'. Raw card types are never
-- changed; nothing asserts a dismissal reason or sequence:
--   second_yellow_candidate        two or more yellow events and a red event
--   red_after_one_yellow_ambiguous one yellow and a red (subtype not asserted)
--   red_only_observed / yellow_only / no_yellow_or_red
-- Counts are raw (identical representations and rescinded cards included); rescinded cards
-- are counted separately; actor_team_role (R-ID-09) is carried, never resolved.
-- Lineage: the classified events' fixture contributors (list and current detail).
with ev as (
    select * from {{ ref('slv_football__event_observations') }}
    where event_type = 'Card' and event_player_ref is not null
),

agg as (
    select fixture_id, event_team_id, event_player_ref as player_ref,
           count(*) filter (where event_class = 'yellow') as yellow_events,
           count(*) filter (where event_class = 'red') as red_events,
           count(*) filter (where rescinded_card) as rescinded_events,
           count(*) filter (where event_class = 'unrecognized_card_detail') as unrecognized_card_events,
           count(*) filter (where identical_representation_count > 1) as identical_representation_events,
           array_agg(distinct actor_team_role) as actor_team_roles,
           min(row_key) as first_event_row_key
    from ev
    group by 1, 2, 3
),

rows_out as (
    select
        'cc:' || a.fixture_id || '/' || coalesce(a.event_team_id::text, 'unknown') || '/' || a.player_ref as row_key,
        'R-EVENT-06@1+R-EVENT-07@1'::text as derivation_rule,
        a.fixture_id, a.event_team_id, a.player_ref, 'api_football'::text as player_ref_provider,
        a.yellow_events, a.red_events, a.rescinded_events, a.unrecognized_card_events,
        a.identical_representation_events, a.actor_team_roles,
        case
            when a.yellow_events >= 2 and a.red_events >= 1 then 'second_yellow_candidate'
            when a.yellow_events = 1 and a.red_events >= 1 then 'red_after_one_yellow_ambiguous'
            when a.red_events >= 1 then 'red_only_observed'
            when a.yellow_events >= 1 then 'yellow_only'
            else 'no_yellow_or_red'
        end as card_candidate_class,
        false as dismissal_sequence_asserted
    from agg as a
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join {{ ref('slv_football__event_observations') }} as e
        on e.fixture_id = o.fixture_id and e.event_type = 'Card' and e.event_player_ref = o.player_ref
        and e.event_team_id is not distinct from o.event_team_id
    cross join lateral {{ plumber_contributors_of('e.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
