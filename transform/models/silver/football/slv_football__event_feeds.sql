{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Event feed usability per API fixture (class D; FEED-USABLE, R-EVENT-14, proposed
-- conservative handling). Grain key: row_key 'feed:<fixture_id>/events'.
--   usable                 the current detail has a non-empty events array, the league's
--                          coverage claim for events is not false, the fixture is completed
--   usable_empty_verified  an empty array with an active reviewed feed evidence row
--                          (register feed_evidence, state usable_empty_verified)
--   unknown_<reason>       detail_missing, absent_key, null, invalid, empty_unverified,
--                          coverage_claim_false, status_not_completed
-- A usable feed with no matching event gives a recorded 0 in the count models (not proof that
-- no real-world event occurred); an unknown feed gives unknown counts, never 0.
-- Lineage: the fixture's API contributors (list and current detail), the league record of its
-- competition-season (coverage claim) and every feed evidence row of the fixture.
with fx as (
    select fixture_id, competition_id, season_year, status_short, status_class, contributors
    from {{ ref('slv_api_football__fixtures') }}
),

details as (
    {{ plumber_versions('api_football', 'fixture_detail') }}
),

coverage as (
    select competition_id, season_year, bool_or(coverage_events is false) as coverage_false
    from {{ ref('slv_api_football__leagues') }}
    group by 1, 2
),

evidence as (
    select fixture_id,
           count(*) filter (where is_active and evidence_state = 'usable_empty_verified'
                            and evidence_state_valid and reviewer is not null) as usable_rows,
           count(*) as evidence_rows
    from {{ ref('slv_reference__feed_evidence') }}
    where feed = 'events'
    group by 1
),

rows_out as (
    select
        'feed:' || f.fixture_id || '/events' as row_key,
        'R-EVENT-14@2'::text as derivation_rule,
        f.fixture_id, f.competition_id, f.season_year, f.status_short, f.status_class,
        {{ api_feed_state('d.payload', 'events') }} as events_shape,
        {{ api_array_length("(d.payload -> 'events')") }} as events_count,
        coalesce(cv.coverage_false, false) as coverage_claim_false,
        coalesce(e.usable_rows, 0) > 0 as reviewed_usable_empty,
        coalesce(e.evidence_rows, 0) as evidence_rows
    from fx as f
    left join details as d on {{ plumber_key_id('d.source_record_key') }} = f.fixture_id
    left join coverage as cv on cv.competition_id = f.competition_id and cv.season_year = f.season_year
    left join evidence as e on e.fixture_id = f.fixture_id
),

final as (
    select o.*,
        case
            when o.status_class not in ('completed_regulation', 'completed_after_extra_time', 'completed_after_shootout')
              or o.status_class is null then 'unknown_status_not_completed'
            when o.events_shape = 'non_empty' and o.coverage_claim_false then 'unknown_coverage_claim_false'
            when o.events_shape = 'non_empty' then 'usable'
            when o.events_shape = 'empty' and o.reviewed_usable_empty then 'usable_empty_verified'
            when o.events_shape = 'empty' then 'unknown_empty_unverified'
            else 'unknown_' || o.events_shape
        end as feed_state
    from rows_out as o
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from final as o
    join fx as f on f.fixture_id = o.fixture_id
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
    union all
    select o.row_key, 'league_coverage', l.provider, l.source_record_type, l.source_scope_key,
           l.source_record_key, l.version_id, l.payload_hash, 'record_last_successful_check',
           l.record_last_checked_at, rc.record_last_check_snapshot_id
    from final as o
    join {{ ref('slv_api_football__leagues') }} as l
        on l.competition_id = o.competition_id and l.season_year = o.season_year
    left join {{ ref('slv_api_football__record_checks') }} as rc
        on rc.source_record_type = l.source_record_type and rc.source_scope_key = l.source_scope_key
        and rc.source_record_key = l.source_record_key
    union all
    select o.row_key, 'feed_evidence_row', e.provider, e.source_record_type, e.source_scope_key,
           e.source_record_key, e.version_id, e.payload_hash, 'record_last_successful_check',
           e.record_last_checked_at, e.record_last_check_snapshot_id
    from final as o
    join {{ ref('slv_reference__feed_evidence') }} as e on e.fixture_id = o.fixture_id and e.feed = 'events'
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from final as o
join lineage as g on g.row_key = o.row_key
