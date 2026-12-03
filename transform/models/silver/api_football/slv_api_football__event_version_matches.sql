{{ plumber_model(requires_sources=['api_football']) }}
-- Cross-version event matching (class D; R-EVENT-13, dataset version_matching of the events):
-- one row per current event observation of a fixture whose detail record has an earlier
-- version with a payload. Grain key: row_key 'evm:<fixture_id>/<version_id>/<event_ordinal>'.
-- Silver always rebuilds events from the current detail version (model 9, version-scoped
-- ordinals); nothing is patched in place and this model changes no event, count or identity.
-- It records a FLAGGED HEURISTIC link to the immediately previous payload version of the same
-- detail record (prior_version_id; absence transitions skipped):
--   matched_by_fingerprint_heuristic  an event of the previous version with the same exact
--                                     representation (event_fingerprint = md5 of the event JSON,
--                                     as model 9) and the same occurrence rank of that
--                                     representation (k-th identical copy <-> k-th copy, by
--                                     ordinal), so repeated identical events never all match one
--                                     earlier event; prior_event_ordinal and ordinal_shift shown
--   unmatched                         no such event (a new, changed or reordered-and-edited
--                                     representation): not evidence that an event was added
-- heuristic_flag is always 'heuristic_link_flagged': a match is a representation coincidence,
-- never a certified event identity across versions.
-- Lineage: the current detail version (with its record check) and the previous version (with
-- the time it was first observed, check_basis version_first_observed).
with versions as (
    {{ plumber_versions('api_football', 'fixture_detail', current_only=false) }}
),

current_v as (
    select * from versions where is_current_version
),

prior_v as (
    select distinct on (v.source_scope_key, v.source_record_key)
           v.source_scope_key, v.source_record_key, v.version_id as prior_version_id,
           v.version_seq as prior_version_seq, v.payload_hash as prior_payload_hash,
           v.version_first_observed_at as prior_version_first_observed_at,
           v.version_snapshot_id as prior_version_snapshot_id, v.payload as prior_payload
    from versions as v
    join current_v as c on c.source_scope_key = v.source_scope_key and c.source_record_key = v.source_record_key
    where v.version_seq < c.version_seq and v.payload_hash is not null
    order by v.source_scope_key, v.source_record_key, v.version_seq desc
),

cur_events as (
    select e.*, row_number() over (partition by e.version_id, e.event_fingerprint order by e.event_ordinal) as occurrence
    from {{ ref('slv_api_football__events') }} as e
),

prior_events as (
    select p.source_scope_key, p.source_record_key, p.prior_version_id, x.ordinality - 1 as prior_event_ordinal,
           md5(x.value::text) as event_fingerprint,
           row_number() over (partition by p.prior_version_id, md5(x.value::text) order by x.ordinality) as occurrence
    from prior_v as p
    cross join lateral jsonb_array_elements({{ api_array("(p.prior_payload -> 'events')") }})
        with ordinality as x(value, ordinality)
),

rows_out as (
    select
        'evm:' || e.fixture_id || '/' || e.version_id || '/' || e.event_ordinal as row_key,
        'R-EVENT-13@1'::text as derivation_rule,
        e.fixture_id, e.version_id, e.event_ordinal, e.event_fingerprint, e.occurrence,
        p.prior_version_id, p.prior_version_seq, p.prior_version_first_observed_at,
        pe.prior_event_ordinal,
        case when pe.prior_event_ordinal is not null then 'matched_by_fingerprint_heuristic'
             else 'unmatched' end as match_state,
        case when pe.prior_event_ordinal is not null then e.event_ordinal - pe.prior_event_ordinal end
            as ordinal_shift,
        'exact_event_fingerprint_occurrence'::text as heuristic,
        'heuristic_link_flagged'::text as heuristic_flag,
        e.provider, e.source_record_type, e.source_scope_key, e.source_record_key, e.payload_hash,
        e.record_last_checked_at, p.prior_payload_hash, p.prior_version_snapshot_id
    from cur_events as e
    join prior_v as p on p.source_scope_key = e.source_scope_key and p.source_record_key = e.source_record_key
    left join prior_events as pe
        on pe.prior_version_id = p.prior_version_id and pe.event_fingerprint = e.event_fingerprint
        and pe.occurrence = e.occurrence
),

contributor_rows as (
    select o.row_key, 'api_detail' as role, o.provider, o.source_record_type, o.source_scope_key,
           o.source_record_key, o.version_id, o.payload_hash, 'record_last_successful_check' as check_basis,
           o.record_last_checked_at as last_checked_at, rc.record_last_check_snapshot_id as last_check_snapshot_id
    from rows_out as o
    left join {{ ref('slv_api_football__record_checks') }} as rc
        on rc.source_record_type = o.source_record_type and rc.source_scope_key = o.source_scope_key
        and rc.source_record_key = o.source_record_key
    union all
    select o.row_key, 'api_detail_prior_version', o.provider, o.source_record_type, o.source_scope_key,
           o.source_record_key, o.prior_version_id, o.prior_payload_hash, 'version_first_observed',
           o.prior_version_first_observed_at, o.prior_version_snapshot_id
    from rows_out as o
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.row_key, o.derivation_rule, o.fixture_id, o.version_id, o.event_ordinal, o.event_fingerprint,
       o.occurrence, o.prior_version_id, o.prior_version_seq, o.prior_event_ordinal, o.match_state,
       o.ordinal_shift, o.heuristic, o.heuristic_flag,
       o.provider, o.source_record_type, o.source_scope_key, o.source_record_key, o.payload_hash,
       g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
