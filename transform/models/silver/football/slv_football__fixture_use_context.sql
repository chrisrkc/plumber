{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Fixture use context (class D; R-SCOPE-02/04/06): one row per current API fixture with the
-- per-use gates that every standard completed-performance use applies, computed once here and
-- reused by the conformed fixtures (model 29) and the participation, measurement, event and
-- rollup models, so no copy of the policy can diverge. Grain key: row_key 'fuc:<fixture_id>'.
--   status_eligibility     from the status class only (eligible_full_match,
--                          eligible_with_extra_time_context, excluded_scheduled / _awarded /
--                          _abandoned / _unseen_status)
--   source_hold_reason     explicit source holds of model 3: several current list records
--                          (api_identity_ambiguous), absence from the current list, list/detail
--                          team disagreement, a newer list status class than the detail
--   performance_use_state  the first of: an open or review-unknown status discrepancy
--                          (excluded_discrepancy), an excluded status, a source hold
--                          (held_source_<reason>), else the status eligibility. A raw FT label
--                          alone never authorises a use after known contradictory evidence.
--   performance_eligible   performance_use_state is eligible_full_match or
--                          eligible_with_extra_time_context
--   home_away_use          orientation restriction (restricted_orientation_suspect /
--                          restricted_review_unknown): constrains ORIENTED uses only (home/away
--                          sides); provider-qualified team totals keyed by team id are unaffected
--   disputed_attributes / review_unknown_attributes  reviewed open disputes per attribute
-- Discrepancy rows: a usable register row (active, valid flag and resolution) restricts only
-- its attribute while open; an unusable row keeps its attribute restricted as review_unknown.
-- Provider facts are never changed here.
-- Lineage: the fixture's API contributors (model 3), every discrepancy row of the fixture and
-- its declaration, or the discrepancy register's last complete read when there is none.
with fx as (
    select * from {{ ref('slv_api_football__fixtures') }}
),

disc as (
    select d.*,
        {{ football_discrepancy_usable('d.register_state', 'd.flag_valid', 'd.resolution_valid',
                                       'd.fixture_id', 'd.attribute') }} as is_usable
    from {{ ref('slv_reference__fixture_discrepancies') }} as d
),

disc_agg as (
    select d.fixture_id,
           count(*) as discrepancy_row_count,
           count(*) filter (where d.is_usable and d.resolution = 'open') as open_count,
           count(*) filter (where d.is_usable and d.resolution = 'resolved') as resolved_count,
           count(*) filter (where not d.is_usable) as unusable_count,
           bool_or(d.is_usable and d.resolution = 'open' and d.flag = 'orientation_suspect')
               as orientation_suspect_open,
           bool_or(not d.is_usable and d.flag = 'orientation_suspect') as orientation_review_unknown,
           array_agg(distinct d.attribute order by d.attribute)
               filter (where d.is_usable and d.resolution = 'open' and d.flag = 'attribute_disputed')
               as disputed_attributes,
           array_agg(distinct d.attribute order by d.attribute)
               filter (where not d.is_usable and d.attribute is not null) as review_unknown_attributes,
           array_agg(d.version_id order by d.version_id) as version_ids,
           array_agg(distinct d.declaration_version_id) filter (where d.declaration_version_id is not null)
               as declaration_version_ids
    from disc as d
    where d.fixture_id is not null
    group by d.fixture_id
),

base as (
    select
        f.fixture_id,
        'fuc:' || f.fixture_id as row_key,
        f.competition_id, f.season_year, f.home_team_id, f.away_team_id,
        f.status_short, f.status_class,
        case f.status_class
            when 'completed_regulation' then 'eligible_full_match'
            when 'completed_after_extra_time' then 'eligible_with_extra_time_context'
            when 'completed_after_shootout' then 'eligible_with_extra_time_context'
            when 'scheduled' then 'excluded_scheduled'
            when 'awarded' then 'excluded_awarded'
            when 'abandoned' then 'excluded_abandoned'
            else 'excluded_unseen_status'
        end as status_eligibility,
        case
            when f.multiple_list_records then 'api_identity_ambiguous'
            when f.list_record_state = 'absent_from_current_list' then 'absent_from_current_list'
            when f.teams_outcome = 'held_for_review' then 'teams_held_for_review'
            when f.score_hold_reason is not null then f.score_hold_reason
        end as source_hold_reason,
        coalesce(da.discrepancy_row_count, 0) as discrepancy_row_count,
        coalesce(da.open_count, 0) as open_discrepancy_count,
        coalesce(da.resolved_count, 0) as resolved_discrepancy_count,
        coalesce(da.unusable_count, 0) as unusable_discrepancy_count,
        coalesce(da.orientation_suspect_open, false) as orientation_suspect,
        coalesce(da.disputed_attributes, array[]::text[]) as disputed_attributes,
        coalesce(da.review_unknown_attributes, array[]::text[]) as review_unknown_attributes,
        case
            when coalesce(da.orientation_suspect_open, false) then 'restricted_orientation_suspect'
            when coalesce(da.orientation_review_unknown, false) then 'restricted_review_unknown'
            else 'usable'
        end as home_away_use,
        da.version_ids as discrepancy_row_version_ids,
        da.declaration_version_ids as discrepancy_declaration_version_ids,
        f.contributors as source_contributors
    from fx as f
    left join disc_agg as da on da.fixture_id = f.fixture_id
),

ctx as (
    select b.*,
        case
            when 'status' = any(b.disputed_attributes) or 'status' = any(b.review_unknown_attributes)
                then 'excluded_discrepancy'
            when b.status_eligibility like 'excluded_%' then b.status_eligibility
            when b.source_hold_reason is not null then 'held_source_' || b.source_hold_reason
            else b.status_eligibility
        end as performance_use_state
    from base as b
),

ref_rc as (
    select * from {{ ref('slv_reference__record_checks') }}
),

contributor_rows as (
    select e.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from ctx as e
    cross join lateral {{ plumber_contributors_of('e.source_contributors') }}
    union all
    select e.row_key, k.role, rc.provider, rc.source_record_type, rc.source_scope_key,
           rc.source_record_key, rc.current_version_id, rc.current_payload_hash,
           'record_last_successful_check', rc.record_last_checked_at, rc.record_last_check_snapshot_id
    from ctx as e
    cross join lateral (
        select 'discrepancy_row' as role, v from unnest(e.discrepancy_row_version_ids) as v
        union all
        select 'discrepancy_declaration', v from unnest(e.discrepancy_declaration_version_ids) as v
    ) as k(role, v)
    join ref_rc as rc on rc.current_version_id = k.v
    union all
    -- no discrepancy row: the negative rests on the register's last complete read, if it exists
    select e.row_key, 'discrepancy_register_scope', 'reference', sc.source_record_type,
           sc.source_scope_key, null, null, null, 'scope_last_complete_check',
           sc.scope_last_complete_check_at, sc.scope_last_complete_snapshot_id
    from ctx as e
    join {{ ref('slv_reference__scope_checks') }} as sc on sc.source_record_type = 'fixture_discrepancies'
    where e.discrepancy_row_version_ids is null
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    e.fixture_id, e.row_key, 'R-SCOPE-04@1+R-SCOPE-06@1'::text as derivation_rule,
    e.competition_id, e.season_year, e.home_team_id, e.away_team_id, e.status_short, e.status_class,
    e.status_eligibility, e.source_hold_reason, e.performance_use_state,
    e.performance_use_state in ('eligible_full_match', 'eligible_with_extra_time_context') as performance_eligible,
    e.home_away_use, e.orientation_suspect, e.disputed_attributes, e.review_unknown_attributes,
    e.discrepancy_row_count, e.open_discrepancy_count, e.resolved_discrepancy_count,
    e.unusable_discrepancy_count, e.discrepancy_row_version_ids, e.discrepancy_declaration_version_ids,
    g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
    g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from ctx as e
join lineage as g on g.row_key = e.row_key
