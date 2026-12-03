{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 29 (class D): the conformed match, one row per current API-Football fixture (the
-- anchor; every source fixture kept: future, non-regular, held and unlinked ones included).
-- API values only (model 3); Football-Data stays a provider-qualified comparison through the
-- link (FD date, clock, record); nothing is filled across providers.
-- Round category (R-SCOPE-01): regular from the standard 'Regular Season - <n>' label (rule of
--   model 3) unless a usable reviewed classification of that label in this competition-season
--   says otherwise (classification_conflict -> unknown); any other label only from a usable
--   reviewed classification row of the same competition-season and exact label
--   (round_classifications register: active under its declaration, status active, reviewed);
--   otherwise unknown (unrecognized_label, classification_not_usable, ...). A label is never
--   classified outside its competition-season. Default regular comparisons include only
--   regular (regular_comparison_state); non-regular fixtures are kept and can be included
--   deliberately.
-- Status (R-SCOPE-02/04): status_eligibility from the status class only; performance_use_state
--   adds explicit source holds (absence from the current list, newer list status class, team
--   disagreement, ambiguous API identity: several current list records) and a reviewed open
--   discrepancy of the status. Awarded and abandoned fixtures are never ordinary completed
--   performance; their facts stay. status_possibly_stale flags a scheduled fixture whose
--   kickoff passed before the latest API check but after the status' own last check (R-SCOPE-07).
-- Discrepancies (R-SCOPE-06): reviewed open register rows restrict only the affected use:
--   orientation_suspect -> home_away_use restricted (totals unaffected); attribute_disputed
--   -> that attribute listed in disputed_attributes. Register rows that cannot be used (held,
--   invalid) keep their attribute restricted as review_unknown. Raw teams are never patched
--   and matches are never reversed.
-- Status eligibility, source holds, performance_use_state, discrepancies and home_away_use
--   come from slv_football__fixture_use_context (the one shared per-use policy).
-- Lineage: the use context's contributors (model 3, discrepancy rows/declaration or the
--   register's complete read), the link's contributors, the classification row and
--   declaration (or the register's complete read when no row applies).
with fx as (
    select * from {{ ref('slv_api_football__fixtures') }}
),

lnk as (
    select * from {{ ref('slv_football__fixture_links') }}
    where link_kind = 'api_anchor'
),

rc as (
    select r.*,
        case
            when r.register_state <> 'active' then 'register_not_active'
            when r.classification_status = 'retired' then 'retired'
            when r.classification_status is distinct from 'active' then 'invalid_value'
            when r.competition_id is null or r.competition_id <= 0 or r.season_year is null
              or r.round_raw is null or r.round_class is null or not coalesce(r.round_class_valid, false)
              or r.classification_version is null then 'invalid_value'
            when r.reviewer is null or r.reviewed_at is null then 'unreviewed'
            else 'valid'
        end as row_validity
    from {{ ref('slv_reference__round_classifications') }} as r
),

rc_match as (
    select f.fixture_id,
           count(*) as row_count,
           count(*) filter (where r.row_validity = 'valid') as valid_count,
           min(r.round_class) filter (where r.row_validity = 'valid') as valid_class,
           max(r.round_class) filter (where r.row_validity = 'valid') as valid_class_max,
           min(r.version_id) filter (where r.row_validity = 'valid') as valid_version_id,
           min(r.classification_version) filter (where r.row_validity = 'valid') as valid_classification_version,
           array_agg(r.version_id order by r.version_id) as version_ids,
           array_agg(distinct r.declaration_version_id) filter (where r.declaration_version_id is not null)
               as declaration_version_ids
    from fx as f
    join rc as r
        on r.competition_id = f.competition_id and r.season_year = f.season_year
        and r.round_raw = f.round_raw
    group by f.fixture_id
),

uc as (
    select * from {{ ref('slv_football__fixture_use_context') }}
),

api_as_of as (
    select max(scope_last_valid_check_at) as api_last_check_at
    from {{ ref('slv_api_football__scope_checks') }}
),

base as (
    select
        f.fixture_id,
        'cfx:' || f.fixture_id as row_key,
        f.competition_id,
        f.season_year,
        f.round_raw,
        f.round_number,
        f.round_class as source_round_class,
        case
            when f.round_raw is null then 'unknown'
            when f.round_class = 'regular' and coalesce(m.valid_count, 0) = 0 then 'regular'
            when f.round_class = 'regular' and m.valid_count = 1 and m.valid_class = 'regular' then 'regular'
            when f.round_class = 'regular' then 'unknown'
            when m.valid_count = 1 then m.valid_class
            else 'unknown'
        end as round_category,
        case
            when f.round_raw is null then 'round_missing'
            when f.round_class = 'regular' and coalesce(m.valid_count, 0) = 0 then 'standard_label'
            when f.round_class = 'regular' and m.valid_count = 1 and m.valid_class = 'regular'
                then 'standard_label_reviewed'
            when f.round_class = 'regular' then 'classification_conflict'
            when m.valid_count = 1 then 'reviewed_classification'
            when m.valid_count > 1 then 'ambiguous_classification_rows'
            when m.row_count > 0 then 'classification_not_usable'
            else 'unrecognized_label'
        end as round_class_basis,
        case when m.valid_count = 1 then m.valid_version_id end as round_classification_version_id,
        case when m.valid_count = 1 then m.valid_classification_version end as round_classification_version,
        m.version_ids as round_classification_row_version_ids,
        m.declaration_version_ids as round_classification_declaration_version_ids,

        f.status_short,
        f.status_long,
        f.status_class,
        f.status_elapsed,
        f.status_held,
        f.status_outcome,
        uc.status_eligibility,
        uc.source_hold_reason,
        uc.performance_use_state,
        f.multiple_list_records,
        f.list_record_count,
        f.list_candidate_scope_keys,
        f.list_record_state,
        f.teams_outcome,
        f.score_hold_reason,

        f.home_team_id,
        f.away_team_id,
        f.home_team_name,
        f.away_team_name,
        f.kickoff_utc,
        f.kickoff_utc_state,
        f.kickoff_meaning,
        (f.kickoff_utc at time zone 'UTC')::date as kickoff_date_utc,
        f.kickoff_outcome,
        f.recency_source,
        case when f.recency_source = 'list' then f.list_record_last_checked_at
             else f.detail_record_last_checked_at end as status_last_checked_at,
        (f.status_class = 'scheduled' and f.kickoff_utc < aso.api_last_check_at
         and f.kickoff_utc > (case when f.recency_source = 'list' then f.list_record_last_checked_at
                                   else f.detail_record_last_checked_at end)) as status_possibly_stale,

        uc.discrepancy_row_count,
        uc.open_discrepancy_count,
        uc.resolved_discrepancy_count,
        uc.unusable_discrepancy_count,
        uc.orientation_suspect,
        uc.disputed_attributes,
        uc.review_unknown_attributes,
        uc.home_away_use,
        uc.contributors as context_contributors,

        l.link_id,
        coalesce(l.link_state, 'not_evaluated') as link_state,
        l.link_reason,
        l.revalidation_state,
        l.fd_scope_key,
        l.fd_record_key,
        l.fd_date,
        l.fd_local_time,
        l.fd_clock_assumption_state,
        l.fd_kickoff_utc_assumed_london,
        l.date_diagnostic,
        l.time_diagnostic,
        l.fd_vs_api_kickoff_diff_min,
        l.score_diagnostic,
        l.row_key as link_row_key,
        l.contributors as link_contributors,
        f.contributors as source_contributors
    from fx as f
    join uc on uc.fixture_id = f.fixture_id
    cross join api_as_of as aso
    left join rc_match as m on m.fixture_id = f.fixture_id
    left join lnk as l on l.fixture_id = f.fixture_id
),

eligibility as (
    select b.*,
        case b.round_category
            when 'regular' then 'included_regular'
            when 'non_regular' then 'excluded_non_regular'
            else 'held_round_unknown'
        end as regular_comparison_state
    from base as b
),

ref_rc as (
    select * from {{ ref('slv_reference__record_checks') }}
),

ref_sc as (
    select * from {{ ref('slv_reference__scope_checks') }}
    where source_record_type = 'round_classifications'
),

contributor_rows as (
    select e.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from eligibility as e
    cross join lateral {{ plumber_contributors_of('e.context_contributors') }}
    union all
    select e.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from eligibility as e
    cross join lateral {{ plumber_contributors_of('e.link_contributors') }}
    union all
    -- classification rows (every row for this fixture, used or not) and the declarations they
    -- were read under
    select e.row_key, k.role, rc.provider, rc.source_record_type, rc.source_scope_key,
           rc.source_record_key, rc.current_version_id, rc.current_payload_hash,
           'record_last_successful_check', rc.record_last_checked_at, rc.record_last_check_snapshot_id
    from eligibility as e
    cross join lateral (
        select 'round_classification_row' as role, v from unnest(e.round_classification_row_version_ids) as v
        union all
        select 'round_classification_declaration', v from unnest(e.round_classification_declaration_version_ids) as v

    ) as k(role, v)
    join ref_rc as rc on rc.current_version_id = k.v
    union all
    -- negative results (no classification row for the label, which also confirms a standard
    -- label is not reclassified; no discrepancy row) rest on the register's last complete
    -- read, when the register exists
    select e.row_key, 'round_classification_register_scope', 'reference', sc.source_record_type,
           sc.source_scope_key, null, null, null, 'scope_last_complete_check',
           sc.scope_last_complete_check_at, sc.scope_last_complete_snapshot_id
    from eligibility as e
    join ref_sc as sc on sc.source_record_type = 'round_classifications'
    where e.round_classification_row_version_ids is null and e.round_raw is not null
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    e.fixture_id,
    e.row_key,
    'R-SCOPE-04@1'::text as derivation_rule,
    e.competition_id, e.season_year, e.round_raw, e.round_number, e.source_round_class,
    e.round_category, e.round_class_basis, e.round_classification_version_id,
    e.round_classification_version, e.regular_comparison_state,
    e.status_short, e.status_long, e.status_class, e.status_elapsed, e.status_held,
    e.status_outcome, e.status_eligibility, e.performance_use_state, e.source_hold_reason,
    e.multiple_list_records, e.list_record_count, e.list_candidate_scope_keys,
    e.list_record_state, e.teams_outcome, e.score_hold_reason,
    e.home_team_id, e.away_team_id, e.home_team_name, e.away_team_name,
    e.kickoff_utc, e.kickoff_utc_state, e.kickoff_meaning, e.kickoff_date_utc,
    e.kickoff_outcome, e.recency_source, e.status_last_checked_at, e.status_possibly_stale,
    e.discrepancy_row_count, e.open_discrepancy_count, e.resolved_discrepancy_count,
    e.unusable_discrepancy_count, e.orientation_suspect, e.disputed_attributes,
    e.review_unknown_attributes, e.home_away_use,
    e.link_id, e.link_state, e.link_reason, e.revalidation_state, e.fd_scope_key,
    e.fd_record_key, e.fd_date, e.fd_local_time, e.fd_clock_assumption_state,
    e.fd_kickoff_utc_assumed_london, e.date_diagnostic, e.time_diagnostic,
    e.fd_vs_api_kickoff_diff_min, e.score_diagnostic,
    g.contributors,
    g.input_set_hash,
    g.input_observation_fingerprint,
    g.contributor_count,
    g.unknown_required_contributor_count,
    g.oldest_contributor_last_checked_at
from eligibility as e
join lineage as g on g.row_key = e.row_key
