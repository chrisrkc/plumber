{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 31 (class D): one row per fixture x official-result evidence row of the private
-- official_result_evidence register (every current row: unusable ones are kept and held,
-- never dropped and never applied). Result concepts stay separate (R-RESULT-01/06/08/09):
--   played      the API score of the match as played (slv_football__played_scores)
--   official    a verified authority decision: evidence_state verified needs an active
--               register row under its declaration, a known fixture, a recognised concept
--               (official_result: the competition's official result, e.g. an award;
--               score_at_interruption: the score an authority states at an interruption),
--               evidence_level authority_verified, both values typed (zero or positive), an
--               effective date and a reviewer; secondary_report -> candidate_unverified;
--               two verified rows of one fixture and concept with different values ->
--               held_conflicting_evidence; anything else held with its reason
--   source-reported  provider values (API, FD) stay in their own models
-- A verified official result never changes the played score, never makes an awarded or
-- abandoned match ordinary completed performance (performance_use_state is the conformed
-- fixture's), establishes no bookmaker settlement (settlement_state is always
-- unknown_no_settlement_source) and no earlier availability: the evidence is known to the
-- platform from its register row's first observation (observed_since), not from the decision's
-- effective_date (a retrospective reference observation, availability_basis).
-- Lineage: the evidence row and its declaration, the conformed fixture's contributors and the
-- played score's value version.
with ev as (
    select * from {{ ref('slv_reference__official_result_evidence') }}
),

cfx as (
    select * from {{ ref('slv_football__fixtures') }}
),

played as (
    -- the full-match played concept of the API: regulation, or the cumulative after-extra-time
    -- score for AET/PEN fixtures
    select s.fixture_id, s.score_period, s.score_home, s.score_away, s.score_home_state,
           s.score_away_state, s.version_id, s.provider, s.source_record_type,
           s.source_scope_key, s.source_record_key, s.payload_hash, s.record_last_checked_at
    from {{ ref('slv_api_football__fixture_scores') }} as s
    where (s.score_period = 'regulation' and s.version_status_short is distinct from 'AET'
           and s.version_status_short is distinct from 'PEN')
       or (s.score_period = 'after_extra_time_cumulative')
),

fdm as (
    select l.fixture_id, m.fd_ft_home_goals, m.fd_ft_away_goals, m.fd_ft_home_goals_state,
           m.fd_ft_away_goals_state
    from {{ ref('slv_football__fixture_links') }} as l
    join {{ ref('slv_football_data__matches') }} as m
        on m.fd_scope_key = l.fd_scope_key and m.fd_record_key = l.fd_record_key
    where l.link_kind = 'api_anchor' and l.link_state = 'linked'
),

checked as (
    select e.*,
        (c.fixture_id is not null) as fixture_known,
        case
            when e.register_state <> 'active' then 'held_register_not_active'
            when e.fixture_id is null or e.fixture_id <= 0 then 'held_invalid_value'
            when c.fixture_id is null then 'held_fixture_unknown'
            when e.concept is null or not coalesce(e.concept_valid, false) then 'held_concept_unrecognized'
            when e.evidence_level is null or not coalesce(e.evidence_level_valid, false) then 'held_invalid_value'
            when e.official_home_state not in ('zero', 'positive')
              or e.official_away_state not in ('zero', 'positive') then 'held_invalid_value'
            when e.reviewer is null then 'held_unreviewed'
            when e.evidence_level = 'secondary_report' then 'candidate_unverified'
            when e.effective_date is null then 'held_invalid_value'
            else 'verified'
        end as row_state
    from ev as e
    left join cfx as c on c.fixture_id = e.fixture_id
),

stated as (
    select c.*,
        case
            when c.row_state = 'verified'
             and (min(c.official_home) filter (where c.row_state = 'verified') over w
                      <> max(c.official_home) filter (where c.row_state = 'verified') over w
                  or min(c.official_away) filter (where c.row_state = 'verified') over w
                      <> max(c.official_away) filter (where c.row_state = 'verified') over w)
                then 'held_conflicting_evidence'
            else c.row_state
        end as evidence_state
    from checked as c
    window w as (partition by c.fixture_id, c.concept)
),

compared as (
    select s.*,
        'ofr:' || coalesce(s.fixture_id::text, 'unknown') || '/'
            || left({{ plumber_sha256('coalesce(s.evidence_id, s.register_row_key)') }}, 16) as row_key,
        case s.evidence_state when 'verified' then 'official_verified'
                              when 'candidate_unverified' then 'official_candidate_unverified'
                              else 'official_unknown' end as official_value_state,
        p.score_period as played_period,
        p.score_home as played_home,
        p.score_away as played_away,
        coalesce(p.score_home_state in ('zero', 'positive') and p.score_away_state in ('zero', 'positive'), false)
            as played_value_valid,
        case
            when s.evidence_state <> 'verified' then 'not_evaluated'
            when p.fixture_id is null or coalesce(p.score_home_state, 'missing') not in ('zero', 'positive')
              or coalesce(p.score_away_state, 'missing') not in ('zero', 'positive') then 'played_unknown'
            when (p.score_home, p.score_away) = (s.official_home, s.official_away) then 'concept_values_agree'
            else 'explained_concept_difference'
        end as played_relation,
        case
            when s.evidence_state <> 'verified' or s.concept <> 'official_result' then 'not_evaluated'
            when f.fixture_id is null then 'fd_not_available'
            when coalesce(f.fd_ft_home_goals_state, 'missing') not in ('zero', 'positive')
              or coalesce(f.fd_ft_away_goals_state, 'missing') not in ('zero', 'positive') then 'fd_not_available'
            when (f.fd_ft_home_goals, f.fd_ft_away_goals) = (s.official_home, s.official_away)
                then 'fd_official_aligned'
            else 'fd_differs_from_official'
        end as fd_relation,
        f.fd_ft_home_goals, f.fd_ft_away_goals,
        x.status_class, x.status_eligibility, x.performance_use_state,
        x.contributors as fixture_contributors,
        p.version_id as played_version_id, p.provider as played_provider,
        p.source_record_type as played_source_record_type, p.source_scope_key as played_source_scope_key,
        p.source_record_key as played_source_record_key, p.payload_hash as played_payload_hash,
        p.record_last_checked_at as played_record_last_checked_at
    from stated as s
    left join played as p on p.fixture_id = s.fixture_id
    left join fdm as f on f.fixture_id = s.fixture_id
    left join cfx as x on x.fixture_id = s.fixture_id
),

ref_rc as (
    select * from {{ ref('slv_reference__record_checks') }}
),

contributor_rows as (
    select c.row_key, 'official_evidence_row' as role, rc.provider, rc.source_record_type,
           rc.source_scope_key, rc.source_record_key, rc.current_version_id as version_id,
           rc.current_payload_hash as payload_hash, 'record_last_successful_check' as check_basis,
           rc.record_last_checked_at as last_checked_at, rc.record_last_check_snapshot_id as last_check_snapshot_id
    from compared as c join ref_rc as rc on rc.current_version_id = c.version_id
    union all
    select c.row_key, 'official_evidence_declaration', rc.provider, rc.source_record_type,
           rc.source_scope_key, rc.source_record_key, rc.current_version_id, rc.current_payload_hash,
           'record_last_successful_check', rc.record_last_checked_at, rc.record_last_check_snapshot_id
    from compared as c join ref_rc as rc on rc.current_version_id = c.declaration_version_id
    union all
    select c.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from compared as c
    cross join lateral {{ plumber_contributors_of('c.fixture_contributors', 'x') }}
    union all
    select c.row_key, 'played_score_value', c.played_provider, c.played_source_record_type,
           c.played_source_scope_key, c.played_source_record_key, c.played_version_id,
           c.played_payload_hash, 'record_last_successful_check', c.played_record_last_checked_at,
           rc.record_last_check_snapshot_id
    from compared as c
    left join {{ ref('slv_api_football__record_checks') }} as rc
        on rc.source_record_type = c.played_source_record_type
        and rc.source_scope_key = c.played_source_scope_key
        and rc.source_record_key = c.played_source_record_key
    where c.played_version_id is not null
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    c.fixture_id,
    c.evidence_id,
    c.row_key,
    'R-RESULT-08@1'::text as derivation_rule,
    c.concept,
    c.concept_valid,
    c.official_home,
    c.official_home_state,
    c.official_away,
    c.official_away_state,
    c.authority,
    c.evidence_level,
    c.effective_date,
    c.effective_date_state,
    c.case_ref,
    c.reviewer,
    c.register_state,
    c.fixture_known,
    c.evidence_state,
    c.official_value_state,
    c.played_period,
    c.played_home,
    c.played_away,
    c.played_value_valid,
    c.played_relation,
    c.fd_ft_home_goals,
    c.fd_ft_away_goals,
    c.fd_relation,
    c.status_class,
    c.status_eligibility,
    c.performance_use_state,
    'unknown_no_settlement_source'::text as settlement_state,
    'retrospective_reference_observation'::text as availability_basis,
    c.version_first_observed_at as observed_since,
    c.version_id as evidence_version_id,
    c.declaration_version_id as evidence_declaration_version_id,
    g.contributors,
    g.input_set_hash,
    g.input_observation_fingerprint,
    g.contributor_count,
    g.unknown_required_contributor_count,
    g.oldest_contributor_last_checked_at
from compared as c
join lineage as g on g.row_key = c.row_key
