{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 32 (class D): player participation, one row per current API fixture x team x resolved
-- provider player reference (R-PART-01..10, R-ID-01..09). Grain key: row_key
-- 'ftp:<fixture_id>/<team_id or unknown>/<player_ref>'. Inputs are the current detail
-- version's observations only: lineup slots (start XI / bench), player statistics rows,
-- substitution events (player or assist reference, participation evidence only, R-PART-05)
-- and card events. Only positive provider ids (player_ref, provider api_football) form a
-- row; id 0 / negative / null / malformed observations are never merged or matched by name or
-- shirt number (they stay in the source models and are counted as unresolved in the
-- rollups). Evidence categories stay side by side (R-PART-01), no universal played flag:
--   started                in the start XI (XI wins over bench; both slots kept; one unit)
--   substitution_reference named in a substitution event of this team
--   positive_minutes       exactly one statistics row with minutes > 0
--   bench_listed_unconfirmed  bench only, no other appearance evidence
--   row_only               statistics row(s) without a lineup slot or substitution reference
--   card_only              card events only (R-PART-14: never an appearance)
--   conflict               XI and bench, two statistics rows, or the same id for both teams
-- appearance_state: confirmed_appearance (started / substitution_reference / positive minutes),
-- bench_only_unconfirmed, row_only_unconfirmed, card_only, held_membership_conflict (the same
-- id listed for both teams of the fixture: no appearance is credited to either). Minutes are
-- reported values (no cap, fill or rounding; R-PART-07), with context flags and the per90
-- gate (R-PART-08). Standard performance uses (counts_as_starter, per90_gate) also require
-- the team in the fixture, no membership conflict, a single statistics row (per90) and a
-- fixture eligible for ordinary performance in the shared use context
-- (slv_football__fixture_use_context: status, source holds, status disputes); the evidence and
-- appearance facts stay as observed.
-- Person identity (R-ID-05): person_ref differs from the provider reference only through a
-- mapping row of the register identity_mappings that is active, state verified, has positive
-- distinct ids, a reviewer, a review date and evidence, no counter-evidence, and a supported
-- scope that contains this fixture: 'competition=<id>/season=<year>' or 'fixture=<id>'
-- (anything else, blank included, is unsupported and held). Several valid in-scope rows with
-- different targets are a conflict (held); a valid row outside the scope does not apply
-- (mapping_outside_scope); candidates and rejected rows never merge. The provider reference
-- (player_ref) is always kept. Player-team-season facts are in model 34.
-- Lineage: the fixture's API contributors (model 3: list and current detail with their
-- checks) and every identity mapping register row considered.
with fx as (
    select fixture_id, competition_id, season_year, home_team_id, away_team_id, status_short,
           status_class, row_key as fixture_row_key, contributors as fixture_contributors
    from {{ ref('slv_api_football__fixtures') }}
),

slots as (
    select fixture_id, team_id, slot_player_ref as player_ref, section, lineup_team_ordinal,
           slot_ordinal, nominal_position, version_id
    from {{ ref('slv_api_football__lineup_slots') }}
    where slot_player_ref is not null
),

obs as (
    select fixture_id, team_id, player_ref, version_id, team_block_ordinal, player_ordinal,
           minutes, minutes_state, stats_position, substitute_flag_raw, substitute_flag_raw_state,
           stats_shape_state
    from {{ ref('slv_api_football__player_observations') }}
    where player_ref is not null
),

ev as (
    select fixture_id, event_team_id as team_id, event_type, event_detail_raw, event_player_ref,
           event_assist_ref, event_ordinal
    from {{ ref('slv_api_football__events') }}
),

subst as (
    select fixture_id, team_id, event_player_ref as player_ref, event_ordinal from ev
    where event_type = 'subst' and event_player_ref is not null
    union all
    select fixture_id, team_id, event_assist_ref, event_ordinal from ev
    where event_type = 'subst' and event_assist_ref is not null
),

cards as (
    select fixture_id, team_id, event_player_ref as player_ref, event_ordinal from ev
    where event_type = 'Card' and event_player_ref is not null
),

units as (
    select fixture_id, team_id, player_ref from slots
    union select fixture_id, team_id, player_ref from obs
    union select fixture_id, team_id, player_ref from subst
    union select fixture_id, team_id, player_ref from cards
),

slot_agg as (
    select fixture_id, team_id, player_ref,
           count(*) filter (where section = 'start_xi') as xi_slot_count,
           count(*) filter (where section = 'bench') as bench_slot_count,
           (array_agg(nominal_position order by case section when 'start_xi' then 0 else 1 end,
                      lineup_team_ordinal, slot_ordinal)
               filter (where nominal_position is not null))[1] as lineup_position
    from slots group by 1, 2, 3
),

obs_agg as (
    select fixture_id, team_id, player_ref,
           count(*) as stats_row_count,
           min(minutes) as minutes_min, max(minutes) as minutes_max,
           (array_agg(minutes_state order by team_block_ordinal, player_ordinal))[1] as first_minutes_state,
           (array_agg(stats_position order by team_block_ordinal, player_ordinal)
               filter (where stats_position is not null))[1] as stats_position,
           bool_or(substitute_flag_raw_state = 'true') as substitute_flag_true,
           bool_or(substitute_flag_raw_state = 'false') as substitute_flag_false
    from obs group by 1, 2, 3
),

subst_agg as (
    select fixture_id, team_id, player_ref, count(*) as substitution_reference_count
    from subst group by 1, 2, 3
),

card_agg as (
    select fixture_id, team_id, player_ref, count(*) as card_event_count
    from cards group by 1, 2, 3
),

membership as (
    select fixture_id, player_ref, count(distinct team_id) as team_membership_count,
           count(*) filter (where team_id is null) as unknown_team_units
    from units group by 1, 2
),

uc as (
    select fixture_id, performance_use_state, performance_eligible, contributors
    from {{ ref('slv_football__fixture_use_context') }}
),

map_rows as (
    select m.version_id, m.source_player_id, m.target_player_id, m.mapping_state,
        case when btrim(coalesce(m.mapping_scope, '')) ~ '^competition=[0-9]{1,9}/season=[0-9]{4}$'
             then substring(m.mapping_scope from '^competition=([0-9]{1,9})/')::integer end as scope_competition_id,
        case when btrim(coalesce(m.mapping_scope, '')) ~ '^competition=[0-9]{1,9}/season=[0-9]{4}$'
             then substring(m.mapping_scope from 'season=([0-9]{4})$')::integer end as scope_season_year,
        case when btrim(coalesce(m.mapping_scope, '')) ~ '^fixture=[0-9]{1,18}$'
             then substring(m.mapping_scope from '^fixture=([0-9]{1,18})$')::bigint end as scope_fixture_id,
        case
            when not m.is_active then 'not_active'
            when m.mapping_state_valid is not true then 'held_invalid_state'
            when m.mapping_state = 'rejected' then 'rejected'
            when m.mapping_state = 'candidate_unverified' then 'candidate_unverified'
            when m.source_player_id is null or m.target_player_id is null or m.source_player_id <= 0
              or m.target_player_id <= 0 or m.source_player_id = m.target_player_id then 'held_invalid_ids'
            when btrim(coalesce(m.mapping_scope, '')) = '' then 'held_scope_missing'
            when not (btrim(m.mapping_scope) ~ '^competition=[0-9]{1,9}/season=[0-9]{4}$'
                      or btrim(m.mapping_scope) ~ '^fixture=[0-9]{1,18}$') then 'held_scope_unsupported'
            when m.reviewer is null or m.reviewed_at is null or m.evidence_ref is null then 'held_unreviewed'
            when m.counter_evidence_ref is not null then 'held_counter_evidence'
            else 'valid_verified'
        end as row_validity
    from {{ ref('slv_reference__identity_mappings') }} as m
),

-- every mapping row of a unit's provider reference, with whether its scope contains the fixture
map_eval as (
    select u.fixture_id, u.player_ref, r.version_id, r.target_player_id, r.row_validity,
        (r.scope_fixture_id = u.fixture_id
         or (r.scope_competition_id = f.competition_id and r.scope_season_year = f.season_year)) as in_scope
    from (select distinct fixture_id, player_ref from units) as u
    join fx as f on f.fixture_id = u.fixture_id
    join map_rows as r on r.source_player_id = u.player_ref
),

map_agg as (
    select fixture_id, player_ref,
        count(distinct target_player_id) filter (where row_validity = 'valid_verified' and in_scope) as verified_target_count,
        min(target_player_id) filter (where row_validity = 'valid_verified' and in_scope) as target_player_id,
        min(version_id) filter (where row_validity = 'valid_verified' and in_scope) as applied_version_id,
        -- a held verified row that may concern this fixture (in scope, or scope not parseable)
        min(row_validity) filter (where row_validity like 'held_%' and coalesce(in_scope, true)) as held_reason,
        bool_or(row_validity = 'valid_verified' and not coalesce(in_scope, false)) as outside_scope,
        bool_or(row_validity = 'candidate_unverified') as has_candidate,
        bool_or(row_validity = 'rejected') as has_rejected
    from map_eval
    group by 1, 2
),

joined as (
    select
        u.fixture_id, u.team_id, u.player_ref,
        f.competition_id, f.season_year, f.status_short, f.status_class, f.fixture_row_key,
        case when u.team_id is null then 'unknown'
             when u.team_id in (f.home_team_id, f.away_team_id) then 'in_fixture'
             else 'not_in_fixture' end as team_in_fixture,
        coalesce(s.xi_slot_count, 0) as xi_slot_count,
        coalesce(s.bench_slot_count, 0) as bench_slot_count,
        coalesce(o.stats_row_count, 0) as stats_row_count,
        case when o.stats_row_count = 1 then o.minutes_min end as minutes,
        case when o.stats_row_count = 1 then o.first_minutes_state
             when o.stats_row_count > 1 then 'held_multiple_rows' end as minutes_state,
        coalesce(s.lineup_position, o.stats_position) as nominal_position,
        case when s.lineup_position is not null then 'lineup'
             when o.stats_position is not null then 'statistics' end as nominal_position_source,
        coalesce(sb.substitution_reference_count, 0) as substitution_reference_count,
        coalesce(c.card_event_count, 0) as card_event_count,
        m.team_membership_count,
        o.substitute_flag_true, o.substitute_flag_false,
        ma.verified_target_count, ma.target_player_id, ma.applied_version_id, ma.held_reason,
        ma.outside_scope, ma.has_candidate, ma.has_rejected,
        coalesce(uc.performance_eligible, false) as performance_eligible, uc.performance_use_state
    from units as u
    join fx as f on f.fixture_id = u.fixture_id
    left join slot_agg as s on s.fixture_id = u.fixture_id and s.team_id is not distinct from u.team_id and s.player_ref = u.player_ref
    left join obs_agg as o on o.fixture_id = u.fixture_id and o.team_id is not distinct from u.team_id and o.player_ref = u.player_ref
    left join subst_agg as sb on sb.fixture_id = u.fixture_id and sb.team_id is not distinct from u.team_id and sb.player_ref = u.player_ref
    left join card_agg as c on c.fixture_id = u.fixture_id and c.team_id is not distinct from u.team_id and c.player_ref = u.player_ref
    left join membership as m on m.fixture_id = u.fixture_id and m.player_ref = u.player_ref
    left join map_agg as ma on ma.fixture_id = u.fixture_id and ma.player_ref = u.player_ref
    left join uc on uc.fixture_id = u.fixture_id
),

classified as (
    select j.*,
        (j.xi_slot_count > 0) as started,
        (j.substitution_reference_count > 0) as substitution_reference,
        (j.minutes is not null and j.minutes > 0) as positive_minutes,
        (j.xi_slot_count > 0 and j.bench_slot_count > 0) as xi_bench_conflict,
        (j.team_membership_count > 1) as membership_conflict
    from joined as j
),

rows_out as (
select
    'ftp:' || c.fixture_id || '/' || coalesce(c.team_id::text, 'unknown') || '/' || c.player_ref as row_key,
    'R-PART-01@1'::text as derivation_rule,
    c.fixture_id,
    c.team_id,
    c.team_in_fixture,
    c.player_ref,
    'api_football'::text as player_ref_provider,
    case when c.verified_target_count = 1 and c.held_reason is null then c.target_player_id
         else c.player_ref end as person_ref,
    'api_football'::text as person_ref_provider,
    case when c.verified_target_count > 1 then 'held_conflicting_verified_mappings'
         when c.verified_target_count = 1 and c.held_reason is null then 'verified_mapping'
         -- a valid in-scope row next to a held row that may concern this fixture: not applied
         when c.verified_target_count = 1 then 'held_conflicting_mapping_rows'
         when c.held_reason is not null then c.held_reason
         when c.outside_scope then 'mapping_outside_scope'
         when c.has_candidate then 'candidate_unverified'
         when c.has_rejected then 'rejected_mapping'
         else 'no_mapping' end as identity_mapping_state,
    case when c.verified_target_count = 1 and c.held_reason is null then c.applied_version_id end
        as identity_mapping_version_id,
    c.competition_id,
    c.season_year,
    c.status_short,
    c.status_class,
    c.xi_slot_count,
    c.bench_slot_count,
    case when c.started then 'starter' when c.bench_slot_count > 0 then 'bench_listed'
         else 'role_unknown' end as lineup_role,
    c.xi_bench_conflict,
    c.stats_row_count,
    c.substitution_reference_count,
    c.card_event_count,
    c.team_membership_count,
    c.membership_conflict,
    array_remove(array[
        case when c.started then 'started' end,
        case when c.substitution_reference then 'substitution_reference' end,
        case when c.positive_minutes then 'positive_minutes' end,
        case when c.bench_slot_count > 0 and not c.started and not c.substitution_reference
              and not c.positive_minutes then 'bench_listed_unconfirmed' end,
        case when c.stats_row_count > 0 and c.xi_slot_count + c.bench_slot_count = 0
              and not c.substitution_reference and not c.positive_minutes then 'row_only' end,
        case when c.card_event_count > 0 and c.xi_slot_count + c.bench_slot_count = 0
              and c.stats_row_count = 0 and not c.substitution_reference then 'card_only' end,
        case when c.xi_bench_conflict or c.membership_conflict or c.stats_row_count > 1 then 'conflict' end
    ], null) as evidence_categories,
    case
        when c.membership_conflict then 'held_membership_conflict'
        when c.started or c.substitution_reference or c.positive_minutes then 'confirmed_appearance'
        when c.bench_slot_count > 0 then 'bench_only_unconfirmed'
        when c.stats_row_count > 0 then 'row_only_unconfirmed'
        when c.card_event_count > 0 then 'card_only'
        else 'no_evidence'
    end as appearance_state,
    c.performance_use_state as fixture_performance_use,
    -- one starter unit per person and team-fixture (XI wins over bench), never for a conflict,
    -- a team outside the fixture or a fixture not eligible for ordinary performance
    (c.started and not c.membership_conflict and c.team_in_fixture = 'in_fixture'
     and c.performance_eligible) as counts_as_starter,
    c.minutes,
    c.minutes_state,
    array_remove(array[
        case when c.minutes > 90 and c.status_class = 'completed_regulation' then 'minutes_gt_90_ft' end,
        case when c.minutes > 90 and c.status_class in ('completed_after_extra_time', 'completed_after_shootout')
             then 'minutes_gt_90_et' end,
        case when c.minutes = 0 and (c.started or c.substitution_reference) then 'minutes_zero_with_participation' end,
        case when c.minutes is null and c.stats_row_count <= 1 and (c.started or c.substitution_reference)
             then 'minutes_null_with_participation' end,
        case when c.minutes_state in ('cast_failed', 'invalid', 'negative') or c.minutes < 0 then 'minutes_malformed' end,
        case when c.stats_row_count > 1 then 'minutes_multiple_rows' end
    ], null) as minutes_context_flags,
    case when c.membership_conflict then 'excluded_membership_conflict'
         when c.team_in_fixture <> 'in_fixture' then 'excluded_team_not_in_fixture'
         when c.stats_row_count > 1 then 'excluded_multiple_statistics_rows'
         when not c.performance_eligible then 'excluded_fixture_' || coalesce(c.performance_use_state, 'context_missing')
         when c.minutes > 0 then 'eligible_per90'
         when c.minutes is not null then 'excluded_minutes_nonpositive'
         else 'excluded_minutes_unknown' end as per90_gate,
    case
        when c.substitute_flag_true and c.substitute_flag_false then 'conflicting_flags'
        when c.substitute_flag_false and c.bench_slot_count > 0 and not c.started then 'disagrees_with_lineup'
        when c.substitute_flag_true and c.started then 'disagrees_with_lineup'
        when (c.substitute_flag_true or c.substitute_flag_false) and (c.started or c.bench_slot_count > 0) then 'consistent'
        else 'not_comparable'
    end as substitute_flag_consistency,
    case
        when c.xi_slot_count + c.bench_slot_count > 0 and c.stats_row_count = 0 then 'lineup_without_row'
        when c.stats_row_count > 0 and c.xi_slot_count + c.bench_slot_count = 0 then 'row_without_lineup'
    end as split_identity_flag,
    c.nominal_position,
    c.nominal_position_source,
    c.fixture_row_key
from classified as c
),

contributor_rows as (
    select r.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as r
    join uc as f on f.fixture_id = r.fixture_id
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
    union all
    -- every identity mapping row of the reference (verified or not: candidates prove the split)
    select r.row_key, 'identity_mapping_row', m.provider, m.source_record_type, m.source_scope_key,
           m.source_record_key, m.version_id, m.payload_hash, 'record_last_successful_check',
           m.record_last_checked_at, m.record_last_check_snapshot_id
    from rows_out as r
    join {{ ref('slv_reference__identity_mappings') }} as m on m.source_player_id = r.player_ref
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select r.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint,
       g.contributor_count, g.unknown_required_contributor_count,
       g.oldest_contributor_last_checked_at
from rows_out as r
join lineage as g on g.row_key = r.row_key
