{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 33 (class D): nominal versus performed role, one row per participation row (model 32)
-- plus one per reviewed role evidence row without a participation row (R-PART-11/12).
-- Grain key: row_key (the participation key 'ftp:...', or 'rev:<register row key>' for
-- evidence that matches no participation row).
--   nominal_role   from the lineup position, else the statistics position: G -> nominal_gk,
--                  D/M/F -> nominal_outfield, anything else or none -> role_unknown (never
--                  inferred from minutes, flags or values).
--   performed_role emergency_gk_verified only from an active, valid, reviewed register row
--                  role_evidence for exactly this fixture, team and positive API player id
--                  (player_ref is the API namespace: provider = reference is the observation
--                  provenance, never the person-id namespace); otherwise the nominal role.
--                  from_minute stays unknown when the register leaves it blank.
--   role_evidence_state  none | verified | held_invalid_evidence (inactive register, bad
--                  enum, missing reviewer/evidence, two rows) | held_team_mismatch.
--   unexpected_role_case  a nominal outfield player with saves or conceded > 0 in his
--                  statistics row and no verified evidence: unexpected_role_case_to_explain
--                  (values kept, never forced not_applicable; R-PART-12).
-- Lineage: the participation row's contributors plus every role evidence row considered.
with part as (
    select * from {{ ref('slv_football__player_participation') }}
),

ev as (
    select r.*,
        count(*) over (partition by r.fixture_id, r.player_ref) as rows_for_player,
        case
            when not r.is_active then 'held_invalid_evidence'
            when r.performed_role_valid is not true or r.fixture_id is null or r.team_id is null
              or r.player_ref is null or r.player_ref <= 0 then 'held_invalid_evidence'
            when r.reviewer is null or r.evidence_ref is null then 'held_invalid_evidence'
            when r.from_minute_state not in ('absent_key', 'null', 'blank', 'zero', 'positive') then 'held_invalid_evidence'
            else 'valid'
        end as evidence_validity
    from {{ ref('slv_reference__role_evidence') }} as r
),

obs_values as (
    select fixture_id, team_id, player_ref,
           bool_or(saves is not null) as has_saves_value,
           bool_or(conceded > 0) as has_conceded_positive
    from {{ ref('slv_api_football__player_observations') }}
    where player_ref is not null
    group by 1, 2, 3
),

matched as (
    select p.row_key, p.fixture_id, p.team_id, p.player_ref, p.nominal_position,
           p.nominal_position_source, p.appearance_state, p.contributors as part_contributors,
           e.version_id as evidence_version_id, e.performed_role, e.from_minute, e.from_minute_state,
           e.evidence_validity, e.rows_for_player, e.team_id as evidence_team_id,
           e.evidence_ref, e.reviewer
    from part as p
    left join ev as e on e.fixture_id = p.fixture_id and e.player_ref = p.player_ref
    union all
    select 'rev:' || e.register_row_key, e.fixture_id, e.team_id, e.player_ref, null, null,
           'no_participation_row', null, e.version_id, e.performed_role, e.from_minute,
           e.from_minute_state, e.evidence_validity, e.rows_for_player, e.team_id, e.evidence_ref,
           e.reviewer
    from ev as e
    where not exists (select 1 from part as p where p.fixture_id = e.fixture_id and p.player_ref = e.player_ref)
),

-- one row per key (two evidence rows for one player are both held; no winner)
per_key as (
    select row_key, fixture_id, team_id, player_ref, nominal_position, nominal_position_source,
           appearance_state, part_contributors,
           count(evidence_version_id) as evidence_rows,
           min(evidence_version_id) as evidence_version_id,
           min(performed_role) as performed_role_raw,
           min(from_minute) as from_minute,
           min(from_minute_state) as from_minute_state,
           bool_and(evidence_validity = 'valid') as all_valid,
           bool_or(evidence_team_id is distinct from team_id and evidence_version_id is not null) as team_mismatch
    from matched
    group by 1, 2, 3, 4, 5, 6, 7, 8
),

roles as (
    select k.*,
        case when upper(btrim(k.nominal_position)) = 'G' then 'nominal_gk'
             when upper(btrim(k.nominal_position)) in ('D', 'M', 'F') then 'nominal_outfield'
             else 'role_unknown' end as nominal_role,
        case
            when k.evidence_rows = 0 then 'none'
            when k.evidence_rows > 1 or not k.all_valid then 'held_invalid_evidence'
            when k.team_mismatch then 'held_team_mismatch'
            when k.appearance_state = 'no_participation_row' then 'held_no_participation_row'
            else 'verified'
        end as role_evidence_state
    from per_key as k
),

rows_out as (
    select
        r.row_key,
        'R-PART-11@1'::text as derivation_rule,
        r.fixture_id, r.team_id, r.player_ref,
        'api_football'::text as player_ref_provider,
        r.appearance_state,
        r.nominal_position, r.nominal_position_source, r.nominal_role,
        r.role_evidence_state,
        case when r.role_evidence_state = 'verified' and r.performed_role_raw = 'emergency_gk'
             then 'emergency_gk_verified' else r.nominal_role end as performed_role,
        case when r.role_evidence_state = 'verified' then r.from_minute end as role_from_minute,
        case when r.role_evidence_state <> 'verified' then null
             when r.from_minute is null then 'unknown' else 'known' end as role_from_minute_state,
        (r.nominal_role = 'nominal_gk'
         or (r.role_evidence_state = 'verified' and r.performed_role_raw = 'emergency_gk')) as keeper_context,
        case when r.nominal_role = 'nominal_outfield' and r.role_evidence_state <> 'verified'
              and (o.has_saves_value or o.has_conceded_positive)
             then 'unexpected_role_case_to_explain'
             when r.role_evidence_state = 'verified' then 'emergency_gk_verified'
        end as unexpected_role_case,
        r.evidence_version_id,
        r.part_contributors
    from roles as r
    left join obs_values as o
        on o.fixture_id = r.fixture_id and o.team_id is not distinct from r.team_id and o.player_ref = r.player_ref
),

contributor_rows as (
    select r.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as r
    cross join lateral {{ plumber_contributors_of('r.part_contributors', 'x') }}
    union all
    select r.row_key, 'role_evidence_row', e.provider, e.source_record_type, e.source_scope_key,
           e.source_record_key, e.version_id, e.payload_hash, 'record_last_successful_check',
           e.record_last_checked_at, e.record_last_check_snapshot_id
    from rows_out as r
    join ev as e on e.fixture_id = r.fixture_id and e.player_ref = r.player_ref
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select r.row_key, r.derivation_rule, r.fixture_id, r.team_id, r.player_ref, r.player_ref_provider,
       r.appearance_state, r.nominal_position, r.nominal_position_source, r.nominal_role,
       r.role_evidence_state, r.performed_role, r.role_from_minute, r.role_from_minute_state,
       r.keeper_context, r.unexpected_role_case, r.evidence_version_id,
       g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as r
join lineage as g on g.row_key = r.row_key
