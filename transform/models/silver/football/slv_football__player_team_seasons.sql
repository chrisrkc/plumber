{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Model 34 (class D): player-team-competition-season facts (R-ID-07@2, transfer safe): one row
-- per resolved provider player reference x team x competition x season of the participation
-- rows (model 32). Grain key: row_key 'pts:<player_ref>/<team_id or unknown>/<competition_id>/<season_year>'.
-- A player with two clubs in one season has two rows (never merged, never a "current team").
-- Counts are of participation rows by evidence (fixtures, confirmed appearances, starts,
-- bench-only, card-only, membership conflicts); no metric is computed here. Person identity
-- stays the provider reference (person_ref differs only under a single verified mapping, shown
-- by verified_mapping_fixtures).
-- Lineage: every contributing participation row's contributors (each fixture's list and
-- current detail, identity mapping rows), merged without multiplying.
with p as (
    select * from {{ ref('slv_football__player_participation') }}
),

rows_out as (
    select
        'pts:' || player_ref || '/' || coalesce(team_id::text, 'unknown') || '/' || coalesce(competition_id::text, 'unknown')
            || '/' || coalesce(season_year::text, 'unknown') as row_key,
        'R-ID-07@2'::text as derivation_rule,
        player_ref, 'api_football'::text as player_ref_provider, team_id, competition_id, season_year,
        count(*) as fixtures_with_evidence,
        count(*) filter (where appearance_state = 'confirmed_appearance') as confirmed_appearances,
        count(*) filter (where counts_as_starter) as starts,
        count(*) filter (where appearance_state = 'bench_only_unconfirmed') as bench_only_unconfirmed,
        count(*) filter (where appearance_state = 'card_only') as card_only,
        count(*) filter (where appearance_state = 'row_only_unconfirmed') as row_only_unconfirmed,
        count(*) filter (where membership_conflict) as membership_conflict_fixtures,
        count(*) filter (where identity_mapping_state = 'verified_mapping') as verified_mapping_fixtures,
        count(*) filter (where team_in_fixture <> 'in_fixture') as team_not_in_fixture_rows,
        array_agg(fixture_id order by fixture_id) as fixture_ids
    from p
    group by player_ref, team_id, competition_id, season_year
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join p on p.player_ref = o.player_ref and p.team_id is not distinct from o.team_id
        and p.competition_id is not distinct from o.competition_id and p.season_year is not distinct from o.season_year
    cross join lateral {{ plumber_contributors_of('p.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
