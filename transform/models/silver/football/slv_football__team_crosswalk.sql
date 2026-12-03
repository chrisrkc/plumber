{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 26 (class D): Football-Data team name x FD scope -> API-Football team of the mapped
-- competition-season (R-MATCH-02/03). One row per distinct team name of the current FD match
-- records of a scope (home and away; raw name kept, normal form beside it).
-- Candidates: every team of the API team list of the mapped competition-season (including
-- teams that only play non-regular rounds: list membership is not regular-season
-- participation). Order, nothing else:
--   1. unique normalised exact name (lower case, Latin accents folded, punctuation/space runs
--      collapsed; macros/plumber_football.sql) -> matched_exact; two or more API teams with
--      that normal form -> collision (reviewable, no team).
--   2. a usable reviewed alias (active register under its exact declaration, status active,
--      positive target, reviewer and review date, target in the competition-season list) ->
--      matched_alias (also resolves a collision); an alias whose target differs from a unique
--      exact match -> conflict_exact_alias (no team).
--   3. otherwise unmatched, alias_target_not_in_scope, alias_retired, alias_not_usable or
--      scope_not_mapped, explicitly; never a fuzzy, score- or date-based match.
-- Evaluated by the same as-of chain as the link history at the latest evaluation point, so
-- current links and their history use exactly this crosswalk.
-- Lineage: every scope map row of the scope + declaration, every alias row for the name +
-- declaration (used or not), the API team list records of every exact candidate and of the
-- alias target, and the complete-scope checks a negative or unique result depends on (the API
-- team list scope, the FD match scope), each with its check as of the evaluation point.
with {{ football_asof(all_points=false) }},

xw as (
    select c.*, p.eval_at as evaluated_at
    from fa_crosswalk_mapped as c
    join fa_eval_times as p on p.eval_at = c.eval_at
),

exact_ids as (
    select x.fd_scope_key, x.fd_team_name,
           array_agg(distinct t.team_id order by t.team_id) as exact_candidate_team_ids
    from xw as x
    join fa_teams as t
        on t.eval_at = x.eval_at and t.competition_id = x.competition_id
        and t.season_year = x.season_year and t.team_id > 0
        and t.team_name_norm = x.fd_team_name_norm
    where x.scope_mapping_state = 'mapped'
    group by 1, 2
),

shared as (
    select fd_scope_key, api_team_id, count(*) as fd_names_mapped_to_team
    from xw
    where api_team_id is not null
    group by 1, 2
),

teams as (
    select * from {{ ref('slv_api_football__teams') }}
),

aliases as (
    select * from {{ ref('slv_reference__team_aliases') }}
),

ref_rc as (
    select * from {{ ref('slv_reference__record_checks') }}
),

base as (
    select
        x.fd_scope_key,
        x.fd_team_name,
        x.fd_team_name_norm,
        'xw:' || x.fd_scope_key || '/' || left({{ plumber_sha256('x.fd_team_name') }}, 16) as row_key,
        x.mapping_state,
        case x.mapping_state when 'matched_exact' then 'normalised_exact'
                             when 'matched_alias' then 'reviewed_alias' end as mapping_method,
        x.api_team_id,
        x.scope_mapping_state,
        x.competition_id,
        x.season_year,
        x.exact_candidate_count,
        e.exact_candidate_team_ids,
        x.alias_state,
        x.alias_row_count,
        x.alias_team_id,
        x.alias_version_id,
        x.alias_declaration_version_id,
        a.alias_version,
        a.reviewer as alias_reviewer,
        a.reviewed_at as alias_reviewed_at,
        a.evidence_ref as alias_evidence_ref,
        x.scope_map_version_id,
        x.scope_map_declaration_version_id,
        coalesce(s.fd_names_mapped_to_team, 0) as fd_names_mapped_to_team,
        x.evaluated_at
    from xw as x
    left join exact_ids as e on e.fd_scope_key = x.fd_scope_key and e.fd_team_name = x.fd_team_name
    left join aliases as a on a.version_id = x.alias_version_id
    left join shared as s on s.fd_scope_key = x.fd_scope_key and s.api_team_id = x.api_team_id
),

-- Contributors: every input observation of the name at the evaluation point, with its check
-- then (macros/plumber_football.sql fa_xw_contrib: all scope map rows of the scope and their
-- declaration, every alias row for the name and its declaration, the API team records of each
-- exact candidate and of the alias target, the team list and FD match scope checks).
contributor_rows as (
    select b.row_key, c.role, c.provider, c.source_record_type, c.source_scope_key,
           c.source_record_key, c.version_id, c.payload_hash, c.check_basis, c.last_checked_at,
           c.last_check_snapshot_id
    from base as b
    join fa_xw_contrib as c
        on c.eval_at = b.evaluated_at and c.fd_scope_key = b.fd_scope_key and c.fd_team_name = b.fd_team_name
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    b.*,
    case when b.mapping_state = 'matched_alias' then 'R-MATCH-03@1' else 'R-MATCH-02@1' end
        as derivation_rule,
    g.contributors,
    g.input_set_hash,
    g.input_observation_fingerprint,
    g.contributor_count,
    g.unknown_required_contributor_count,
    g.oldest_contributor_last_checked_at
from base as b
join lineage as g on g.row_key = b.row_key
