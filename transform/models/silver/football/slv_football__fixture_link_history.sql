{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Model 28 (class D): link history, one row per link x validity interval (R-MATCH-08..10).
-- Links: one per API-Football fixture ever observed (link_id lnk:<fixture_id>, the anchor;
-- R-MATCH-01) and one per Football-Data match record while it has no established API link
-- (lnk:fd/<fd_scope_key>/<h16(record key)>; it ends in state linked_to_api once linked).
-- Evaluation (macros/plumber_football.sql football_asof, ADR 0021): at every relevant
-- observation point (each Bronze version observation and successful check that can change an
-- input, per competition-season partition), the inputs valid then give the crosswalk and the
-- candidate search:
--   strict new link (R-MATCH-04): an eligible FD record (team-pair key, mapped scope, both
--   names mapped, a date) whose mapped competition-season, home and away teams (in that
--   order) and FD Date equal an API fixture's competition-season, teams and UTC calendar date
--   of kickoff_utc, with exactly one candidate on both sides and an unambiguous API identity
--   (one current list record, list and detail teams agree, present in the list). Kickoff time
--   and scores are never used.
--   established pair: the first point at which a pair was a strict link, if it is the earliest
--   such pair of both its FD record and its API fixture; a later strict pair of an already
--   established record is a reassignment conflict and never becomes a link.
--   revalidation of an established pair (R-MATCH-08/09): kept across schedule changes (date
--   differs -> linked, current_disagreement; agreement again -> cleared_after_revalidation).
--   Known counterevidence -> held_for_review: the API fixture's competition-season or teams
--   differ from the identity it was established with, or the FD record's mapped teams differ
--   from the API fixture's; also an absent or ambiguous source record or a reassignment
--   conflict. A mapping that can no longer be evaluated (alias removed or held) keeps the link
--   (current_disagreement team_mapping_unavailable) only if the last known identity evidence
--   agreed; after known counterevidence it stays held (identity_conflict_unresolved) until a
--   positive revalidation. Never an automatic re-link.
-- A row is emitted when the state or any relevant input or evidence changes (change_kind; a JSON
-- array signature: selected versions, mapped teams and states, candidate keys and count, every
-- candidate with its versions, the fixture's own version set, reverse-uniqueness evidence);
-- valid_from is the observation point. compared_fixture_ids / compared_fd_keys name the other
-- records whose versions control the reason (contributors too). Historical aliases and scope rows apply only while their versions were
-- valid and readable then. Limits: observations at the same Bronze time are one point; outcomes
-- under superseded rule versions are not recomputed (derivation_rule).
-- Lineage (contributors, as of valid_from, each with its successful check as of then): the API
-- fixture's list records (selected, other candidates, absences with their complete-list check)
-- and detail; the FD record and every FD candidate; for each FD record the crosswalk inputs of
-- both names (scope map rows and declaration, alias rows and declaration, API team records of
-- the candidates, team list and FD scope checks); the candidates of an FD record; the complete
-- scope checks that negative results rest on; and for an established pair the contributors of
-- its establishing evaluation (roles origin_*), so a retained link keeps its proof.
with {{ football_asof(all_points=true) }},

fl_fd as (
    select f.eval_at, f.fd_scope_key, f.fd_record_key, f.version_id as fd_version_id, f.present,
           f.record_key_shape, f.fd_date, f.fd_home_team_name, f.fd_away_team_name,
           coalesce(m.mapping_state, 'no_mapping_row') as scope_mapping_state,
           m.competition_id, m.season_year,
           m.version_id as scope_map_version_id,
           m.declaration_version_id as scope_map_declaration_version_id,
           h.mapping_state as home_mapping_state, h.api_team_id as home_team_id,
           h.alias_version_id as home_alias_version_id,
           h.alias_declaration_version_id as home_alias_declaration_version_id,
           h.alias_reviewer as home_alias_reviewer, h.alias_reviewed_at as home_alias_reviewed_at,
           a.mapping_state as away_mapping_state, a.api_team_id as away_team_id,
           a.alias_version_id as away_alias_version_id,
           a.alias_declaration_version_id as away_alias_declaration_version_id,
           a.alias_reviewer as away_alias_reviewer, a.alias_reviewed_at as away_alias_reviewed_at,
           case
               when not f.present then 'fd_record_absent'
               when f.record_key_shape <> 'team_pair' then 'fd_key_not_team_pair'
               when coalesce(m.mapping_state, 'no_mapping_row') <> 'mapped' then 'scope_not_mapped'
               when h.api_team_id is null then 'home_team_not_mapped'
               when a.api_team_id is null then 'away_team_not_mapped'
               when f.fd_date is null then 'fd_date_unknown'
               else 'eligible'
           end as fd_eligibility
    from fa_fd as f
    left join fa_scope_map as m on m.eval_at = f.eval_at and m.fd_scope_key = f.fd_scope_key
    left join fa_crosswalk_mapped as h
        on h.eval_at = f.eval_at and h.fd_scope_key = f.fd_scope_key and h.fd_team_name = f.fd_home_team_name
    left join fa_crosswalk_mapped as a
        on a.eval_at = f.eval_at and a.fd_scope_key = f.fd_scope_key and a.fd_team_name = f.fd_away_team_name
),

-- Candidate API fixtures of each eligible FD record: same competition-season and the same two
-- teams; kind = match (oriented, same UTC date), reversed (swapped, same date) or
-- date_differs (oriented, another date).
fl_cand as (
    select * from (
        select f.eval_at, f.fd_scope_key, f.fd_record_key, a.fixture_id,
            case
                when a.home_team_id = f.home_team_id and a.away_team_id = f.away_team_id
                     and a.kickoff_date_utc = f.fd_date then 'match'
                when a.home_team_id = f.away_team_id and a.away_team_id = f.home_team_id
                     and a.kickoff_date_utc = f.fd_date then 'reversed'
                when a.home_team_id = f.home_team_id and a.away_team_id = f.away_team_id
                    then 'date_differs'
            end as kind
        from fl_fd as f
        join fa_api_identity as a
            on a.eval_at = f.eval_at and a.competition_id = f.competition_id
            and a.season_year = f.season_year
            and ((a.home_team_id = f.home_team_id and a.away_team_id = f.away_team_id)
                 or (a.home_team_id = f.away_team_id and a.away_team_id = f.home_team_id))
        where f.fd_eligibility = 'eligible'
    ) as c
    where kind is not null
),

fl_fd_counts as (
    select eval_at, fd_scope_key, fd_record_key,
           count(*) filter (where kind = 'match') as n_match,
           count(*) filter (where kind = 'reversed') as n_reversed,
           count(*) filter (where kind = 'date_differs') as n_date_differs,
           min(fixture_id) filter (where kind = 'match') as match_fixture_id,
           array_agg(fixture_id order by fixture_id) filter (where kind = 'match') as match_fixture_ids
    from fl_cand
    group by 1, 2, 3
),

fl_api_counts as (
    select eval_at, fixture_id,
           count(*) as n_fd_match,
           min(fd_scope_key) as cand_fd_scope_key,
           min(fd_record_key) as cand_fd_record_key,
           array_agg(fd_scope_key || '|' || fd_record_key order by fd_scope_key, fd_record_key)
               as cand_fd_keys
    from fl_cand
    where kind = 'match'
    group by 1, 2
),

fl_strict as (
    select c.eval_at, c.fixture_id, c.fd_scope_key, c.fd_record_key
    from fl_cand as c
    join fl_fd_counts as fc
        on fc.eval_at = c.eval_at and fc.fd_scope_key = c.fd_scope_key and fc.fd_record_key = c.fd_record_key
    join fl_api_counts as ac on ac.eval_at = c.eval_at and ac.fixture_id = c.fixture_id
    join fa_api_identity as a on a.eval_at = c.eval_at and a.fixture_id = c.fixture_id
    where c.kind = 'match' and fc.n_match = 1 and ac.n_fd_match = 1 and a.api_identity_state = 'ok'
),

fl_pairs as (
    select fixture_id, fd_scope_key, fd_record_key, min(eval_at) as first_strict_at
    from fl_strict
    group by 1, 2, 3
),

fl_ranked as (
    select p.*,
        row_number() over (partition by p.fd_scope_key, p.fd_record_key
                           order by p.first_strict_at, p.fixture_id) as fd_rank,
        row_number() over (partition by p.fixture_id
                           order by p.first_strict_at, p.fd_scope_key, p.fd_record_key) as api_rank
    from fl_pairs as p
),

-- An established pair keeps the API identity it was established with: a later change of the
-- API fixture's competition-season or teams is an identity change even when the FD side can no
-- longer be mapped.
fl_established as (
    select r.*, a.competition_id as est_competition_id, a.season_year as est_season_year,
           a.home_team_id as est_home_team_id, a.away_team_id as est_away_team_id
    from fl_ranked as r
    join fa_api_identity as a on a.eval_at = r.first_strict_at and a.fixture_id = r.fixture_id
    where r.fd_rank = 1 and r.api_rank = 1
),

fl_conflicts as (
    select * from fl_ranked where not (fd_rank = 1 and api_rank = 1)
),

fl_mapped_comp as (
    select distinct eval_at, competition_id, season_year
    from fa_scope_map
    where mapping_state = 'mapped'
),

fl_api_eval_base as (
    select
        k.eval_at, k.fixture_id,
        a.fixture_id is not null as api_present,
        a.list_version_id, a.detail_version_id, a.list_record_count,
        coalesce(a.api_identity_state, 'api_record_missing') as api_identity_state,
        a.competition_id, a.season_year, a.home_team_id, a.away_team_id, a.kickoff_date_utc,
        e.fd_scope_key as est_fd_scope_key, e.fd_record_key as est_fd_record_key,
        e.first_strict_at as established_at,
        e.est_competition_id, e.est_season_year, e.est_home_team_id, e.est_away_team_id,
        coalesce(ac.n_fd_match, 0) as n_fd_match,
        ac.cand_fd_scope_key, ac.cand_fd_record_key, ac.cand_fd_keys,
        cfc.n_match as cand_n_match,
        ce.fixture_id as cand_established_fixture_id,
        exists (select 1 from fl_conflicts as x
                where x.fixture_id = k.fixture_id and x.first_strict_at <= k.eval_at) as api_conflict,
        exists (select 1 from fl_conflicts as x
                where x.fd_scope_key = e.fd_scope_key and x.fd_record_key = e.fd_record_key
                  and x.first_strict_at <= k.eval_at) as est_fd_conflict,
        mc.competition_id is not null as fd_scope_mapped
    from fa_api_known as k
    left join fa_api_identity as a on a.eval_at = k.eval_at and a.fixture_id = k.fixture_id
    left join fl_established as e on e.fixture_id = k.fixture_id and e.first_strict_at <= k.eval_at
    left join fl_api_counts as ac on ac.eval_at = k.eval_at and ac.fixture_id = k.fixture_id
    left join fl_fd_counts as cfc
        on cfc.eval_at = k.eval_at and cfc.fd_scope_key = ac.cand_fd_scope_key
        and cfc.fd_record_key = ac.cand_fd_record_key and ac.n_fd_match = 1
    left join fl_established as ce
        on ce.fd_scope_key = ac.cand_fd_scope_key and ce.fd_record_key = ac.cand_fd_record_key
        and ce.fixture_id <> k.fixture_id and ce.first_strict_at <= k.eval_at and ac.n_fd_match = 1
    left join fl_mapped_comp as mc
        on mc.eval_at = k.eval_at and mc.competition_id = a.competition_id and mc.season_year = a.season_year
),

fl_api_eval_raw as (
    select b.*,
        f.present as fd_present, f.fd_date, f.fd_eligibility, f.scope_mapping_state,
        f.home_mapping_state, f.away_mapping_state,
        f.home_team_id as fd_home_team_id, f.away_team_id as fd_away_team_id,
        f.fd_version_id, f.scope_map_version_id, f.scope_map_declaration_version_id,
        f.home_alias_version_id, f.home_alias_declaration_version_id,
        f.away_alias_version_id, f.away_alias_declaration_version_id,
        f.home_alias_reviewer, f.home_alias_reviewed_at, f.away_alias_reviewer,
        f.away_alias_reviewed_at,
        case
            when b.est_fd_record_key is not null then
                case
                    when not b.api_present then 'api_record_missing'
                    when b.api_identity_state = 'multiple_list_records' then 'api_identity_ambiguous'
                    when b.api_identity_state <> 'ok' then 'api_' || b.api_identity_state
                    when f.present is not true then 'fd_record_absent'
                    when b.api_conflict or b.est_fd_conflict then 'reassignment_conflict'
                    when (b.competition_id, b.season_year) is distinct from (b.est_competition_id, b.est_season_year)
                        then 'competition_changed'
                    when (b.home_team_id, b.away_team_id) = (b.est_away_team_id, b.est_home_team_id)
                        then 'orientation_changed'
                    when (b.home_team_id, b.away_team_id) is distinct from (b.est_home_team_id, b.est_away_team_id)
                        then 'team_identity_changed'
                    when f.scope_mapping_state <> 'mapped' or f.home_team_id is null
                      or f.away_team_id is null then 'team_mapping_unavailable'
                    when (f.competition_id, f.season_year) <> (b.competition_id, b.season_year)
                        then 'competition_changed'
                    when (f.home_team_id, f.away_team_id) = (b.away_team_id, b.home_team_id)
                        then 'orientation_changed'
                    when (f.home_team_id, f.away_team_id) <> (b.home_team_id, b.away_team_id)
                        then 'team_identity_changed'
                    when b.kickoff_date_utc is null or f.fd_date is null then 'date_unknown'
                    when b.kickoff_date_utc <> f.fd_date then 'date_disagrees'
                    else 'date_agrees'
                end
            when not b.api_present then 'api_record_missing'
            when b.api_conflict then 'reassignment_conflict'
            when b.n_fd_match > 1 then 'multiple_fd_candidates'
            when b.n_fd_match = 1 and b.cand_established_fixture_id is not null then 'fd_record_already_linked'
            when b.n_fd_match = 1 and b.cand_n_match > 1 then 'fd_candidate_ambiguous'
            when b.n_fd_match = 1 and b.api_identity_state = 'multiple_list_records' then 'api_identity_ambiguous'
            when b.n_fd_match = 1 then 'api_' || b.api_identity_state
            when not b.fd_scope_mapped then 'no_mapped_fd_scope'
            else 'no_fd_counterpart'
        end as raw_reason
    from fl_api_eval_base as b
    -- FD inputs: the established record, else the single strict-shaped candidate
    left join fl_fd as f
        on f.eval_at = b.eval_at
        and f.fd_scope_key = coalesce(b.est_fd_scope_key, case when b.n_fd_match = 1 then b.cand_fd_scope_key end)
        and f.fd_record_key = coalesce(b.est_fd_record_key, case when b.n_fd_match = 1 then b.cand_fd_record_key end)
),

-- Identity evidence memory of an established pair: known counterevidence is resolved only by a
-- later positive agreement, never by a point where the mapping can't be evaluated.
fl_api_evidence as (
    select r.*,
        case
            when r.est_fd_record_key is null then null
            when r.raw_reason in ('competition_changed', 'orientation_changed', 'team_identity_changed') then 'conflict'
            when r.raw_reason in ('date_agrees', 'date_disagrees', 'date_unknown') then 'agree'
            when r.raw_reason = 'team_mapping_unavailable' then 'unknown'
        end as identity_evidence
    from fl_api_eval_raw as r
),

fl_api_evidence_grouped as (
    select e.*,
        count(*) filter (where e.identity_evidence in ('conflict', 'agree'))
            over (partition by e.fixture_id order by e.eval_at rows between unbounded preceding and current row)
            as evidence_group
    from fl_api_evidence as e
),

fl_api_eval as (
    select g.*,
        case
            when g.identity_evidence = 'unknown' and g.evidence_group > 0
             and first_value(g.identity_evidence) over (partition by g.fixture_id, g.evidence_group
                                                        order by g.eval_at) = 'conflict'
                then 'identity_conflict_unresolved'
            else g.raw_reason
        end as link_reason
    from fl_api_evidence_grouped as g
),

fl_api_rows as (
    select
        'lnk:' || e.fixture_id as link_id,
        'api_anchor'::text as link_kind,
        e.eval_at, e.fixture_id,
        coalesce(e.est_fd_scope_key, case when e.n_fd_match = 1 then e.cand_fd_scope_key end) as fd_scope_key,
        coalesce(e.est_fd_record_key, case when e.n_fd_match = 1 then e.cand_fd_record_key end) as fd_record_key,
        case
            when e.link_reason in ('date_agrees', 'date_disagrees', 'date_unknown', 'team_mapping_unavailable')
                then 'linked'
            when e.est_fd_record_key is not null then 'held_for_review'
            when e.link_reason in ('api_record_missing', 'no_mapped_fd_scope', 'no_fd_counterpart') then 'api_only'
            when e.link_reason in ('multiple_fd_candidates', 'fd_candidate_ambiguous') then 'ambiguous'
            else 'held_for_review'
        end as link_state,
        e.link_reason,
        case
            when e.est_fd_record_key is null
              or e.link_reason not in ('date_agrees', 'date_disagrees', 'date_unknown', 'team_mapping_unavailable')
                then null
            when e.established_at = e.eval_at then 'new_link'
            when e.link_reason = 'date_agrees' then 'revalidated'
            else 'current_disagreement'
        end as reval_raw,
        e.established_at,
        e.api_identity_state, e.list_record_count,
        e.competition_id, e.season_year, e.home_team_id as api_home_team_id,
        e.away_team_id as api_away_team_id, e.kickoff_date_utc,
        e.fd_date, e.fd_eligibility, e.home_mapping_state, e.away_mapping_state,
        e.fd_home_team_id as fd_mapped_home_team_id, e.fd_away_team_id as fd_mapped_away_team_id,
        e.n_fd_match as candidate_count, e.cand_fd_keys as candidate_keys,
        e.list_version_id, e.detail_version_id, e.fd_version_id,
        e.scope_map_version_id, e.scope_map_declaration_version_id,
        e.home_alias_version_id, e.home_alias_declaration_version_id,
        e.away_alias_version_id, e.away_alias_declaration_version_id,
        e.home_alias_reviewer, e.home_alias_reviewed_at, e.away_alias_reviewer, e.away_alias_reviewed_at
    from fl_api_eval as e
),

-- FD record link evaluations (every FD match record observed by then, absences included).
fl_fd_eval as (
    select f.*,
        est.fixture_id as est_fixture_id, est.first_strict_at as established_at,
        coalesce(fc.n_match, 0) as n_match, coalesce(fc.n_reversed, 0) as n_reversed,
        coalesce(fc.n_date_differs, 0) as n_date_differs, fc.match_fixture_id, fc.match_fixture_ids,
        ca.api_identity_state as cand_identity_state,
        cac.n_fd_match as cand_n_fd_match,
        cae.fd_record_key as cand_established_fd_record_key,
        exists (select 1 from fl_conflicts as x
                where x.fd_scope_key = f.fd_scope_key and x.fd_record_key = f.fd_record_key
                  and x.first_strict_at <= f.eval_at) as fd_conflict
    from fl_fd as f
    left join fl_established as est
        on est.fd_scope_key = f.fd_scope_key and est.fd_record_key = f.fd_record_key
        and est.first_strict_at <= f.eval_at
    left join fl_fd_counts as fc
        on fc.eval_at = f.eval_at and fc.fd_scope_key = f.fd_scope_key and fc.fd_record_key = f.fd_record_key
    left join fa_api_identity as ca
        on ca.eval_at = f.eval_at and ca.fixture_id = fc.match_fixture_id and fc.n_match = 1
    left join fl_api_counts as cac
        on cac.eval_at = f.eval_at and cac.fixture_id = fc.match_fixture_id and fc.n_match = 1
    left join fl_established as cae
        on cae.fixture_id = fc.match_fixture_id and fc.n_match = 1 and cae.first_strict_at <= f.eval_at
        and not (cae.fd_scope_key = f.fd_scope_key and cae.fd_record_key = f.fd_record_key)
),

fl_fd_rows as (
    select
        {{ football_link_id_fd('e.fd_scope_key', 'e.fd_record_key') }} as link_id,
        'fd_record'::text as link_kind,
        e.eval_at,
        coalesce(e.est_fixture_id, case when e.n_match = 1 then e.match_fixture_id end) as fixture_id,
        e.fd_scope_key, e.fd_record_key,
        case
            when e.est_fixture_id is not null then 'linked_to_api'
            when not e.present then 'fd_only'
            when e.fd_conflict then 'held_for_review'
            when e.fd_eligibility <> 'eligible' then 'fd_only'
            when e.n_match > 1 then 'ambiguous'
            when e.n_match = 1 and e.cand_established_fd_record_key is not null then 'held_for_review'
            when e.n_match = 1 and e.cand_n_fd_match > 1 then 'ambiguous'
            when e.n_match = 1 then 'held_for_review'
            else 'fd_only'
        end as link_state,
        case
            when e.est_fixture_id is not null then 'established'
            when not e.present then 'fd_record_absent'
            when e.fd_conflict then 'reassignment_conflict'
            when e.fd_eligibility <> 'eligible' then e.fd_eligibility
            when e.n_match > 1 then 'multiple_api_candidates'
            when e.n_match = 1 and e.cand_established_fd_record_key is not null then 'api_fixture_already_linked'
            when e.n_match = 1 and e.cand_n_fd_match > 1 then 'api_candidate_ambiguous'
            when e.n_match = 1 and e.cand_identity_state = 'multiple_list_records' then 'api_identity_ambiguous'
            when e.n_match = 1 then 'api_' || coalesce(e.cand_identity_state, 'record_missing')
            when e.n_reversed > 0 then 'orientation_reversed'
            when e.n_date_differs > 0 then 'date_disagrees'
            else 'no_api_candidate'
        end as link_reason,
        null::text as reval_raw,
        e.established_at,
        null::text as api_identity_state, null::bigint as list_record_count,
        e.competition_id, e.season_year, null::integer as api_home_team_id,
        null::integer as api_away_team_id, null::date as kickoff_date_utc,
        e.fd_date, e.fd_eligibility, e.home_mapping_state, e.away_mapping_state,
        e.home_team_id as fd_mapped_home_team_id, e.away_team_id as fd_mapped_away_team_id,
        e.n_match as candidate_count,
        (select array_agg(x::text order by x) from unnest(e.match_fixture_ids) as x) as candidate_keys,
        null::text as list_version_id, null::text as detail_version_id, e.fd_version_id,
        e.scope_map_version_id, e.scope_map_declaration_version_id,
        e.home_alias_version_id, e.home_alias_declaration_version_id,
        e.away_alias_version_id, e.away_alias_declaration_version_id,
        e.home_alias_reviewer, e.home_alias_reviewed_at, e.away_alias_reviewer, e.away_alias_reviewed_at
    from fl_fd_eval as e
),

-- Evidence of the candidate search at each point, for change detection: every API fixture's
-- version set (list records selected or not, absences, detail), and per FD record / per API
-- fixture its candidates of every kind with their versions. A candidate set that grows or
-- shrinks, or a version change of a candidate that was not selected, is an evidence change
-- even when the link state and the selected versions stay the same.
fl_fx_versions as (
    select eval_at, fixture_id, array_agg(distinct version_id order by version_id) as fx_versions
    from fa_api_v
    group by eval_at, fixture_id
),

fl_fd_cand_evidence as (
    select c.eval_at, c.fd_scope_key, c.fd_record_key,
           jsonb_agg(jsonb_build_array(c.kind, c.fixture_id, to_jsonb(v.fx_versions))
                     order by c.kind, c.fixture_id) as cand_evidence,
           array_agg(distinct c.fixture_id order by c.fixture_id) as cand_fixture_ids,
           -- the same-date oriented candidates only, with their versions: the reverse-uniqueness
           -- evidence of an API fixture that has this FD record as its single candidate
           jsonb_agg(jsonb_build_array(c.fixture_id, to_jsonb(v.fx_versions)) order by c.fixture_id)
               filter (where c.kind = 'match') as match_evidence,
           array_agg(c.fixture_id order by c.fixture_id) filter (where c.kind = 'match') as match_fixture_ids
    from fl_cand as c
    left join fl_fx_versions as v on v.eval_at = c.eval_at and v.fixture_id = c.fixture_id
    group by 1, 2, 3
),

fl_api_cand_evidence as (
    select c.eval_at, c.fixture_id,
           jsonb_agg(jsonb_build_array(c.kind, c.fd_scope_key, c.fd_record_key, f.version_id)
                     order by c.kind, c.fd_scope_key, c.fd_record_key) as cand_evidence,
           jsonb_agg(jsonb_build_array(c.fd_scope_key, c.fd_record_key)
                     order by c.fd_scope_key, c.fd_record_key) as cand_fd_keys
    from fl_cand as c
    left join fa_fd as f
        on f.eval_at = c.eval_at and f.fd_scope_key = c.fd_scope_key and f.fd_record_key = c.fd_record_key
    where c.kind = 'match'  -- an API link's reason rests on same-date oriented candidates only
    group by 1, 2
),

fl_evals as (
    select r.*,
        -- the link's evaluated state; a new link and a revalidated one are the same state
        concat_ws('|', r.link_state, r.link_reason,
                  case when r.reval_raw in ('new_link', 'revalidated') then 'ok' else r.reval_raw end)
            as state_sig,
        -- every relevant input and evidence of the evaluation, as a JSON array (collision-safe:
        -- no delimiter concatenation of raw keys): state, selected versions, mapped teams and
        -- mapping states, candidate keys and count, every candidate with its versions, and the
        -- API fixture's own version set
        case when r.link_state = 'linked_to_api'
            then jsonb_build_array(r.link_state, r.fixture_id)
            else jsonb_build_array(
                r.link_state, r.link_reason,
                case when r.reval_raw in ('new_link', 'revalidated') then 'ok' else r.reval_raw end,
                r.fixture_id, r.fd_scope_key, r.fd_record_key, r.list_version_id,
                r.detail_version_id, r.fd_version_id, r.scope_map_version_id,
                r.scope_map_declaration_version_id, r.home_alias_version_id,
                r.home_alias_declaration_version_id, r.away_alias_version_id,
                r.away_alias_declaration_version_id, r.kickoff_date_utc, r.fd_date,
                r.competition_id, r.season_year, r.api_home_team_id, r.api_away_team_id,
                r.home_mapping_state, r.away_mapping_state, r.fd_mapped_home_team_id,
                r.fd_mapped_away_team_id, r.candidate_count, to_jsonb(r.candidate_keys),
                coalesce(fe.cand_evidence, ae.cand_evidence), to_jsonb(xv.fx_versions),
                -- reverse uniqueness: the single candidate's own candidates (with versions) and
                -- an established pair of the counterpart (with its establishment time)
                coalesce(rfe.match_evidence, rae.cand_evidence),
                coalesce(to_jsonb(rce.fixture_id),
                         case when rcf.fd_record_key is not null
                              then jsonb_build_array(rcf.fd_scope_key, rcf.fd_record_key) end),
                coalesce(rce.first_strict_at, rcf.first_strict_at))
        end as row_sig,
        -- API fixtures whose source versions control the reason besides the link's own: for
        -- an unlinked FD record every API fixture it was compared with (match, reversed or
        -- another date); for an unestablished API fixture with one FD candidate, that record's
        -- other same-date candidates and an API fixture already linked to it
        case
            when r.link_kind = 'fd_record' and r.link_state <> 'linked_to_api' then fe.cand_fixture_ids
            when r.link_kind = 'api_anchor' and r.established_at is null then
                nullif(array(select distinct x
                             from unnest(coalesce(rfe.match_fixture_ids, array[]::bigint[])
                                         || array[rce.fixture_id]) as x
                             where x is not null and x <> r.fixture_id
                             order by 1), array[]::bigint[])
        end as compared_fixture_ids,
        -- FD records whose source versions control the reason besides the link's own: for an
        -- unlinked FD record with one API candidate, that fixture's other same-date FD
        -- candidates and an FD record already linked to it ([scope, record key] pairs)
        case when r.link_kind = 'fd_record' and r.link_state <> 'linked_to_api' then
            (select jsonb_agg(y.k order by y.k ->> 0, y.k ->> 1)
             from (select distinct k
                   from jsonb_array_elements(
                            coalesce(rae.cand_fd_keys, '[]'::jsonb)
                            || case when rcf.fd_record_key is not null
                                    then jsonb_build_array(jsonb_build_array(rcf.fd_scope_key, rcf.fd_record_key))
                                    else '[]'::jsonb end) as k
                   where k <> jsonb_build_array(r.fd_scope_key, r.fd_record_key)) as y)
        end as compared_fd_keys
    from (select * from fl_api_rows union all select * from fl_fd_rows) as r
    left join fl_fd_cand_evidence as fe
        on r.link_kind = 'fd_record' and fe.eval_at = r.eval_at
        and fe.fd_scope_key = r.fd_scope_key and fe.fd_record_key = r.fd_record_key
    left join fl_api_cand_evidence as ae
        on r.link_kind = 'api_anchor' and ae.eval_at = r.eval_at and ae.fixture_id = r.fixture_id
    left join fl_fx_versions as xv
        on r.link_kind = 'api_anchor' and xv.eval_at = r.eval_at and xv.fixture_id = r.fixture_id
    -- reverse uniqueness of an unestablished API fixture with exactly one FD candidate
    left join fl_fd_cand_evidence as rfe
        on r.link_kind = 'api_anchor' and r.established_at is null and r.candidate_count = 1
        and rfe.eval_at = r.eval_at and rfe.fd_scope_key = r.fd_scope_key and rfe.fd_record_key = r.fd_record_key
    left join fl_established as rce
        on r.link_kind = 'api_anchor' and r.established_at is null and r.candidate_count = 1
        and rce.fd_scope_key = r.fd_scope_key and rce.fd_record_key = r.fd_record_key
        and rce.fixture_id <> r.fixture_id and rce.first_strict_at <= r.eval_at
    -- reverse uniqueness of an unlinked FD record with exactly one API candidate
    left join fl_api_cand_evidence as rae
        on r.link_kind = 'fd_record' and r.link_state <> 'linked_to_api' and r.candidate_count = 1
        and rae.eval_at = r.eval_at and rae.fixture_id = r.fixture_id
    left join fl_established as rcf
        on r.link_kind = 'fd_record' and r.link_state <> 'linked_to_api' and r.candidate_count = 1
        and rcf.fixture_id = r.fixture_id and rcf.first_strict_at <= r.eval_at
        and not (rcf.fd_scope_key = r.fd_scope_key and rcf.fd_record_key = r.fd_record_key)
),

fl_marked as (
    select e.*,
        lag(e.row_sig) over w as prev_row_sig,
        lag(e.reval_raw) over w as prev_reval_raw
    from fl_evals as e
    window w as (partition by e.link_id order by e.eval_at)
),

fl_emitted as (
    select m.*,
        m.link_id || '@' || to_char(m.eval_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as row_key,
        lag(m.state_sig) over (partition by m.link_id order by m.eval_at) as prev_state_sig,
        lead(m.eval_at) over (partition by m.link_id order by m.eval_at) as next_eval_at,
        row_number() over (partition by m.link_id order by m.eval_at) as history_seq
    from fl_marked as m
    where m.prev_row_sig is distinct from m.row_sig
),

-- contributors -------------------------------------------------------------------------------
-- API fixture observations at a point: list records (selected, other candidates, absences with
-- their complete-list check) and the detail, each with its successful check as of then.
fl_api_obs as (
    select v.eval_at, v.fixture_id,
           case when v.record_type = 'fixture_detail' then 'api_detail'
                when v.change = 'absent' then 'api_list_absent'
                when v.version_id = i.list_version_id then 'api_list'
                else 'api_list_candidate' end as role,
           'api_football'::text as provider, v.record_type as source_record_type,
           v.scope_key as source_scope_key, v.record_key as source_record_key, v.version_id,
           v.payload_hash,
           case when v.change = 'absent' then 'scope_last_complete_check'
                else 'record_last_successful_check' end as check_basis,
           case when v.change = 'absent' then sc.fetched_at else v.last_checked_at end as last_checked_at,
           case when v.change = 'absent' then sc.snapshot_id else v.last_check_snapshot_id end
               as last_check_snapshot_id
    from (select distinct on (eval_at, version_id) * from fa_api_v order by eval_at, version_id, part) as v
    left join fa_api_identity as i on i.eval_at = v.eval_at and i.fixture_id = v.fixture_id
    left join fa_ck_scope as sc
        on v.change = 'absent' and sc.provider = 'api_football'
        and sc.cover = 'fixture|' || v.scope_key and {{ football_check_at('sc', 'v.eval_at') }}
),

-- FD record observations at a point, each with its successful check as of then.
fl_fd_obs as (
    select f.eval_at, f.fd_scope_key, f.fd_record_key, 'football_data'::text as provider,
           'match'::text as source_record_type, f.version_id, f.payload_hash,
           case when f.present then 'record_last_successful_check' else 'scope_last_complete_check' end as check_basis,
           case when f.present then f.last_checked_at else sc.fetched_at end as last_checked_at,
           case when f.present then f.last_check_snapshot_id else sc.snapshot_id end as last_check_snapshot_id,
           f.fd_home_team_name, f.fd_away_team_name, f.present
    from fa_fd as f
    left join fa_ck_scope as sc
        on not f.present and sc.provider = 'football_data'
        and sc.cover = 'match|' || f.fd_scope_key and {{ football_check_at('sc', 'f.eval_at') }}
),

fl_row_fixtures as (
    select e.row_key, e.eval_at, e.fixture_id, case when e.link_kind = 'api_anchor' then 'api' else 'candidate' end as rel
    from fl_emitted as e where e.fixture_id is not null
    union
    select e.row_key, e.eval_at, k, 'candidate'
    from fl_emitted as e
    cross join lateral unnest(coalesce(e.compared_fixture_ids, array[]::bigint[])) as k
),

fl_row_fd as (
    select e.row_key, e.eval_at, e.fd_scope_key, e.fd_record_key,
           case when e.link_kind = 'fd_record' then 'fd_match' else 'fd_match' end as rel
    from fl_emitted as e where e.fd_record_key is not null
    union
    select e.row_key, e.eval_at, split_part(k, '|', 1), substr(k, strpos(k, '|') + 1), 'fd_candidate'
    from fl_emitted as e
    cross join lateral unnest(coalesce(e.candidate_keys, array[]::text[])) as k
    where e.link_kind = 'api_anchor'
    union
    select e.row_key, e.eval_at, k ->> 0, k ->> 1, 'fd_candidate'
    from fl_emitted as e
    cross join lateral jsonb_array_elements(coalesce(e.compared_fd_keys, '[]'::jsonb)) as k
),

fl_obs as (
    select r.row_key, o.role, o.provider, o.source_record_type, o.source_scope_key,
           o.source_record_key, o.version_id, o.payload_hash, o.check_basis, o.last_checked_at,
           o.last_check_snapshot_id
    from fl_row_fixtures as r
    join fl_api_obs as o on o.eval_at = r.eval_at and o.fixture_id = r.fixture_id
    union all
    select r.row_key, r.rel, o.provider, o.source_record_type, o.fd_scope_key, o.fd_record_key,
           o.version_id, o.payload_hash, o.check_basis, o.last_checked_at, o.last_check_snapshot_id
    from fl_row_fd as r
    join fl_fd_obs as o
        on o.eval_at = r.eval_at and o.fd_scope_key = r.fd_scope_key and o.fd_record_key = r.fd_record_key
    union all
    -- crosswalk inputs of both names of every FD record the row depends on
    select r.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from fl_row_fd as r
    join fl_fd_obs as o
        on o.eval_at = r.eval_at and o.fd_scope_key = r.fd_scope_key and o.fd_record_key = r.fd_record_key
    join fa_xw_contrib as x
        on x.eval_at = r.eval_at and x.fd_scope_key = r.fd_scope_key
        and x.fd_team_name in (o.fd_home_team_name, o.fd_away_team_name)
    union all
    -- the API fixture list of the competition-season: uniqueness and "no candidate" rest on it
    select e.row_key, 'api_fixture_scope', 'api_football', 'fixture',
           'league=' || e.competition_id || '/season=' || e.season_year, null, null, null,
           'scope_last_complete_check', sc.fetched_at, sc.snapshot_id
    from fl_emitted as e
    left join fa_ck_scope as sc
        on sc.provider = 'api_football'
        and sc.cover = 'fixture|league=' || e.competition_id || '/season=' || e.season_year
        and {{ football_check_at('sc', 'e.eval_at') }}
    where e.competition_id is not null and e.link_state <> 'linked_to_api'
    union all
    -- an API link's FD side: the mapped FD scopes of its competition-season (their scope map
    -- inputs and complete match checks), or the scope map register's complete read when none
    select e.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from fl_emitted as e
    join fa_scope_map as m
        on m.eval_at = e.eval_at and m.competition_id = e.competition_id
        and m.season_year = e.season_year and m.mapping_state = 'mapped'
    join fa_scope_state as s on s.eval_at = e.eval_at and s.fd_scope_key = m.fd_scope_key
    cross join lateral (
        select 'scope_map_row' as role, 'reference' as provider, s.register_name as source_record_type,
               s.scope_key as source_scope_key, s.record_key as source_record_key, s.version_id,
               s.payload_hash, 'record_last_successful_check' as check_basis, s.last_checked_at,
               s.last_check_snapshot_id
    ) as x
    where e.link_kind = 'api_anchor'
    union all
    select e.row_key, 'fd_match_scope', 'football_data', 'match', m.fd_scope_key, null, null, null,
           'scope_last_complete_check', sc.fetched_at, sc.snapshot_id
    from fl_emitted as e
    join fa_scope_map as m
        on m.eval_at = e.eval_at and m.competition_id = e.competition_id
        and m.season_year = e.season_year and m.mapping_state = 'mapped'
    left join fa_ck_scope as sc
        on sc.provider = 'football_data' and sc.cover = 'match|' || m.fd_scope_key
        and {{ football_check_at('sc', 'e.eval_at') }}
    where e.link_kind = 'api_anchor'
    union all
    select e.row_key, 'scope_map_register_scope', 'reference', 'competition_scopes',
           'competition_scopes', null, null, null, 'scope_last_complete_check', sc.fetched_at,
           sc.snapshot_id
    from fl_emitted as e
    left join fa_ck_scope as sc
        on sc.provider = 'reference' and sc.cover = 'competition_scopes|competition_scopes'
        and {{ football_check_at('sc', 'e.eval_at') }}
    where e.link_kind = 'api_anchor' and e.link_reason = 'no_mapped_fd_scope'
),

-- A link established earlier keeps the proof of its establishment: the observations of the
-- establishing evaluation (roles origin_*), next to the current ones.
fl_origin as (
    select e.row_key, (select string_agg('origin_' || x, '+' order by x) from unnest(string_to_array(o.role, '+')) as x) as role, o.provider, o.source_record_type,
           o.source_scope_key, o.source_record_key, o.version_id, o.payload_hash, o.check_basis,
           o.last_checked_at, o.last_check_snapshot_id
    from fl_emitted as e
    join fl_emitted as est
        on est.link_id = 'lnk:' || e.fixture_id and est.eval_at = e.established_at
    join fl_obs as o on o.row_key = est.row_key
    where e.established_at is not null and e.established_at < e.eval_at
       or (e.link_kind = 'fd_record' and e.link_state = 'linked_to_api')
),

fl_contrib_rows as (
    select * from fl_obs
    union all
    select * from fl_origin
),

fl_lineage as (
    {{ plumber_lineage('fl_contrib_rows') }}
)

select
    e.row_key,
    e.link_id,
    e.history_seq,
    e.eval_at as valid_from,
    e.next_eval_at as valid_to,
    (e.next_eval_at is null) as is_current,
    case when e.history_seq = 1 then 'first'
         when e.prev_state_sig is distinct from e.state_sig then 'state_changed'
         else 'inputs_changed_state_same' end as change_kind,
    'observation_point'::text as evaluation_basis,
    'R-MATCH-10@2'::text as derivation_rule,
    e.link_kind,
    e.fixture_id,
    e.fd_scope_key,
    e.fd_record_key,
    e.link_state,
    e.link_reason,
    case when e.reval_raw = 'revalidated' and e.prev_reval_raw = 'current_disagreement'
         then 'cleared_after_revalidation' else e.reval_raw end as revalidation_state,
    e.established_at,
    e.api_identity_state,
    e.list_record_count,
    e.competition_id,
    e.season_year,
    e.api_home_team_id,
    e.api_away_team_id,
    e.kickoff_date_utc,
    e.fd_date,
    e.fd_eligibility,
    e.home_mapping_state,
    e.away_mapping_state,
    e.fd_mapped_home_team_id,
    e.fd_mapped_away_team_id,
    e.candidate_count,
    e.candidate_keys,
    e.compared_fixture_ids,
    e.compared_fd_keys,
    e.list_version_id,
    e.detail_version_id,
    e.fd_version_id,
    e.scope_map_version_id,
    e.scope_map_declaration_version_id,
    e.home_alias_version_id,
    e.home_alias_declaration_version_id,
    e.away_alias_version_id,
    e.away_alias_declaration_version_id,
    e.home_alias_reviewer,
    e.home_alias_reviewed_at,
    e.away_alias_reviewer,
    e.away_alias_reviewed_at,
    coalesce(g.contributors, '[]'::jsonb) as contributors,
    coalesce(g.input_set_hash, {{ plumber_sha256("''") }}) as input_set_hash,
    g.input_observation_fingerprint,
    coalesce(g.contributor_count, 0) as contributor_count,
    g.unknown_required_contributor_count,
    g.oldest_contributor_last_checked_at
from fl_emitted as e
left join fl_lineage as g on g.row_key = e.row_key
