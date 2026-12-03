-- What: Conformed football (API-Football + Football-Data + reference registers) macros:
--     football_name_norm(expr)     conservative deterministic team-name normal form
--     football_asof(all_points)    the as-of evaluation chain (CTE list, prefix fa_) shared by
--                                  the competition scope map, the team crosswalk and the link
--                                  history: inputs valid at each evaluation point, the scope
--                                  map, API team candidates, FD records, the crosswalk, the
--                                  API fixture identity attributes and every crosswalk input
--                                  observation (with its check) as of that point
--     football_check_intervals / football_scope_check_intervals / football_check_at
--                                  successful record checks and complete-scope checks as
--                                  intervals, so the check as of any point is exact
--     football_link_id_fd(scope, key)  link id of an FD record without an established link
-- Evaluation points (R-MATCH-10, ADR 0021): every relevant observation at its own Bronze time,
--   per competition-season partition (links only compare records of one competition-season):
--   API fixture list/detail versions (absences included) and their successful checks (an
--   unchanged recheck can flip list/detail recency), team list versions (absences included) and
--   the team list's complete-scope checks, FD match versions of
--   the partition's FD scopes, and in every partition team alias / competition scope rows,
--   their register declarations and successful reads. With all_points=false: the latest
--   successful check of any input source only (the current state). At a point, a version is
--   valid when observed at or before it and not superseded by then; a record's check is its
--   latest successful check at or before it; a register row is usable only under the register
--   declaration valid then and read under that exact declaration, as in
--   macros/plumber_reference.sql. Nothing is evaluated at build or query time, so history is
--   reproducible from Bronze. Only distinct Bronze times exist: two observations at the same
--   fetch time are one point (no sub-timestamp order is invented).
-- Why: docs/contracts/silver-cleaning.md (conformed stage): one code path for the current
--   crosswalk and links and their history, so they cannot disagree; historical aliases and
--   scope mappings apply only when their versions were valid then.
-- Component: dbt macros (Postgres SQL).
-- Used by: models/silver/football/*.sql.
-- Uses: source('api_football'|'football_data'|'reference', ...); plumber_values.sql,
--   plumber_silver.sql, plumber_football_data.sql.

{#- Lower case, Latin accents folded, punctuation and white space runs to one space, trimmed;
    null when nothing is left. Letters outside the folding table are kept as they are (never
    dropped), so normalisation can fail to match but never merges unrelated names. -#}
{% macro football_name_norm(expr) -%}
    {%- set groups = [
        ('àáâãäåāăąÀÁÂÃÄÅĀĂĄ', 'a'), ('çćĉċčÇĆĈĊČ', 'c'), ('ďđĎĐ', 'd'),
        ('èéêëēĕėęěÈÉÊËĒĔĖĘĚ', 'e'), ('ĝğġģĜĞĠĢ', 'g'), ('ĥħĤĦ', 'h'),
        ('ìíîïĩīĭįıÌÍÎÏĨĪĬĮİ', 'i'), ('ĵĴ', 'j'), ('ķĶ', 'k'), ('ĺļľŀłĹĻĽĿŁ', 'l'),
        ('ñńņňÑŃŅŇ', 'n'), ('òóôõöøōŏőÒÓÔÕÖØŌŎŐ', 'o'), ('ŕŗřŔŖŘ', 'r'),
        ('śŝşšșŚŜŞŠȘ', 's'), ('ţťŧțŢŤŦȚ', 't'), ('ùúûüũūŭůűųÙÚÛÜŨŪŬŮŰŲ', 'u'),
        ('ŵŴ', 'w'), ('ýÿŷÝŸŶ', 'y'), ('źżžŹŻŽ', 'z')] -%}
    {%- set ns = namespace(src='', dst='') -%}
    {%- for chars, letter in groups -%}
        {%- set ns.src = ns.src ~ chars -%}
        {%- set ns.dst = ns.dst ~ (letter * (chars | length)) -%}
    {%- endfor -%}
    nullif(btrim(regexp_replace(
        translate(
            replace(replace(replace(replace(replace(replace(lower({{ expr }}),
                'æ', 'ae'), 'Æ', 'ae'), 'œ', 'oe'), 'Œ', 'oe'), 'ß', 'ss'), 'ẞ', 'ss'),
            '{{ ns.src }}', '{{ ns.dst }}'),
        '[[:space:][:punct:]’‘“”„´`–—]+', ' ', 'g')), '')
{%- endmacro %}


{% macro football_link_id_fd(scope_key, record_key) -%}
    ('lnk:fd/' || {{ scope_key }} || '/' || left({{ plumber_sha256(record_key) }}, 16))
{%- endmacro %}


{#- Version validity at evaluation point `t` (alias `v` of a <source>_versions table). -#}
{% macro football_valid_at(v, t) -%}
    ({{ v }}.observed_at <= {{ t }} and ({{ v }}.valid_to is null or {{ v }}.valid_to > {{ t }}))
{%- endmacro %}


{#- Required register columns (declaration must list them) of the registers used here. -#}
{% macro football_register_required(register) -%}
    {%- if register == 'team_aliases' -%}
        {{ return(['fd_scope_key', 'fd_team_name', 'api_team_id', 'status']) }}
    {%- elif register == 'competition_scopes' -%}
        {{ return(['fd_scope_key', 'fd_division', 'fd_season_start', 'competition_id',
                   'season_year', 'mapping_version', 'status', 'reviewer', 'reviewed_at']) }}
    {%- else -%}
        {{ exceptions.raise_compiler_error("football_register_required: " ~ register) }}
    {%- endif -%}
{%- endmacro %}


{#- Successful-check intervals of records (valid snapshots whose records include them): each
    check holds from its fetch time until the record's next check. A record's check as of t is
    the interval containing t; none = unknown (never filled from another clock). -#}
{% macro football_check_intervals(src, record_types, with_declaration=false) -%}
select c.*,
       lead(c.fetched_at) over (partition by c.record_type, c.scope_key, c.record_key
                                order by c.fetched_at, c.snapshot_id) as next_at
from (
    select distinct r.record_type, r.scope_key, r.record_key, r.fetched_at, r.snapshot_id
    {%- if with_declaration %},
           case when pg_input_is_valid(s.params ->> 'declaration', 'jsonb')
                then (s.params ->> 'declaration')::jsonb end as observed_declaration
    {%- endif %}
    from {{ source(src, 'records') }} as r
    join {{ source(src, 'snapshots') }} as s on s.snapshot_id = r.snapshot_id and s.valid
    where r.record_type in ({% for t in record_types %}'{{ t }}'{% if not loop.last %}, {% endif %}{% endfor %})
) as c
{%- endmacro %}


{#- Complete-scope check intervals (valid snapshots covering record_type|scope). -#}
{% macro football_scope_check_intervals(src) -%}
select c.*,
       lead(c.fetched_at) over (partition by c.cover order by c.fetched_at, c.snapshot_id) as next_at
from (
    select distinct '{{ src }}'::text as provider, x.value #>> '{}' as cover, s.fetched_at, s.snapshot_id
    from {{ source(src, 'snapshots') }} as s
    cross join lateral jsonb_array_elements(
        case when jsonb_typeof(s.covers) = 'array' then s.covers else '[]'::jsonb end) as x
    where s.valid
) as c
{%- endmacro %}


{#- `c` (a check interval) holds at evaluation point `t`. -#}
{% macro football_check_at(c, t) -%}
    ({{ c }}.fetched_at <= {{ t }} and ({{ c }}.next_at is null or {{ c }}.next_at > {{ t }}))
{%- endmacro %}


{% macro football_asof(all_points=true) -%}
-- Thin typed projections of every relevant version (typed once per version, not per point).
fa_pv_api as (
    select v.version_id, v.record_type, v.scope_key, v.record_key, v.change, v.payload_hash,
           v.observed_at, v.valid_to,
           {{ plumber_key_id('v.record_key') }} as fixture_id,
           {{ plumber_json_typed("(p.payload #> '{league,id}')", 'integer') }} as competition_id,
           {{ plumber_json_typed("(p.payload #> '{league,season}')", 'integer') }} as season_year,
           {{ plumber_json_typed("(p.payload #> '{teams,home,id}')", 'integer') }} as home_team_id,
           {{ plumber_json_typed("(p.payload #> '{teams,away,id}')", 'integer') }} as away_team_id,
           {{ plumber_json_typed("(p.payload #> '{fixture,timestamp}')", 'epoch') }} as kickoff_utc
    from {{ source('api_football', 'versions') }} as v
    left join {{ source('api_football', 'payloads') }} as p on p.payload_hash = v.payload_hash
    where v.record_type in ('fixture', 'fixture_detail')
),

-- Every team list version, absences included: an absence (a team missing from a later
-- complete list, or every team of a complete empty list) ends the team's candidacy at its own
-- observation time, which is an evaluation point of its competition-season. The absence keeps
-- the last present name and id of its record (prev_*), so the crosswalk can name it as the
-- negative evidence of a lost candidate.
fa_pv_team_all as (
    select x.*,
           lag(x.team_id) over w as prev_team_id,
           lag(x.team_name_norm) over w as prev_team_name_norm
    from (
        select v.version_id, v.scope_key, v.record_key, v.change, v.payload_hash, v.observed_at,
               v.valid_to, v.version_seq,
               {{ plumber_int_or_null(plumber_scope_part('v.scope_key', 'league')) }} as competition_id,
               {{ plumber_int_or_null(plumber_scope_part('v.scope_key', 'season')) }} as season_year,
               {{ plumber_json_typed("(p.payload #> '{team,id}')", 'integer') }} as team_id,
               {{ plumber_json_typed("(p.payload #> '{team,name}')", 'text') }} as team_name,
               {{ football_name_norm(plumber_json_typed("(p.payload #> '{team,name}')", 'text')) }} as team_name_norm
        from {{ source('api_football', 'versions') }} as v
        left join {{ source('api_football', 'payloads') }} as p on p.payload_hash = v.payload_hash
        where v.record_type = 'team'
    ) as x
    window w as (partition by x.scope_key, x.record_key order by x.version_seq)
),

fa_pv_team as (
    select * from fa_pv_team_all where change <> 'absent'
),

fa_pv_fd as (
    select v.version_id, v.scope_key as fd_scope_key, v.record_key as fd_record_key,
           v.change, v.payload_hash, v.observed_at, v.valid_to,
           case when v.record_key like 'line:%' then 'positional'
                when v.record_key ~ '#[0-9]+$' then 'collision_suffix'
                else 'team_pair' end as record_key_shape,
           coalesce({{ plumber_json_typed(plumber_get('p.payload', 'HomeTeam'), 'text') }},
                    {{ plumber_json_typed(plumber_get('p.payload', 'HT'), 'text') }}) as fd_home_team_name,
           coalesce({{ plumber_json_typed(plumber_get('p.payload', 'AwayTeam'), 'text') }},
                    {{ plumber_json_typed(plumber_get('p.payload', 'AT'), 'text') }}) as fd_away_team_name,
           {{ fd_date("btrim(p.payload ->> 'Date')",
                      "(case when v.scope_key ~ '/[0-9]{4}$' then substring(v.scope_key from '/([0-9]{4})$')::int end)") }}
               as fd_date
    from {{ source('football_data', 'versions') }} as v
    left join {{ source('football_data', 'payloads') }} as p on p.payload_hash = v.payload_hash
    where v.record_type = 'match'
),

fa_pv_ref as (
    select v.version_id, v.record_type, v.scope_key, v.record_key, v.change, v.payload_hash,
           v.observed_at, v.valid_to, p.payload
    from {{ source('reference', 'versions') }} as v
    left join {{ source('reference', 'payloads') }} as p on p.payload_hash = v.payload_hash
    where v.record_type in ('team_aliases', 'competition_scopes')
       or (v.record_type = 'manifest' and v.scope_key = 'manifest'
           and v.record_key in ('team_aliases', 'competition_scopes'))
),

-- Check intervals (successful record checks) and complete-scope check intervals.
fa_ck_api as ({{ football_check_intervals('api_football', ['fixture', 'fixture_detail', 'team']) }}),
fa_ck_fd as ({{ football_check_intervals('football_data', ['match']) }}),
fa_ck_ref as ({{ football_check_intervals('reference', ['team_aliases', 'competition_scopes', 'manifest'], with_declaration=true) }}),
fa_ck_scope as (
    {{ football_scope_check_intervals('api_football') }}
    union all
    {{ football_scope_check_intervals('football_data') }}
    union all
    {{ football_scope_check_intervals('reference') }}
),

-- Partitions: an API competition-season ('c:<id>/<season>'; 'c:none' for fixtures that never
-- name one) and, for FD records whose scope is not mapped at a point, their FD scope
-- ('fd:<scope>'). A competition-season partition holds the fixtures that ever named it, its
-- team list and the FD scopes any register row (any version) ever mapped to it. Links only
-- ever compare records within one competition-season, so each partition has its own points.
fa_parts_fx as (
    select fixture_id, 'c:' || competition_id || '/' || season_year as part
    from fa_pv_api
    where fixture_id is not null and competition_id is not null and season_year is not null
    union
    select fixture_id, 'c:none'
    from fa_pv_api as v
    where fixture_id is not null
    group by fixture_id
    having bool_and(competition_id is null or season_year is null)
),

fa_parts_fd as (
    select distinct fd_scope_key, 'fd:' || fd_scope_key as part from fa_pv_fd
    union
    select distinct f.fd_scope_key,
           'c:' || {{ plumber_json_typed(plumber_get('r.payload', 'competition_id'), 'integer') }}
           || '/' || {{ plumber_json_typed(plumber_get('r.payload', 'season_year'), 'integer') }}
    from (select distinct fd_scope_key from fa_pv_fd) as f
    join fa_pv_ref as r
        on r.record_type = 'competition_scopes'
        and {{ plumber_json_typed(plumber_get('r.payload', 'fd_scope_key'), 'text') }} = f.fd_scope_key
    where {{ plumber_json_typed(plumber_get('r.payload', 'competition_id'), 'integer') }} is not null
      and {{ plumber_json_typed(plumber_get('r.payload', 'season_year'), 'integer') }} is not null
),

fa_parts as (
    select part from fa_parts_fx
    union select part from fa_parts_fd
    union select distinct 'c:' || competition_id || '/' || season_year from fa_pv_team_all
    where competition_id is not null and season_year is not null
),

{%- if all_points %}
-- Evaluation points of a partition: every observation that can change a link input there,
-- each at its own Bronze time: API fixture list/detail versions (absences included) and their
-- successful checks (an unchanged recheck can flip list/detail recency), team list versions, FD
-- match versions of the partition's FD scopes, and, in every partition, team alias and
-- competition scope rows, their register declarations and their successful reads (a read
-- under a new declaration makes a row usable or not). No build or query time.
fa_ref_times as (
    select observed_at as t from fa_pv_ref
    union
    select fetched_at from fa_ck_ref
),

fa_points as (
    select x.part, v.observed_at as eval_at
    from fa_pv_api as v join fa_parts_fx as x on x.fixture_id = v.fixture_id
    union
    select x.part, c.fetched_at
    from fa_ck_api as c
    join fa_parts_fx as x on x.fixture_id = {{ plumber_key_id('c.record_key') }}
    where c.record_type in ('fixture', 'fixture_detail')
    union
    -- team list versions, absences included (a removal or a complete empty list changes the
    -- candidates with no other version), and the team list's complete-scope checks (the
    -- negative "no candidate" evidence of the crosswalk rests on them)
    select 'c:' || competition_id || '/' || season_year, observed_at
    from fa_pv_team_all where competition_id is not null and season_year is not null
    union
    select 'c:' || {{ plumber_int_or_null(plumber_scope_part("substr(c.cover, 6)", 'league')) }}
           || '/' || {{ plumber_int_or_null(plumber_scope_part("substr(c.cover, 6)", 'season')) }},
           c.fetched_at
    from fa_ck_scope as c
    where c.provider = 'api_football' and c.cover like 'team|%'
      and {{ plumber_int_or_null(plumber_scope_part("substr(c.cover, 6)", 'league')) }} is not null
      and {{ plumber_int_or_null(plumber_scope_part("substr(c.cover, 6)", 'season')) }} is not null
    union
    select x.part, v.observed_at
    from fa_pv_fd as v join fa_parts_fd as x on x.fd_scope_key = v.fd_scope_key
    union
    select p.part, r.t from fa_parts as p cross join fa_ref_times as r
),
{%- else %}
-- The current state: every partition at the latest successful check of any input source.
fa_points as (
    select p.part, m.eval_at
    from fa_parts as p
    cross join (
        select max(fetched_at) as eval_at from (
            {%- for src in ['api_football', 'football_data', 'reference'] %}
            select max(fetched_at) as fetched_at from {{ source(src, 'snapshots') }} where valid
            {%- if not loop.last %} union all{% endif %}
            {%- endfor %}
        ) as s
        having max(fetched_at) is not null
    ) as m
),
{%- endif %}

fa_eval_times as (
    select distinct eval_at from fa_points
),

-- Reference register declarations and rows valid at each point, each row with its successful
-- read as of then and the declaration it was read under.
fa_ref_decl as (
    select e.eval_at, v.record_key as register_name, v.version_id as declaration_version_id,
           v.payload_hash as declaration_payload_hash, v.payload as declaration,
           c.fetched_at as declaration_checked_at, c.snapshot_id as declaration_check_snapshot_id
    from fa_eval_times as e
    join fa_pv_ref as v on {{ football_valid_at('v', 'e.eval_at') }}
    left join fa_ck_ref as c
        on c.record_type = 'manifest' and c.scope_key = 'manifest' and c.record_key = v.record_key
        and {{ football_check_at('c', 'e.eval_at') }}
    where v.record_type = 'manifest' and v.change <> 'absent'
),

fa_ref_rows as (
    select e.eval_at, v.record_type as register_name, v.version_id, v.scope_key, v.record_key,
           v.payload_hash, v.payload, c.fetched_at as last_checked_at,
           c.snapshot_id as last_check_snapshot_id,
           d.declaration_version_id, d.declaration_payload_hash, d.declaration_checked_at,
           d.declaration_check_snapshot_id,
           case
               when d.declaration is null then 'removed_from_manifest'
               when c.observed_declaration is null then 'held_check_unknown'
               when c.observed_declaration <> d.declaration then 'held_declaration_changed'
               {%- for reg in ['team_aliases', 'competition_scopes'] %}
               when v.record_type = '{{ reg }}' and not coalesce((d.declaration -> 'columns')
                    ?& array[{% for col in football_register_required(reg) %}'{{ col }}'{% if not loop.last %}, {% endif %}{% endfor %}], false)
                   then 'held_schema_incompatible'
               {%- endfor %}
               else 'active'
           end as register_state
    from fa_eval_times as e
    join fa_pv_ref as v on {{ football_valid_at('v', 'e.eval_at') }}
    left join fa_ref_decl as d on d.eval_at = e.eval_at and d.register_name = v.record_type
    left join fa_ck_ref as c
        on c.record_type = v.record_type and c.scope_key = v.scope_key and c.record_key = v.record_key
        and {{ football_check_at('c', 'e.eval_at') }}
    where v.record_type in ('team_aliases', 'competition_scopes') and v.change <> 'absent'
),

-- Competition scope map rows (FD division/season -> API competition-season), validated.
fa_scope_rows as (
    select r.*,
           {{ plumber_json_typed(plumber_get('r.payload', 'fd_scope_key'), 'text') }} as fd_scope_key,
           {{ plumber_json_typed(plumber_get('r.payload', 'fd_division'), 'text') }} as fd_division,
           {{ plumber_json_typed(plumber_get('r.payload', 'fd_season_start'), 'integer') }} as fd_season_start,
           {{ plumber_json_typed(plumber_get('r.payload', 'competition_id'), 'integer') }} as competition_id,
           {{ plumber_json_typed(plumber_get('r.payload', 'season_year'), 'integer') }} as season_year,
           {{ plumber_json_typed(plumber_get('r.payload', 'mapping_version'), 'text') }} as mapping_version,
           {{ plumber_json_typed(plumber_get('r.payload', 'status'), 'text') }} as status,
           {{ plumber_json_typed(plumber_get('r.payload', 'reviewer'), 'text') }} as reviewer,
           {{ plumber_json_typed(plumber_get('r.payload', 'reviewed_at'), 'date_iso') }} as reviewed_at
    from fa_ref_rows as r
    where r.register_name = 'competition_scopes'
),

fa_scope_checked as (
    select s.*,
        case
            when s.register_state <> 'active' then 'register_not_active'
            when s.status = 'retired' then 'retired'
            when s.status is distinct from 'active' then 'invalid_value'
            when s.fd_scope_key is null or s.fd_division is null or s.fd_season_start is null
              or s.competition_id is null or s.season_year is null or s.mapping_version is null
                then 'invalid_value'
            when s.competition_id <= 0 then 'invalid_value'
            when s.fd_scope_key <> s.fd_division || '/' || s.fd_season_start::text then 'inconsistent_scope_key'
            when s.fd_season_start <> s.season_year then 'season_mismatch'
            when s.reviewer is null or s.reviewed_at is null then 'unreviewed'
            else 'valid'
        end as row_validity
    from fa_scope_rows as s
),

fa_scope_state as (
    select c.*,
        case
            when c.row_validity <> 'valid' then c.row_validity
            when count(*) filter (where c.row_validity = 'valid')
                     over (partition by c.eval_at, c.competition_id, c.season_year) > 1
                then 'ambiguous_target'
            else 'mapped'
        end as row_mapping_state
    from fa_scope_checked as c
    where c.fd_scope_key is not null
),

-- One row per FD scope key named by register rows at a point: mapped only when its single row
-- is valid and no other valid row maps another FD scope to the same API competition-season.
-- Two rows for one FD scope (a register declared with another key) map nothing
-- (duplicate_rows); every row stays a contributor (fa_scope_state).
fa_scope_map as (
    select eval_at, fd_scope_key,
           case when count(*) > 1 then 'duplicate_rows' else min(row_mapping_state) end as mapping_state,
           case when count(*) = 1 then min(row_validity) end as row_validity,
           case when count(*) = 1 then min(competition_id) end as competition_id,
           case when count(*) = 1 then min(season_year) end as season_year,
           case when count(*) = 1 then min(version_id) end as version_id,
           case when count(*) = 1 then min(declaration_version_id) end as declaration_version_id,
           case when count(*) = 1 then min(reviewer) end as reviewer,
           case when count(*) = 1 then min(reviewed_at) end as reviewed_at,
           case when count(*) = 1 then min(mapping_version) end as mapping_version,
           count(*) as register_row_count
    from fa_scope_state
    group by eval_at, fd_scope_key
),

-- API fixture versions valid at each point of each partition the fixture belongs to, with each
-- record's successful check as of then.
fa_api_v as (
    select e.part, e.eval_at, v.*, c.fetched_at as last_checked_at,
           c.snapshot_id as last_check_snapshot_id
    from fa_parts_fx as x
    join fa_points as e on e.part = x.part
    join fa_pv_api as v on v.fixture_id = x.fixture_id and {{ football_valid_at('v', 'e.eval_at') }}
    left join fa_ck_api as c
        on c.record_type = v.record_type and c.scope_key = v.scope_key
        and c.record_key = v.record_key and {{ football_check_at('c', 'e.eval_at') }}
),

fa_api_list as (
    select v.*,
           count(*) over (partition by v.part, v.eval_at, v.fixture_id) as list_record_count,
           row_number() over (partition by v.part, v.eval_at, v.fixture_id
                              order by v.last_checked_at desc nulls last, v.version_id) as list_rank
    from fa_api_v as v
    where v.record_type = 'fixture' and v.change <> 'absent'
),

fa_api_detail as (
    select * from fa_api_v where record_type = 'fixture_detail' and change <> 'absent'
),

fa_api_absent as (
    select distinct part, eval_at, fixture_id
    from fa_api_v
    where record_type = 'fixture' and change = 'absent'
),

-- Identity attributes at each point, with the precedence of slv_api_football__fixtures: scope
-- and teams from the list (detail when the list is missing); kickoff from the record with the
-- later successful check (tie: detail; an unknown check never outranks a known one).
fa_api_merged as (
    select
        coalesce(l.part, d.part) as part,
        coalesce(l.eval_at, d.eval_at) as eval_at,
        coalesce(l.fixture_id, d.fixture_id) as fixture_id,
        l.version_id as list_version_id,
        d.version_id as detail_version_id,
        coalesce(l.list_record_count, 0) as list_record_count,
        (l.version_id is null and a.fixture_id is not null) as absent_from_list,
        l.competition_id as l_competition_id, l.season_year as l_season_year,
        l.home_team_id as l_home_team_id, l.away_team_id as l_away_team_id,
        l.kickoff_utc as l_kickoff_utc,
        d.competition_id as d_competition_id, d.season_year as d_season_year,
        d.home_team_id as d_home_team_id, d.away_team_id as d_away_team_id,
        d.kickoff_utc as d_kickoff_utc,
        case
            when l.version_id is null then 'detail'
            when d.version_id is null then 'list'
            when l.last_checked_at is null then 'detail'
            when d.last_checked_at is null then 'list'
            when l.last_checked_at > d.last_checked_at then 'list'
            else 'detail'
        end as recency_source
    from (select * from fa_api_list where list_rank = 1) as l
    full outer join fa_api_detail as d
        on d.part = l.part and d.eval_at = l.eval_at and d.fixture_id = l.fixture_id
    left join fa_api_absent as a
        on a.part = coalesce(l.part, d.part) and a.eval_at = coalesce(l.eval_at, d.eval_at)
        and a.fixture_id = coalesce(l.fixture_id, d.fixture_id)
),

fa_api_attrs as (
    select
        m.part, m.eval_at, m.fixture_id, m.list_version_id, m.detail_version_id,
        m.list_record_count, m.absent_from_list, m.recency_source,
        case when m.list_version_id is not null then m.l_competition_id else m.d_competition_id end as competition_id,
        case when m.list_version_id is not null then m.l_season_year else m.d_season_year end as season_year,
        case when m.list_version_id is not null then m.l_home_team_id else m.d_home_team_id end as home_team_id,
        case when m.list_version_id is not null then m.l_away_team_id else m.d_away_team_id end as away_team_id,
        case when m.recency_source = 'list' then m.l_kickoff_utc else m.d_kickoff_utc end as kickoff_utc,
        -- the UTC calendar date of the instant, whatever the session time zone (R-MATCH-04)
        ((case when m.recency_source = 'list' then m.l_kickoff_utc else m.d_kickoff_utc end)
            at time zone 'UTC')::date as kickoff_date_utc,
        (m.list_version_id is not null and m.detail_version_id is not null
         and (m.l_home_team_id, m.l_away_team_id) is distinct from (m.d_home_team_id, m.d_away_team_id))
            as teams_disagree
    from fa_api_merged as m
),

fa_fx_home as (
    select fixture_id, min(part) as fallback_part from fa_parts_fx group by fixture_id
),

-- Each fixture is evaluated once per point, in its home partition: the competition-season it
-- names then, or (identity incomplete) its first partition.
fa_api_identity as (
    select a.*,
        case
            when a.list_record_count > 1 then 'multiple_list_records'
            when a.absent_from_list then 'absent_from_list'
            when a.teams_disagree then 'teams_disagree'
            when a.competition_id is null or a.season_year is null or a.home_team_id is null
              or a.away_team_id is null then 'identity_incomplete'
            else 'ok'
        end as api_identity_state
    from fa_api_attrs as a
    join fa_fx_home as h on h.fixture_id = a.fixture_id
    where a.part = case when a.competition_id is not null and a.season_year is not null
                        then 'c:' || a.competition_id || '/' || a.season_year
                        else h.fallback_part end
),

-- Fixtures known at a point: present ones in their home partition, and ones observed but present
-- in neither list nor detail (only an absence valid), in their first partition.
fa_api_known as (
    select eval_at, fixture_id from fa_api_identity
    union
    select v.eval_at, v.fixture_id
    from fa_api_v as v
    join fa_fx_home as h on h.fixture_id = v.fixture_id and h.fallback_part = v.part
    group by v.eval_at, v.fixture_id
    having bool_and(v.change = 'absent')
),

-- API team list records valid at each point of their competition-season partition: the
-- crosswalk candidates (every listed team, including teams that only play non-regular rounds).
fa_teams as (
    select e.part, e.eval_at, v.version_id, v.scope_key, v.record_key, v.payload_hash,
           v.competition_id, v.season_year, v.team_id, v.team_name, v.team_name_norm,
           c.fetched_at as last_checked_at, c.snapshot_id as last_check_snapshot_id
    from fa_points as e
    join fa_pv_team as v
        on e.part = 'c:' || v.competition_id || '/' || v.season_year
        and {{ football_valid_at('v', 'e.eval_at') }}
    left join fa_ck_api as c
        on c.record_type = 'team' and c.scope_key = v.scope_key and c.record_key = v.record_key
        and {{ football_check_at('c', 'e.eval_at') }}
),

fa_team_ids as (
    select distinct eval_at, competition_id, season_year, team_id
    from fa_teams
    where team_id > 0
),

-- Football-Data match records valid at each point (absences included: present = false), in
-- their home partition: the competition-season their scope maps to then, else their own scope.
fa_fd as (
    select e.part, e.eval_at, v.*, (v.change <> 'absent') as present,
           c.fetched_at as last_checked_at, c.snapshot_id as last_check_snapshot_id
    from fa_parts_fd as x
    join fa_points as e on e.part = x.part
    join fa_pv_fd as v on v.fd_scope_key = x.fd_scope_key and {{ football_valid_at('v', 'e.eval_at') }}
    left join fa_scope_map as m
        on m.eval_at = e.eval_at and m.fd_scope_key = v.fd_scope_key and m.mapping_state = 'mapped'
    left join fa_ck_fd as c
        on c.record_type = 'match' and c.scope_key = v.fd_scope_key and c.record_key = v.fd_record_key
        and {{ football_check_at('c', 'e.eval_at') }}
    where e.part = case when m.fd_scope_key is not null
                        then 'c:' || m.competition_id || '/' || m.season_year
                        else 'fd:' || v.fd_scope_key end
),

-- Team aliases at each point.
fa_alias as (
    select r.*,
           {{ plumber_json_typed(plumber_get('r.payload', 'fd_scope_key'), 'text') }} as fd_scope_key,
           {{ plumber_json_typed(plumber_get('r.payload', 'fd_team_name'), 'text') }} as fd_team_name,
           {{ plumber_json_typed(plumber_get('r.payload', 'api_team_id'), 'integer') }} as api_team_id,
           {{ plumber_json_typed(plumber_get('r.payload', 'status'), 'text') }} as alias_status,
           {{ plumber_json_typed(plumber_get('r.payload', 'reviewer'), 'text') }} as reviewer,
           {{ plumber_json_typed(plumber_get('r.payload', 'reviewed_at'), 'date_iso') }} as reviewed_at
    from fa_ref_rows as r
    where r.register_name = 'team_aliases'
),

-- At most one alias row per FD scope and name is used; more (a register declared with another
-- key) apply none of them (every one stays a contributor).
fa_alias_one as (
    select a.*, count(*) over (partition by a.eval_at, a.fd_scope_key, a.fd_team_name) as alias_row_count
    from fa_alias as a
    where a.fd_scope_key is not null and a.fd_team_name is not null
),

fa_fd_names as (
    select distinct f.eval_at, f.fd_scope_key, n.fd_team_name
    from fa_fd as f
    cross join lateral (values (f.fd_home_team_name), (f.fd_away_team_name)) as n(fd_team_name)
    where f.present and n.fd_team_name is not null
),

fa_xw_exact as (
    select n.eval_at, n.fd_scope_key, n.fd_team_name,
           count(distinct t.team_id) as exact_count,
           min(t.team_id) as exact_team_id,
           array_agg(distinct t.team_id order by t.team_id) filter (where t.team_id is not null)
               as exact_team_ids
    from fa_fd_names as n
    join fa_scope_map as m
        on m.eval_at = n.eval_at and m.fd_scope_key = n.fd_scope_key and m.mapping_state = 'mapped'
    left join fa_teams as t
        on t.eval_at = n.eval_at and t.competition_id = m.competition_id
        and t.season_year = m.season_year and t.team_id > 0
        and t.team_name_norm = {{ football_name_norm('n.fd_team_name') }}
    group by 1, 2, 3
),

-- Team crosswalk at each point (R-MATCH-02/03): the unique normalised exact name first, then a
-- usable reviewed alias (it can also resolve an exact-name collision); nothing else.
fa_xw as (
    select
        n.eval_at, n.fd_scope_key, n.fd_team_name,
        {{ football_name_norm('n.fd_team_name') }} as fd_team_name_norm,
        coalesce(m.mapping_state, 'no_mapping_row') as scope_mapping_state,
        m.competition_id, m.season_year,
        m.version_id as scope_map_version_id,
        m.declaration_version_id as scope_map_declaration_version_id,
        coalesce(x.exact_count, 0) as exact_candidate_count,
        x.exact_team_id,
        x.exact_team_ids,
        a.version_id as alias_version_id,
        a.declaration_version_id as alias_declaration_version_id,
        a.api_team_id as alias_team_id,
        coalesce(a.alias_row_count, 0) as alias_row_count,
        a.reviewer as alias_reviewer,
        a.reviewed_at as alias_reviewed_at,
        case
            when a.version_id is null then 'none'
            when a.alias_row_count > 1 then 'ambiguous_rows'
            when a.register_state <> 'active' then 'register_not_active'
            when a.alias_status = 'retired' then 'retired'
            when a.alias_status is distinct from 'active' or a.api_team_id is null
              or a.api_team_id <= 0 then 'invalid_value'
            when a.reviewer is null or a.reviewed_at is null then 'unreviewed'
            when m.mapping_state is distinct from 'mapped' then 'scope_not_mapped'
            when tid.team_id is null then 'target_not_in_scope'
            else 'usable'
        end as alias_state
    from fa_fd_names as n
    left join fa_scope_map as m on m.eval_at = n.eval_at and m.fd_scope_key = n.fd_scope_key
    left join fa_xw_exact as x
        on x.eval_at = n.eval_at and x.fd_scope_key = n.fd_scope_key and x.fd_team_name = n.fd_team_name
    left join (select distinct on (eval_at, fd_scope_key, fd_team_name) *
               from fa_alias_one
               order by eval_at, fd_scope_key, fd_team_name, version_id) as a
        on a.eval_at = n.eval_at and a.fd_scope_key = n.fd_scope_key and a.fd_team_name = n.fd_team_name
    left join fa_team_ids as tid
        on tid.eval_at = n.eval_at and tid.competition_id = m.competition_id
        and tid.season_year = m.season_year and tid.team_id = a.api_team_id
),

fa_crosswalk as (
    select x.*,
        case
            when x.scope_mapping_state <> 'mapped' then 'scope_not_mapped'
            when x.exact_candidate_count = 1 and x.alias_state = 'usable'
                 and x.alias_team_id <> x.exact_team_id then 'conflict_exact_alias'
            when x.exact_candidate_count = 1 then 'matched_exact'
            when x.alias_state = 'usable' then 'matched_alias'
            when x.exact_candidate_count > 1 then 'collision'
            when x.alias_state = 'target_not_in_scope' then 'alias_target_not_in_scope'
            when x.alias_state = 'retired' then 'alias_retired'
            when x.alias_state <> 'none' then 'alias_not_usable'
            else 'unmatched'
        end as mapping_state
    from fa_xw as x
),

fa_crosswalk_mapped as (
    select c.*,
        case when c.mapping_state = 'matched_exact' then c.exact_team_id
             when c.mapping_state = 'matched_alias' then c.alias_team_id end as api_team_id
    from fa_crosswalk as c
),

-- Every input observation of a crosswalk name at a point (scope map rows of its scope and
-- their declarations, every alias row for the name and its declaration, the API team records
-- of each exact candidate and of the alias target, the complete team list and FD match scope
-- checks), each with its successful check as of then: the lineage of the mapping.
fa_xw_contrib as (
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'scope_map_row' as role, 'reference' as provider,
           s.register_name as source_record_type, s.scope_key as source_scope_key,
           s.record_key as source_record_key, s.version_id, s.payload_hash,
           'record_last_successful_check' as check_basis, s.last_checked_at, s.last_check_snapshot_id
    from fa_crosswalk_mapped as x
    join fa_scope_state as s on s.eval_at = x.eval_at and s.fd_scope_key = x.fd_scope_key
    union all
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'scope_map_declaration', 'reference', 'manifest',
           'manifest', 'competition_scopes', d.declaration_version_id, d.declaration_payload_hash,
           'record_last_successful_check', d.declaration_checked_at, d.declaration_check_snapshot_id
    from fa_crosswalk_mapped as x
    join fa_ref_decl as d on d.eval_at = x.eval_at and d.register_name = 'competition_scopes'
    union all
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'alias_row', 'reference', a.register_name,
           a.scope_key, a.record_key, a.version_id, a.payload_hash, 'record_last_successful_check',
           a.last_checked_at, a.last_check_snapshot_id
    from fa_crosswalk_mapped as x
    join fa_alias_one as a
        on a.eval_at = x.eval_at and a.fd_scope_key = x.fd_scope_key and a.fd_team_name = x.fd_team_name
    union all
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'alias_declaration', 'reference', 'manifest',
           'manifest', 'team_aliases', d.declaration_version_id, d.declaration_payload_hash,
           'record_last_successful_check', d.declaration_checked_at, d.declaration_check_snapshot_id
    from fa_crosswalk_mapped as x
    join fa_ref_decl as d on d.eval_at = x.eval_at and d.register_name = 'team_aliases'
    union all
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'api_team_candidate', 'api_football', 'team',
           t.scope_key, t.record_key, t.version_id, t.payload_hash, 'record_last_successful_check',
           t.last_checked_at, t.last_check_snapshot_id
    from fa_crosswalk_mapped as x
    join fa_teams as t
        on t.eval_at = x.eval_at and t.competition_id = x.competition_id
        and t.season_year = x.season_year
        and (t.team_id = any(coalesce(x.exact_team_ids, array[]::integer[])) or t.team_id = x.alias_team_id)
    where x.scope_mapping_state = 'mapped'
    union all
    -- a team absent from the complete list as of the point whose last present name normalises
    -- to the FD name, or that the alias targets: the negative evidence of a lost candidate,
    -- with the complete team list check it rests on (no payload hash)
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'api_team_absent', 'api_football', 'team',
           t.scope_key, t.record_key, t.version_id, t.payload_hash, 'scope_last_complete_check',
           c.fetched_at, c.snapshot_id
    from fa_crosswalk_mapped as x
    join fa_pv_team_all as t
        on t.change = 'absent' and t.competition_id = x.competition_id
        and t.season_year = x.season_year and {{ football_valid_at('t', 'x.eval_at') }}
        and (t.prev_team_name_norm = x.fd_team_name_norm or t.prev_team_id = x.alias_team_id)
    left join fa_ck_scope as c
        on c.provider = 'api_football' and c.cover = 'team|' || t.scope_key
        and {{ football_check_at('c', 'x.eval_at') }}
    where x.scope_mapping_state = 'mapped'
    union all
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'api_team_scope', 'api_football', 'team',
           'league=' || x.competition_id || '/season=' || x.season_year, null, null, null,
           'scope_last_complete_check', c.fetched_at, c.snapshot_id
    from fa_crosswalk_mapped as x
    left join fa_ck_scope as c
        on c.provider = 'api_football'
        and c.cover = 'team|league=' || x.competition_id || '/season=' || x.season_year
        and {{ football_check_at('c', 'x.eval_at') }}
    where x.scope_mapping_state = 'mapped'
    union all
    select x.eval_at, x.fd_scope_key, x.fd_team_name, 'fd_match_scope', 'football_data', 'match',
           x.fd_scope_key, null, null, null, 'scope_last_complete_check', c.fetched_at, c.snapshot_id
    from fa_crosswalk_mapped as x
    left join fa_ck_scope as c
        on c.provider = 'football_data' and c.cover = 'match|' || x.fd_scope_key
        and {{ football_check_at('c', 'x.eval_at') }}
)
{%- endmacro %}
