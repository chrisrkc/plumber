{{ plumber_model(requires_sources=['api_football', 'football_data', 'reference']) }}
-- Cross-provider team statistics (class D, R-RESULT-10, R-SEM-09): one row per linked API fixture
-- x side x compared measure. Grain key: row_key 'tsc:<fixture_id>/<side>/<measure>'. The API
-- team statistic (primary for API-based analyses) and the Football-Data side figure stay
-- provider-specific: compared only, never filled, averaged or swapped. The FD record is the
-- link's established record; sides follow the link's oriented pair (FD home = API home team).
-- comparison: agree | disagree (which provider is wrong is not identified) |
-- not_comparable_<reason> (link not linked, an orientation restriction of the fixture in the
-- shared use context: home/away sides are an oriented use, API value not usable, FD value not
-- usable, several API rows). Measures: shots (Total Shots / HS, AS), shots_on_target (Shots on Goal / HST, AST),
-- fouls (Fouls / HF, AF), corners (Corner Kicks / HC, AC), yellow_cards, red_cards (HY/AY, HR/AR).
-- Definitions may differ between providers; an agreement is not a definition certification.
-- Lineage: the API team statistic rows' contributors, the FD value row's contributors and the
-- link's contributors.
{%- set pairs = [('shots', 'total_shots', 'S'), ('shots_on_target', 'shots_on_goal', 'ST'),
                 ('fouls', 'fouls', 'F'), ('corners', 'corner_kicks', 'C'),
                 ('yellow_cards', 'yellow_cards', 'Y'), ('red_cards', 'red_cards', 'R')] %}
with links as (
    select link_id, fixture_id, fd_scope_key, fd_record_key, link_state, link_reason, api_home_team_id,
           api_away_team_id, contributors
    from {{ ref('slv_football__fixture_links') }}
    where link_kind = 'api_anchor' and fd_record_key is not null
),

pairs as (
    select * from (values
    {%- for measure, stat_type, stem in pairs %}
        ('{{ measure }}', '{{ stat_type }}', '{{ stem }}'){% if not loop.last %},{% endif %}
    {%- endfor %}
    ) as p(measure, api_stat_type, fd_stem)
),

sides as (
    select l.*, s.side, case s.side when 'home' then l.api_home_team_id else l.api_away_team_id end as team_id,
           case s.side when 'home' then 'H' else 'A' end as fd_prefix
    from links as l
    cross join (values ('home'), ('away')) as s(side)
),

api as (
    select fixture_id, team_id, stat_type, count(*) as api_rows,
           min(stat_value) filter (where stat_use = 'usable') as api_value,
           min(stat_use) as api_use
    from {{ ref('slv_football__team_measurements') }}
    group by 1, 2, 3
),

fd as (
    select * from {{ ref('slv_football__fd_value_uses') }} where value_kind = 'measure'
),

rows_out as (
    select
        'tsc:' || s.fixture_id || '/' || s.side || '/' || p.measure as row_key,
        'R-RESULT-10@1'::text as derivation_rule,
        s.fixture_id, s.side, s.team_id, p.measure, s.link_id, s.link_state,
        s.fd_scope_key, s.fd_record_key, s.fd_prefix || p.fd_stem as fd_header,
        a.api_value, a.api_use, a.api_rows,
        f.value as fd_value, f.value_use as fd_use, f.row_key as fd_row_key,
        case
            when s.link_state <> 'linked' then 'not_comparable_link_' || s.link_state
            when coalesce(uc.home_away_use, 'context_missing') <> 'usable'
                then 'not_comparable_orientation_' || coalesce(uc.home_away_use, 'context_missing')
            when a.api_rows is null then 'not_comparable_api_missing'
            when a.api_rows > 1 then 'not_comparable_api_rows_ambiguous'
            when a.api_value is null then 'not_comparable_api_' || a.api_use
            when f.row_key is null then 'not_comparable_fd_missing'
            when f.value_use <> 'usable' then 'not_comparable_fd_' || f.value_use
            when a.api_value = f.value then 'agree'
            else 'disagree'
        end as comparison,
        'api_football'::text as primary_provider
    from sides as s
    cross join pairs as p
    left join {{ ref('slv_football__fixture_use_context') }} as uc on uc.fixture_id = s.fixture_id
    left join api as a on a.fixture_id = s.fixture_id and a.team_id = s.team_id and a.stat_type = p.api_stat_type
    left join fd as f
        on f.fd_scope_key = s.fd_scope_key and f.fd_record_key = s.fd_record_key
        and f.source_header = s.fd_prefix || p.fd_stem
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join links as l on l.link_id = o.link_id
    cross join lateral {{ plumber_contributors_of('l.contributors', 'x') }}
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join pairs as p on p.measure = o.measure
    join {{ ref('slv_football__team_measurements') }} as t
        on t.fixture_id = o.fixture_id and t.team_id = o.team_id and t.stat_type = p.api_stat_type
    cross join lateral {{ plumber_contributors_of('t.contributors', 'x') }}
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join fd as f on f.row_key = o.fd_row_key
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
