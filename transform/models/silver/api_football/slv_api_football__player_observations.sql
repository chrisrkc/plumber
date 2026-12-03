{{ plumber_model(requires_sources=['api_football']) }}
-- Model 10 (class S): one row per player observation of the current fixture detail,
-- players[team_block_ordinal].players[player_ordinal]. Grain key: version_id +
-- team_block_ordinal + player_ordinal (R-ID-01). Observations are never merged or matched to
-- persons here: a positive player id is a source-qualified reference (player_ref), anything
-- else stays unresolved (R-ID-02/03, R-VAL-04). Statistics come from statistics[0] and are
-- typed only when the observation has exactly one statistics block (R-VAL-06,
-- stats_shape_state); raw values are kept either way. Every registered stat has <col>_raw,
-- <col> (lossless typed: no cap, fill, rounding or clipping; a fractional value for an integer
-- field is cast_failed) and <col>_state. Minutes are kept as reported (R-PART-07). Ratings keep
-- their native precision (no rounding or calibration; scale unverified): a nonzero observed
-- rating is rating_usable as a provider estimate, a zero is kept and rating_zero_unresolved
-- (held from standard averages and rankings; R-SEM-11), anything else rating_unknown;
-- passes.accuracy is kept as the
-- typed raw count (inferred completed passes, never a percent; the inferred clean measures
-- belong to a later derived model, R-SEM-04/05). Unregistered stat keys stay raw in
-- extra_stats_raw (R-REG-01).
{%- set registry = api_player_stat_registry() %}
with details as (
    {{ plumber_versions('api_football', 'fixture_detail') }}
),

blocks as (
    select d.*, b.value as block, b.ordinality - 1 as team_block_ordinal,
           {{ plumber_json_typed("(d.payload #> '{teams,home,id}')", 'integer') }} as fixture_home_team_id,
           {{ plumber_json_typed("(d.payload #> '{teams,away,id}')", 'integer') }} as fixture_away_team_id
    from details as d
    cross join lateral jsonb_array_elements({{ api_array("(d.payload -> 'players')") }})
        with ordinality as b(value, ordinality)
),

observations as (
    select b.*, o.value as obs, o.ordinality - 1 as player_ordinal,
           {{ plumber_json_typed("(b.block #> '{team,id}')", 'integer') }} as team_id,
           case when jsonb_typeof(o.value -> 'statistics') = 'array'
                then o.value #> '{statistics,0}' end as s0,
           {{ api_array_length("(o.value -> 'statistics')") }} as statistics_block_count
    from blocks as b
    cross join lateral jsonb_array_elements({{ api_array("(b.block -> 'players')") }})
        with ordinality as o(value, ordinality)
),

shaped as (
    select o.*,
        case
            when not (jsonb_typeof(o.obs) = 'object' and o.obs ? 'statistics') then 'statistics_absent'
            when jsonb_typeof(o.obs -> 'statistics') <> 'array' then 'statistics_invalid'
            when o.statistics_block_count = 1 and jsonb_typeof(o.s0) = 'object' then 'shape_ok'
            else 'unexpected_block_count'
        end as stats_shape_state
    from observations as o
)

select
    version_id,
    team_block_ordinal,
    player_ordinal,
    {{ plumber_key_id('source_record_key') }} as fixture_id,
    team_id,
    {{ plumber_json_state("(block -> 'team')", 'id', 'integer') }} as team_id_state,
    case when team_id is null then 'unknown'
         when team_id in (fixture_home_team_id, fixture_away_team_id) then 'in_fixture'
         else 'not_in_fixture' end as team_in_fixture,
    obs #> '{player,id}' as player_id_raw,
    {{ plumber_ref("(obs #> '{player,id}')") }} as player_ref,
    {{ plumber_ref_state("(obs #> '{player,id}')") }} as identity_state,
    'api_football'::text as player_ref_provider,
    {{ plumber_json_typed("(obs #> '{player,name}')", 'text') }} as player_name,
    statistics_block_count,
    stats_shape_state,
    {%- for path, col, target, unit, kind, definition, use in registry %}
    {%- set parent = "(s0 #> '{" ~ (path[:-1] | join(',')) ~ "}')" if path | length > 1 else 's0' %}
    {{ plumber_get(parent, path[-1]) }} as {{ col }}_raw,
    case when stats_shape_state = 'shape_ok'
        then {{ plumber_json_typed(plumber_get(parent, path[-1]), target) }} end as {{ col }},
    case when stats_shape_state = 'shape_ok'
        then {{ plumber_json_state(parent, path[-1], target) }} else 'held_shape' end as {{ col }}_state,
    {%- endfor %}
    case
        when stats_shape_state <> 'shape_ok' then 'held_shape'
        when {{ plumber_json_typed("(s0 #> '{games,rating}')", 'numeric') }} = 0 then 'rating_zero_unresolved'
        when {{ plumber_json_typed("(s0 #> '{games,rating}')", 'numeric') }} is null then 'rating_unknown'
        else 'rating_usable'
    end as rating_use_status,
    (
        select jsonb_object_agg(e.key, e.rest)
        from (
            select x.key,
                case x.key
                {%- set tops = [] %}
                {%- for path, col, target, unit, kind, definition, use in registry %}
                    {%- if path | length > 1 and path[0] not in tops %}{% do tops.append(path[0]) %}{% endif %}
                {%- endfor %}
                {%- for top in tops %}
                    when '{{ top }}' then case when jsonb_typeof(x.value) = 'object'
                        then x.value - array[{% for path, col, target, unit, kind, definition, use in registry if path[0] == top and path | length > 1 %}'{{ path[1] }}'{% if not loop.last %}, {% endif %}{% endfor %}]
                        else x.value end
                {%- endfor %}
                    else x.value
                end as rest,
                x.key in ({% for path, col, target, unit, kind, definition, use in registry if path | length == 1 %}'{{ path[0] }}'{% if not loop.last %}, {% endif %}{% endfor %}) as is_leaf
            from jsonb_each(case when jsonb_typeof(s0) = 'object' then s0 else '{}'::jsonb end) as x
        ) as e
        where not e.is_leaf and e.rest <> '{}'::jsonb
    ) as extra_stats_raw,
    provider, source_record_type, source_scope_key, source_record_key, payload_hash,
    version_first_observed_at, record_last_checked_at, record_check_state
from shaped
