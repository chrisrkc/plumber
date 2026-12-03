-- What: API-Football field definitions for the source-conformed Silver models: fixture attribute
--   columns (api_fixture_attrs), status and round classes, feed (array) shape states, and the
--   registered team-statistic types and player-statistic paths with their typed target, unit,
--   value kind, definition status and use status.
-- Why: one place for the generic public meaning of API-Football fields
--   (docs/contracts/silver-cleaning.md, docs/contracts/api-football.md). Unregistered fields
--   are kept raw and held (use_status raw_only), never typed by guess. Status and round
--   classes are conservative: an unseen status code or an unrecognised round label is held.
-- Component: dbt macros (Postgres SQL).
-- Used by: models/silver/api_football/*.sql.
-- Uses: macros/plumber_values.sql.

{#- Fixture block columns of one fixture or fixture_detail payload `p`, prefixed. -#}
{% macro api_fixture_attrs(p, prefix='') -%}
    {%- set f = "(" ~ p ~ " -> 'fixture')" -%}
    {%- set st = "(" ~ f ~ " -> 'status')" -%}
    {%- set lg = "(" ~ p ~ " -> 'league')" -%}
    {%- set home = "(" ~ p ~ " #> '{teams,home}')" -%}
    {%- set away = "(" ~ p ~ " #> '{teams,away}')" -%}
    {{ plumber_json_typed(plumber_get(f, 'id'), 'bigint') }} as {{ prefix }}payload_fixture_id,
    {{ plumber_json_typed(plumber_get(lg, 'id'), 'integer') }} as {{ prefix }}competition_id,
    {{ plumber_json_typed(plumber_get(lg, 'season'), 'integer') }} as {{ prefix }}season_year,
    {{ plumber_json_typed(plumber_get(lg, 'round'), 'text') }} as {{ prefix }}round_raw,
    {{ plumber_json_typed(plumber_get(home, 'id'), 'integer') }} as {{ prefix }}home_team_id,
    {{ plumber_json_typed(plumber_get(away, 'id'), 'integer') }} as {{ prefix }}away_team_id,
    {{ plumber_json_typed(plumber_get(home, 'name'), 'text') }} as {{ prefix }}home_team_name,
    {{ plumber_json_typed(plumber_get(away, 'name'), 'text') }} as {{ prefix }}away_team_name,
    {{ plumber_get(home, 'winner') }} as {{ prefix }}home_winner_raw,
    {{ plumber_get(away, 'winner') }} as {{ prefix }}away_winner_raw,
    {{ plumber_json_typed(plumber_get(f, 'timestamp'), 'epoch') }} as {{ prefix }}kickoff_utc,
    {{ plumber_json_state(f, 'timestamp', 'epoch') }} as {{ prefix }}kickoff_utc_state,
    {{ plumber_json_typed(plumber_get(f, 'date'), 'text') }} as {{ prefix }}kickoff_date_raw,
    {{ plumber_json_typed(plumber_get(f, 'timezone'), 'text') }} as {{ prefix }}source_timezone_label,
    {{ plumber_get("(" ~ f ~ " -> 'periods')", 'first') }} as {{ prefix }}period1_start_epoch_raw,
    {{ plumber_get("(" ~ f ~ " -> 'periods')", 'second') }} as {{ prefix }}period2_start_epoch_raw,
    {{ plumber_json_typed(plumber_get(st, 'short'), 'text') }} as {{ prefix }}status_short,
    {{ plumber_json_typed(plumber_get(st, 'long'), 'text') }} as {{ prefix }}status_long,
    {{ api_status_class(plumber_json_typed(plumber_get(st, 'short'), 'text')) }} as {{ prefix }}status_class,
    {{ plumber_json_typed(plumber_get(st, 'elapsed'), 'integer') }} as {{ prefix }}status_elapsed,
    {{ plumber_json_state(st, 'elapsed', 'integer') }} as {{ prefix }}status_elapsed_state,
    {{ plumber_json_typed(plumber_get(st, 'extra'), 'integer') }} as {{ prefix }}status_extra,
    {{ plumber_json_state(st, 'extra', 'integer') }} as {{ prefix }}status_extra_state,
    {{ plumber_json_typed(plumber_get(f, 'referee'), 'text') }} as {{ prefix }}referee_name_raw,
    {{ plumber_json_typed(plumber_get("(" ~ f ~ " -> 'venue')", 'id'), 'text') }} as {{ prefix }}venue_id,
    {{ plumber_json_typed(plumber_get("(" ~ f ~ " -> 'venue')", 'name'), 'text') }} as {{ prefix }}venue_name,
    {{ plumber_json_typed(plumber_get("(" ~ f ~ " -> 'venue')", 'city'), 'text') }} as {{ prefix }}venue_city,
    {{ plumber_json_typed("(" ~ p ~ " #> '{goals,home}')", 'integer') }} as {{ prefix }}goals_home,
    {{ plumber_json_typed("(" ~ p ~ " #> '{goals,away}')", 'integer') }} as {{ prefix }}goals_away
{%- endmacro %}


{#- R-SCOPE-02: observed codes mapped; anything else is unseen_code (held). -#}
{% macro api_status_class(short) -%}
    (case {{ short }}
        when 'FT' then 'completed_regulation'
        when 'AET' then 'completed_after_extra_time'
        when 'PEN' then 'completed_after_shootout'
        when 'NS' then 'scheduled'
        when 'AWD' then 'awarded'
        when 'ABD' then 'abandoned'
        else case when {{ short }} is null then 'unknown_missing' else 'unseen_code' end
    end)
{%- endmacro %}


{#- R-SCOPE-01 (conservative): 'Regular Season - <n>' is regular with round number n; any
    other label is held as unrecognized until a reviewed label mapping exists. -#}
{% macro api_round_class(round_raw) -%}
    (case when {{ round_raw }} is null then 'unknown_missing'
          when {{ round_raw }} ~ '^Regular Season - [0-9]{1,4}$' then 'regular'
          else 'unrecognized' end)
{%- endmacro %}

{% macro api_round_number(round_raw) -%}
    (case when {{ round_raw }} ~ '^Regular Season - [0-9]{1,4}$'
        then substring({{ round_raw }} from '([0-9]{1,4})$')::integer end)
{%- endmacro %}


{#- Shape of an array-valued key: detail_missing, absent_key, null, invalid, empty, non_empty. -#}
{% macro api_feed_state(p, key) -%}
    (case when {{ p }} is null then 'detail_missing'
          when not ({{ p }} ? '{{ key }}') then 'absent_key'
          when jsonb_typeof({{ p }} -> '{{ key }}') = 'null' then 'null'
          when jsonb_typeof({{ p }} -> '{{ key }}') <> 'array' then 'invalid'
          when jsonb_array_length({{ p }} -> '{{ key }}') = 0 then 'empty'
          else 'non_empty' end)
{%- endmacro %}

{% macro api_array_length(v) -%}
    (case when jsonb_typeof({{ v }}) = 'array' then jsonb_array_length({{ v }}) end)
{%- endmacro %}

{#- Elements of a jsonb value that may not be an array: none unless it is one. -#}
{% macro api_array(v) -%}
    (case when jsonb_typeof({{ v }}) = 'array' then {{ v }} else '[]'::jsonb end)
{%- endmacro %}


{#- Registered team statistic types (statistics[].statistics[].type):
    (provider type, stat_type, typed target, unit, value_kind, definition_status, use_status). -#}
{% macro api_team_stat_registry() -%}
    {{ return([
        ('Shots on Goal', 'shots_on_goal', 'integer', 'shots', 'measure', 'provider_stated', 'standard'),
        ('Shots off Goal', 'shots_off_goal', 'integer', 'shots', 'measure', 'provider_stated', 'standard'),
        ('Total Shots', 'total_shots', 'integer', 'shots', 'measure', 'provider_stated', 'standard'),
        ('Blocked Shots', 'blocked_shots', 'integer', 'shots', 'measure', 'provider_stated', 'standard'),
        ('Shots insidebox', 'shots_insidebox', 'integer', 'shots', 'measure', 'provider_stated', 'standard'),
        ('Shots outsidebox', 'shots_outsidebox', 'integer', 'shots', 'measure', 'provider_stated', 'standard'),
        ('Fouls', 'fouls', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        ('Corner Kicks', 'corner_kicks', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        ('Offsides', 'offsides', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        ('Yellow Cards', 'yellow_cards', 'integer', 'cards', 'measure', 'provider_stated', 'standard'),
        ('Red Cards', 'red_cards', 'integer', 'cards', 'measure', 'provider_stated', 'standard'),
        ('Ball Possession', 'ball_possession', 'percent', 'percent', 'measure', 'provider_stated', 'standard'),
        ('Passes %', 'passes_pct', 'percent', 'percent', 'measure', 'provider_stated', 'standard'),
        ('Total passes', 'total_passes', 'integer', 'passes', 'measure', 'provider_stated', 'standard'),
        ('Passes accurate', 'passes_accurate', 'integer', 'passes', 'measure', 'provider_stated', 'standard'),
        ('Goalkeeper Saves', 'goalkeeper_saves', 'integer', 'saves', 'measure', 'provider_stated', 'standard'),
        ('expected_goals', 'expected_goals', 'numeric', 'model_estimate_unverified_scale', 'model_estimate', 'provider_model_estimate', 'standard'),
        ('goals_prevented', 'goals_prevented', 'numeric', 'unknown', 'model_estimate', 'uninterpreted', 'held_definition'),
        ('Free Kicks', 'free_kicks', 'integer', 'unknown', 'measure', 'unknown', 'held_definition'),
    ]) }}
{%- endmacro %}


{#- Registered player statistic paths under players[].players[].statistics[0]:
    (path, column, typed target, unit, value_kind, definition_status, use_status). -#}
{% macro api_player_stat_registry() -%}
    {{ return([
        (['games', 'minutes'], 'minutes', 'integer', 'minutes', 'measure', 'provider_stated', 'standard'),
        (['games', 'number'], 'shirt_number', 'integer', 'none', 'descriptive', 'provider_stated', 'descriptive_only'),
        (['games', 'position'], 'stats_position', 'text', 'none', 'attribute', 'provider_stated', 'standard'),
        (['games', 'rating'], 'rating', 'numeric', 'rating_unverified_scale', 'model_estimate', 'provider_model_estimate', 'standard'),
        (['games', 'captain'], 'captain_flag', 'boolean', 'none', 'descriptive', 'provider_stated', 'descriptive_only'),
        (['games', 'substitute'], 'substitute_flag_raw', 'boolean', 'none', 'attribute', 'uninterpreted', 'held_definition'),
        (['offsides'], 'offsides', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['shots', 'total'], 'shots_total', 'integer', 'shots', 'measure', 'unknown', 'held_cohort'),
        (['shots', 'on'], 'shots_on', 'integer', 'shots', 'measure', 'provider_stated', 'standard'),
        (['goals', 'total'], 'goals_total', 'integer', 'goals', 'measure', 'provider_stated', 'standard'),
        (['goals', 'assists'], 'assists', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['goals', 'saves'], 'saves', 'integer', 'saves', 'measure', 'provider_stated', 'role_restricted'),
        (['goals', 'conceded'], 'conceded', 'integer', 'goals', 'measure', 'provider_stated', 'role_restricted'),
        (['passes', 'total'], 'passes_total', 'integer', 'passes', 'measure', 'provider_stated', 'standard'),
        (['passes', 'key'], 'passes_key', 'integer', 'passes', 'measure', 'provider_stated', 'standard'),
        (['passes', 'accuracy'], 'passes_accuracy', 'integer', 'passes', 'measure', 'inferred_from_reconciliation', 'inferred'),
        (['tackles', 'total'], 'tackles_total', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['tackles', 'blocks'], 'tackles_blocks', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['tackles', 'interceptions'], 'tackles_interceptions', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['duels', 'total'], 'duels_total', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['duels', 'won'], 'duels_won', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['dribbles', 'attempts'], 'dribbles_attempts', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['dribbles', 'success'], 'dribbles_success', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['dribbles', 'past'], 'dribbles_past', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['fouls', 'drawn'], 'fouls_drawn', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['fouls', 'committed'], 'fouls_committed', 'integer', 'count', 'measure', 'provider_stated', 'standard'),
        (['cards', 'yellow'], 'cards_yellow', 'integer', 'cards', 'measure', 'provider_stated', 'standard'),
        (['cards', 'red'], 'cards_red', 'integer', 'cards', 'measure', 'provider_stated', 'standard'),
        (['penalty', 'won'], 'penalty_won', 'integer', 'count', 'measure', 'unknown', 'held_definition'),
        (['penalty', 'commited'], 'penalty_committed', 'integer', 'count', 'measure', 'unknown', 'held_definition'),
        (['penalty', 'scored'], 'penalty_scored', 'integer', 'count', 'measure', 'unknown', 'held_definition'),
        (['penalty', 'missed'], 'penalty_missed', 'integer', 'count', 'measure', 'unknown', 'held_definition'),
        (['penalty', 'saved'], 'penalty_saved', 'integer', 'count', 'measure', 'unknown', 'held_definition'),
    ]) }}
{%- endmacro %}


{#- VALUES rows of a registry list, for joining in SQL. `cols` names the tuple columns. -#}
{% macro plumber_registry_values(rows, cols) -%}
    (values
    {%- for row in rows %}
        ({% for value in row %}{% if value is string %}'{{ value | replace("'", "''") }}'{% else %}'{{ value | join('.') | replace("'", "''") }}'{% endif %}{% if not loop.last %}, {% endif %}{% endfor %}){% if not loop.last %},{% endif %}
    {%- endfor %}
    ) as registry ({{ cols | join(', ') }})
{%- endmacro %}
