-- What: Football-Data field definitions for the source-conformed Silver models:
--     fd_date(text, season)     FD Date ('dd/mm/yyyy' or 'dd/mm/yy') as a date; a two-digit
--                               year takes the century that puts it in the file's season
--                               (start year or the next), else null (cast_failed)
--     fd_time(text)             FD Time 'HH:MM' as a time, else null
--     fd_clock_columns(d, t)    the source clock kept, plus a candidate UTC instant under an
--                               explicit Europe/London assumption with ambiguity, gap, DST-day
--                               and London/Dublin agreement flags (R-TIME-02)
--     fd_odds_header(h)         odds header grammar (bookmaker family, phase, market,
--                               selection, over/under line), from Football-Data's published
--                               header conventions; null for anything else
--     fd_header_class(h)        identity / match_attribute / team_stat / odds_price /
--                               odds_line / padding / duplicate / unregistered
--     fd_team_stat_registry()   registered side x measure headers
-- Why: R-TIME-02 (the source clock is never overwritten and never read in a league-country
--   zone), R-ODDS-01..09 (long odds with raw header, pre-closing is not opening, phase-specific
--   Asian handicap line, Avg/Max are market aggregates, header absent vs blank cell), R-REG-01
--   (unregistered headers kept raw and held). Generic public meaning only.
-- Component: dbt macros (Postgres SQL).
-- Used by: models/silver/football_data/*.sql.
-- Uses: macros/plumber_values.sql.

{% macro fd_date(t, season) -%}
    (case
        when {{ t }} ~ '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$' then
            {{ plumber_safe_date("substring(" ~ t ~ " from '/([0-9]{4})$')::int",
                                 "substring(" ~ t ~ " from '^[0-9]{1,2}/([0-9]{1,2})/')::int",
                                 "substring(" ~ t ~ " from '^([0-9]{1,2})/')::int") }}
        when {{ t }} ~ '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{2}$' and ({{ season }}) is not null then
            {{ plumber_safe_date(
                "(case when 1900 + substring(" ~ t ~ " from '/([0-9]{2})$')::int between (" ~ season ~ ") and (" ~ season ~ ") + 1"
                ~ " then 1900 + substring(" ~ t ~ " from '/([0-9]{2})$')::int"
                ~ " when 2000 + substring(" ~ t ~ " from '/([0-9]{2})$')::int between (" ~ season ~ ") and (" ~ season ~ ") + 1"
                ~ " then 2000 + substring(" ~ t ~ " from '/([0-9]{2})$')::int end)",
                "substring(" ~ t ~ " from '^[0-9]{1,2}/([0-9]{1,2})/')::int",
                "substring(" ~ t ~ " from '^([0-9]{1,2})/')::int") }}
    end)
{%- endmacro %}


{% macro fd_time(t) -%}
    (case when {{ t }} ~ '^([01]?[0-9]|2[0-3]):[0-5][0-9]$'
        then make_time(split_part({{ t }}, ':', 1)::int, split_part({{ t }}, ':', 2)::int, 0) end)
{%- endmacro %}


{#- Columns for an FD date expression `d` and time expression `t` (both typed, maybe null). -#}
{% macro fd_clock_columns(d, t) -%}
    {%- set local = "((" ~ d ~ ") + (" ~ t ~ "))" -%}
    {%- set utc = "(" ~ local ~ " at time zone 'Europe/London')" -%}
    'Europe/London'::text as fd_assumed_zone,
    case
        when {{ d }} is null then 'no_date'
        when {{ t }} is null then 'no_time'
        when ({{ utc }} at time zone 'Europe/London') <> {{ local }} then 'local_time_nonexistent'
        when ((({{ utc }}) - interval '1 hour') at time zone 'Europe/London') = {{ local }}
          or ((({{ utc }}) + interval '1 hour') at time zone 'Europe/London') = {{ local }}
            then 'local_time_ambiguous'
        else 'assumed_unambiguous'
    end as fd_clock_assumption_state,
    case
        when {{ d }} is null or {{ t }} is null then null
        when ({{ utc }} at time zone 'Europe/London') <> {{ local }} then null
        when ((({{ utc }}) - interval '1 hour') at time zone 'Europe/London') = {{ local }}
          or ((({{ utc }}) + interval '1 hour') at time zone 'Europe/London') = {{ local }} then null
        else {{ utc }}
    end as fd_kickoff_utc_assumed_london,
    case when {{ d }} is not null then
        (((({{ d }}) + 1)::timestamp at time zone 'Europe/London')
         - (({{ d }})::timestamp at time zone 'Europe/London')) <> interval '24 hours'
    end as fd_dst_transition_day,
    case when {{ d }} is not null and {{ t }} is not null then
        ({{ local }} at time zone 'Europe/Dublin') = {{ utc }}
    end as fd_london_dublin_agree
{%- endmacro %}


{#- Bookmaker families of Football-Data's odds headers (published notes). Longest first, so
    the regex never splits a family. -#}
{% macro fd_odds_families() -%}
    {{ return(['1XB', 'B365', 'BFD', 'BFE', 'BMGM', 'SKB', 'Avg', 'Max',
               'BF', 'BV', 'BW', 'CL', 'IW', 'LB', 'PP', 'PS', 'VC', 'WH', 'P']) }}
{%- endmacro %}

{% macro fd_odds_regex() -%}
    '^({{ fd_odds_families() | join('|') }})(C?)(AHH|AHA|>2\.5|<2\.5|H|D|A)$'
{%- endmacro %}


{#- Team statistic headers: (header, side, measure, typed target, unit, value_kind,
    definition_status). -#}
{% macro fd_team_stat_registry() -%}
    {{ return([
        ('HS', 'home', 'shots', 'integer', 'shots', 'measure', 'provider_stated'),
        ('AS', 'away', 'shots', 'integer', 'shots', 'measure', 'provider_stated'),
        ('HST', 'home', 'shots_on_target', 'integer', 'shots', 'measure', 'provider_stated'),
        ('AST', 'away', 'shots_on_target', 'integer', 'shots', 'measure', 'provider_stated'),
        ('HF', 'home', 'fouls', 'integer', 'count', 'measure', 'provider_stated'),
        ('AF', 'away', 'fouls', 'integer', 'count', 'measure', 'provider_stated'),
        ('HC', 'home', 'corners', 'integer', 'count', 'measure', 'provider_stated'),
        ('AC', 'away', 'corners', 'integer', 'count', 'measure', 'provider_stated'),
        ('HY', 'home', 'yellow_cards', 'integer', 'cards', 'measure', 'provider_stated'),
        ('AY', 'away', 'yellow_cards', 'integer', 'cards', 'measure', 'provider_stated'),
        ('HR', 'home', 'red_cards', 'integer', 'cards', 'measure', 'provider_stated'),
        ('AR', 'away', 'red_cards', 'integer', 'cards', 'measure', 'provider_stated'),
        ('HxG', 'home', 'expected_goals', 'numeric', 'model_estimate_unverified_scale', 'model_estimate', 'provider_model_estimate'),
        ('AxG', 'away', 'expected_goals', 'numeric', 'model_estimate_unverified_scale', 'model_estimate', 'provider_model_estimate'),
    ]) }}
{%- endmacro %}

{% macro fd_identity_headers() -%}
    {{ return(['Div', 'Date', 'Time', 'HomeTeam', 'AwayTeam', 'HT', 'AT']) }}
{%- endmacro %}

{% macro fd_match_attribute_headers() -%}
    {{ return(['FTHG', 'FTAG', 'FTR', 'HTHG', 'HTAG', 'HTR', 'Referee']) }}
{%- endmacro %}


{% macro fd_header_class(h) -%}
    (case
        when {{ h }} in ({% for x in fd_identity_headers() %}'{{ x }}'{% if not loop.last %}, {% endif %}{% endfor %}) then 'identity'
        when {{ h }} in ({% for x in fd_match_attribute_headers() %}'{{ x }}'{% if not loop.last %}, {% endif %}{% endfor %}) then 'match_attribute'
        when {{ h }} in ({% for row in fd_team_stat_registry() %}'{{ row[0] }}'{% if not loop.last %}, {% endif %}{% endfor %}) then 'team_stat'
        when {{ h }} in ('AHh', 'AHCh') then 'odds_line'
        when {{ h }} ~ {{ fd_odds_regex() }} then 'odds_price'
        when {{ h }} ~ '^__col[0-9]+$' or btrim({{ h }}) = '' then 'padding'
        when {{ h }} ~ '__[0-9]+$' then 'duplicate'
        else 'unregistered'
    end)
{%- endmacro %}


{#- Columns of one FD match payload `p` in scope `scope_key` (text). -#}
{% macro fd_match_columns(p, scope_key) -%}
    {%- set season = "(case when " ~ scope_key ~ " ~ '/[0-9]{4}$' then substring(" ~ scope_key ~ " from '/([0-9]{4})$')::int end)" -%}
    {%- set date_text = "btrim(" ~ p ~ " ->> 'Date')" -%}
    {%- set time_text = "btrim(" ~ p ~ " ->> 'Time')" -%}
    split_part({{ scope_key }}, '/', 1) as fd_division_scope,
    {{ season }} as fd_season_start,
    {{ plumber_json_typed(plumber_get(p, 'Div'), 'text') }} as fd_division,
    coalesce({{ plumber_json_typed(plumber_get(p, 'HomeTeam'), 'text') }},
             {{ plumber_json_typed(plumber_get(p, 'HT'), 'text') }}) as fd_home_team_name,
    coalesce({{ plumber_json_typed(plumber_get(p, 'AwayTeam'), 'text') }},
             {{ plumber_json_typed(plumber_get(p, 'AT'), 'text') }}) as fd_away_team_name,
    case when {{ p }} ? 'HomeTeam' then 'HomeTeam' when {{ p }} ? 'HT' then 'HT' end as fd_team_header_used,
    {{ p }} -> 'Date' as fd_date_raw,
    {{ fd_date(date_text, season) }} as fd_date,
    case when not ({{ p }} ? 'Date') then 'absent_key'
         when btrim({{ p }} ->> 'Date') = '' then 'blank'
         when {{ fd_date(date_text, season) }} is null then 'cast_failed'
         else 'text_present' end as fd_date_state,
    {{ p }} -> 'Time' as fd_local_time_raw,
    {{ fd_time(time_text) }} as fd_local_time,
    case when not ({{ p }} ? 'Time') then 'absent_key'
         when btrim({{ p }} ->> 'Time') = '' then 'blank'
         when {{ fd_time(time_text) }} is null then 'cast_failed'
         else 'text_present' end as fd_local_time_state,
    {{ fd_clock_columns(fd_date(date_text, season), fd_time(time_text)) }},
    {{ plumber_field(p, 'FTHG', 'fd_ft_home_goals', 'integer') }},
    {{ plumber_field(p, 'FTAG', 'fd_ft_away_goals', 'integer') }},
    {{ plumber_json_typed(plumber_get(p, 'FTR'), 'text') }} as fd_ft_result_raw,
    {{ plumber_field(p, 'HTHG', 'fd_ht_home_goals', 'integer') }},
    {{ plumber_field(p, 'HTAG', 'fd_ht_away_goals', 'integer') }},
    {{ plumber_json_typed(plumber_get(p, 'HTR'), 'text') }} as fd_ht_result_raw,
    {{ plumber_json_typed(plumber_get(p, 'Referee'), 'text') }} as fd_referee_raw,
    (select jsonb_object_agg(e.key, e.value) from jsonb_each({{ p }}) as e
     where {{ fd_header_class('e.key') }} in ('padding', 'duplicate', 'unregistered')) as extra_columns_raw
{%- endmacro %}
