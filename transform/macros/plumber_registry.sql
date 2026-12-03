-- What: Private field-registry gates (catalogue: registry field rules; R-REG-01, R-VAL-01..05):
--     football_registry_vocab(target)      the states the actual typed-state macros can record
--                                          for a runtime target (plumber_values.sql)
--     football_registry_bindings()         generic binding catalogue: provider source path ->
--                                          Silver model, column/discriminator, runtime target
--                                          (the public provider paths already in the source
--                                          macros; no registry values)
--     football_registry_conjunct(c)        one scope-predicate conjunct classified against the
--                                          supported grammar (never executed as SQL)
--     football_registry_scope_ok(rf, ...)  the parsed predicate of a registry row evaluated on
--                                          typed row context columns
--     football_registry_use(rf, state, scope_ok)  per-value gate: usable / held_<reason> /
--                                          unknown_<reason> / the row's restricted use status;
--                                          a held definition/cohort/raw-only row keeps its hold
--                                          for every value, missing ones included
--     football_registry_admission(rf, state, scope_ok, admitted_uses)  positive admission of
--                                          the FIELD (not the value) for a logical inference:
--                                          'admitted' only when the row is active, in scope, the
--                                          state is recorded and use_status is one of
--                                          admitted_uses; otherwise the hold reason
-- Why: the private register field_registry (F-REF-08) decides standard use; a source
--   projection is not a certification. Predicate text is parsed into typed values by fixed
--   regular expressions and compared with explicit columns; anything outside the grammar is
--   held with its raw text (docs/contracts/silver-cleaning.md, participation stage).
-- Component: dbt macros (Postgres SQL).
-- Used by: models/silver/football/slv_football__registry_fields.sql and the measurement
--   models that apply its gates.
-- Uses: plumber_api_football.sql (api_team_stat_registry, api_player_stat_registry),
--   plumber_football_data.sql (fd_team_stat_registry, fd_odds_regex).

{% macro football_registry_vocab(target) -%}
    {%- set num = ['absent_key', 'null', 'blank', 'invalid', 'cast_failed', 'zero', 'positive', 'negative'] -%}
    {%- if target in ('integer', 'bigint', 'numeric') -%}{{ return(num) }}
    {%- elif target == 'percent' -%}{{ return(num + ['percent_sign_missing']) }}
    {%- elif target in ('epoch', 'date_iso', 'timestamptz_iso') -%}{{ return(['absent_key', 'null', 'blank', 'invalid', 'cast_failed', 'text_present']) }}
    {%- elif target == 'text' -%}{{ return(['absent_key', 'null', 'blank', 'invalid', 'text_present']) }}
    {%- elif target == 'boolean' -%}{{ return(['absent_key', 'null', 'blank', 'invalid', 'cast_failed', 'true', 'false']) }}
    {%- else -%}{{ exceptions.raise_compiler_error("football_registry_vocab: " ~ target) }}
    {%- endif -%}
{%- endmacro %}


{#- (provider, record_type, source_path, binding_model, binding_column, discriminator,
    runtime_target) rows of every provider path a conformed model gates. -#}
{% macro football_registry_bindings() -%}
    {%- set rows = [] -%}
    {%- for provider_type, stat_type, target, unit, kind, definition, use in api_team_stat_registry() -%}
        {%- do rows.append(('api_football', 'fixture_detail',
                            "statistics[].statistics[type='" ~ provider_type ~ "'].value",
                            'slv_api_football__team_stats', 'stat_value', stat_type, target)) -%}
    {%- endfor -%}
    {%- for path, col, target, unit, kind, definition, use in api_player_stat_registry() -%}
        {%- do rows.append(('api_football', 'fixture_detail',
                            'players[].players[].statistics[0].' ~ (path | join('.')),
                            'slv_api_football__player_observations', col, '', target)) -%}
    {%- endfor -%}
    {%- for header, side, measure, target, unit, kind, definition in fd_team_stat_registry() -%}
        {%- do rows.append(('football_data', 'match', header, 'slv_football_data__team_stats',
                            'value', side ~ ':' ~ measure, target)) -%}
    {%- endfor -%}
    {%- do rows.append(('football_data', 'match', 'AHh', 'slv_football_data__odds', 'line', 'pre_closing', 'numeric')) -%}
    {%- do rows.append(('football_data', 'match', 'AHCh', 'slv_football_data__odds', 'line', 'closing', 'numeric')) -%}
    {{ return(rows) }}
{%- endmacro %}


{#- Classify one trimmed conjunct `c` (text): returns a row expression
    (kind, text value, text[] values) or kind 'unsupported'. Values are captured by fixed
    patterns; quotes are part of the pattern, never interpolated. -#}
{% macro football_registry_conjunct_kind(c) -%}
    (case
        when {{ c }} ~ '^provider = ''[a-z_]+''$' then 'provider'
        when {{ c }} ~ '^source_record_type = ''[a-z_]+''$' then 'record_type'
        when {{ c }} ~ '^source_record_type IN \(''[a-z_]+''(\|''[a-z_]+'')*\)$' then 'record_type'
        when {{ c }} ~ '^status_short IN \(''[A-Z0-9_]+''(\|''[A-Z0-9_]+'')*\)$' then 'status_short'
        when {{ c }} ~ '^status_short = ''[A-Z0-9_]+''$' then 'status_short'
        when {{ c }} ~ '^fd_season_start IN \([0-9]{4}(\|[0-9]{4})*\)$' then 'fd_season_start'
        when {{ c }} ~ '^fd_season_start = [0-9]{4}$' then 'fd_season_start'
        when {{ c }} ~ '^in_assessed_scope\(''[A-Za-z0-9_.-]+''\)$' then 'assessed_scope'
        when {{ c }} ~ '^fd_header_present\(''[^'']+''\)$' then 'fd_header'
        else 'unsupported'
    end)
{%- endmacro %}

{#- The values of a classified conjunct as text[] (quotes stripped; one or more). -#}
{% macro football_registry_conjunct_values(c) -%}
    (case
        when {{ c }} ~ '^[a-z_]+ = ''[^'']*''$' then array[substring({{ c }} from '''([^'']*)''')]
        when {{ c }} ~ '^[a-z_]+ = [0-9]{4}$' then array[substring({{ c }} from '([0-9]{4})$')]
        when {{ c }} ~ '^[a-z_]+ IN \(.*\)$'
            then string_to_array(replace(substring({{ c }} from '\((.*)\)$'), '''', ''), '|')
        when {{ c }} ~ '^[a-z_]+\(''[^'']+''\)$' then array[substring({{ c }} from '\(''([^'']+)''\)')]
    end)
{%- endmacro %}


{#- The registry row `rf` (a slv_football__registry_fields relation alias) is in scope for a
    value whose context is given by typed SQL expressions (null context = not available, which
    makes a conjunct that needs it false). -#}
{% macro football_registry_scope_ok(rf, provider, record_type, status_short='null', fd_season='null',
                                    assessed_sets='null', fd_header_present_expr=none) -%}
    ({{ rf }}.pred_provider is null or {{ rf }}.pred_provider = ({{ provider }}))
    and ({{ rf }}.pred_record_types is null or ({{ record_type }}) = any({{ rf }}.pred_record_types))
    and ({{ rf }}.pred_status_short is null or coalesce(({{ status_short }})::text = any({{ rf }}.pred_status_short), false))
    and ({{ rf }}.pred_fd_seasons is null or coalesce(({{ fd_season }})::int = any({{ rf }}.pred_fd_seasons), false))
    and ({{ rf }}.pred_assessed_scope_set is null
         or coalesce({{ rf }}.pred_assessed_scope_set = any(({{ assessed_sets }})::text[]), false))
    and ({{ rf }}.pred_fd_header is null
         {%- if fd_header_present_expr %} or coalesce({{ fd_header_present_expr }}, false){% endif %})
{%- endmacro %}


{#- Use statuses that hold a field whatever its value: the definition, cohort or interpretation
    is not established. -#}
{% macro football_registry_field_holds() -%}
    {{ return(['held_definition', 'held_cohort', 'raw_only']) }}
{%- endmacro %}


{#- Per-value use of a registered field: `rf` the registry_fields alias (left joined, may be
    null), `state` the value's recorded state, `scope_ok` the predicate result. Field-level
    holds come before any value-level outcome, so a null of a held field is reported as the
    field hold, never as an ordinary unknown value. -#}
{% macro football_registry_use(rf, state, scope_ok) -%}
    (case
        when {{ rf }}.registry_id is null then 'held_unregistered'
        when {{ rf }}.field_gate_state <> 'active' then {{ rf }}.field_gate_state
        when not coalesce({{ scope_ok }}, false) then 'held_out_of_registered_scope'
        when {{ rf }}.use_status in ({% for h in football_registry_field_holds() %}'{{ h }}'{% if not loop.last %}, {% endif %}{% endfor %})
            then {{ rf }}.use_status
        when {{ state }} = 'held_shape' then 'held_shape'
        when not (({{ state }}) = any({{ rf }}.allowed_state_list)) then 'held_unexpected_state'
        when not (({{ state }}) = any({{ rf }}.usable_state_list)) then
            case {{ state }}
                when 'null' then 'unknown_source_null'
                when 'absent_key' then 'unknown_absent_key'
                when 'blank' then 'unknown_blank'
                when 'cast_failed' then 'unknown_cast_failed'
                when 'invalid' then 'unknown_invalid'
                when 'percent_sign_missing' then 'held_percent_sign_missing'
                when 'zero' then 'held_zero_not_usable'
                when 'negative' then 'held_negative_not_usable'
                else 'held_state_not_usable'
            end
        when {{ rf }}.use_status = 'standard' then 'usable'
        else {{ rf }}.use_status
    end)
{%- endmacro %}


{#- Positive admission of a registered FIELD for a logical inference (e.g. R-SEM-01 saves):
    the row must be active, in scope, record the value's state, and have one of the explicitly
    admitted use statuses. A missing value (null) does not bypass any of these; a blacklist of
    hold names is never used. Returns 'admitted' or the reason. -#}
{% macro football_registry_admission(rf, state, scope_ok, admitted_uses) -%}
    (case
        when {{ rf }}.registry_id is null then 'held_unregistered'
        when {{ rf }}.field_gate_state <> 'active' then {{ rf }}.field_gate_state
        when not coalesce({{ scope_ok }}, false) then 'held_out_of_registered_scope'
        when {{ rf }}.use_status not in ({% for u in admitted_uses %}'{{ u }}'{% if not loop.last %}, {% endif %}{% endfor %})
            then coalesce({{ rf }}.use_status, 'held_use_status_missing')
        when {{ state }} = 'held_shape' then 'held_shape'
        when not (({{ state }}) = any({{ rf }}.allowed_state_list)) then 'held_unexpected_state'
        else 'admitted'
    end)
{%- endmacro %}
