-- What: Lossless value macros shared by every Silver model: a raw value's state, its typed value
--   and identifier references, for JSON values (API payloads, register and CSV cells, which
--   arrive as JSON strings).
--     plumber_json_state(obj, key, target) -> text state of obj->key
--     plumber_value_state(v, target)       -> text state of a present jsonb value v
--     plumber_json_typed(v, target)        -> typed value of jsonb v, or null
--     plumber_ref(v) / plumber_ref_state(v) -> positive provider id / identity state
--   Targets: integer, bigint, numeric (unconstrained), percent (a string 'NN%': the displayed
--   number; without the `%` marker, or as a bare JSON number, it is percent_sign_missing and
--   held, never typed by guess; R-VAL-03), text, boolean, epoch (seconds -> timestamptz),
--   date_iso, timestamptz_iso.
--   States (docs/contracts/silver-cleaning.md): absent_key (key or parent missing), null (JSON
--   null), blank (empty or whitespace-only string), invalid (wrong JSON shape: object, array,
--   or a boolean where a number is expected), cast_failed (a string or number that is not an
--   exact value of the target: '1,5', '12.5' for an integer, an integer out of range, an
--   impossible date or offset, a number beyond Postgres numeric limits), percent_sign_missing,
--   zero, positive, negative, text_present, true, false.
-- Why: Silver keeps raw values and distinguishes absent / null / blank / invalid / cast-failed /
--   observed zero and signed values; casts never round, clip, cap or fill
--   (docs/contracts/silver-cleaning.md). Every text cast is guarded by Postgres's own input
--   validation (pg_input_is_valid, Postgres 16+) inside the CASE branch that casts, so a value
--   that matches a lexical pattern but is still not representable (offset +99:99, 20000
--   decimal places, 31 February) becomes cast_failed with its raw value kept, never a failed
--   build and never a truncated value. No guard relies on AND evaluation order.
-- Component: dbt macros (Postgres SQL), compiled into every Silver model.
-- Used by: models/silver/** and macros/plumber_silver.sql.
-- Uses: Postgres jsonb operators; regular expressions. No source or tenant is known here.

{#- Regex a trimmed string must match to be read as a number of `target`. A percent needs its
    `%` marker (R-VAL-03). -#}
{% macro plumber_number_regex(target) -%}
    {%- if target in ('integer', 'bigint', 'epoch') -%}'^[+-]?[0-9]+$'
    {%- elif target == 'percent' -%}'^[+-]?[0-9]+(\.[0-9]+)?%$'
    {%- else -%}'^[+-]?[0-9]+(\.[0-9]+)?$'
    {%- endif -%}
{%- endmacro %}


{#- The exact number in jsonb `v`, else null: a JSON number (not for percent: a bare number has
    no percent marker), or a string matching the target's pattern that Postgres can represent
    exactly as numeric. -#}
{% macro plumber_json_number(v, target) -%}
    (case jsonb_typeof({{ v }})
        {%- if target != 'percent' %}
        when 'number' then ({{ v }} #>> '{}')::numeric
        {%- endif %}
        when 'string' then case
            when btrim({{ v }} #>> '{}') ~ {{ plumber_number_regex(target) }}
             and pg_input_is_valid(rtrim(btrim({{ v }} #>> '{}'), '%'), 'numeric')
            then rtrim(btrim({{ v }} #>> '{}'), '%')::numeric end
    end)
{%- endmacro %}


{#- Typed value of jsonb `v` for `target`, or null (absent, null, blank, invalid, cast failed). -#}
{% macro plumber_json_typed(v, target) -%}
    {%- set n = plumber_json_number(v, target) -%}
    {%- if target == 'integer' -%}
    (case when {{ n }} = trunc({{ n }}) and {{ n }} between -2147483648 and 2147483647
        then ({{ n }})::integer end)
    {%- elif target == 'bigint' -%}
    (case when {{ n }} = trunc({{ n }})
            and {{ n }} between -9223372036854775808 and 9223372036854775807
        then ({{ n }})::bigint end)
    {%- elif target in ('numeric', 'percent') -%}
    {{ n }}
    {%- elif target == 'epoch' -%}
    {#- Year 1 to 9999; outside that Postgres can't represent the instant: cast_failed. -#}
    (case when {{ n }} = trunc({{ n }}) and {{ n }} between -62135596800 and 253402300799
        then to_timestamp({{ n }}) end)
    {%- elif target == 'text' -%}
    (case when jsonb_typeof({{ v }}) = 'number'
            or (jsonb_typeof({{ v }}) = 'string' and btrim({{ v }} #>> '{}') <> '')
        then {{ v }} #>> '{}' end)
    {%- elif target == 'boolean' -%}
    (case when jsonb_typeof({{ v }}) = 'boolean' then ({{ v }} #>> '{}')::boolean end)
    {%- elif target == 'date_iso' -%}
    {{ plumber_iso_date("(case when jsonb_typeof(" ~ v ~ ") = 'string' then btrim(" ~ v ~ " #>> '{}') end)") }}
    {%- elif target == 'timestamptz_iso' -%}
    {{ plumber_iso_timestamptz("(case when jsonb_typeof(" ~ v ~ ") = 'string' then btrim(" ~ v ~ " #>> '{}') end)") }}
    {%- else -%}
    {{ exceptions.raise_compiler_error("plumber_json_typed: unknown target " ~ target) }}
    {%- endif -%}
{%- endmacro %}


{#- State of a present jsonb value `v` (SQL null here means the key is absent). -#}
{% macro plumber_value_state(v, target) -%}
    (case
        when {{ v }} is null then 'absent_key'
        when jsonb_typeof({{ v }}) = 'null' then 'null'
        when jsonb_typeof({{ v }}) = 'string' and btrim({{ v }} #>> '{}') = '' then 'blank'
    {%- if target in ('integer', 'bigint', 'numeric', 'percent') %}
        when jsonb_typeof({{ v }}) not in ('number', 'string') then 'invalid'
        {%- if target == 'percent' %}
        when jsonb_typeof({{ v }}) = 'number'
          or btrim({{ v }} #>> '{}') ~ '^[+-]?[0-9]+(\.[0-9]+)?$' then 'percent_sign_missing'
        {%- endif %}
        when {{ plumber_json_typed(v, target) }} is null then 'cast_failed'
        when {{ plumber_json_typed(v, target) }} = 0 then 'zero'
        when {{ plumber_json_typed(v, target) }} > 0 then 'positive'
        else 'negative'
    {%- elif target == 'epoch' %}
        when jsonb_typeof({{ v }}) not in ('number', 'string') then 'invalid'
        when {{ plumber_json_typed(v, target) }} is null then 'cast_failed'
        else 'text_present'
    {%- elif target == 'text' %}
        when jsonb_typeof({{ v }}) in ('string', 'number') then 'text_present'
        else 'invalid'
    {%- elif target == 'boolean' %}
        when jsonb_typeof({{ v }}) = 'boolean' then {{ v }} #>> '{}'
        when jsonb_typeof({{ v }}) in ('string', 'number') then 'cast_failed'
        else 'invalid'
    {%- elif target in ('date_iso', 'timestamptz_iso') %}
        when jsonb_typeof({{ v }}) <> 'string' then 'invalid'
        when {{ plumber_json_typed(v, target) }} is null then 'cast_failed'
        else 'text_present'
    {%- else %}
        {{ exceptions.raise_compiler_error("plumber_value_state: unknown target " ~ target) }}
    {%- endif %}
    end)
{%- endmacro %}


{#- State of obj->key: absent_key when the parent is missing or lacks the key, invalid when
    the parent is not an object. `key` is a literal (quotes are escaped). -#}
{% macro plumber_json_state(obj, key, target) -%}
    {%- set k = key | replace("'", "''") -%}
    (case
        when {{ obj }} is null then 'absent_key'
        when jsonb_typeof({{ obj }}) <> 'object' then 'invalid'
        else {{ plumber_value_state("(" ~ obj ~ " -> '" ~ k ~ "')", target) }}
    end)
{%- endmacro %}


{#- obj->key as jsonb, quoting the key. -#}
{% macro plumber_get(obj, key) -%}
    ({{ obj }} -> '{{ key | replace("'", "''") }}')
{%- endmacro %}


{#- Columns <name>_raw, <name>, <name>_state for obj->key. -#}
{% macro plumber_field(obj, key, name, target) -%}
    {%- set v = plumber_get(obj, key) -%}
    {{ v }} as {{ name }}_raw,
    {{ plumber_json_typed(v, target) }} as {{ name }},
    {{ plumber_json_state(obj, key, target) }} as {{ name }}_state
{%- endmacro %}


{#- Provider identifier: a positive id is a source-qualified reference; 0, negative, null,
    absent, blank or malformed ids stay unresolved (raw kept elsewhere). -#}
{% macro plumber_ref(v) -%}
    (case when {{ plumber_json_typed(v, 'bigint') }} > 0 then {{ plumber_json_typed(v, 'bigint') }} end)
{%- endmacro %}

{% macro plumber_ref_state(v) -%}
    (case
        when {{ v }} is null then 'unidentified_absent'
        when jsonb_typeof({{ v }}) = 'null' then 'unidentified_null'
        when {{ plumber_json_typed(v, 'bigint') }} is null then 'unidentified_invalid'
        when {{ plumber_json_typed(v, 'bigint') }} > 0 then 'resolved_ref'
        when {{ plumber_json_typed(v, 'bigint') }} = 0 then 'unidentified_zero'
        else 'unidentified_negative'
    end)
{%- endmacro %}


{#- A strict ISO date 'YYYY-MM-DD' (text expression) that Postgres accepts, else null. -#}
{% macro plumber_iso_date(t) -%}
    (case when {{ t }} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' and pg_input_is_valid({{ t }}, 'date')
        then ({{ t }})::date end)
{%- endmacro %}


{#- An ISO instant with an explicit offset or Z ('YYYY-MM-DD[T ]HH:MM[:SS[.f]](Z|+hh[:mm])'),
    else null. A local time without an offset is not an instant (cast_failed). -#}
{% macro plumber_iso_timestamptz(t) -%}
    (case when {{ t }} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ]([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]{1,6})?)?(Z|[+-][0-9]{2}(:?[0-9]{2})?)$'
            and pg_input_is_valid({{ t }}, 'timestamptz')
        then ({{ t }})::timestamptz end)
{%- endmacro %}


{#- A date from integer year, month, day expressions only for a real calendar day (31 Feb,
    month 13, year 0 -> null). Every part of the condition is safe in any evaluation order;
    the only cast is in the branch Postgres validated. -#}
{% macro plumber_safe_date(y, m, d) -%}
    {%- set text = "(lpad((" ~ y ~ ")::text, 4, '0') || '-' || lpad((" ~ m ~ ")::text, 2, '0') || '-' || lpad((" ~ d ~ ")::text, 2, '0'))" -%}
    (case when ({{ y }}) between 1 and 9999 and ({{ m }}) between 1 and 12
            and ({{ d }}) between 1 and 31
        then (case when pg_input_is_valid({{ text }}, 'date') then ({{ text }})::date end) end)
{%- endmacro %}


{#- An integer expression as integer when it fits, else null (no wrap or error). -#}
{% macro plumber_int_or_null(n) -%}
    (case when ({{ n }}) between -2147483648 and 2147483647 then ({{ n }})::integer end)
{%- endmacro %}


{#- sha256 hex of a text expression (Postgres 11+). -#}
{% macro plumber_sha256(t) -%}
    encode(sha256(convert_to({{ t }}, 'UTF8')), 'hex')
{%- endmacro %}
