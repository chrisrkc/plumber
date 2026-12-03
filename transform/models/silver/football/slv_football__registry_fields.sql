{{ plumber_model(requires_sources=['reference']) }}
-- Registry field rules (class D; catalogue refinement of model 25's use, R-REG-01@2): one row
-- per current row of the private register field_registry, parsed and validated for use as a
-- gate. Grain key: row_key = 'rf:' || registry_id || '/' || version_id (a registry id may
-- appear in more than one register row; then both are held as ambiguous, never one picked).
--   binding     the generic catalogue (macros/plumber_registry.sql) maps the row's provider and
--               source path to a Silver model and column/discriminator and the runtime typed
--               target; silver_model / silver_column of the register are documentation only
--               (binding_note when they differ). A path the conformed models do not gate is
--               field_gate_state = not_gated (explicit, raw row kept).
--   states      allowed_states = recorded states (outside -> held_unexpected_state per value);
--               usable_states = value states admitted for standard use. When the register
--               declares the column, each row's list is used exactly as written (source
--               declared); a declared but blank list is NOT inherited from a default: the
--               field is held_usable_states_missing (nothing silently broadened). Only when the
--               column is not declared at all is the default allowed_states ∩ {zero, positive,
--               true, false, text_present} used (source default_undeclared_column; negative
--               never usable by default). Tokens the runtime target cannot record ->
--               held_state_vocabulary_mismatch; usable tokens outside allowed_states, unknown
--               or diagnostic -> held_usable_states_invalid. One active row per provider path
--               is supported: several active rows for one path are all held
--               (held_ambiguous_binding), never resolved by picking one.
--   predicate   conjunction of the supported grammar only (provider =, source_record_type =/IN,
--               status_short =/IN, fd_season_start =/IN, in_assessed_scope(set),
--               fd_header_present(header)), parsed into typed columns by fixed patterns and
--               never executed; anything else -> held_predicate_unsupported (raw text kept).
-- Lineage: the register row and its register declaration, each with its successful check.
{%- set bindings = football_registry_bindings() %}
{%- set diag = ['absent_key', 'null', 'blank', 'invalid', 'cast_failed', 'percent_sign_missing'] %}
with reg as (
    select * from {{ ref('slv_reference__field_registry') }}
),

bindings as (
    select * from (values
    {%- for p, rt, path, model, col, disc, target in bindings %}
        ('{{ p }}', '{{ rt }}', '{{ path | replace("'", "''") }}', '{{ model }}', '{{ col }}', '{{ disc }}', '{{ target }}'){% if not loop.last %},{% endif %}
    {%- endfor %}
    ) as b(provider, record_type, source_path, binding_model, binding_column, binding_discriminator, runtime_target)
),

conjuncts as (
    select r.version_id, x.ordinality, btrim(x.c) as c
    from reg as r
    cross join lateral regexp_split_to_table(coalesce(r.scope_predicate, ''), ' AND ') with ordinality as x(c, ordinality)
    where btrim(coalesce(r.scope_predicate, '')) <> ''
),

classified as (
    select c.version_id, c.c, {{ football_registry_conjunct_kind('c.c') }} as kind,
           {{ football_registry_conjunct_values('c.c') }} as vals
    from conjuncts as c
),

parsed as (
    select version_id,
        count(*) filter (where kind = 'unsupported') as unsupported_count,
        count(*) as conjunct_count,
        bool_or(kind = 'provider' and cardinality(vals) <> 1)
            or count(*) filter (where kind = 'provider') > 1
            or count(*) filter (where kind = 'record_type') > 1
            or count(*) filter (where kind = 'status_short') > 1
            or count(*) filter (where kind = 'fd_season_start') > 1
            or count(*) filter (where kind = 'assessed_scope') > 1
            or count(*) filter (where kind = 'fd_header') > 1 as repeated_conjunct,
        min(vals[1]) filter (where kind = 'provider') as pred_provider,
        min(vals::text) filter (where kind = 'record_type') as pred_record_types_text,
        min(vals::text) filter (where kind = 'status_short') as pred_status_short_text,
        min(vals::text) filter (where kind = 'fd_season_start') as pred_fd_seasons_text,
        min(vals[1]) filter (where kind = 'assessed_scope') as pred_assessed_scope_set,
        min(vals[1]) filter (where kind = 'fd_header') as pred_fd_header,
        jsonb_agg(c order by c) filter (where kind = 'unsupported') as unsupported_conjuncts
    from classified
    group by version_id
),

base as (
    select
        r.*,
        coalesce((r.active_declaration -> 'columns') ? 'usable_states', false) as usable_states_declared,
        b.binding_model, b.binding_column, b.binding_discriminator,
        coalesce(b.runtime_target,
                 case when r.registry_provider = 'football_data' and r.source_path ~ {{ fd_odds_regex() }}
                      then 'numeric' end) as runtime_target,
        case when b.binding_model is not null then 'bound'
             when r.registry_provider = 'football_data' and r.source_path ~ {{ fd_odds_regex() }} then 'bound'
             else 'not_gated' end as binding_state,
        coalesce(b.binding_model,
                 case when r.registry_provider = 'football_data' and r.source_path ~ {{ fd_odds_regex() }}
                      then 'slv_football_data__odds' end) as bound_model,
        coalesce(b.binding_column,
                 case when r.registry_provider = 'football_data' and r.source_path ~ {{ fd_odds_regex() }}
                      then 'price' end) as bound_column,
        coalesce(nullif(b.binding_discriminator, ''),
                 case when r.registry_provider = 'football_data' and r.source_path ~ {{ fd_odds_regex() }}
                      then r.source_path end) as bound_discriminator,
        p.conjunct_count, p.unsupported_count, p.repeated_conjunct, p.pred_provider,
        p.pred_record_types_text::text[] as pred_record_types,
        p.pred_status_short_text::text[] as pred_status_short,
        p.pred_fd_seasons_text::int[] as pred_fd_seasons,
        p.pred_assessed_scope_set, p.pred_fd_header, p.unsupported_conjuncts,
        string_to_array(nullif(btrim(r.allowed_states), ''), '|') as allowed_state_list_raw,
        string_to_array(nullif(btrim(r.usable_states), ''), '|') as usable_state_list_raw,
        count(*) filter (where r.is_active) over (partition by r.registry_provider, r.source_path) as active_rows_for_path,
        count(*) filter (where r.is_active) over (partition by r.registry_id) as active_rows_for_id
    from reg as r
    left join bindings as b
        on b.provider = r.registry_provider and b.source_path = r.source_path
        and b.record_type = any(string_to_array(coalesce(r.registry_record_type, b.record_type), '|'))
    left join parsed as p on p.version_id = r.version_id
),

vocab as (
    select b.*,
        case b.runtime_target
        {%- for t in ['integer', 'bigint', 'numeric', 'percent', 'epoch', 'text', 'boolean', 'date_iso'] %}
            when '{{ t }}' then array[{% for s in football_registry_vocab(t) %}'{{ s }}'{% if not loop.last %}, {% endif %}{% endfor %}]
        {%- endfor %}
        end as target_vocab,
        case b.runtime_target
            when 'percent' then b.typed_target = 'numeric' and b.unit = 'percent'
            when 'integer' then b.typed_target in ('integer', 'bigint') and b.unit <> 'percent'
            when 'bigint' then b.typed_target in ('integer', 'bigint')
            when 'numeric' then b.typed_target = 'numeric' and b.unit <> 'percent'
            when 'text' then b.typed_target = 'text'
            when 'boolean' then b.typed_target = 'boolean'
            when 'epoch' then b.typed_target = 'timestamptz'
            when 'date_iso' then b.typed_target = 'date'
        end as target_compatible
    from base as b
),

checked as (
    select v.*,
        case when v.usable_states_declared then coalesce(v.usable_state_list_raw, array[]::text[])
             else array(select s from unnest(coalesce(v.allowed_state_list_raw, array[]::text[])) as s
                        where s in ('zero', 'positive', 'true', 'false', 'text_present')) end as usable_list,
        array(select s from unnest(coalesce(v.allowed_state_list_raw, array[]::text[])) as s
              where not (s = any(coalesce(v.target_vocab, array[]::text[])))) as allowed_tokens_unrecordable,
        array(select s from unnest(coalesce(v.usable_state_list_raw, array[]::text[])) as s
              where not (s = any(coalesce(v.allowed_state_list_raw, array[]::text[])))
                 or s in ({% for s in diag %}'{{ s }}'{% if not loop.last %}, {% endif %}{% endfor %})) as usable_tokens_invalid
    from vocab as v
),

gated as (
    select c.*,
        case
            when not c.is_active then 'held_register_' || c.register_state
            when c.active_rows_for_id > 1 then 'held_duplicate_registry_id'
            when c.registry_id is null or c.registry_provider is null or c.source_path is null
              or c.typed_target is null or c.unit is null or c.value_kind is null
              or c.use_status is null or c.definition_status is null then 'held_invalid_value'
            when c.typed_target_valid is not true or c.unit_valid is not true or c.value_kind_valid is not true
              or c.definition_status_valid is not true or c.use_status_valid is not true then 'held_invalid_value'
            when c.binding_state <> 'bound' then 'not_gated'
            when c.active_rows_for_path > 1 then 'held_ambiguous_binding'
            when not coalesce(c.target_compatible, false) then 'held_target_mismatch'
            when c.conjunct_count is null then 'held_predicate_missing'
            when c.unsupported_count > 0 then 'held_predicate_unsupported'
            when c.repeated_conjunct then 'held_predicate_malformed'
            when c.pred_provider is not null and c.pred_provider <> c.registry_provider then 'held_predicate_inconsistent'
            when c.allowed_state_list_raw is null then 'held_allowed_states_missing'
            when cardinality(c.allowed_tokens_unrecordable) > 0 then 'held_state_vocabulary_mismatch'
            when c.usable_states_declared and c.usable_state_list_raw is null then 'held_usable_states_missing'
            when c.usable_states_declared and cardinality(c.usable_tokens_invalid) > 0 then 'held_usable_states_invalid'
            else 'active'
        end as field_gate_state
    from checked as c
),

decl as (
    select v.version_id, v.payload_hash, rc.record_last_checked_at, rc.record_last_check_snapshot_id
    from {{ source('reference', 'versions') }} as v
    left join {{ ref('slv_reference__record_checks') }} as rc
        on rc.source_record_type = 'manifest' and rc.source_scope_key = 'manifest'
        and rc.source_record_key = 'field_registry'
    where v.record_type = 'manifest' and v.scope_key = 'manifest' and v.record_key = 'field_registry'
),

contributor_rows as (
    select 'rf:' || g.registry_id || '/' || g.version_id as row_key, 'registry_row' as role,
           g.provider, g.source_record_type, g.source_scope_key, g.source_record_key, g.version_id,
           g.payload_hash, 'record_last_successful_check' as check_basis,
           g.record_last_checked_at as last_checked_at,
           g.record_last_check_snapshot_id as last_check_snapshot_id
    from gated as g
    union all
    select 'rf:' || g.registry_id || '/' || g.version_id, 'registry_declaration', 'reference', 'manifest',
           'manifest', 'field_registry', d.version_id, d.payload_hash, 'record_last_successful_check',
           d.record_last_checked_at, d.record_last_check_snapshot_id
    from gated as g
    join decl as d on d.version_id = g.declaration_version_id
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select
    'rf:' || g.registry_id || '/' || g.version_id as row_key,
    'R-REG-01@2'::text as derivation_rule,
    g.registry_id,
    g.registry_version,
    g.registry_provider as provider,
    g.registry_record_type,
    g.source_path,
    g.binding_state,
    g.bound_model,
    g.bound_column,
    g.bound_discriminator,
    g.runtime_target,
    case when g.binding_state = 'bound'
          and (g.silver_model is distinct from g.bound_model
               or split_part(coalesce(g.silver_column, ''), ' ', 1) not like '%' || g.bound_column || '%')
         then 'register silver_model/silver_column differ from the runtime binding (documentation only)'
    end as binding_note,
    g.silver_model as register_silver_model,
    g.silver_column as register_silver_column,
    g.typed_target,
    g.unit,
    g.value_kind,
    g.definition_status,
    g.use_status,
    g.allowed_states,
    g.allowed_state_list_raw as allowed_state_list,
    g.usable_states,
    g.usable_states_declared,
    g.usable_list as usable_state_list,
    case when not g.usable_states_declared then 'default_undeclared_column'
         when g.usable_state_list_raw is null then 'declared_blank'
         else 'declared' end as usable_states_source,
    g.allowed_tokens_unrecordable,
    g.usable_tokens_invalid,
    g.scope_predicate,
    g.conjunct_count,
    g.pred_provider,
    g.pred_record_types,
    g.pred_status_short,
    g.pred_fd_seasons,
    g.pred_assessed_scope_set,
    g.pred_fd_header,
    g.unsupported_conjuncts,
    g.field_gate_state,
    g.register_state,
    g.is_active as register_row_active,
    g.version_id,
    g.declaration_version_id,
    l.contributors,
    l.input_set_hash,
    l.input_observation_fingerprint,
    l.contributor_count,
    l.unknown_required_contributor_count,
    l.oldest_contributor_last_checked_at
from gated as g
left join lineage as l on l.row_key = 'rf:' || g.registry_id || '/' || g.version_id
