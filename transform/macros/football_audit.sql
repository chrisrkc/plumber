-- What: The football audit catalogue: which audit datasets exist (population, grain, record id,
--   segments, freshness, parent) and which rule specs are assessed over them, per audit set
--   (macros/plumber_audit.sql). Every spec states eligible / evaluated / not-evaluable
--   membership, the outcome, which outcomes are findings and the handling, as SQL over the
--   Silver model columns that already carry the rule's result (the audit never re-decides a
--   rule; it records what the cleaned models decided). Definitions are short generic text.
-- Why: docs/contracts/silver-cleaning.md and docs/contracts/audit.md (persisted audits):
--   grain-correct record ids (version-scoped observation ids vs stable entity ids;
--   collision-safe fingerprints of the exact identity tuple when a part is free text), explicit
--   populations and coverage, informational categories kept informational, no thresholds.
--   A finding is an outcome other than the rule's declared ordinary outcomes (finding_def);
--   informational rules (inferred values, source changes, labelled heuristics, cohort markers)
--   record every case they label, and the category says they are not errors.
--   Each dataset belongs to exactly one set (its rules' required sources), and ref() is only
--   called inside the requested set's branch, so a model never references a model of a source
--   it does not declare (ADR 0020).
-- Component: dbt macros (Postgres SQL), used by macros/plumber_audit.sql.
-- Uses: plumber_audit_record_id / plumber_audit_ref_value (macros/plumber_audit.sql),
--   api_player_stat_registry (macros/plumber_api_football.sql).

{% macro football_audit_completed(col) -%}
    ({{ col }} in ('completed_regulation', 'completed_after_extra_time', 'completed_after_shootout'))
{%- endmacro %}


{#- A derived model's row_key used directly as the record id when it is a valid identifier
    (row keys built only from typed ids and slugs), else a fingerprint of the exact key. -#}
{% macro football_audit_key(expr, prefix) -%}
    (case when ({{ expr }}) ~ '{{ plumber_audit_ref_regex() }}' then ({{ expr }})
          else '{{ prefix }}:fp:' || {{ plumber_sha256(expr) }} end)
{%- endmacro %}


{#- Field-level registry rules (R-VAL-01/02/05) over a long relation exposing fv.field,
    fv.state (the typed state) and fv.gate (the registry gate of the value). Eligibility =
    the registry row is bound and its scope predicate is true: unregistered and out-of-scope
    values are not eligible; a field whose registry row is itself held (unsupported predicate,
    state vocabulary, usable states, ambiguous binding) has UNKNOWN eligibility (null). -#}
{% macro football_audit_field_rules(dataset, join, status_expr='null') -%}
    {%- set value_holds = "('held_shape', 'held_unexpected_state', 'held_percent_sign_missing', 'held_zero_not_usable', 'held_negative_not_usable', 'held_state_not_usable', 'held_definition', 'held_cohort')" -%}
    {%- set elig = "(case when fv.gate in ('held_unregistered', 'held_out_of_registered_scope') then false when fv.gate like 'held\\_%' and fv.gate not in " ~ value_holds ~ " then null else true end)" -%}
    {%- set missing = "('absent_key', 'null', 'blank')" -%}
    {{ return([
        {'dataset': dataset, 'rule': 'R-VAL-01', 'version': '1', 'category': 'representation', 'field': 'fv.field', 'join': join,
         'eligible': elig, 'evaluated': "fv.state is distinct from 'held_shape'", 'not_evaluable': "fv.state = 'held_shape'",
         'outcome': 'fv.state',
         'finding': "fv.state not in ('zero', 'positive', 'negative', 'text_present', 'true', 'false', 'null', 'absent_key', 'blank', 'held_shape')",
         'handling': "'raw_kept_state_recorded'",
         'population_def': 'current rows of the dataset (field segment: one registered field)',
         'eligible_def': 'values whose registry row is bound and whose scope predicate is true (unknown when the registry row itself is held)',
         'evaluated_def': 'eligible values whose parent statistics shape passed (R-VAL-06); shape failures not evaluable',
         'finding_def': 'a state other than a typed value (zero/positive/negative/text/boolean) or plain missingness (null/absent/blank): invalid, cast_failed, percent_sign_missing, other diagnostic states'},
        {'dataset': dataset, 'rule': 'R-VAL-02', 'version': '1', 'category': 'representation', 'field': 'fv.field', 'join': join,
         'eligible': '(' ~ elig ~ ' and fv.state not in ' ~ missing ~ ')', 'evaluated': "fv.state is distinct from 'held_shape'",
         'not_evaluable': "fv.state = 'held_shape'",
         'outcome': "case when fv.state in ('cast_failed', 'invalid') then 'cast_failed' else 'cast_ok' end",
         'finding': "fv.state in ('cast_failed', 'invalid')", 'handling': "'raw_kept_value_null'",
         'population_def': 'current rows of the dataset (field segment: one registered field)',
         'eligible_def': 'R-VAL-01 eligible values with a present raw value (not absent, null or blank)',
         'evaluated_def': 'eligible values (shape failures not evaluable)',
         'finding_def': 'cast_failed (including a JSON type the target cannot hold)'},
        {'dataset': dataset, 'rule': 'R-VAL-05', 'version': '1', 'category': 'missingness', 'field': 'fv.field', 'join': join,
         'eligible': elig, 'evaluated': 'true',
         'outcome': "case fv.state when 'null' then case when " ~ status_expr ~ " is not null and not " ~ football_audit_completed(status_expr) ~ " then 'unknown_status_not_completed' else 'unknown_source_null' end when 'absent_key' then 'unknown_absent_key' when 'blank' then 'unknown_blank' when 'cast_failed' then 'unknown_cast_failed' when 'invalid' then 'unknown_invalid' when 'held_shape' then 'unknown_shape' else 'value_present' end",
         'finding': "fv.state in ('null', 'absent_key', 'blank', 'cast_failed', 'invalid', 'held_shape')",
         'handling': "'kept_null_reason_recorded'",
         'population_def': 'current rows of the dataset (field segment: one registered field)',
         'eligible_def': 'R-VAL-01 eligible values',
         'evaluated_def': 'every eligible value (a reason is assigned to every missing value)',
         'finding_def': 'a missing value with an unknown_<reason> (never not_applicable from absence or position)'},
    ]) }}
{%- endmacro %}


{#- One evidence parent of a reconstructed history episode (jsonb object). -#}
{% macro football_audit_evidence(role, episode, relation, parent_model, parent_row_key, provider, record_type,
                                 scope_key, record_key, version_id, payload_hash, observed_at,
                                 check_snapshot_id='null') -%}
    jsonb_build_object('role', {{ role }}::text, 'episode', ({{ episode }})::text, 'relation', {{ relation }}::text,
        'parent_model', ({{ parent_model }})::text, 'parent_row_key', ({{ parent_row_key }})::text,
        'provider', ({{ provider }})::text, 'source_record_type', ({{ record_type }})::text,
        'source_scope_key', ({{ scope_key }})::text, 'source_record_key', ({{ record_key }})::text,
        'version_id', ({{ version_id }})::text, 'payload_hash', ({{ payload_hash }})::text,
        'observed_at', {{ observed_at }}, 'check_snapshot_id', ({{ check_snapshot_id }})::text)
{%- endmacro %}


{#- Closed absence episodes of the source records of one source (R-LIN-02 history): an
    'absent' version immediately followed (next version of the same record) by a present
    version. Bounds are the two versions' first observations (the source observation clocks);
    evidence = the exact absence version (no payload hash) and the clearing version. A trailing
    absence (no later present version) is the open condition, never history. -#}
{% macro football_audit_absence_episodes(provider, versions_source) -%}
    (select v.record_type, v.scope_key, v.record_key,
            'abs:' || v.version_id as episode_id, v.observed_at as since, n.observed_at as resolved_at,
            jsonb_build_array(
                {{ football_audit_evidence("'episode_start'", "'abs:' || v.version_id", "'source_version'", 'null', 'null',
                                           "'" ~ provider ~ "'", 'v.record_type', 'v.scope_key', 'v.record_key',
                                           'v.version_id', 'null', 'v.observed_at') }},
                {{ football_audit_evidence("'episode_clearing'", "'abs:' || v.version_id", "'source_version'", 'null', 'null',
                                           "'" ~ provider ~ "'", 'v.record_type', 'v.scope_key', 'v.record_key',
                                           'n.version_id', 'n.payload_hash', 'n.observed_at') }}) as evidence
     from {{ versions_source }} as v
     join lateral (select x.version_id, x.payload_hash, x.observed_at, x.change
                   from {{ versions_source }} as x
                   where x.record_type = v.record_type and x.scope_key = v.scope_key
                     and x.record_key = v.record_key and x.version_seq > v.version_seq
                   order by x.version_seq limit 1) as n on true
     where v.change = 'absent' and n.change <> 'absent')
{%- endmacro %}


{#- Closed episodes of a link-history condition (R-MATCH-08 disagreement, R-MATCH-09 hold):
    contiguous runs of history rows where the condition holds (an evidence-only change inside a
    run is a new row of the SAME episode), closed only when the next row is a positive
    revalidation (linked, revalidated or cleared_after_revalidation). A run that ends in another
    state (a hold, an absence, an unusable mapping) is not resolved and is not emitted; the
    current run is the open condition. Evidence: the run's first and last rows and the clearing
    row (derived rows of slv_football__fixture_link_history, whose contributors are in
    slv_lineage__football_contributors). -#}
{% macro football_audit_link_episodes(history, condition, prefix) -%}
    (with h as (
         select link_id, history_seq, valid_from, row_key, link_state, revalidation_state,
                row_number() over (partition by link_id order by history_seq) as rn
         from {{ history }}),
     c as (select h.*, coalesce({{ condition }}, false) as cond from h),
     g as (select c.*, c.rn - row_number() over (partition by c.link_id, c.cond order by c.rn) as grp from c),
     runs as (select link_id, grp, min(rn) as first_rn, max(rn) as last_rn from g where cond group by link_id, grp)
     select q.link_id, '{{ prefix }}:' || st.history_seq as episode_id, st.valid_from as since, n.valid_from as resolved_at,
            jsonb_build_array(
                {{ football_audit_evidence("'episode_start'", "'" ~ prefix ~ ":' || st.history_seq", "'derived_row'",
                                           "'slv_football__fixture_link_history'", 'st.row_key', 'null', 'null', 'null', 'null',
                                           'null', 'null', 'st.valid_from') }},
                {{ football_audit_evidence("'episode_last_condition'", "'" ~ prefix ~ ":' || st.history_seq", "'derived_row'",
                                           "'slv_football__fixture_link_history'", 'la.row_key', 'null', 'null', 'null', 'null',
                                           'null', 'null', 'la.valid_from') }},
                {{ football_audit_evidence("'episode_clearing'", "'" ~ prefix ~ ":' || st.history_seq", "'derived_row'",
                                           "'slv_football__fixture_link_history'", 'n.row_key', 'null', 'null', 'null', 'null',
                                           'null', 'null', 'n.valid_from') }}) as evidence
     from runs as q
     join c as st on st.link_id = q.link_id and st.rn = q.first_rn
     join c as la on la.link_id = q.link_id and la.rn = q.last_rn
     join c as n on n.link_id = q.link_id and n.rn = q.last_rn + 1
     where n.link_state = 'linked' and n.revalidation_state in ('revalidated', 'cleared_after_revalidation'))
{%- endmacro %}


{#- The discrepancy register's columns (csv column, model column, typed target, required,
    allowed values): the one definition of the register model and of its historical usability. -#}
{% macro football_discrepancy_register_columns() -%}
    {{ return([
        ('fixture_id', 'fixture_id', 'bigint', true, none),
        ('attribute', 'attribute', 'text', true, none),
        ('flag', 'flag', 'text', true, ['orientation_suspect', 'attribute_disputed']),
        ('evidence_source', 'evidence_source', 'text', false, none),
        ('checked_at', 'checked_at', 'date_iso', false, none),
        ('resolution', 'resolution', 'text', true, ['open', 'resolved']),
        ('reviewer', 'reviewer', 'text', false, none),
    ]) }}
{%- endmacro %}


{#- A discrepancy register row is usable (live per-use context and historical reconstruction):
    its register is active under its declaration, flag and resolution valid, typed fixture id
    and a non-blank attribute present. -#}
{% macro football_discrepancy_usable(register_state, flag_valid, resolution_valid, fixture_id, attribute) -%}
    ({{ register_state }} = 'active' and coalesce({{ flag_valid }}, false)
     and coalesce({{ resolution_valid }}, false) and {{ fixture_id }} is not null
     and {{ attribute }} is not null)
{%- endmacro %}


{#- Closed episodes of reviewed discrepancy restrictions (R-SCOPE-06 history), reconstructed as of
    every OBSERVATION of the register: each valid read of the register and each valid manifest
    read is an event; at an event time t a row's state is what the current typed register model
    would have said then: its value version current at t (an absence = not present), the
    declaration its latest read up to t used, the manifest declaration active at t
    (reference_register_state_cases: register declared, same declaration, required columns) and
    the typed values (football_discrepancy_usable: valid flag and resolution, typed fixture id,
    non-blank attribute). A present row restricts its fixture unless it is a usable 'resolved'
    row. A run of restricting events closes only at the next event where the row is a usable
    resolved row; its clearing time is THAT observation (a later compatible read or manifest of
    unchanged values clears when it is observed, never at the earlier value-version time). A
    removed row, a missing or incompatible declaration, a stale read or an unusable value never
    clears; a reopened row starts a new episode; an episode closed by usable evidence stays
    closed whatever happens later. Evidence: the value version and check snapshot of the first
    restricting event, and of the clearing event, plus the manifest declaration version and
    snapshot that made the clearing usable. Inputs are the reference Bronze tables (immutable
    snapshots, membership, payloads, versions); nothing uses build or query time. -#}
{% macro football_audit_discrepancy_episodes(snapshots, records, payloads, versions) -%}
    {%- set cols = football_discrepancy_register_columns() -%}
    {%- set required = [] -%}
    {%- set allowed = {} -%}
    {%- for c in cols %}{% if c[3] %}{% do required.append(c[0]) %}{% endif %}{% if c[4] %}{% do allowed.update({c[0]: c[4]}) %}{% endif %}{% endfor -%}
    (with reads as (
         select snapshot_id, fetched_at,
                case when pg_input_is_valid(params ->> 'declaration', 'jsonb') then (params ->> 'declaration')::jsonb end
                    as observed_decl
         from {{ snapshots }}
         where valid and logical_key = 'register/fixture_discrepancies'),
     mans as (
         select s.snapshot_id, s.fetched_at, pl.payload as decl, r.payload_hash as decl_payload_hash
         from {{ snapshots }} as s
         left join {{ records }} as r
             on r.snapshot_id = s.snapshot_id and r.record_type = 'manifest' and r.scope_key = 'manifest'
             and r.record_key = 'fixture_discrepancies'
         left join {{ payloads }} as pl on pl.payload_hash = r.payload_hash
         where s.valid and s.logical_key = 'manifest'),
     events as (select fetched_at as t from reads union select fetched_at from mans),
     keys as (select distinct scope_key, record_key from {{ versions }} where record_type = 'fixture_discrepancies'),
     st as (
         select k.scope_key, k.record_key, e.t,
                ver.version_id, ver.payload_hash, ver.change, pl.payload,
                chk.snapshot_id as check_snapshot_id, chk.observed_decl,
                man.snapshot_id as manifest_snapshot_id, man.fetched_at as manifest_checked_at, man.decl as active_decl,
                man.decl_payload_hash, dv.version_id as decl_version_id
         from keys as k
         cross join events as e
         join lateral (select v.version_id, v.payload_hash, v.change
                       from {{ versions }} as v
                       where v.record_type = 'fixture_discrepancies' and v.scope_key = k.scope_key
                         and v.record_key = k.record_key and v.observed_at <= e.t
                       order by v.observed_at desc, v.version_seq desc limit 1) as ver on true
         left join {{ payloads }} as pl on pl.payload_hash = ver.payload_hash
         left join lateral (select rd.snapshot_id, rd.observed_decl
                            from reads as rd
                            join {{ records }} as m
                                on m.snapshot_id = rd.snapshot_id and m.record_type = 'fixture_discrepancies'
                                and m.scope_key = k.scope_key and m.record_key = k.record_key
                            where rd.fetched_at <= e.t
                            order by rd.fetched_at desc limit 1) as chk on true
         left join lateral (select x.* from mans as x where x.fetched_at <= e.t
                            order by x.fetched_at desc limit 1) as man on true
         left join lateral (select v.version_id from {{ versions }} as v
                            where v.record_type = 'manifest' and v.scope_key = 'manifest'
                              and v.record_key = 'fixture_discrepancies' and v.observed_at <= e.t
                            order by v.observed_at desc, v.version_seq desc limit 1) as dv on true),
     typed as (
         select st.*,
                {{ plumber_json_typed(plumber_get('st.payload', 'fixture_id'), 'bigint') }} as fixture_id,
                {{ plumber_json_typed(plumber_get('st.payload', 'attribute'), 'text') }} as attribute,
                {{ plumber_json_typed(plumber_get('st.payload', 'resolution'), 'text') }} as resolution,
                {{ reference_enum_valid('st.payload', 'flag', allowed['flag']) }} as flag_valid,
                {{ reference_enum_valid('st.payload', 'resolution', allowed['resolution']) }} as resolution_valid,
                (case {{ reference_register_state_cases('st.manifest_snapshot_id is not null', 'st.active_decl',
                                                        'st.observed_decl', required) }} end) as register_state
         from st),
     c as (
         select typed.*,
                (change <> 'absent') as present,
                coalesce(change <> 'absent' and resolution = 'resolved'
                         and {{ football_discrepancy_usable('register_state', 'flag_valid', 'resolution_valid',
                                                            'fixture_id', 'attribute') }}, false) as clear,
                row_number() over (partition by scope_key, record_key order by t) as rn
         from typed),
     c2 as (select c.*, (c.present and not c.clear) as cond from c),
     g as (select c2.*, c2.rn - row_number() over (partition by c2.scope_key, c2.record_key, c2.cond order by c2.rn) as grp
           from c2),
     runs as (select scope_key, record_key, grp, min(rn) as first_rn
              from g where cond group by scope_key, record_key, grp),
     closes as (
         select q.scope_key, q.record_key, q.first_rn, min(n.rn) as clear_rn
         from runs as q
         join g as n on n.scope_key = q.scope_key and n.record_key = q.record_key and n.rn > q.first_rn
         where not n.cond
         group by 1, 2, 3)
     select st.fixture_id::text as fid,
            'disc:' || st.version_id || ':' || st.rn as episode_id,
            st.t as since, n.t as resolved_at,
            jsonb_build_array(
                {{ football_audit_evidence("'episode_start'", "'disc:' || st.version_id || ':' || st.rn",
                                           "'source_version'", 'null', 'null', "'reference'", "'fixture_discrepancies'",
                                           'st.scope_key', 'st.record_key', 'st.version_id', 'st.payload_hash', 'st.t',
                                           'st.check_snapshot_id') }},
                {{ football_audit_evidence("'episode_clearing'", "'disc:' || st.version_id || ':' || st.rn",
                                           "'source_version'", 'null', 'null', "'reference'", "'fixture_discrepancies'",
                                           'n.scope_key', 'n.record_key', 'n.version_id', 'n.payload_hash', 'n.t',
                                           'n.check_snapshot_id') }},
                {{ football_audit_evidence("'episode_clearing_declaration'", "'disc:' || st.version_id || ':' || st.rn",
                                           "'source_version'", 'null', 'null', "'reference'", "'manifest'",
                                           "'manifest'", "'fixture_discrepancies'", 'n.decl_version_id', 'n.decl_payload_hash',
                                           'n.manifest_checked_at', 'n.manifest_snapshot_id') }}) as evidence
     from closes as k
     join g as st on st.scope_key = k.scope_key and st.record_key = k.record_key and st.rn = k.first_rn
     join g as n on n.scope_key = k.scope_key and n.record_key = k.record_key and n.rn = k.clear_rn
     where n.clear and n.fixture_id = st.fixture_id)
{%- endmacro %}


{% macro football_audit_lin02(dataset, versions_source, provider) -%}
    {%- set hist = "left join " ~ football_audit_absence_episodes(provider, versions_source) ~ " as ep on ep.record_type = r.source_record_type and ep.scope_key = r.source_scope_key and ep.record_key = r.source_record_key" -%}
    {%- set outcomes = "cross join lateral unnest(coalesce(nullif(array_remove(array[case when r.is_absent then 'record_absent_in_latest_complete' end, case when r.current_version_seq > 1 and not r.is_absent then 'version_changed' end, case when r.current_change = 'reappeared' then 'record_reappeared' end], null), '{}'), array['unchanged'])) as o(outcome)" -%}
    {{ return([
        {'dataset': dataset, 'rule': 'R-LIN-02', 'version': '1', 'category': 'source_change', 'join': outcomes,
         'eligible': 'true', 'evaluated': 'r.successful_check_count > 0', 'not_evaluable': 'coalesce(r.successful_check_count, 0) = 0',
         'outcome': 'o.outcome', 'finding': "o.outcome <> 'unchanged'",
         'handling': "case o.outcome when 'record_absent_in_latest_complete' then 'excluded_from_current_models_history_kept' else 'retained' end",
         'since': 'r.current_version_first_observed_at', 'since_basis': "'current_version_first_observed'",
         'history': 'reconstructed_from_versioned_inputs',
         'population_def': 'source records known in scope (any version, absent included)',
         'eligible_def': 'all records', 'evaluated_def': 'records with at least one valid snapshot',
         'finding_def': 'currently absent from the latest complete list, a changed version, or reappeared (informational source changes)'},
        {'dataset': dataset, 'rule': 'R-LIN-02', 'version': '1', 'category': 'source_change', 'family': 'history', 'join': hist,
         'eligible': 'true', 'evaluated': 'r.successful_check_count > 0', 'not_evaluable': 'coalesce(r.successful_check_count, 0) = 0',
         'outcome': "case when ep.episode_id is not null then 'record_absent_in_latest_complete' else 'no_resolved_absence' end",
         'finding': 'ep.episode_id is not null', 'episode': 'ep.episode_id', 'evidence': 'ep.evidence',
         'handling': "'resolved_record_reappeared'", 'since': 'ep.since', 'since_basis': "'absence_version_first_observed'",
         'resolved_at': 'ep.resolved_at',
         'population_def': 'source records known in scope (any version, absent included)',
         'eligible_def': 'all records', 'evaluated_def': 'records with at least one valid snapshot (their full version history is in Bronze)',
         'finding_def': 'each closed absence episode (an absence version followed by a present version) of the record, also while the record is absent again; one episode per interval, exact bounds and evidence (reconstructed from Bronze versions)'},
    ]) }}
{%- endmacro %}


{% macro football_audit_record_checks_dataset(dataset, model, grain_source) -%}
    {{ return({'dataset': dataset, 'grain': 'source_record', 'model_name': model, 'relation': ref(model),
               'source': "'" ~ grain_source ~ "'",
               'record_id': plumber_audit_record_id('sr', ['r.provider', 'r.source_record_type', 'r.source_scope_key', 'r.source_record_key']),
               'version': 'null', 'drill': [('record_type', 'r.source_record_type')], 'fresh': 'r.record_last_checked_at',
               'parent': 'source_version', 'parent_model': model, 'parent_version': 'r.current_version_id',
               'parent_payload': 'r.current_payload_hash',
               'population_def': 'source records known in scope as of the build (any version, absent included)'}) }}
{%- endmacro %}


{% macro football_audit_datasets(set) -%}
{%- set out = [] -%}
{%- if set == 'ref' -%}
    {%- for reg in ['assessed_scopes', 'competition_scopes', 'feed_evidence', 'field_registry', 'fixture_discrepancies',
                    'identity_mappings', 'official_result_evidence', 'role_evidence', 'round_classifications', 'team_aliases'] -%}
    {%- do out.append({'dataset': 'slv_reference__' ~ reg, 'grain': 'reference_register_row',
        'model_name': 'slv_reference__' ~ reg, 'relation': ref('slv_reference__' ~ reg), 'source': "'reference'",
        'record_id': plumber_audit_record_id('ref', ["'" ~ reg ~ "'", 'r.register_row_key']), 'version': 'r.version_id',
        'drill': [], 'fresh': 'r.record_last_checked_at', 'parent': 'source_version', 'parent_model': 'slv_reference__' ~ reg,
        'population_def': 'current rows of the register in the latest reference snapshot'}) -%}
    {%- endfor -%}
    {%- do out.append(football_audit_record_checks_dataset('slv_reference__record_checks', 'slv_reference__record_checks', 'reference')) -%}
{%- elif set == 'api' -%}
    {%- do out.append(football_audit_record_checks_dataset('slv_api_football__record_checks', 'slv_api_football__record_checks', 'api_football')) -%}
    {%- do out.append({'dataset': 'slv_api_football__fixtures', 'grain': 'api_fixture', 'model_name': 'slv_api_football__fixtures',
        'relation': ref('slv_api_football__fixtures'), 'source': "'api_football'",
        'record_id': plumber_audit_record_id('fx', ['coalesce(r.fixture_id::text, r.row_key)']), 'version': 'null',
        'drill': [('competition_id', 'r.competition_id'), ('season_year', 'r.season_year')],
        'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row', 'parent_model': 'slv_api_football__fixtures',
        'population_def': 'API fixtures (merged list + detail records) in scope'}) -%}
    {%- do out.append({'dataset': 'slv_api_football__fixture_scores', 'grain': 'api_fixture_score_period',
        'model_name': 'slv_api_football__fixture_scores', 'relation': ref('slv_api_football__fixture_scores'), 'source': "'api_football'",
        'record_id': plumber_audit_record_id('fs', ['r.fixture_id', 'r.score_period']), 'version': 'null',
        'drill': [], 'fresh': 'null', 'parent': 'source_version', 'parent_model': 'slv_api_football__fixture_scores',
        'population_def': 'API fixture x score period rows in scope'}) -%}
    {%- do out.append({'dataset': 'slv_api_football__lineup_slots', 'grain': 'lineup_slot', 'model_name': 'slv_api_football__lineup_slots',
        'relation': ref('slv_api_football__lineup_slots'), 'source': "'api_football'",
        'record_id': plumber_audit_record_id('ls', ['r.fixture_id', 'r.version_id', 'r.lineup_team_ordinal', 'r.section', 'r.slot_ordinal']),
        'version': 'r.version_id', 'drill': [], 'fresh': 'null', 'parent': 'source_version', 'parent_model': 'slv_api_football__lineup_slots',
        'population_def': 'lineup slots of the current detail versions in scope'}) -%}
    {%- set blocks = "(select fixture_id, version_id, 'lineups'::text as section, lineup_team_ordinal as block_ordinal, team_id, team_in_fixture = 'in_fixture' as in_fixture, team_id is null as team_unknown, provider, source_record_type, source_scope_key, source_record_key, payload_hash from " ~ ref('slv_api_football__lineups') ~ " union all select fixture_id, version_id, 'statistics', team_block_ordinal, min(team_id), bool_and(team_in_fixture = 'in_fixture'), bool_and(team_id is null), min(provider), min(source_record_type), min(source_scope_key), min(source_record_key), min(payload_hash) from " ~ ref('slv_api_football__team_stats') ~ " group by fixture_id, version_id, team_block_ordinal union all select fixture_id, version_id, 'players', team_block_ordinal, min(team_id), bool_and(team_in_fixture = 'in_fixture'), bool_and(team_id is null), min(provider), min(source_record_type), min(source_scope_key), min(source_record_key), min(payload_hash) from " ~ ref('slv_api_football__player_observations') ~ " group by fixture_id, version_id, team_block_ordinal)" -%}
    {%- do out.append({'dataset': 'slv_api_football__team_blocks', 'grain': 'team_block', 'model_name': 'slv_api_football__lineups+team_stats+player_observations',
        'relation': blocks, 'source': "'api_football'",
        'record_id': plumber_audit_record_id('tb', ['r.fixture_id', 'r.version_id', 'r.section', 'r.block_ordinal']),
        'version': 'r.version_id', 'drill': [], 'fresh': 'null', 'parent': 'source_version', 'parent_model': 'slv_api_football__lineups+team_stats+player_observations',
        'population_def': 'team blocks (lineups, statistics, players) of the current detail versions in scope'}) -%}
    {%- do out.append({'dataset': 'slv_api_football__event_version_matches', 'grain': 'event_observation',
        'model_name': 'slv_api_football__event_version_matches', 'relation': ref('slv_api_football__event_version_matches'),
        'source': "'api_football'", 'record_id': football_audit_key('r.row_key', 'evm'), 'version': 'r.version_id',
        'drill': [], 'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row',
        'parent_model': 'slv_api_football__event_version_matches',
        'population_def': 'current events of fixtures whose detail record has an earlier payload version (dataset version_matching)'}) -%}
{%- elif set == 'fd' -%}
    {%- do out.append(football_audit_record_checks_dataset('slv_football_data__record_checks', 'slv_football_data__record_checks', 'football_data')) -%}
    {%- do out.append({'dataset': 'slv_football_data__matches', 'grain': 'fd_match', 'model_name': 'slv_football_data__matches',
        'relation': ref('slv_football_data__matches'), 'source': "'football_data'",
        'record_id': plumber_audit_record_id('fdm', ['r.fd_scope_key', 'r.fd_record_key']), 'version': 'null',
        'drill': [('fd_scope_key', 'r.fd_scope_key')], 'fresh': 'r.record_last_checked_at', 'parent': 'source_version',
        'parent_model': 'slv_football_data__matches', 'population_def': 'current Football-Data match records in scope'}) -%}
    {%- do out.append({'dataset': 'slv_football_data__odds', 'grain': 'odds_cell', 'model_name': 'slv_football_data__odds',
        'relation': ref('slv_football_data__odds'), 'source': "'football_data'",
        'record_id': plumber_audit_record_id('odd', ['r.fd_scope_key', 'r.fd_record_key', 'r.version_id', 'r.source_header']),
        'version': 'r.version_id', 'drill': [('fd_scope_key', 'r.fd_scope_key')], 'fresh': 'null', 'parent': 'source_version',
        'parent_model': 'slv_football_data__odds', 'population_def': 'odds cells (current match version x odds header present in its file) in scope'}) -%}
{%- elif set == 'fd_ref' -%}
    {%- do out.append({'dataset': 'slv_football__fd_value_uses', 'grain': 'fd_value_cell', 'model_name': 'slv_football__fd_value_uses',
        'relation': ref('slv_football__fd_value_uses'), 'source': "'football_data'",
        'record_id': plumber_audit_record_id('fdv', ['r.fd_scope_key', 'r.fd_record_key', 'r.version_id', 'r.source_header']),
        'version': 'r.version_id', 'drill': [('fd_scope_key', 'r.fd_scope_key')], 'fresh': 'r.oldest_contributor_last_checked_at',
        'parent': 'derived_row', 'parent_model': 'slv_football__fd_value_uses',
        'population_def': 'registered Football-Data team statistic and odds values (current match version x header) in scope'}) -%}
{%- elif set == 'api_ref' -%}
    {%- set comp = [('competition_id', 'r.competition_id'), ('season_year', 'r.season_year')] -%}
    {%- do out.append({'dataset': 'slv_api_football__player_observations', 'grain': 'player_observation',
        'model_name': 'slv_football__player_measurements', 'relation': ref('slv_football__player_measurements'), 'source': "'api_football'",
        'record_id': plumber_audit_record_id('po', ['r.fixture_id', 'r.version_id', 'r.team_block_ordinal', 'r.player_ordinal']),
        'version': 'r.version_id', 'drill': comp, 'fresh': 'r.oldest_contributor_last_checked_at',
        'parent': 'derived_row', 'parent_model': 'slv_football__player_measurements',
        'population_def': 'player observations of the current detail versions in scope (anonymous observations included, never merged)'}) -%}
    {%- do out.append({'dataset': 'slv_api_football__team_stats', 'grain': 'team_stat_observation',
        'model_name': 'slv_football__team_measurements', 'relation': ref('slv_football__team_measurements'), 'source': "'api_football'",
        'record_id': plumber_audit_record_id('ts', ['r.fixture_id', 'r.version_id', 'r.team_block_ordinal', 'r.stat_ordinal']),
        'version': 'r.version_id', 'drill': comp, 'fresh': 'r.oldest_contributor_last_checked_at',
        'parent': 'derived_row', 'parent_model': 'slv_football__team_measurements',
        'population_def': 'team statistic observations of the current detail versions in scope'}) -%}
    {%- set ev = "(select e.*, f.competition_id, f.season_year from " ~ ref('slv_football__event_observations') ~ " as e left join " ~ ref('slv_api_football__fixtures') ~ " as f on f.fixture_id = e.fixture_id)" -%}
    {%- do out.append({'dataset': 'slv_api_football__events', 'grain': 'event_observation',
        'model_name': 'slv_football__event_observations', 'relation': ev, 'source': "'api_football'",
        'record_id': plumber_audit_record_id('ev', ['r.fixture_id', 'r.version_id', 'r.event_ordinal']),
        'version': 'r.version_id', 'drill': comp, 'fresh': 'r.oldest_contributor_last_checked_at',
        'parent': 'derived_row', 'parent_model': 'slv_football__event_observations',
        'population_def': 'event observations of the current detail versions in scope (identical representations each a record)'}) -%}
    {%- do out.append({'dataset': 'slv_football__player_participation', 'grain': 'fixture_team_player_ref',
        'model_name': 'slv_football__player_participation', 'relation': ref('slv_football__player_participation'), 'source': "'conformed'",
        'record_id': football_audit_key('r.row_key', 'ftp'), 'version': 'null', 'drill': comp,
        'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row', 'parent_model': 'slv_football__player_participation',
        'population_def': 'fixture x team x resolved provider player units (positive provider ids only)'}) -%}
    {%- set ft = "(select fixture_id, team_id, min(competition_id) as competition_id, min(season_year) as season_year, min(status_class) as status_class, count(*) as observation_count, count(*) filter (where player_ref is null) as unresolved_count, case when bool_or(oldest_contributor_last_checked_at is null) then null else min(oldest_contributor_last_checked_at) end as oldest_contributor_last_checked_at from " ~ ref('slv_football__player_measurements') ~ " where team_id is not null group by fixture_id, team_id)" -%}
    {%- do out.append({'dataset': 'slv_football__fixture_teams', 'grain': 'fixture_team', 'model_name': 'slv_football__player_measurements',
        'relation': ft, 'source': "'conformed'", 'record_id': plumber_audit_record_id('ft', ['r.fixture_id', 'r.team_id']), 'version': 'null',
        'drill': comp, 'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'aggregate',
        'parent_model': 'slv_football__player_measurements', 'parent_key': "'ft:' || r.fixture_id || '/' || r.team_id",
        'population_def': 'fixture x team units with player observations in the current detail'}) -%}
    {%- for m, g, p, d in [('slv_football__card_candidates', 'fixture_team_player_ref', 'cc', 'fixture x event team x resolved actor units with card events'),
                         ('slv_football__team_event_counts', 'event_count_cell', 'ec', 'team event count cells (fixture x team x counting rule x period scope)'),
                         ('slv_football__team_rollup_comparisons', 'fixture_team_measure_comparison', 'cmp', 'team figure vs identified-player rollup rows (fixture x team x period x measure x comparison dataset)'),
                         ('slv_football__team_shot_cohorts', 'fixture_team', 'ft', 'fixture x team units with a team statistics block (dataset shot_cohort)'),
                         ('slv_research__event_count_variants', 'event_count_variant_rule', 'ecv', 'research event count variant rules (inactive)'),
                         ('slv_research__null_zero_variants', 'variant_cell', 'var', 'empirical null->0 variant cells (inactive: no rows)')] -%}
    {%- do out.append({'dataset': m, 'grain': g, 'model_name': m, 'relation': ref(m), 'source': "'conformed'",
        'record_id': football_audit_key('r.row_key', p), 'version': 'null', 'drill': [],
        'fresh': ('null' if m.startswith('slv_research') else 'r.oldest_contributor_last_checked_at'),
        'parent': 'derived_row', 'parent_model': m, 'population_def': d}) -%}
    {%- endfor -%}
{%- elif set == 'api_fd_ref' -%}
    {%- set comp = [('competition_id', 'r.competition_id'), ('season_year', 'r.season_year')] -%}
    {%- do out.append({'dataset': 'slv_football__fixture_links', 'grain': 'link', 'model_name': 'slv_football__fixture_links',
        'relation': ref('slv_football__fixture_links'), 'source': "'conformed'", 'record_id': plumber_audit_record_id('lnk', ['r.link_id']),
        'version': 'null', 'drill': comp, 'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row',
        'parent_model': 'slv_football__fixture_links',
        'population_def': 'current links (one per API fixture and one per FD record without an established API link)'}) -%}
    {%- do out.append({'dataset': 'slv_football__team_crosswalk', 'grain': 'crosswalk_name', 'model_name': 'slv_football__team_crosswalk',
        'relation': ref('slv_football__team_crosswalk'), 'source': "'conformed'",
        'record_id': plumber_audit_record_id('xw', ['r.fd_scope_key', 'r.fd_team_name']), 'version': 'null',
        'drill': [('fd_scope_key', 'r.fd_scope_key')], 'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row',
        'parent_model': 'slv_football__team_crosswalk', 'population_def': 'distinct FD team names per FD scope'}) -%}
    {%- set cfx = "(select f.*, o.evidence_rows, o.explained from " ~ ref('slv_football__fixtures') ~ " as f left join (select fixture_id, count(*) as evidence_rows, bool_or(played_relation = 'explained_concept_difference') as explained from " ~ ref('slv_football__official_results') ~ " group by fixture_id) as o on o.fixture_id = f.fixture_id)" -%}
    {%- do out.append({'dataset': 'slv_football__fixtures', 'grain': 'conformed_fixture', 'model_name': 'slv_football__fixtures',
        'relation': cfx, 'source': "'conformed'", 'record_id': plumber_audit_record_id('cfx', ['r.fixture_id']), 'version': 'null',
        'drill': comp, 'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row', 'parent_model': 'slv_football__fixtures',
        'population_def': 'conformed fixtures (one per current API fixture) in scope'}) -%}
    {%- do out.append({'dataset': 'slv_football__played_scores', 'grain': 'conformed_fixture_period', 'model_name': 'slv_football__played_scores',
        'relation': "(select s.*, f.competition_id, f.season_year from " ~ ref('slv_football__played_scores') ~ " as s left join " ~ ref('slv_football__fixtures') ~ " as f on f.fixture_id = s.fixture_id)",
        'source': "'conformed'", 'record_id': plumber_audit_record_id('cfp', ['r.fixture_id', 'r.score_period']), 'version': 'null',
        'drill': comp, 'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row', 'parent_model': 'slv_football__played_scores',
        'population_def': 'conformed fixture x score period rows in scope'}) -%}
    {%- do out.append({'dataset': 'slv_football__team_stat_comparisons', 'grain': 'fixture_side_measure_comparison',
        'model_name': 'slv_football__team_stat_comparisons', 'relation': ref('slv_football__team_stat_comparisons'), 'source': "'conformed'",
        'record_id': football_audit_key('r.row_key', 'cmp'), 'version': 'null', 'drill': [], 'fresh': 'r.oldest_contributor_last_checked_at',
        'parent': 'derived_row', 'parent_model': 'slv_football__team_stat_comparisons',
        'population_def': 'API vs FD team statistic rows of linked fixtures (dataset cross_provider)'}) -%}
    {%- do out.append({'dataset': 'slv_football__structural_pairs', 'grain': 'competition_season', 'model_name': 'slv_football__structural_pairs',
        'relation': ref('slv_football__structural_pairs'), 'source': "'conformed'",
        'record_id': plumber_audit_record_id('cs', ['r.competition_id', 'r.season_year']), 'version': 'null', 'drill': [],
        'fresh': 'r.oldest_contributor_last_checked_at', 'parent': 'derived_row', 'parent_model': 'slv_football__structural_pairs',
        'population_def': 'competition-seasons of the current conformed fixtures'}) -%}
{%- endif -%}
{{ return(out) }}
{%- endmacro %}


{% macro football_audit_rules(set) -%}
{%- set out = [] -%}
{%- if set == 'ref' -%}
    {%- for reg in ['assessed_scopes', 'competition_scopes', 'feed_evidence', 'field_registry', 'fixture_discrepancies',
                    'identity_mappings', 'official_result_evidence', 'role_evidence', 'round_classifications', 'team_aliases'] -%}
    {%- set invalid_value = "exists (select 1 from jsonb_each(to_jsonb(r)) as kv where (kv.key like '%\\_valid' and kv.value = 'false'::jsonb) or (kv.key like '%\\_state' and kv.key <> 'register_state' and kv.key <> 'record_check_state' and kv.value #>> '{}' in ('invalid', 'cast_failed')))" -%}
    {%- do out.append({'dataset': 'slv_reference__' ~ reg, 'rule': 'R-REF-01', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.register_state in ('no_manifest', 'removed_from_manifest') then 'unknown_register' when r.register_state <> 'active' then 'invalid_schema' when " ~ invalid_value ~ " then 'invalid_value' else 'valid' end",
        'finding': "r.register_state <> 'active' or " ~ invalid_value,
        'handling': "case when r.register_state <> 'active' then 'row_held_not_used' else 'invalid_value_held' end",
        'since': 'r.version_first_observed_at', 'since_basis': "'register_row_version_first_observed'",
        'population_def': 'current rows of the register', 'eligible_def': 'all rows', 'evaluated_def': 'all rows (declaration and values validated)',
        'finding_def': 'register not in the active manifest, declaration changed/unknown or schema incompatible, or an invalid enum/typed value (values never echoed)'}) -%}
    {%- endfor -%}
    {%- do out.append({'dataset': 'slv_reference__identity_mappings', 'rule': 'R-ID-05', 'version': '1', 'category': 'identity_link',
        'eligible': 'true', 'evaluated': 'r.is_active', 'not_evaluable': 'not r.is_active',
        'outcome': "case when r.mapping_state in ('candidate_unverified', 'verified', 'rejected') then r.mapping_state else 'unrecognized_state' end",
        'finding': "r.mapping_state is distinct from 'verified' and r.mapping_state is distinct from 'rejected'",
        'handling': "'not_applied_to_person_attribution'",
        'population_def': 'current identity mapping register rows', 'eligible_def': 'all rows',
        'evaluated_def': 'rows of an active register declaration',
        'finding_def': 'a candidate (unverified) or unrecognised mapping state: never applied (verified rows still need scope, reviewer and evidence at use)'}) -%}
    {%- for x in football_audit_lin02('slv_reference__record_checks', source('reference', 'versions'), 'reference') %}{% do out.append(x) %}{% endfor -%}
{%- elif set == 'api' -%}
    {%- for x in football_audit_lin02('slv_api_football__record_checks', source('api_football', 'versions'), 'api_football') %}{% do out.append(x) %}{% endfor -%}
    {%- set d = 'slv_api_football__fixtures' -%}
    {%- do out.append({'dataset': d, 'rule': 'R-SCOPE-02', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'r.status_short is not null', 'not_evaluable': 'r.status_short is null',
        'outcome': 'r.status_class', 'finding': "r.status_class = 'unseen_code'", 'handling': "'held_until_mapping_reviewed'",
        'population_def': 'API fixtures in scope', 'eligible_def': 'all', 'evaluated_def': 'fixtures with a status code',
        'finding_def': 'an unseen status code (held)'}) -%}
    {%- do out.append({'dataset': d, 'rule': 'R-SCOPE-03', 'version': '1', 'category': 'missingness',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.status_held then 'held_for_review' else 'not_held' end", 'finding': 'r.status_held',
        'handling': "'no_automatic_performance_inclusion'",
        'population_def': 'API fixtures in scope', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'status held for review (unseen or missing code)'}) -%}
    {%- set src = "cross join lateral (values ('scope', r.scope_outcome), ('teams', r.teams_outcome), ('kickoff', r.kickoff_outcome), ('status', r.status_outcome), ('referee', r.referee_outcome), ('venue', r.venue_outcome), ('goals', r.goals_outcome)) as a(attribute, o)" -%}
    {%- do out.append({'dataset': d, 'rule': 'R-SRC-01', 'version': '2', 'category': 'source_change', 'join': src,
        'eligible': "r.list_version_id is not null and r.detail_version_id is not null",
        'evaluated': 'a.o is not null', 'not_evaluable': 'a.o is null',
        'outcome': "case when a.o in ('disagree', 'detail_older_than_list') then a.attribute || '_' || a.o else a.o end",
        'finding': "a.o in ('disagree', 'detail_older_than_list')", 'handling': "'precedence_applied_other_value_kept'",
        'population_def': 'API fixtures in scope', 'eligible_def': 'fixtures with both a list version and a detail version',
        'evaluated_def': 'eligible fixtures (per attribute)',
        'finding_def': 'a per-attribute list/detail disagreement or a detail older than the list (informational source change; precedence in contract 3.2)'}) -%}
    {%- set ver = "left join (select fixture_id, count(*) as payload_versions, count(distinct (kickoff_utc, status_short, round_raw, home_team_id, away_team_id, venue_id, referee_name_raw)) as attribute_states, min(version_first_observed_at) filter (where version_seq > 1) as first_change_at from " ~ ref('slv_api_football__fixture_versions') ~ " where payload_present group by fixture_id) as v on v.fixture_id = r.fixture_id" -%}
    {%- do out.append({'dataset': d, 'rule': 'R-MATCH-07', 'version': '1', 'category': 'source_change', 'join': ver,
        'eligible': 'coalesce(v.payload_versions, 0) > 1', 'evaluated': 'true',
        'outcome': "case when v.attribute_states > 1 then 'attribute_changed' else 'payload_changed_attributes_same' end",
        'finding': 'v.attribute_states > 1', 'handling': "'same_match_prior_versions_retained'",
        'since': 'v.first_change_at', 'since_basis': "'changed_version_first_observed'",
        'population_def': 'API fixtures in scope', 'eligible_def': 'fixtures with more than one payload version (list or detail)',
        'evaluated_def': 'eligible fixtures',
        'finding_def': 'a schedule/status/round/team/venue/referee attribute changed across versions (informational; one entity kept)'}) -%}
    {%- do out.append({'dataset': 'slv_api_football__fixture_scores', 'rule': 'R-RESULT-04', 'version': '1', 'category': 'representation',
        'eligible': football_audit_completed('r.fixture_status_class'), 'evaluated': 'true',
        'outcome': "case when r.period_applicability = 'not_applicable_established' then 'not_applicable' when r.score_period = 'extratime_raw' then 'extratime_raw_held' when r.period_applicability like 'unknown%' then 'unknown' else r.score_period end",
        'finding': "r.score_period = 'extratime_raw' and r.period_applicability <> 'not_applicable_established' or r.period_applicability like 'unknown%'",
        'handling': "'period_kept_distinct'",
        'population_def': 'API fixture x score period rows', 'eligible_def': 'rows of completed-class fixtures', 'evaluated_def': 'eligible rows',
        'finding_def': 'extra-time raw score held (meaning unverified) or an unknown period applicability'}) -%}
    {%- set ls = 'slv_api_football__lineup_slots' -%}
    {%- do out.append({'dataset': ls, 'rule': 'R-ID-02', 'version': '1', 'category': 'identity_link',
        'eligible': "r.identity_state <> 'unidentified_absent'", 'evaluated': 'true',
        'outcome': "case when r.slot_player_ref is not null then 'resolved_ref' else 'unidentified' end",
        'finding': 'r.slot_player_ref is null', 'handling': "'kept_unresolved_never_merged'",
        'population_def': 'lineup slots of current details', 'eligible_def': 'slots with a player id key', 'evaluated_def': 'eligible slots',
        'finding_def': 'unidentified slot (id 0, negative, null or malformed; informational)'}) -%}
    {%- do out.append({'dataset': ls, 'rule': 'R-VAL-04', 'version': '1', 'category': 'identity_link', 'field': "'player.id'",
        'eligible': "r.identity_state <> 'unidentified_absent'", 'evaluated': 'true',
        'outcome': "case r.identity_state when 'resolved_ref' then 'valid_positive' when 'unidentified_zero' then 'sentinel_zero' when 'unidentified_null' then 'null' when 'unidentified_negative' then 'negative' else 'invalid' end",
        'finding': "r.identity_state in ('unidentified_zero', 'unidentified_negative', 'unidentified_invalid')", 'handling': "'unresolved_raw_id_kept'",
        'population_def': 'lineup slots of current details', 'eligible_def': 'slots whose id key is present', 'evaluated_def': 'eligible slots',
        'finding_def': 'a sentinel (0), negative or malformed identifier (never a measurement or identity); a present null id is ordinary missingness'}) -%}
    {%- set tb = 'slv_api_football__team_blocks' -%}
    {%- do out.append({'dataset': tb, 'rule': 'R-ID-11', 'version': '1', 'category': 'identity_link',
        'eligible': 'true', 'evaluated': 'not r.team_unknown', 'not_evaluable': 'r.team_unknown',
        'outcome': "case when r.in_fixture then 'in_fixture' else 'not_in_fixture' end",
        'finding': 'not coalesce(r.in_fixture, false)', 'handling': "'held_from_team_level_use'",
        'population_def': 'team blocks of current details', 'eligible_def': 'all', 'evaluated_def': 'blocks with a team id',
        'finding_def': 'a block whose team is not in the fixture'}) -%}
    {%- set dup = "left join (select fixture_id, version_id, team_id, count(*) as blocks_for_team from " ~ ref('slv_api_football__lineups') ~ " where team_id is not null group by 1, 2, 3) as k on r.section = 'lineups' and k.fixture_id = r.fixture_id and k.version_id = r.version_id and k.team_id = r.team_id left join (select fixture_id, version_id, team_id, count(distinct team_block_ordinal) as blocks_for_team from " ~ ref('slv_api_football__team_stats') ~ " where team_id is not null group by 1, 2, 3) as k2 on r.section = 'statistics' and k2.fixture_id = r.fixture_id and k2.version_id = r.version_id and k2.team_id = r.team_id left join (select fixture_id, version_id, team_id, count(distinct team_block_ordinal) as blocks_for_team from " ~ ref('slv_api_football__player_observations') ~ " where team_id is not null group by 1, 2, 3) as k3 on r.section = 'players' and k3.fixture_id = r.fixture_id and k3.version_id = r.version_id and k3.team_id = r.team_id" -%}
    {%- do out.append({'dataset': tb, 'rule': 'R-VAL-06', 'version': '1', 'category': 'representation', 'join': dup,
        'eligible': 'true', 'evaluated': 'not r.team_unknown', 'not_evaluable': 'r.team_unknown',
        'outcome': "case when coalesce(k.blocks_for_team, k2.blocks_for_team, k3.blocks_for_team, 1) > 1 then 'unexpected_team_block' else 'shape_ok' end",
        'finding': 'coalesce(k.blocks_for_team, k2.blocks_for_team, k3.blocks_for_team, 1) > 1', 'handling': "'held_raw_kept'",
        'population_def': 'team blocks of current details', 'eligible_def': 'all', 'evaluated_def': 'blocks with a team id',
        'finding_def': 'two blocks of one section for the same team (never merged)'}) -%}
    {%- do out.append({'dataset': 'slv_api_football__event_version_matches', 'rule': 'R-EVENT-13', 'version': '1', 'category': 'source_change',
        'eligible': 'true', 'evaluated': 'true', 'outcome': 'r.match_state', 'finding': 'true',
        'handling': "'heuristic_link_flagged_no_patching'",
        'population_def': 'current events of fixtures whose detail changed version', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'every heuristic cross-version link and every unmatched event (informational; Silver always rebuilds from the current version)'}) -%}
{%- elif set == 'fd' -%}
    {%- for x in football_audit_lin02('slv_football_data__record_checks', source('football_data', 'versions'), 'football_data') %}{% do out.append(x) %}{% endfor -%}
    {%- set chk = "join " ~ ref('slv_football_data__match_checks') ~ " as mc on mc.fd_scope_key = r.fd_scope_key and mc.fd_record_key = r.fd_record_key cross join lateral (values (mc.shots_check), (mc.ftr_check), (mc.ht_ft_check)) as c(o)" -%}
    {%- do out.append({'dataset': 'slv_football_data__matches', 'rule': 'R-RESULT-11', 'version': '1', 'category': 'reconciliation', 'join': chk,
        'eligible': 'true', 'evaluated': "c.o <> 'not_comparable'", 'not_evaluable': "c.o = 'not_comparable'",
        'outcome': 'c.o', 'finding': "c.o not in ('ok', 'not_comparable')", 'handling': "'flagged_values_kept'",
        'population_def': 'current FD match records', 'eligible_def': 'all', 'evaluated_def': 'records with the compared cells typed (per check)',
        'finding_def': 'HST/AST above HS/AS, FTR inconsistent or unrecognised, half time above full time (validity counterexamples; flags only)'}) -%}
    {%- do out.append({'dataset': 'slv_football_data__matches', 'rule': 'R-TIME-02', 'version': '1', 'category': 'reconciliation',
        'join': "cross join lateral unnest(coalesce(nullif(array_remove(array[case when r.fd_clock_assumption_state in ('local_time_ambiguous', 'local_time_nonexistent') then r.fd_clock_assumption_state end, case when r.fd_dst_transition_day then 'dst_transition_day' end, case when r.fd_london_dublin_agree = false then 'london_dublin_differ' end], null), '{}'), array['clock_assumed_unambiguous'])) as t(o)",
        'eligible': 'r.fd_date is not null and r.fd_local_time is not null', 'evaluated': 'true',
        'outcome': 't.o', 'finding': "t.o <> 'clock_assumed_unambiguous'", 'handling': "'source_clock_kept_assumption_labelled'",
        'population_def': 'current FD match records', 'eligible_def': 'records with Date and Time',
        'evaluated_def': 'eligible records (the comparison with the API kickoff is R-MATCH-06 time_diagnostic on links)',
        'finding_def': 'an ambiguous or nonexistent local time under the Europe/London assumption, a DST transition day, or London/Dublin disagreement'}) -%}
    {%- set o = 'slv_football_data__odds' -%}
    {%- do out.append({'dataset': o, 'rule': 'R-ODDS-01', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.market is not null and r.phase is not null and r.bookmaker_family is not null then 'parsed' else 'unparsed_header' end",
        'finding': 'r.market is null or r.phase is null or r.bookmaker_family is null', 'handling': "'raw_header_kept'",
        'population_def': 'odds cells', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'a header outside the parsed grammar (such headers stay raw in the match row; none reach this table by construction)'}) -%}
    {%- do out.append({'dataset': o, 'rule': 'R-ODDS-03', 'version': '1', 'category': 'representation',
        'eligible': "r.market = 'asian_handicap'", 'evaluated': 'true',
        'outcome': "case when r.ah_line_use = 'line_present' then 'line_attached' else 'line_missing' end",
        'finding': "r.ah_line_use is distinct from 'line_present'", 'handling': "'held_from_ah_use'",
        'population_def': 'odds cells', 'eligible_def': 'Asian handicap cells', 'evaluated_def': 'eligible cells',
        'finding_def': 'the phase line (AHh pre-closing, AHCh closing) missing, blank or malformed'}) -%}
    {%- do out.append({'dataset': o, 'rule': 'R-ODDS-06', 'version': '1', 'category': 'source_change',
        'eligible': 'r.is_pinnacle_family', 'evaluated': 'r.fd_date is not null', 'not_evaluable': 'r.fd_date is null',
        'outcome': 'r.pinnacle_period_state', 'finding': "r.pinnacle_period_state = 'pinnacle_flagged_period'",
        'handling': "'retained_excluded_from_default_benchmarks'",
        'population_def': 'odds cells', 'eligible_def': 'Pinnacle family cells (P, PS)', 'evaluated_def': 'eligible cells with an FD date',
        'finding_def': 'a Pinnacle price dated in the flagged period'}) -%}
    {%- do out.append({'dataset': o, 'rule': 'R-ODDS-07', 'version': '1', 'category': 'representation',
        'eligible': "r.price_state not in ('absent_key', 'blank', 'null')", 'evaluated': 'true',
        'outcome': "case when r.price_state in ('cast_failed', 'invalid') then 'cast_failed' else r.price_validity end",
        'finding': "r.price_state in ('cast_failed', 'invalid') or r.price_validity is distinct from 'valid_price'",
        'handling': "'raw_kept_invalid_for_benchmark_use'",
        'population_def': 'odds cells', 'eligible_def': 'cells with a present price text', 'evaluated_def': 'eligible cells',
        'finding_def': 'a decimal price not above 1 or an uncastable price (no booksum or other threshold)'}) -%}
    {%- do out.append({'dataset': o, 'rule': 'R-ODDS-09', 'version': '1', 'category': 'missingness',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.price_state = 'absent_key' then 'absent_key' when r.price_state = 'blank' then 'blank' else 'present' end",
        'finding': "r.price_state in ('absent_key', 'blank')", 'handling': "'neither_is_zero'",
        'population_def': 'odds cells (headers present in the file; an absent header has no cell, see file headers)',
        'eligible_def': 'all', 'evaluated_def': 'all', 'finding_def': 'a blank cell (or absent key) in a present header'}) -%}
{%- elif set == 'fd_ref' -%}
    {%- set fv = "cross join lateral (select coalesce(r.registry_id, 'header:' || r.source_header) as field, r.value_state as state, r.value_use as gate) as fv" -%}
    {%- for x in football_audit_field_rules('slv_football__fd_value_uses', fv) %}{% do out.append(x) %}{% endfor -%}
    {%- do out.append({'dataset': 'slv_football__fd_value_uses', 'rule': 'R-REG-01', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.registry_id is null then 'unregistered' when r.field_gate_state <> 'active' then 'registry_row_held' else 'registered' end",
        'finding': "r.registry_id is null or r.field_gate_state <> 'active'", 'handling': "'kept_raw_held_from_standard_use'",
        'population_def': 'registered FD value cells', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'a header without an active registry row (unregistered, or its registry row held)'}) -%}
{%- elif set == 'api_ref' -%}
    {%- set po = 'slv_api_football__player_observations' -%}
    {%- set rfx = "left join (select distinct on (bound_column) bound_column, registry_id from " ~ ref('slv_football__registry_fields') ~ " where bound_model = 'slv_api_football__player_observations' and binding_state = 'bound' order by bound_column, register_row_active desc, registry_id, version_id) as rfx on rfx.bound_column = fv0.col" -%}
    {%- set vals = [] -%}
    {%- for path, col, target, unit, kind, definition, use in api_player_stat_registry() -%}
        {%- set g = col ~ ('_registry_use' if col in ('saves', 'conceded') else '_use') -%}
        {%- do vals.append("('" ~ col ~ "', r." ~ col ~ "_state, r." ~ g ~ ")") -%}
    {%- endfor -%}
    {%- set fv = "cross join lateral (values " ~ (vals | join(', ')) ~ ") as fv0(col, state, gate) " ~ rfx ~ " cross join lateral (select coalesce(rfx.registry_id, 'column:' || fv0.col) as field, fv0.state, fv0.gate) as fv" -%}
    {%- for x in football_audit_field_rules(po, fv, 'r.status_class') %}{% do out.append(x) %}{% endfor -%}
    {%- set src = ref('slv_api_football__player_observations') -%}
    {%- do out.append({'dataset': po, 'rule': 'R-REG-01', 'version': '1', 'category': 'representation',
        'join': "left join " ~ src ~ " as s on s.version_id = r.version_id and s.team_block_ordinal = r.team_block_ordinal and s.player_ordinal = r.player_ordinal",
        'eligible': 'true', 'evaluated': 's.version_id is not null', 'not_evaluable': 's.version_id is null',
        'outcome': "case when s.extra_stats_raw is not null and s.extra_stats_raw <> '{}'::jsonb then 'unregistered' else 'registered' end",
        'finding': "s.extra_stats_raw is not null and s.extra_stats_raw <> '{}'::jsonb", 'handling': "'unregistered_keys_kept_raw_held'",
        'population_def': 'player observations', 'eligible_def': 'all', 'evaluated_def': 'observations with their source row',
        'finding_def': 'an observation carrying statistic keys outside the registry (kept raw in extra_stats_raw)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-ID-02', 'version': '1', 'category': 'identity_link',
        'eligible': "r.identity_state <> 'unidentified_absent'", 'evaluated': 'true',
        'outcome': "case when r.player_ref is not null then 'resolved_ref' else 'unidentified' end", 'finding': 'r.player_ref is null',
        'handling': "'kept_unresolved_never_merged'",
        'population_def': 'player observations', 'eligible_def': 'observations with a player id key', 'evaluated_def': 'eligible observations',
        'finding_def': 'an unidentified observation (informational)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-ID-03', 'version': '1', 'category': 'identity_link',
        'join': "left join " ~ src ~ " as s3 on s3.version_id = r.version_id and s3.team_block_ordinal = r.team_block_ordinal and s3.player_ordinal = r.player_ordinal",
        'eligible': 'r.player_ref is null', 'evaluated': 'true',
        'outcome': "case when s3.version_id is not null and s3.player_ref is null then 'preserved' else 'not_preserved' end",
        'finding': 's3.version_id is null or s3.player_ref is not null', 'handling': "'never_merged'",
        'population_def': 'player observations', 'eligible_def': 'unidentified observations', 'evaluated_def': 'eligible observations',
        'finding_def': 'an unidentified cleaned observation without its own unidentified source observation (a merge or a lost row)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-ID-04', 'version': '1', 'category': 'identity_link',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.player_ref is not null then 'included_resolved' else 'excluded_unidentified' end",
        'finding': 'r.player_ref is null', 'handling': "'excluded_from_resolved_player_metrics'",
        'population_def': 'player observations', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'excluded from resolved-player metrics (informational; team data stays valid)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-VAL-04', 'version': '1', 'category': 'identity_link', 'field': "'player.id'",
        'eligible': "r.identity_state <> 'unidentified_absent'", 'evaluated': 'true',
        'outcome': "case r.identity_state when 'resolved_ref' then 'valid_positive' when 'unidentified_zero' then 'sentinel_zero' when 'unidentified_null' then 'null' when 'unidentified_negative' then 'negative' else 'invalid' end",
        'finding': "r.identity_state in ('unidentified_zero', 'unidentified_negative', 'unidentified_invalid')", 'handling': "'unresolved_raw_id_kept'",
        'population_def': 'player observations', 'eligible_def': 'observations whose id key is present', 'evaluated_def': 'eligible observations',
        'finding_def': 'a sentinel (0), negative or malformed identifier; a present null id is ordinary missingness'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-VAL-06', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'true', 'outcome': 'r.stats_shape_state', 'finding': "r.stats_shape_state <> 'shape_ok'",
        'handling': "'values_held_raw_kept'",
        'population_def': 'player observations', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'not exactly one statistics block'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-PART-12', 'version': '1', 'category': 'representation',
        'eligible': "r.player_ref is not null and r.nominal_role = 'nominal_outfield' and (r.saves_state = 'positive' or r.conceded_state = 'positive')",
        'evaluated': 'true',
        'outcome': "case when r.performed_role = 'emergency_gk_verified' then 'emergency_gk_verified' else 'unexpected_role_case_to_explain' end",
        'finding': "r.performed_role is distinct from 'emergency_gk_verified'", 'handling': "'values_kept_not_forced_not_applicable'",
        'population_def': 'player observations', 'eligible_def': 'identified nominal outfield observations with positive saves or conceded',
        'evaluated_def': 'eligible observations', 'finding_def': 'an unexplained outfield goalkeeper statistic (a verified emergency keeper is not a finding)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-SEM-01', 'version': '1', 'category': 'inferred_value',
        'eligible': "r.player_ref is not null and coalesce(r.keeper_context, false) and r.saves_state = 'null'",
        'evaluated': "r.saves_clean_status <> 'not_filled_input_unavailable'",
        'not_evaluable': "r.saves_clean_status = 'not_filled_input_unavailable'",
        'outcome': 'r.saves_clean_status', 'finding': "r.saves_clean_status = 'inferred_zero'",
        'handling': "'inferred_zero_raw_null_kept'",
        'population_def': 'player observations', 'eligible_def': 'identified keeper-context observations with a null saves value',
        'evaluated_def': 'eligible observations whose team goalkeeper saves input was available (not_filled_input_unavailable: not evaluable)',
        'finding_def': 'saves_clean inferred 0 under R-SEM-01 (informational inferred value, provenance in saves_clean_rule)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-SEM-03', 'version': '1', 'category': 'representation',
        'eligible': "r.player_ref is not null and r.conceded_state not in ('null', 'absent_key')", 'evaluated': 'true',
        'outcome': 'r.conceded_role_use', 'finding': "r.conceded_role_use is distinct from 'gk_context_usable'",
        'handling': "'no_team_total_allocation'",
        'population_def': 'player observations', 'eligible_def': 'identified observations with a conceded value',
        'evaluated_def': 'eligible observations', 'finding_def': 'conceded not usable as a keeper value (outfield uninformative, role unknown, held)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-SEM-04', 'version': '1', 'category': 'inferred_value',
        'eligible': "r.passes_accuracy_use not in ('held_unregistered', 'held_out_of_registered_scope')", 'evaluated': 'true',
        'outcome': "case when r.passes_completed_inferred_status = 'inferred_count' then 'inferred_count' when r.passes_accuracy_state in ('cast_failed', 'invalid') then 'cast_failed' else 'unknown' end",
        'finding': "r.passes_completed_inferred_status = 'inferred_count'", 'handling': "'inferred_count_never_percent'",
        'population_def': 'player observations', 'eligible_def': 'observations where the passes.accuracy registry predicate is true',
        'evaluated_def': 'eligible observations', 'finding_def': 'an inferred completed-pass count (informational inferred value)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-SEM-05', 'version': '1', 'category': 'inferred_value',
        'eligible': "r.passes_completed_inferred is not null and r.passes_total_state in ('zero', 'positive')", 'evaluated': 'true',
        'outcome': 'r.passes_completion_pct_status',
        'finding': "r.passes_completion_pct_status in ('computed_inferred', 'impossible_relationship')", 'handling': "'exact_not_clipped'",
        'population_def': 'player observations', 'eligible_def': 'observations with an inferred completed count and an observed passes total',
        'evaluated_def': 'eligible observations',
        'finding_def': 'an inferred completion percentage (informational) or an impossible relationship (count above total, flagged unclipped)'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-SEM-07', 'version': '1', 'category': 'representation',
        'eligible': "r.shots_total_state in ('zero', 'positive')", 'evaluated': 'true',
        'outcome': "case r.shots_total_use when 'held_cohort' then 'held_cross_cohort' when 'usable' then 'allowed_with_basis' else r.shots_total_use end",
        'finding': "r.shots_total_use = 'held_cohort'", 'handling': "'held_from_cross_cohort_features'",
        'population_def': 'player observations', 'eligible_def': 'observations with a typed shots.total',
        'evaluated_def': 'eligible observations', 'finding_def': 'shots.total of a held (incompatible) cohort'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-SEM-11', 'version': '1', 'category': 'representation',
        'eligible': "r.player_ref is not null and r.rating_state not in ('null', 'absent_key')", 'evaluated': 'true',
        'outcome': "case r.rating_standard_use when 'usable_provider_estimate' then 'rating_usable' when 'held_zero_unresolved' then 'rating_zero_unresolved' else 'rating_unknown' end",
        'finding': "r.rating_standard_use is distinct from 'usable_provider_estimate'", 'handling': "'kept_excluded_from_standard_ratings'",
        'population_def': 'player observations', 'eligible_def': 'identified observations with a rating value',
        'evaluated_def': 'eligible observations', 'finding_def': 'rating zero (unresolved) or otherwise not usable as a standard rating'}) -%}
    {%- do out.append({'dataset': po, 'rule': 'R-SEM-12', 'version': '1', 'category': 'representation',
        'eligible': 'r.rating_precision_cohort is not null', 'evaluated': 'true', 'outcome': 'r.rating_precision_cohort',
        'finding': 'true', 'handling': "'no_rounding_or_calibration'",
        'population_def': 'player observations', 'eligible_def': 'observations with a rating text or number',
        'evaluated_def': 'eligible observations', 'finding_def': 'every rated observation records its precision cohort (informational label)'}) -%}
    {%- set pec = "left join " ~ ref('slv_football__player_event_counts') ~ " as c on c.fixture_id = r.fixture_id and c.team_id is not distinct from r.team_id and c.player_ref = r.player_ref and c.provider_counter_comparison is not null cross join lateral (select case c.measure when 'goals' then 'counter:goals.total' when 'yellow_cards' then 'counter:cards.yellow' when 'red_cards' then 'counter:cards.red' else 'counter:' || c.measure end as field) as fv" -%}
    {%- do out.append({'dataset': po, 'rule': 'R-VAL-07', 'version': '1', 'category': 'reconciliation', 'field': 'fv.field', 'join': pec,
        'eligible': 'c.row_key is not null', 'evaluated': "c.provider_counter_comparison in ('agree', 'disagree')",
        'not_evaluable': "c.provider_counter_comparison like 'not_comparable%'",
        'outcome': "case c.provider_counter_comparison when 'agree' then 'agrees' when 'disagree' then 'disagrees' else c.provider_counter_comparison end",
        'finding': "c.provider_counter_comparison = 'disagree'", 'handling': "'both_kept_observed_zero_preserved'",
        'population_def': 'player observations (field segment: one counter)',
        'eligible_def': 'identified observations with a registered counter/event pair', 'evaluated_def': 'pairs with both values computed',
        'finding_def': 'the provider counter disagrees with the event-derived count (zero kept as observed)'}) -%}
    {%- set ts = 'slv_api_football__team_stats' -%}
    {%- set tfv = "cross join lateral (select coalesce(r.registry_id, 'stat:' || r.stat_type) as field, r.stat_value_state as state, r.stat_use as gate) as fv" -%}
    {%- for x in football_audit_field_rules(ts, tfv, 'r.status_class') %}{% do out.append(x) %}{% endfor -%}
    {%- do out.append({'dataset': ts, 'rule': 'R-VAL-03', 'version': '1', 'category': 'representation',
        'eligible': "r.stat_type in ('ball_possession', 'passes_pct') and r.stat_value_state not in ('null', 'absent_key', 'blank')", 'evaluated': 'true',
        'outcome': "case when r.stat_value_state in ('positive', 'zero') then 'typed_percent' when r.stat_value_state = 'percent_sign_missing' then 'percent_sign_missing' else 'cast_failed' end",
        'finding': "r.stat_value_state not in ('positive', 'zero')", 'handling': "'displayed_number_kept_unit_percent'",
        'population_def': 'team statistic observations', 'eligible_def': 'percent statistic rows with a present value',
        'evaluated_def': 'eligible rows', 'finding_def': 'a percent without its % sign or an uncastable percent (held)'}) -%}
    {%- do out.append({'dataset': ts, 'rule': 'R-REG-01', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when not r.is_registered then 'unregistered' when r.registry_id is null then 'registry_row_missing' when r.field_gate_state <> 'active' then 'registry_row_held' else 'registered' end",
        'finding': "not r.is_registered or r.registry_id is null or r.field_gate_state <> 'active'", 'handling': "'kept_raw_held_from_standard_use'",
        'population_def': 'team statistic observations', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'a statistic type outside the catalogue or without an active registry row'}) -%}
    {%- set tec = "left join " ~ ref('slv_football__team_event_counts') ~ " as c on c.provider_counter_row_key = r.row_key" -%}
    {%- do out.append({'dataset': ts, 'rule': 'R-VAL-07', 'version': '1', 'category': 'reconciliation',
        'field': "coalesce(r.registry_id, 'stat:' || r.stat_type)", 'join': tec,
        'eligible': 'c.row_key is not null', 'evaluated': "c.provider_counter_comparison in ('agree', 'disagree')",
        'not_evaluable': "c.provider_counter_comparison like 'not_comparable%'",
        'outcome': "case c.provider_counter_comparison when 'agree' then 'agrees' when 'disagree' then 'disagrees' else c.provider_counter_comparison end",
        'finding': "c.provider_counter_comparison = 'disagree'", 'handling': "'both_kept_observed_zero_preserved'",
        'population_def': 'team statistic observations (field segment: one statistic)',
        'eligible_def': 'rows compared with an event-derived count', 'evaluated_def': 'pairs with both values computed',
        'finding_def': 'the provider counter disagrees with the event-derived count (zero kept as observed)'}) -%}
    {%- set ev = 'slv_api_football__events' -%}
    {%- set e9 = "left join " ~ ref('slv_api_football__events') ~ " as s9 on s9.version_id = r.version_id and s9.event_ordinal = r.event_ordinal" -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-ID-02', 'version': '1', 'category': 'identity_link',
        'eligible': "r.event_player_identity_state <> 'unidentified_absent'", 'evaluated': 'true',
        'outcome': "case when r.event_player_ref is not null then 'resolved_ref' else 'unidentified' end", 'finding': 'r.event_player_ref is null',
        'handling': "'kept_unresolved_never_merged'",
        'population_def': 'event observations', 'eligible_def': 'events with an actor id key', 'evaluated_def': 'eligible events',
        'finding_def': 'an unidentified actor (informational)'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-VAL-04', 'version': '1', 'category': 'identity_link',
        'join': e9 ~ " cross join lateral (values ('player.id', s9.event_player_identity_state), ('assist.id', s9.event_assist_identity_state)) as fv(field, st)",
        'field': 'fv.field', 'eligible': "fv.st is not null and fv.st <> 'unidentified_absent'", 'evaluated': 'true',
        'outcome': "case fv.st when 'resolved_ref' then 'valid_positive' when 'unidentified_zero' then 'sentinel_zero' when 'unidentified_null' then 'null' when 'unidentified_negative' then 'negative' else 'invalid' end",
        'finding': "fv.st in ('unidentified_zero', 'unidentified_negative', 'unidentified_invalid')", 'handling': "'unresolved_raw_id_kept'",
        'population_def': 'event observations (field segment: player.id or assist.id)', 'eligible_def': 'events whose id key is present',
        'evaluated_def': 'eligible events', 'finding_def': 'a sentinel (0), negative or malformed identifier; a present null id is ordinary missingness'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-ID-09', 'version': '1', 'category': 'identity_link',
        'eligible': 'r.event_player_ref is not null', 'evaluated': "r.actor_team_role in ('consistent', 'player_team_differs')",
        'not_evaluable': "r.actor_team_role = 'player_team_unknown'", 'outcome': 'r.actor_team_role',
        'finding': "r.actor_team_role = 'player_team_differs'", 'handling': "'no_reassignment'",
        'population_def': 'event observations', 'eligible_def': 'events with a resolved actor',
        'evaluated_def': 'eligible events with a known participation team (unknown: not evaluable)',
        'finding_def': 'the actor plays for the other team than the raw event team'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-ID-10', 'version': '1', 'category': 'representation',
        'eligible': "r.event_class = 'own_goal'", 'evaluated': "r.own_goal_convention in ('matches_observed_convention', 'exception_uncertain')",
        'not_evaluable': "r.own_goal_convention not in ('matches_observed_convention', 'exception_uncertain')",
        'outcome': 'r.own_goal_convention', 'finding': "r.own_goal_convention = 'exception_uncertain'",
        'handling': "'goal_team_counts_held'",
        'population_def': 'event observations', 'eligible_def': 'own goals', 'evaluated_def': 'own goals with a resolved actor',
        'finding_def': 'an exception to the observed own-goal convention (never certified)'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-PART-06', 'version': '1', 'category': 'representation',
        'eligible': "r.event_class = 'subst'", 'evaluated': 'r.event_player_ref is not null and r.event_assist_ref is not null',
        'not_evaluable': 'r.event_player_ref is null or r.event_assist_ref is null',
        'outcome': 'r.substitution_direction', 'finding': "r.substitution_direction = 'direction_unresolved'",
        'handling': "'labelled_inference_minutes_never_rebuilt'",
        'population_def': 'event observations', 'eligible_def': 'substitution events', 'evaluated_def': 'eligible events with both references',
        'finding_def': 'direction unresolved (contradictory or insufficient lineup evidence)'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-02', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.identical_representation_count > 1 then 'exact_identical_group' else 'unique_representation' end",
        'finding': 'r.identical_representation_count > 1', 'handling': "'raw_events_remain_count_basis'",
        'population_def': 'event observations', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'each event of an exact identical representation group (every copy is its own record; nothing deduplicated)'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-05', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.event_class like 'unrecognized%' then 'unrecognized_detail' when r.event_class = 'other' then 'unrecognized_type' else 'mapped' end",
        'finding': "r.event_class like 'unrecognized%' or r.event_class = 'other'", 'handling': "'held_from_counts_that_need_it'",
        'population_def': 'event observations', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'an unrecognised event type or detail'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-09', 'version': '1', 'category': 'representation',
        'eligible': "r.event_type = 'Goal'", 'evaluated': 'true',
        'outcome': "case when r.event_class like 'unrecognized%' then 'unrecognized' else r.event_class end",
        'finding': "r.event_class like 'unrecognized%'", 'handling': "'missed_penalty_never_a_goal'",
        'population_def': 'event observations', 'eligible_def': 'goal events', 'evaluated_def': 'eligible events',
        'finding_def': 'an unrecognised goal detail'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-10', 'version': '1', 'category': 'source_change',
        'eligible': "r.event_type = 'Card'", 'evaluated': 'true',
        'outcome': "case when r.rescinded_card then 'rescinded_card' else 'card' end", 'finding': 'coalesce(r.rescinded_card, false)',
        'handling': "'raw_count_keeps_adjusted_count_excludes'",
        'population_def': 'event observations', 'eligible_def': 'card events', 'evaluated_def': 'eligible events',
        'finding_def': 'a rescinded card (informational)'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-11', 'version': '1', 'category': 'identity_link',
        'eligible': 'r.event_team_id is not null and r.event_player_ref is null', 'evaluated': 'true',
        'outcome': "'team_count_eligible_actor_unresolved'", 'finding': 'true', 'handling': "'team_count_only_no_person_attribution'",
        'population_def': 'event observations', 'eligible_def': 'events with a team and no resolved actor', 'evaluated_def': 'eligible events',
        'finding_def': 'every such event (informational)'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-12', 'version': '1', 'category': 'identity_link',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.event_team_in_fixture = 'in_fixture' then 'team_in_fixture' else 'team_unknown_ineligible' end",
        'finding': "r.event_team_in_fixture is distinct from 'in_fixture'", 'handling': "'not_counted_in_team_counts'",
        'population_def': 'event observations', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'event team unknown or not in the fixture'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-16', 'version': '1', 'category': 'missingness',
        'eligible': football_audit_completed('r.fixture_status_class'), 'evaluated': 'true', 'outcome': 'r.period_assignment',
        'finding': "r.period_assignment in ('period_unknown', 'period_inconsistent', 'period_ambiguous')",
        'handling': "'affected_counts_unknown_not_partial'",
        'population_def': 'event observations', 'eligible_def': 'events of completed-class fixtures', 'evaluated_def': 'eligible events',
        'finding_def': 'an unknown, inconsistent or ambiguous period (PER-HOLD)'}) -%}
    {%- do out.append({'dataset': ev, 'rule': 'R-EVENT-17', 'version': '1', 'category': 'representation',
        'eligible': 'r.shootout_marker', 'evaluated': 'true',
        'outcome': "case when r.period_assignment = 'shootout_marker_outside_pen' then 'shootout_marker_outside_pen' else 'shootout_marker' end",
        'finding': "r.period_assignment = 'shootout_marker_outside_pen'", 'handling': "'excluded_from_reg_et_counts'",
        'population_def': 'event observations', 'eligible_def': 'events with the shootout marker', 'evaluated_def': 'eligible events',
        'finding_def': 'a shootout marker on a fixture that did not end on penalties'}) -%}
    {%- set pt = 'slv_football__player_participation' -%}
    {%- do out.append({'dataset': pt, 'rule': 'R-PART-02', 'version': '1', 'category': 'representation',
        'eligible': 'r.xi_slot_count + r.bench_slot_count > 0', 'evaluated': 'true',
        'outcome': "case when r.xi_bench_conflict then 'xi_and_bench_conflict' else r.lineup_role end",
        'finding': 'coalesce(r.xi_bench_conflict, false)', 'handling': "'xi_wins_both_slots_kept'",
        'population_def': 'fixture x team x resolved player units', 'eligible_def': 'units with a lineup slot', 'evaluated_def': 'eligible units',
        'finding_def': 'listed in both the start XI and the bench'}) -%}
    {%- do out.append({'dataset': pt, 'rule': 'R-PART-03', 'version': '1', 'category': 'missingness',
        'eligible': 'r.stats_row_count > 0', 'evaluated': 'true',
        'outcome': "case when r.xi_slot_count + r.bench_slot_count = 0 then 'role_unknown' else 'role_known' end",
        'finding': 'r.xi_slot_count + r.bench_slot_count = 0', 'handling': "'never_inferred_from_minutes_or_flag'",
        'population_def': 'fixture x team x resolved player units', 'eligible_def': 'units with a statistics row', 'evaluated_def': 'eligible units',
        'finding_def': 'no lineup slot: lineup role unknown'}) -%}
    {%- do out.append({'dataset': pt, 'rule': 'R-PART-04', 'version': '1', 'category': 'representation',
        'eligible': "r.lineup_role in ('starter', 'bench_listed')", 'evaluated': "r.substitute_flag_consistency <> 'not_comparable'",
        'not_evaluable': "r.substitute_flag_consistency = 'not_comparable'", 'outcome': 'r.substitute_flag_consistency',
        'finding': "r.substitute_flag_consistency = 'disagrees_with_lineup'", 'handling': "'flag_never_decides_role'",
        'population_def': 'fixture x team x resolved player units', 'eligible_def': 'units with a lineup role',
        'evaluated_def': 'eligible units with a substitute flag', 'finding_def': 'the provider substitute flag disagrees with the lineup'}) -%}
    {%- do out.append({'dataset': pt, 'rule': 'R-PART-07', 'version': '1', 'category': 'representation',
        'join': "cross join lateral unnest(coalesce(nullif(r.minutes_context_flags, '{}'), array['no_minutes_flag'])) as mf(o)",
        'eligible': 'r.stats_row_count = 1', 'evaluated': 'true', 'outcome': 'mf.o', 'finding': "mf.o <> 'no_minutes_flag'",
        'handling': "'reported_minutes_kept_no_cap_fill_round'",
        'population_def': 'fixture x team x resolved player units', 'eligible_def': 'units with exactly one statistics row',
        'evaluated_def': 'eligible units', 'finding_def': 'a minutes context flag (context, not an error)'}) -%}
    {%- do out.append({'dataset': pt, 'rule': 'R-PART-08', 'version': '1', 'category': 'missingness',
        'eligible': "r.appearance_state = 'confirmed_appearance'", 'evaluated': 'r.per90_gate is not null',
        'outcome': 'r.per90_gate', 'finding': "r.per90_gate like 'excluded%'", 'handling': "'excluded_from_per90'",
        'population_def': 'fixture x team x resolved player units (per90 metric population)', 'eligible_def': 'units with a confirmed appearance',
        'evaluated_def': 'eligible units with the per90 gate evaluated', 'finding_def': 'excluded from per90 (minutes unknown/non-positive, fixture or membership holds)'}) -%}
    {%- do out.append({'dataset': pt, 'rule': 'R-ID-06', 'version': '1', 'category': 'identity_link',
        'eligible': 'r.split_identity_flag is not null', 'evaluated': 'true', 'outcome': 'r.split_identity_flag', 'finding': 'true',
        'handling': "'flag_only_no_merge'",
        'population_def': 'fixture x team x provider player id units', 'eligible_def': 'units with a lineup id lacking a row or a row-only id',
        'evaluated_def': 'eligible units', 'finding_def': 'a possible split identity (flag only)'}) -%}
    {%- set roles = "left join " ~ ref('slv_football__player_roles') ~ " as ro on ro.row_key = r.row_key" -%}
    {%- do out.append({'dataset': pt, 'rule': 'R-PART-11', 'version': '1', 'category': 'representation', 'join': roles,
        'eligible': 'ro.nominal_position is not null', 'evaluated': 'true',
        'outcome': "case when ro.performed_role = 'emergency_gk_verified' then 'emergency_gk_verified' else ro.nominal_role end",
        'finding': "ro.performed_role = 'emergency_gk_verified' or ro.nominal_role = 'role_unknown'", 'handling': "'performed_role_only_with_evidence'",
        'population_def': 'fixture x team x resolved player units', 'eligible_def': 'units with a stats position or lineup position',
        'evaluated_def': 'eligible units', 'finding_def': 'an unrecognised position (role unknown) or a verified emergency keeper (informational)'}) -%}
    {%- do out.append({'dataset': 'slv_football__fixture_teams', 'rule': 'R-PART-10', 'version': '1', 'category': 'identity_link',
        'eligible': football_audit_completed('r.status_class'), 'evaluated': 'true',
        'outcome': "case when r.unresolved_count > 0 then 'incomplete_ids' else 'complete_ids' end", 'finding': 'r.unresolved_count > 0',
        'handling': "'player_totals_incomplete_no_residual'",
        'population_def': 'fixture x team units with player observations', 'eligible_def': 'units of completed-class fixtures',
        'evaluated_def': 'eligible units', 'finding_def': 'at least one unidentified player observation'}) -%}
    {%- set cc = 'slv_football__card_candidates' -%}
    {%- do out.append({'dataset': cc, 'rule': 'R-EVENT-06', 'version': '1', 'category': 'inferred_value',
        'eligible': 'true', 'evaluated': 'true', 'outcome': 'r.card_candidate_class',
        'finding': "r.card_candidate_class = 'second_yellow_candidate'", 'handling': "'raw_card_types_unchanged'",
        'population_def': 'units with card events', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'a second-yellow candidate (informational inferred value, not a certified dismissal reason)'}) -%}
    {%- do out.append({'dataset': cc, 'rule': 'R-EVENT-07', 'version': '1', 'category': 'inferred_value',
        'eligible': 'r.yellow_events = 1 and r.red_events >= 1', 'evaluated': 'true', 'outcome': 'r.card_candidate_class',
        'finding': "r.card_candidate_class = 'red_after_one_yellow_ambiguous'", 'handling': "'no_subtype_asserted'",
        'population_def': 'units with card events', 'eligible_def': 'units with one yellow and a red', 'evaluated_def': 'eligible units',
        'finding_def': 'a red after one yellow (ambiguous, no subtype asserted)'}) -%}
    {%- set tc = 'slv_football__team_event_counts' -%}
    {%- do out.append({'dataset': tc, 'rule': 'R-EVENT-14', 'version': '2', 'category': 'missingness',
        'eligible': football_audit_completed('r.status_class'), 'evaluated': 'true',
        'outcome': "case when r.feed_state in ('usable', 'usable_empty_verified') then 'feed_usable' when r.feed_state = 'unknown_empty_unverified' then 'feed_empty_unverified' else 'feed_unavailable' end",
        'finding': "r.feed_state not in ('usable', 'usable_empty_verified')", 'handling': "'count_unknown_never_zero'",
        'population_def': 'team event count cells', 'eligible_def': 'cells of completed-class fixtures', 'evaluated_def': 'eligible cells',
        'finding_def': 'feed unavailable or empty without reviewed evidence (proposed conservative handling)'}) -%}
    {%- do out.append({'dataset': tc, 'rule': 'R-EVENT-15', 'version': '1', 'category': 'reconciliation',
        'eligible': 'r.provider_counter_comparison is not null', 'evaluated': "r.provider_counter_comparison in ('agree', 'disagree')",
        'not_evaluable': "r.provider_counter_comparison like 'not_comparable%'",
        'outcome': "case r.provider_counter_comparison when 'agree' then 'agree' when 'disagree' then 'disagree' else 'not_comparable' end",
        'finding': "r.provider_counter_comparison = 'disagree'", 'handling': "'both_kept_counter_not_corrected'",
        'population_def': 'team event count cells (dataset event_vs_counter)', 'eligible_def': 'cells with a registered counter/event pair',
        'evaluated_def': 'pairs with both values computed', 'finding_def': 'event-derived count disagrees with the provider counter'}) -%}
    {%- set rc = 'slv_football__team_rollup_comparisons' -%}
    {%- do out.append({'dataset': rc, 'rule': 'R-SEM-08', 'version': '1', 'category': 'reconciliation',
        'eligible': 'true', 'evaluated': "r.comparison_outcome in ('agrees', 'differs', 'incomplete', 'unknown_team_value')",
        'not_evaluable': "r.comparison_outcome like 'not_comparable%'", 'outcome': 'r.comparison_outcome',
        'finding': "r.comparison_outcome in ('differs', 'incomplete')", 'handling': "'gap_shown_never_attributed'",
        'population_def': 'team figure vs identified-player rollup rows', 'eligible_def': 'all',
        'evaluated_def': 'rows compared or unknown (not comparable: not evaluable)',
        'finding_def': 'differs (complete coverage) or incomplete (unresolved, missing or conflicting contributors)'}) -%}
    {%- do out.append({'dataset': rc, 'rule': 'R-SEM-02', 'version': '1', 'category': 'reconciliation',
        'eligible': "r.measure = 'goalkeeper_saves' and r.team_value_state in ('zero', 'positive')",
        'evaluated': "r.comparison_outcome in ('agrees', 'differs', 'incomplete')",
        'not_evaluable': "r.comparison_outcome not in ('agrees', 'differs', 'incomplete')",
        'outcome': "case when r.comparison_outcome = 'incomplete' then 'incomplete_reconciliation' when r.comparison_outcome like 'not_comparable%' or r.comparison_outcome = 'unknown_team_value' then 'not_comparable' else r.comparison_outcome end",
        'finding': "r.comparison_outcome in ('differs', 'incomplete')", 'handling': "'sum_over_keepers_no_residual'",
        'population_def': 'team figure vs identified-player rollup rows', 'eligible_def': 'goalkeeper saves rows with an observed team value',
        'evaluated_def': 'eligible rows compared (agreement by construction is labelled in comparison_basis)',
        'finding_def': 'keeper sum differs or is incomplete'}) -%}
    {%- do out.append({'dataset': 'slv_football__team_shot_cohorts', 'rule': 'R-SEM-06', 'version': '1', 'category': 'reconciliation',
        'eligible': 'r.cohort_eligible', 'evaluated': 'r.components_complete', 'not_evaluable': 'not r.components_complete',
        'outcome': 'r.cohort_outcome', 'finding': "r.cohort_outcome in ('team_on_plus_off', 'team_total', 'both', 'neither')",
        'handling': "'cohort_marker_not_a_definition'",
        'population_def': 'fixture x team units with a team statistics block',
        'eligible_def': 'completed fixtures, team in the fixture, single team shot rows, team shots observed',
        'evaluated_def': 'eligible units with complete player components (every component typed; null never read as 0)',
        'finding_def': 'every evaluated unit records which team arithmetic the player sum matched (cohort marker)'}) -%}
    {%- do out.append({'dataset': 'slv_research__event_count_variants', 'rule': 'R-EVENT-04', 'version': '2', 'category': 'representation',
        'eligible': "r.activation_status <> 'inactive_held'", 'evaluated': 'r.value is not null',
        'outcome': "case when r.activation_status = 'inactive_held' then 'inactive_held' else 'variant_count' end",
        'finding': 'r.value is not null', 'handling': "'research_table_only_never_verified'",
        'population_def': 'research event count variant rules', 'eligible_def': 'activated variant rules (none: inactive)',
        'evaluated_def': 'eligible rules with a computed value', 'finding_def': 'a published variant count (none while inactive)'}) -%}
    {%- do out.append({'dataset': 'slv_research__null_zero_variants', 'rule': 'R-SEM-13', 'version': '2', 'category': 'inferred_value',
        'eligible': "r.activation_status = 'active'", 'evaluated': 'r.variant_value is not null',
        'outcome': "coalesce(r.activation_status, 'inactive')", 'finding': 'r.variant_value is not null',
        'handling': "'research_only_never_overrides_non_null'",
        'population_def': 'empirical variant cells (none: variants inactive)', 'eligible_def': 'cells of an activated variant',
        'evaluated_def': 'eligible cells with a value', 'finding_def': 'a variant zero (none while inactive)'}) -%}
{%- elif set == 'api_fd_ref' -%}
    {%- set lk = 'slv_football__fixture_links' -%}
    {%- set lh = ref('slv_football__fixture_link_history') -%}
    {%- set hist = "left join (select link_id, count(*) as history_rows, count(distinct link_state) as distinct_states from " ~ lh ~ " group by link_id) as h on h.link_id = r.link_id" -%}
    {%- set dis = "left join (select link_id, count(*) as history_rows from " ~ lh ~ " group by link_id) as h on h.link_id = r.link_id left join " ~ football_audit_link_episodes(lh, "revalidation_state = 'current_disagreement'", 'dis') ~ " as ep on ep.link_id = r.link_id" -%}
    {%- set hold = "left join (select link_id, count(*) as history_rows from " ~ lh ~ " group by link_id) as h on h.link_id = r.link_id left join " ~ football_audit_link_episodes(lh, "link_state = 'held_for_review'", 'hold') ~ " as ep on ep.link_id = r.link_id" -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-01', 'version': '1', 'category': 'identity_link',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.fixture_id is not null then 'anchored' else 'fd_unmatched' end", 'finding': 'r.fixture_id is null',
        'handling': "'fd_row_kept_for_review_no_invented_api_id'",
        'population_def': 'current links', 'eligible_def': 'all', 'evaluated_def': 'all', 'finding_def': 'an FD record without an API anchor'}) -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-04', 'version': '1', 'category': 'identity_link',
        'eligible': "r.fd_record_key is not null and r.home_mapping_state like 'matched%' and r.away_mapping_state like 'matched%'",
        'evaluated': 'true',
        'outcome': "case when r.link_state = 'linked' then 'linked' when r.link_state = 'ambiguous' then 'ambiguous' when r.link_reason in ('orientation_reversed', 'date_disagrees') then r.link_reason when r.link_state = 'held_for_review' then 'held_for_review' else 'unmatched' end",
        'finding': "r.link_state <> 'linked'", 'handling': "'no_link_without_unique_strict_candidate'",
        'population_def': 'current links', 'eligible_def': 'FD-side links with both team names mapped',
        'evaluated_def': 'eligible links (candidate search ran)', 'finding_def': 'not linked (unmatched, ambiguous, reversed, date disagrees, held)'}) -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-05', 'version': '1', 'category': 'identity_link',
        'eligible': 'true', 'evaluated': 'true', 'outcome': 'r.link_state',
        'finding': "r.link_state in ('fd_only', 'ambiguous', 'api_only', 'held_for_review')", 'handling': "'preserved_with_reason_for_review'",
        'population_def': 'current links', 'eligible_def': 'all', 'evaluated_def': 'all',
        'finding_def': 'fd_only, ambiguous, held or api_only (api_only is informational: no FD counterpart, not a missing result)'}) -%}
    {%- set diag = "cross join lateral (values ('date', r.date_diagnostic), ('time', r.time_diagnostic), ('score', r.score_diagnostic)) as dg(kind, o)" -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-06', 'version': '1', 'category': 'reconciliation', 'join': diag,
        'eligible': "r.link_state = 'linked'", 'evaluated': "dg.o <> 'not_comparable' and dg.o is not null",
        'not_evaluable': "dg.o = 'not_comparable' or dg.o is null", 'outcome': "coalesce(dg.o, dg.kind || '_unknown')",
        'finding': "dg.o like '%differs%' or dg.o like '%disagree%'", 'handling': "'flagged_link_unaffected'",
        'population_def': 'current links', 'eligible_def': 'linked links', 'evaluated_def': 'linked links with both values present (per diagnostic)',
        'finding_def': 'kickoff date/time or score differs (diagnostic only)'}) -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-08', 'version': '2', 'category': 'source_change',
        'eligible': 'r.established_at is not null', 'evaluated': 'true', 'outcome': "coalesce(r.revalidation_state, 'none')",
        'finding': "r.revalidation_state = 'current_disagreement'", 'handling': "'established_link_kept_disagreement_flagged'",
        'since': 'r.state_since', 'since_basis': "'link_history_valid_from'", 'history': 'reconstructed_from_versioned_inputs',
        'population_def': 'current links', 'eligible_def': 'links with an established pair', 'evaluated_def': 'eligible links (re-evaluated every build)',
        'finding_def': 'a current disagreement of an established link (informational)'}) -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-08', 'version': '2', 'category': 'source_change', 'family': 'history', 'join': dis,
        'eligible': 'r.established_at is not null', 'evaluated': 'h.link_id is not null', 'not_evaluable': 'h.link_id is null',
        'outcome': "case when ep.episode_id is not null then 'current_disagreement' else 'no_resolved_disagreement' end",
        'finding': 'ep.episode_id is not null', 'episode': 'ep.episode_id', 'evidence': 'ep.evidence',
        'handling': "'resolved_by_revalidation'", 'since': 'ep.since', 'since_basis': "'link_history_valid_from'",
        'resolved_at': 'ep.resolved_at',
        'population_def': 'current links', 'eligible_def': 'links with an established pair', 'evaluated_def': 'eligible links with history rows',
        'finding_def': 'each closed disagreement episode: a contiguous run of disagreement rows (evidence-only rows inside it do not split or resolve it) closed by a positive revalidation; reconstructed from link history under the current rule version; also while a new disagreement is open'}) -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-09', 'version': '1', 'category': 'identity_link',
        'eligible': 'r.established_at is not null', 'evaluated': 'true',
        'outcome': "case when r.link_state = 'held_for_review' then 'held_for_review' else 'not_held' end",
        'finding': "r.link_state = 'held_for_review'", 'handling': "'no_automatic_reassignment'",
        'since': 'r.state_since', 'since_basis': "'link_history_valid_from'", 'history': 'reconstructed_from_versioned_inputs',
        'population_def': 'current links', 'eligible_def': 'links with an established pair', 'evaluated_def': 'eligible links',
        'finding_def': 'an established link held for review (identity change, absence, reassignment)'}) -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-09', 'version': '1', 'category': 'identity_link', 'family': 'history', 'join': hold,
        'eligible': 'r.established_at is not null', 'evaluated': 'h.link_id is not null', 'not_evaluable': 'h.link_id is null',
        'outcome': "case when ep.episode_id is not null then 'held_for_review' else 'no_resolved_hold' end",
        'finding': 'ep.episode_id is not null', 'episode': 'ep.episode_id', 'evidence': 'ep.evidence',
        'handling': "'resolved_by_positive_revalidation'",
        'since': 'ep.since', 'since_basis': "'link_history_valid_from'", 'resolved_at': 'ep.resolved_at',
        'population_def': 'current links', 'eligible_def': 'links with an established pair', 'evaluated_def': 'eligible links with history rows',
        'finding_def': 'each closed hold episode, closed only by a positive revalidation (an unusable mapping or missing evidence never clears it); reconstructed from link history'}) -%}
    {%- do out.append({'dataset': lk, 'rule': 'R-MATCH-10', 'version': '1', 'category': 'source_change', 'join': hist,
        'eligible': 'coalesce(h.history_rows, 0) >= 1', 'evaluated': 'true',
        'outcome': "case when h.distinct_states > 1 then 'state_changed' when h.history_rows > 1 then 'inputs_changed_state_same' else 'single_evaluation' end",
        'finding': 'h.history_rows > 1', 'handling': "'history_rebuilt_from_versioned_inputs'",
        'population_def': 'current links', 'eligible_def': 'links with at least one evaluation point', 'evaluated_def': 'eligible links',
        'finding_def': 'a link whose state or inputs changed over its history (informational)'}) -%}
    {%- set xw = 'slv_football__team_crosswalk' -%}
    {%- do out.append({'dataset': xw, 'rule': 'R-MATCH-02', 'version': '1', 'category': 'identity_link',
        'eligible': 'true', 'evaluated': "r.scope_mapping_state = 'mapped' and coalesce(r.fd_team_name_norm, '') <> ''",
        'not_evaluable': "r.scope_mapping_state is distinct from 'mapped' or coalesce(r.fd_team_name_norm, '') = ''",
        'outcome': "case when r.exact_candidate_count = 1 then 'matched_exact' when r.exact_candidate_count > 1 then 'collision' else 'unknown' end",
        'finding': 'r.exact_candidate_count > 1', 'handling': "'routed_to_review'",
        'population_def': 'distinct FD team names per FD scope', 'eligible_def': 'all',
        'evaluated_def': 'names with a mapped scope and a non-blank normal form', 'finding_def': 'a normalised-exact collision (several API teams)'}) -%}
    {%- do out.append({'dataset': xw, 'rule': 'R-MATCH-03', 'version': '1', 'category': 'identity_link',
        'eligible': "r.scope_mapping_state = 'mapped' and r.exact_candidate_count is distinct from 1", 'evaluated': 'true',
        'outcome': "case when r.mapping_state = 'matched_alias' then 'matched_alias' when r.alias_state like '%target_not_in_scope%' then 'alias_target_not_in_scope' else 'unknown' end",
        'finding': "r.mapping_state is distinct from 'matched_alias'", 'handling': "'never_fuzzy_review_required'",
        'population_def': 'distinct FD team names per FD scope', 'eligible_def': 'names not matched by R-MATCH-02 in a mapped scope',
        'evaluated_def': 'eligible names (alias register consulted)', 'finding_def': 'no usable reviewed alias'}) -%}
    {%- set cf = 'slv_football__fixtures' -%}
    {%- do out.append({'dataset': cf, 'rule': 'R-SCOPE-01', 'version': '1', 'category': 'representation',
        'eligible': 'true', 'evaluated': 'r.round_raw is not null', 'not_evaluable': 'r.round_raw is null',
        'outcome': 'r.round_category', 'finding': "r.round_category not in ('regular', 'non_regular')", 'handling': "'held_unrecognized_label'",
        'population_def': 'conformed fixtures', 'eligible_def': 'all', 'evaluated_def': 'fixtures with a round label',
        'finding_def': 'a round label without a usable classification (unknown)'}) -%}
    {%- do out.append({'dataset': cf, 'rule': 'R-SCOPE-04', 'version': '1', 'category': 'missingness',
        'eligible': 'true', 'evaluated': "r.status_class not in ('unseen_code', 'unknown_missing')",
        'not_evaluable': "r.status_class in ('unseen_code', 'unknown_missing')", 'outcome': 'r.performance_use_state',
        'finding': "r.performance_use_state not in ('eligible_full_match', 'eligible_with_extra_time_context', 'excluded_scheduled')",
        'handling': "'facts_retained_excluded_from_ordinary_performance'",
        'population_def': 'conformed fixtures', 'eligible_def': 'all', 'evaluated_def': 'fixtures with an assigned status class',
        'finding_def': 'excluded from completed performance for a reason other than not having been played yet (awarded, abandoned, unseen status, discrepancy, source hold)'}) -%}
    {%- do out.append({'dataset': cf, 'rule': 'R-SCOPE-06', 'version': '1', 'category': 'reconciliation',
        'eligible': 'true', 'evaluated': 'true',
        'outcome': "case when r.orientation_suspect then 'orientation_suspect' when r.open_discrepancy_count > 0 then 'attribute_disputed' when r.unusable_discrepancy_count > 0 then 'review_unknown' else 'no_open_discrepancy' end",
        'finding': 'coalesce(r.orientation_suspect, false) or r.open_discrepancy_count > 0 or r.unusable_discrepancy_count > 0',
        'handling': "'dependent_uses_restricted_unrelated_kept'", 'history': 'reconstructed_from_versioned_inputs',
        'population_def': 'conformed fixtures', 'eligible_def': 'all', 'evaluated_def': 'all (register consulted for every fixture)',
        'finding_def': 'an open reviewed discrepancy (orientation or attribute) or an unusable register row (review unknown)'}) -%}
    {%- set disc = "left join " ~ football_audit_discrepancy_episodes(source('reference', 'snapshots'), source('reference', 'records'), source('reference', 'payloads'), source('reference', 'versions')) ~ " as ep on ep.fid = r.fixture_id::text" -%}
    {%- set disc_reads = "(select count(*) > 0 from " ~ source('reference', 'snapshots') ~ " where valid and logical_key = 'register/fixture_discrepancies')" -%}
    {%- do out.append({'dataset': cf, 'rule': 'R-SCOPE-06', 'version': '1', 'category': 'reconciliation', 'family': 'history', 'join': disc,
        'eligible': 'true', 'evaluated': disc_reads, 'not_evaluable': 'not ' ~ disc_reads,
        'outcome': "case when ep.episode_id is not null then 'resolved' else 'no_resolved_discrepancy' end",
        'finding': 'ep.episode_id is not null', 'episode': 'ep.episode_id', 'evidence': 'ep.evidence',
        'since': 'ep.since', 'since_basis': "'register_version_first_observed'", 'resolved_at': 'ep.resolved_at',
        'handling': "'resolved_by_reviewed_correction'",
        'population_def': 'conformed fixtures', 'eligible_def': 'all',
        'evaluated_def': 'all fixtures when the discrepancy register has at least one valid read (otherwise its history is not reconstructible: not evaluable)',
        'finding_def': 'each closed discrepancy episode: restricting observations of a row (as of each register/manifest read, the live usability contract) closed by an observation where it is a usable resolved row (a removed row, an unusable value or no version never clears; a reopened row starts a new episode); reconstructed from the versioned register'}) -%}
    {%- do out.append({'dataset': cf, 'rule': 'R-SCOPE-07', 'version': '1', 'category': 'source_change',
        'eligible': "r.status_class = 'scheduled'", 'evaluated': 'r.kickoff_utc is not null and r.status_last_checked_at is not null',
        'not_evaluable': 'r.kickoff_utc is null or r.status_last_checked_at is null',
        'outcome': "case when r.status_possibly_stale then 'status_possibly_stale' else 'status_current_as_checked' end",
        'finding': 'coalesce(r.status_possibly_stale, false)', 'handling': "'status_shown_as_of_last_check'",
        'population_def': 'conformed fixtures', 'eligible_def': 'scheduled fixtures', 'evaluated_def': 'eligible fixtures with a kickoff and a status check time',
        'finding_def': 'kickoff passed before the latest API check but after the status check (never assumed played or postponed)'}) -%}
    {%- do out.append({'dataset': cf, 'rule': 'R-RESULT-06', 'version': '1', 'category': 'reconciliation',
        'eligible': 'coalesce(r.evidence_rows, 0) > 0', 'evaluated': 'true',
        'outcome': "case when r.explained then 'explained_concept_difference' else 'no_explained_difference' end",
        'finding': 'coalesce(r.explained, false)', 'handling': "'each_value_kept_under_its_concept'",
        'population_def': 'conformed fixtures', 'eligible_def': 'fixtures with an official-result evidence row', 'evaluated_def': 'eligible fixtures',
        'finding_def': 'a played/official difference explained by verified evidence (informational)'}) -%}
    {%- set ps = 'slv_football__played_scores' -%}
    {%- do out.append({'dataset': ps, 'rule': 'R-RESULT-02', 'version': '1', 'category': 'reconciliation',
        'eligible': football_audit_completed('r.status_class') ~ ' and r.fd_linked', 'evaluated': "r.cross_provider_comparison in ('agree', 'disagree')",
        'not_evaluable': "r.cross_provider_comparison not in ('agree', 'disagree')", 'outcome': 'r.cross_provider_comparison',
        'finding': "r.cross_provider_comparison = 'disagree'", 'handling': "'api_primary_fd_comparison_only'",
        'population_def': 'conformed fixture x period rows', 'eligible_def': 'rows of completed linked fixtures',
        'evaluated_def': 'eligible rows with both values comparable', 'finding_def': 'API and FD disagree for the same concept'}) -%}
    {%- do out.append({'dataset': ps, 'rule': 'R-RESULT-03', 'version': '1', 'category': 'reconciliation',
        'eligible': "r.cross_provider_comparison = 'disagree'", 'evaluated': 'true',
        'outcome': "case when r.cross_provider_state = 'held_unexplained_disagreement' then 'held_for_review' else coalesce(r.cross_provider_state, 'unknown') end",
        'finding': "r.cross_provider_state = 'held_unexplained_disagreement'", 'handling': "'both_kept_concept_held'",
        'population_def': 'conformed fixture x period rows', 'eligible_def': 'rows whose providers disagree', 'evaluated_def': 'eligible rows',
        'finding_def': 'an unexplained disagreement (held)'}) -%}
    {%- do out.append({'dataset': ps, 'rule': 'R-RESULT-07', 'version': '1', 'category': 'reconciliation',
        'eligible': "r.score_period = 'halftime' and r.fd_linked and " ~ football_audit_completed('r.status_class'),
        'evaluated': "r.cross_provider_comparison in ('agree', 'disagree')", 'not_evaluable': "r.cross_provider_comparison not in ('agree', 'disagree')",
        'outcome': "case r.cross_provider_comparison when 'agree' then 'ht_agrees' when 'disagree' then 'ht_conflict' else 'ht_unknown' end",
        'finding': "r.cross_provider_comparison = 'disagree'", 'handling': "'holds_only_ht_dependent_metrics'",
        'population_def': 'conformed fixture x period rows', 'eligible_def': 'half-time rows of completed linked fixtures',
        'evaluated_def': 'eligible rows with both HT values', 'finding_def': 'a half-time conflict'}) -%}
    {%- do out.append({'dataset': ps, 'rule': 'R-RESULT-12', 'version': '1', 'category': 'missingness',
        'eligible': football_audit_completed('r.status_class') ~ " and r.period_applicability = 'applicable'", 'evaluated': 'true',
        'outcome': "case when r.played_value_use = 'unknown_value' then 'held_for_review' else 'api_value_present' end",
        'finding': "r.played_value_use = 'unknown_value'", 'handling': "'fd_visible_as_alternative_only'",
        'population_def': 'conformed fixture x period rows', 'eligible_def': 'applicable periods of completed fixtures', 'evaluated_def': 'eligible rows',
        'finding_def': 'the API value is missing or invalid (no automatic FD fallback)'}) -%}
    {%- do out.append({'dataset': 'slv_football__team_stat_comparisons', 'rule': 'R-RESULT-10', 'version': '1', 'category': 'reconciliation',
        'eligible': 'true', 'evaluated': "r.comparison in ('agree', 'disagree')", 'not_evaluable': "r.comparison not in ('agree', 'disagree')",
        'outcome': "case when r.comparison like 'not_comparable%' then 'not_comparable' else r.comparison end",
        'finding': "r.comparison = 'disagree'", 'handling': "'provider_specific_no_cross_fill'",
        'population_def': 'API vs FD team statistic rows of linked fixtures', 'eligible_def': 'all', 'evaluated_def': 'rows with both provider values present',
        'finding_def': 'the providers disagree (neither is assumed wrong)'}) -%}
    {%- do out.append({'dataset': 'slv_football__structural_pairs', 'rule': 'R-SCOPE-05', 'version': '1', 'category': 'reconciliation',
        'join': "cross join lateral unnest(coalesce(r.structure_flags, array['not_evaluated'])) as sf(o)",
        'eligible': 'r.regular_fixture_count > 0', 'evaluated': "r.evaluation_state = 'evaluated'",
        'not_evaluable': "r.evaluation_state like 'not_evaluable%'", 'outcome': "case when sf.o = 'not_evaluated' then r.evaluation_state else sf.o end",
        'finding': "sf.o in ('pair_missing', 'pair_repeated', 'round_irregular')", 'handling': "'flags_only_never_invent_or_reverse'",
        'population_def': 'competition-seasons of the conformed fixtures', 'eligible_def': 'competition-seasons with regular fixtures',
        'evaluated_def': 'eligible competition-seasons with a complete fixture list check and known regular membership',
        'finding_def': 'an expected oriented pair of the observed regular members missing or repeated, or a team twice in one round'}) -%}
{%- endif -%}
{{ return(out) }}
{%- endmacro %}
