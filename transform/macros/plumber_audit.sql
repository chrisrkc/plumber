-- What: The persisted audit engine (catalogue models 42-47; docs/contracts/audit.md "Persisted
--   audit tables", ADR 0022). Generic, source- and tenant-neutral SQL that turns a declared
--   audit catalogue (datasets + rule specs, macros/football_audit.sql) into tables:
--     plumber_audit_assessments(set)   one row per rule x record (x field / outcome facet):
--                                      explicit eligible / evaluated / not-evaluable membership,
--                                      outcome and finding flag (a view: the membership itself)
--     plumber_audit_members(set)       one row per population member (a view)
--     plumber_audit_populations(set)   model 44: one row per scope (whole dataset, drill-down
--                                      segment, field segment, reconstructed-history scope)
--     plumber_audit_coverage(set)      model 45: one row per scope x rule
--     plumber_audit_entries(set)       model 42: one row per affected record x rule x resolution
--     plumber_audit_entry_lineage(set) model 43: entry -> exact parent row / source version
--     plumber_audit_scope_entries(...) logical entries per scope (an entry counts in every scope
--                                      whose segment it matches; one per field / outcome facet)
--     plumber_audit_rule_impact(...)   model 46 rows = plumber.audit AuditSet.rule_impact()
--     plumber_audit_dataset_impact(..) model 47 rows = AuditSet.dataset_impact(rules, categories)
--   The two summary macros take generic relations (populations, coverage, scope entries,
--   selections), so the smoke harness runs exactly this SQL over the library's own synthetic
--   scenario and over every case tenant's real tables and compares the rows with plumber.audit.
-- Why: the accepted plumber.audit semantics are the definition (R-AUDIT-01..03, R-LIN-05):
--   impact = DISTINCT affected records over an explicit population at one grain; overlapping
--   rules are unioned, never summed; repeated entries never multiply impact; open (current) and
--   resolved (historical) never mix; a zero or unknown denominator gives a NULL rate with a
--   status, never 0%; scopes (tenant, dataset, grain, as_of, segment) are never pooled;
--   membership_checked is true only when every counted record was checked against a supplied
--   member set (the population's, or EVERY selected rule's eligible members). Rates are
--   Postgres numeric 100 * n / d (exact for terminating fractions, otherwise Postgres's
--   division scale, at least 16 significant digits), never rounded; the library's float is the
--   nearest double of the same exact fraction. Text arrays are ordered with COLLATE "C" (the
--   library sorts by code point). No severity, threshold or quality score exists here.
-- Component: dbt macros (Postgres SQL), used by models/silver/audit/*.sql.
-- Uses: plumber_sha256 (macros/plumber_values.sql), plumber_tenant
--   (macros/generate_schema_name.sql), the catalogue macros football_audit_datasets /
--   football_audit_rules (macros/football_audit.sql), dbt's invocation_id and run_started_at
--   (build provenance only: they never enter an identity, count or fingerprint).

{#- The audit sets: required-source sets of the audit tables (ADR 0020: a model reads only the
    sources it declares, so each set has its own six tables; each audit dataset belongs to
    exactly one set, so no scope is ever split across sets). -#}
{% macro plumber_audit_sets() -%}
    {{ return({
        'ref': ['reference'],
        'api': ['api_football'],
        'fd': ['football_data'],
        'api_ref': ['api_football', 'reference'],
        'fd_ref': ['football_data', 'reference'],
        'api_fd_ref': ['api_football', 'football_data', 'reference'],
    }) }}
{%- endmacro %}


{#- The identifier pattern of plumber.audit (REF_PATTERN), as a Postgres regex. -#}
{% macro plumber_audit_ref_regex() -%}^[A-Za-z0-9][A-Za-z0-9_.:/@#=+-]{0,255}${%- endmacro %}


{#- A grain-correct, collision-safe record id. Readable '<prefix>:<p1>/<p2>/...' when every part
    is a short token without '/', ':' or whitespace (ids, version ids, ordinals, slugs); else
    '<prefix>:fp:<sha256 of the JSON array of the exact parts>'. The two forms never collide (a
    readable part can't contain ':'), distinct tuples never share an id (no normalisation,
    trimming or joining of free text), and the exact parts stay in the lineage. -#}
{% macro plumber_audit_record_id(prefix, parts) -%}
    (case when {% for p in parts %}coalesce((({{ p }})::text) ~ '^[A-Za-z0-9_.=+-]{1,80}$', false){% if not loop.last %} and {% endif %}{% endfor %}
          then '{{ prefix }}:' || concat_ws('/', {% for p in parts %}(({{ p }})::text){% if not loop.last %}, {% endif %}{% endfor %})
          else '{{ prefix }}:fp:' || {{ plumber_sha256("jsonb_build_array(" ~ (parts | join(', ')) ~ ")::text") }}
     end)
{%- endmacro %}


{#- A segment value or field name as an identifier: kept when it matches the identifier
    pattern, else 'fp:<sha256>' of the exact text; null -> 'unknown'. -#}
{% macro plumber_audit_ref_value(expr) -%}
    (case when ({{ expr }}) is null then 'unknown'
          when (({{ expr }})::text) ~ '{{ plumber_audit_ref_regex() }}' then ({{ expr }})::text
          else 'fp:' || {{ plumber_sha256('(' ~ expr ~ ')::text') }} end)
{%- endmacro %}


{#- build_as_of of a set: the latest fetched_at of the valid Bronze snapshots of the set's
    sources (the deterministic input-state horizon: unchanged Bronze, same value; a replay or a
    failed fetch creates no valid snapshot), as an ISO UTC string, or 'no_valid_snapshot'. -#}
{% macro plumber_audit_build_as_of(set) -%}
    (select coalesce(to_char(max(fetched_at) at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                     'no_valid_snapshot')
     from (
        {%- for s in plumber_audit_sets()[set] %}
        select fetched_at from {{ source(s, 'snapshots') }} where valid
        {%- if not loop.last %} union all{% endif %}
        {%- endfor %}
     ) as build_inputs)
{%- endmacro %}


{#- Deterministic scope id from the scope's own columns. -#}
{% macro plumber_audit_scope_id(tenant, dataset, grain, as_of, segment) -%}
    ('scope:' || {{ plumber_sha256("jsonb_build_array(" ~ tenant ~ ", " ~ dataset ~ ", " ~ grain ~ ", " ~ as_of ~ ", " ~ segment ~ ")::text") }})
{%- endmacro %}


{#- Build provenance columns (R-LIN-05): build_as_of (deterministic), build_run_id and
    build_started_at (the actual dbt invocation: the only columns a rebuild may change). -#}
{% macro plumber_audit_build_columns(set) -%}
    {{ plumber_audit_build_as_of(set) }} as build_as_of,
    '{{ invocation_id }}'::text as build_run_id,
    '{{ run_started_at.isoformat() }}'::timestamptz as build_started_at
{%- endmacro %}


{#- Members of every dataset of the set: one row per record of the dataset's population. -#}
{% macro plumber_audit_members(set) -%}
{%- set datasets = football_audit_datasets(set) -%}
{%- for d in datasets %}
select
    '{{ set }}'::text as audit_set,
    '{{ d.dataset }}'::text as dataset,
    '{{ d.grain }}'::text as grain,
    ({{ d.source }})::text as record_source,
    {{ d.record_id }} as record_id,
    ({{ d.version }})::text as record_version,
    {{ plumber_audit_drill(d) }} as drill_segment,
    ({{ d.fresh }})::timestamptz as freshness_at
from {{ d.relation }} as r
{%- if d.where %}
where {{ d.where }}
{%- endif %}
{%- if not loop.last %}
union all
{%- endif %}
{%- endfor %}
{%- endmacro %}


{% macro plumber_audit_drill(d) -%}
    {%- if d.drill -%}
    jsonb_build_object({% for k, e in d.drill %}'{{ k }}', {{ plumber_audit_ref_value(e) }}{% if not loop.last %}, {% endif %}{% endfor %})
    {%- else -%}
    null::jsonb
    {%- endif -%}
{%- endmacro %}


{#- Assessments: every rule spec of the set rendered over its dataset. -#}
{% macro plumber_audit_assessments(set) -%}
{%- set datasets = football_audit_datasets(set) -%}
{%- set by_name = {} -%}
{%- for d in datasets %}{% do by_name.update({d.dataset: d}) %}{% endfor -%}
{%- set rules = football_audit_rules(set) -%}
{%- for rule in rules %}
{%- set d = by_name[rule.dataset] %}
select
    '{{ set }}'::text as audit_set,
    '{{ rule.family | default("current") }}'::text as scope_family,
    '{{ d.dataset }}'::text as dataset,
    '{{ d.grain }}'::text as grain,
    ({{ d.source }})::text as record_source,
    {{ d.record_id }} as record_id,
    ({{ d.version }})::text as record_version,
    {{ plumber_audit_drill(d) }} as drill_segment,
    {%- if rule.field %}
    case when ({{ rule.field }}) is null then null else {{ plumber_audit_ref_value(rule.field) }} end as field,
    {%- else %}
    null::text as field,
    {%- endif %}
    '{{ rule.rule }}'::text as rule_id,
    '{{ rule.version }}'::text as rule_version,
    '{{ rule.category }}'::text as category,
    '{{ 'resolved' if rule.family == 'history' else 'open' }}'::text as resolution,
    ({{ rule.eligible }})::boolean as is_eligible,
    ({{ rule.evaluated }})::boolean as is_evaluated,
    ({{ rule.not_evaluable | default('false') }})::boolean as is_not_evaluable,
    ({{ rule.outcome }})::text as outcome,
    coalesce(({{ rule.eligible }}) and ({{ rule.evaluated }}) and ({{ rule.finding }}), false) as is_finding,
    ({{ rule.handling }})::text as handling,
    ({{ rule.since | default('null') }})::timestamptz as condition_since,
    ({{ rule.since_basis | default("'unknown'") }})::text as condition_since_basis,
    ({{ rule.resolved_at | default('null') }})::timestamptz as resolved_observed_at,
    -- a reconstructed history episode (one contiguous condition-true interval closed by a
    -- positive clearing observation) and its exact evidence parents (jsonb array)
    ({{ rule.episode | default('null') }})::text as episode,
    ({{ rule.evidence | default('null') }})::jsonb as evidence_parents,
    '{{ d.parent }}'::text as parent_relation,
    {%- if d.parent == 'derived_row' %}
    '{{ d.parent_model }}'::text as parent_model, (r.row_key)::text as parent_row_key,
    null::text as parent_provider, null::text as parent_record_type, null::text as parent_scope_key,
    null::text as parent_record_key, null::text as parent_version_id, null::text as parent_payload_hash
    {%- elif d.parent == 'source_version' %}
    '{{ d.parent_model }}'::text as parent_model, null::text as parent_row_key,
    (r.provider)::text as parent_provider, (r.source_record_type)::text as parent_record_type,
    (r.source_scope_key)::text as parent_scope_key, (r.source_record_key)::text as parent_record_key,
    ({{ d.parent_version | default('r.version_id') }})::text as parent_version_id,
    ({{ d.parent_payload | default('r.payload_hash') }})::text as parent_payload_hash
    {%- else %}
    '{{ d.parent_model }}'::text as parent_model, ({{ d.parent_key }})::text as parent_row_key,
    null::text as parent_provider, null::text as parent_record_type, null::text as parent_scope_key,
    null::text as parent_record_key, null::text as parent_version_id, null::text as parent_payload_hash
    {%- endif %}
from {{ d.relation }} as r
{{ rule.join | default('') }}
{%- if d.where %}
where {{ d.where }}
{%- endif %}
{%- if not loop.last %}
union all
{%- endif %}
{%- endfor %}
{%- endmacro %}


{#- The declared catalogue as rows: dataset x rule x family with definitions. -#}
{% macro plumber_audit_catalogue_values(set) -%}
{%- set datasets = football_audit_datasets(set) -%}
{%- set rules = football_audit_rules(set) -%}
select * from (values
{%- for rule in rules %}
    ('{{ rule.dataset }}', '{{ rule.family | default("current") }}', '{{ rule.rule }}', '{{ rule.version }}',
     '{{ rule.category }}', {{ "'field'" if rule.field else "'record'" }},
     $def${{ rule.population_def }}$def$, $def${{ rule.eligible_def }}$def$, $def${{ rule.evaluated_def }}$def$,
     $def${{ rule.finding_def }}$def$, '{{ rule.history | default('not_derivable') }}'){% if not loop.last %},{% endif %}
{%- endfor %}
) as c(dataset, scope_family, rule_id, rule_version, category, assessment_grain, population_def,
       eligible_def, evaluated_def, finding_def, history_availability)
{%- endmacro %}


{#- Model 44: one row per scope. -#}
{% macro plumber_audit_populations(set) -%}
{%- set datasets = football_audit_datasets(set) -%}
with members as (
    select * from {{ ref('slv_audit__' ~ set ~ '__population_members') }}
),

catalogue as (
    {{ plumber_audit_catalogue_values(set) }}
),

datasets as (
    select * from (values
    {%- for d in datasets %}
        ('{{ d.dataset }}', '{{ d.grain }}', '{{ d.model_name }}', $def${{ d.population_def }}$def$){% if not loop.last %},{% endif %}
    {%- endfor %}
    ) as x(dataset, grain, population_model, population_def)
),

fields as (
    select distinct dataset, field
    from {{ ref('slv_audit__' ~ set ~ '__assessments') }}
    where scope_family = 'current' and field is not null
),

scopes as (
    select d.dataset, d.grain, 'whole'::text as scope_kind, '{}'::jsonb as segment
    from datasets as d
    union all
    select distinct m.dataset, m.grain, 'drilldown', m.drill_segment
    from members as m
    where m.drill_segment is not null
    union all
    select f.dataset, d.grain, 'field', jsonb_build_object('field', f.field)
    from fields as f
    join datasets as d on d.dataset = f.dataset
    union all
    select distinct d.dataset, d.grain, 'history', '{"history": "reconstructed"}'::jsonb
    from datasets as d
    join catalogue as c on c.dataset = d.dataset and c.scope_family = 'history'
),

counted as (
    select s.dataset, s.grain, s.scope_kind, s.segment,
           count(m.record_id) as population_records,
           count(m.record_id) filter (where m.freshness_at is null) as unknown_freshness_records,
           min(m.freshness_at) as oldest_freshness_at
    from scopes as s
    left join members as m
        on m.dataset = s.dataset
        and (s.scope_kind <> 'drilldown' or m.drill_segment = s.segment)
    group by 1, 2, 3, 4
),

build as (
    select {{ plumber_audit_build_columns(set) }}
)

select
    {{ plumber_audit_scope_id("'" ~ plumber_tenant() ~ "'", 'c.dataset', 'c.grain', 'b.build_as_of', 'c.segment') }} as scope_id,
    '{{ plumber_tenant() }}'::text as tenant,
    c.dataset, c.grain, b.build_as_of as as_of, c.segment, c.scope_kind,
    case when c.scope_kind = 'history' then 'history' else 'current' end as scope_family,
    case when c.scope_kind = 'history' then array['resolved'] else array['open'] end as resolutions,
    c.population_records,
    -- the oldest last successful check over the members' required contributors; unknown (null)
    -- when any member's freshness is unknown, never the newest or a query/build time
    case when c.unknown_freshness_records > 0 then null else c.oldest_freshness_at end as source_last_checked,
    c.unknown_freshness_records,
    true as members_supplied,
    d.population_model, d.population_def,
    '{{ set }}'::text as audit_set,
    null::text as payload_hash,
    b.build_as_of, b.build_run_id, b.build_started_at
from counted as c
join datasets as d on d.dataset = c.dataset
cross join build as b
{%- endmacro %}


{#- Model 45: one row per scope x rule. Per record within a scope: eligible if any of its
    assessment rows is eligible; evaluated if any eligible row was evaluated; not evaluable if
    eligible, not evaluated and some eligible row was not evaluable. A count is NULL (unknown)
    when the state of any record is unknown (a null flag), never a silent 0.
    The assessments view is read once. Each row's flags become bits, which combine per record
    with bit_or (a known true therefore dominates an unknown):
      1 eligible, 2 eligibility unknown; of an eligible row: 4 evaluated, 8 evaluation unknown,
      16 not evaluable.
    Plain GROUP BYs (not GROUPING SETS) keep hash aggregation that can spill and parallel plans
    available. record_source / record_id never leave the query: COLLATE "C" only makes sorting
    them cheaper (equality is the same). Field facets stay in a per-record array of
    chr(64 + bits) || field, so a field never multiplies the rows of the other scopes. -#}
{% macro plumber_audit_coverage(set) -%}
{%- set tally -%}
        case when bool_or((s.state & 3) = 2) then null
             else count(*) filter (where (s.state & 1) = 1) end as eligible_records,
        case when bool_or((s.state & 3) = 2) or bool_or((s.state & 13) = 9) then null
             else count(*) filter (where (s.state & 4) = 4) end as evaluated_records,
        case when bool_or((s.state & 3) = 2) then null
             else count(*) filter (where (s.state & 21) = 17) end as not_evaluable_records
{%- endset -%}
with a as (
    select record_id collate "C" as record_id, record_source collate "C" as record_source,
           rule_id, rule_version, dataset, grain, category, scope_family, drill_segment, field,
           -- simple CASE: a null flag matches neither branch and takes the else
           case is_eligible
                when true then 1
                    + case is_evaluated when true then 4 when false then 0 else 8 end
                    + case when is_not_evaluable then 16 else 0 end
                when false then 0
                else 2 end as state
    from {{ ref('slv_audit__' ~ set ~ '__assessments') }}
),

-- one row per record x rule x drill-down segment (a null segment is a segment here)
record_segments as materialized (
    select record_id, record_source, rule_id, rule_version, dataset, grain, category, scope_family,
           drill_segment,
           bit_or(state) as state,
           array_agg(chr(64 + state) || field)
               filter (where field is not null and scope_family = 'current') as facets
    from a
    group by record_id, record_source, rule_id, rule_version, dataset, grain, category, scope_family,
             drill_segment
),

records as (
    select record_id, record_source, rule_id, rule_version, dataset, grain, category, scope_family,
           bit_or(state) as state,
           -- a record with field facets that has several drill-down segments
           count(*) > 1 and bool_or(facets is not null) as split_facets
    from record_segments
    group by record_id, record_source, rule_id, rule_version, dataset, grain, category, scope_family
),

whole_counts as (
    select s.dataset, s.grain, (s.scope_family is not distinct from 'history') as is_history,
           s.rule_id, s.rule_version, s.category,
{{ tally }},
        bool_or(s.split_facets) as split_facets
    from records as s
    group by 1, 2, 3, 4, 5, 6
),

drill_counts as (
    select s.dataset, s.grain, s.drill_segment, s.rule_id, s.rule_version, s.category,
{{ tally }}
    from record_segments as s
    where s.drill_segment is not null and s.scope_family = 'current'
    group by 1, 2, 3, 4, 5, 6
),

-- one row per record x rule x field. Without split facets a record's facets are all in one
-- row, so they are deduplicated inside it; otherwise every facet is grouped across the
-- record's segments. The two arms exclude each other (one-time filters).
record_fields as (
    select r.dataset, r.grain, x.field, r.rule_id, r.rule_version, r.category, x.state
    from record_segments as r
    cross join lateral (
        select substr(f.code, 2) as field, bit_or(ascii(f.code) - 64) as state
        from unnest(r.facets) as f(code)
        group by 1
    ) as x
    where r.facets is not null
      and not (select coalesce(bool_or(w.split_facets), false) from whole_counts as w)
    union all
    select r.dataset, r.grain, substr(f.code, 2), r.rule_id, r.rule_version, r.category,
           bit_or(ascii(f.code) - 64)
    from record_segments as r
    cross join lateral unnest(r.facets) as f(code)
    where r.facets is not null
      and (select coalesce(bool_or(w.split_facets), false) from whole_counts as w)
    group by r.record_id, r.record_source, r.rule_id, r.rule_version, r.dataset, r.grain, r.category,
             r.scope_family, substr(f.code, 2)
),

field_counts as (
    select s.dataset, s.grain, s.field, s.rule_id, s.rule_version, s.category,
{{ tally }}
    from record_fields as s
    group by 1, 2, 3, 4, 5, 6
),

counts as (
    select dataset, grain, case when is_history then 'history' else 'whole' end as scope_kind,
           case when is_history then '{"history": "reconstructed"}'::jsonb else '{}'::jsonb end as segment,
           rule_id, rule_version, category, eligible_records, evaluated_records, not_evaluable_records
    from whole_counts
    union all
    select dataset, grain, 'drilldown', drill_segment,
           rule_id, rule_version, category, eligible_records, evaluated_records, not_evaluable_records
    from drill_counts
    union all
    select dataset, grain, 'field', jsonb_build_object('field', field),
           rule_id, rule_version, category, eligible_records, evaluated_records, not_evaluable_records
    from field_counts
),

catalogue as (
    {{ plumber_audit_catalogue_values(set) }}
),

pops as (
    select * from {{ ref('slv_audit__' ~ set ~ '__populations') }}
),

-- every declared rule has a row in its dataset's whole (or history) scope, also when the
-- population is empty (a known 0, not an absent rule); drill-down and field scopes have rows
-- for the rules assessed there
expected as (
    select p.scope_id, p.dataset, p.grain, p.scope_kind, p.segment, c.rule_id, c.rule_version, c.category
    from pops as p
    join catalogue as c on c.dataset = p.dataset
        and ((p.scope_kind = 'whole' and c.scope_family = 'current')
             or (p.scope_kind = 'history' and c.scope_family = 'history'))
    union
    select p.scope_id, p.dataset, p.grain, p.scope_kind, p.segment, k.rule_id, k.rule_version, k.category
    from pops as p
    join counts as k on k.dataset = p.dataset and k.scope_kind = p.scope_kind and k.segment = p.segment
)

select
    e.scope_id, p.tenant, e.dataset, e.grain, p.as_of, e.segment, e.scope_kind,
    e.rule_id, e.rule_version, e.category,
    case when k.rule_id is null then 0 else k.eligible_records end as eligible_records,
    case when k.rule_id is null then 0 else k.evaluated_records end as evaluated_records,
    case when k.rule_id is null then 0 else k.not_evaluable_records end as not_evaluable_records,
    false as eligible_members_supplied,
    c.assessment_grain, c.population_def, c.eligible_def, c.evaluated_def, c.finding_def,
    case when e.scope_kind = 'history' then 'reconstructed_from_versioned_inputs'
         else c.history_availability end as history_availability,
    '{{ set }}'::text as audit_set,
    p.build_as_of, p.build_run_id, p.build_started_at
from expected as e
join pops as p on p.scope_id = e.scope_id
left join counts as k on k.dataset = e.dataset and k.scope_kind = e.scope_kind and k.segment = e.segment
    and k.rule_id = e.rule_id and k.rule_version = e.rule_version
left join catalogue as c on c.dataset = e.dataset and c.rule_id = e.rule_id and c.rule_version = e.rule_version
    and c.scope_family = case when e.scope_kind = 'history' then 'history' else 'current' end
{%- endmacro %}


{#- Model 42: one row per affected record x rule x resolution (current scope family: open;
    history: resolved). Several fields or outcomes of one rule on one record are ONE physical
    row whose facets are the logical entries (facet_details: [facet, outcome, handling]); they
    count as several entries but one affected record. -#}
{% macro plumber_audit_entries(set) -%}
with f as (
    select * from {{ ref('slv_audit__' ~ set ~ '__assessments') }}
    where is_finding
),

grouped as (
    select audit_set, scope_family, dataset, grain, record_source, record_id, record_version,
           drill_segment, rule_id, rule_version, category, resolution,
           case when bool_or(field is not null) then 'field'
                when bool_or(episode is not null) then 'episode' else 'outcome' end as facet_kind,
           jsonb_agg(distinct jsonb_build_array(coalesce(field, episode, outcome), outcome, handling)) as facet_set,
           jsonb_agg(distinct jsonb_build_object('episode', episode, 'condition_since', condition_since,
                                                 'resolved_observed_at', resolved_observed_at))
               filter (where episode is not null) as episode_set,
           count(distinct episode) as episode_count,
           array_agg(distinct outcome collate "C" order by outcome collate "C") as outcomes,
           array_agg(distinct handling collate "C" order by handling collate "C") as handlings,
           -- entry-level bounds only for a single episode / current condition; several
           -- episodes are never shown as one envelope (each keeps its bounds in episodes)
           case when count(distinct episode) > 1 then null else min(condition_since) end as condition_since,
           case when count(distinct episode) > 1 then 'see_episodes' else min(condition_since_basis) end
               as condition_since_basis,
           case when count(distinct episode) > 1 then null else max(resolved_observed_at) end as resolved_observed_at,
           min(parent_relation) as parent_relation, min(parent_model) as parent_model,
           min(parent_row_key) as parent_row_key, min(parent_provider) as parent_provider,
           min(parent_record_type) as parent_record_type, min(parent_scope_key) as parent_scope_key,
           min(parent_record_key) as parent_record_key, min(parent_version_id) as parent_version_id,
           min(parent_payload_hash) as parent_payload_hash
    from f
    group by audit_set, scope_family, dataset, grain, record_source, record_id, record_version,
             drill_segment, rule_id, rule_version, category, resolution
),

evidence as (
    select f.dataset, f.record_source, f.record_id, f.rule_id, f.rule_version, f.resolution,
           jsonb_agg(distinct x.value) as evidence
    from f
    cross join lateral jsonb_array_elements(coalesce(f.evidence_parents, '[]'::jsonb)) as x(value)
    group by 1, 2, 3, 4, 5, 6
),

build as (
    select {{ plumber_audit_build_columns(set) }}
)

select
    'ae:' || {{ plumber_sha256("jsonb_build_array(g.dataset, g.grain, g.record_source, g.record_id, g.rule_id, g.rule_version, g.resolution)::text") }} as entry_id,
    '{{ plumber_tenant() }}'::text as tenant,
    g.audit_set, g.scope_family, g.dataset, g.grain, b.build_as_of as as_of,
    g.record_source, g.record_id, g.record_version, g.drill_segment,
    g.rule_id, g.rule_version, g.category, g.resolution,
    g.facet_kind,
    (select jsonb_agg(x.v order by (x.v ->> 0) collate "C", (x.v ->> 1) collate "C", (x.v ->> 2) collate "C")
     from jsonb_array_elements(g.facet_set) as x(v)) as facet_details,
    jsonb_array_length(g.facet_set) as logical_entry_count,
    (select jsonb_agg(x.v order by (x.v ->> 'condition_since'), (x.v ->> 'episode') collate "C")
     from jsonb_array_elements(g.episode_set) as x(v)) as episodes,
    g.episode_count,
    (select jsonb_agg(x.v order by (x.v ->> 'episode') collate "C", (x.v ->> 'role') collate "C", x.v::text collate "C")
     from jsonb_array_elements(ev.evidence) as x(v)) as history_evidence,
    g.outcomes, g.handlings,
    g.condition_since, g.condition_since_basis, g.resolved_observed_at,
    case when g.resolution = 'resolved' then 'reconstructed_from_versioned_inputs'
         else 'current_evaluation' end as history_basis,
    b.build_run_id as validation_run_id,
    b.build_started_at as validated_at,
    null::text as evidence_ref,
    null::text as payload_hash,
    g.parent_relation, g.parent_model, g.parent_row_key, g.parent_provider, g.parent_record_type,
    g.parent_scope_key, g.parent_record_key, g.parent_version_id, g.parent_payload_hash,
    b.build_as_of, b.build_run_id, b.build_started_at
from grouped as g
left join evidence as ev on ev.dataset = g.dataset and ev.record_source = g.record_source
    and ev.record_id = g.record_id and ev.rule_id = g.rule_id and ev.rule_version = g.rule_version
    and ev.resolution = g.resolution
cross join build as b
{%- endmacro %}


{#- Model 43: entry -> parent. A source-version record links its exact Bronze version (provider,
    record type, scope, record key, version, payload hash); a derived record links its derived
    row (model + row_key), whose contributors are in the slv_lineage__* models (model 41); an
    aggregate record links the parent model and the aggregate key. No hash stands in for a
    parent. -#}
{% macro plumber_audit_entry_lineage(set) -%}
with e as (
    select * from {{ ref('slv_audit__' ~ set ~ '__entries') }}
),

parents as (
    -- the record itself (its exact source version, derived row or aggregate key)
    select e.entry_id, 0 as ord, 'record'::text as role, null::text as episode,
           e.parent_relation as relation, e.parent_model, e.parent_row_key, e.parent_provider as provider,
           e.parent_record_type as source_record_type, e.parent_scope_key as source_scope_key,
           e.parent_record_key as source_record_key, e.parent_version_id as version_id,
           e.parent_payload_hash as payload_hash, null::timestamptz as observed_at,
           null::text as check_snapshot_id
    from e
    union all
    -- each reconstructed episode's exact establishing and clearing evidence
    select e.entry_id, x.ord, x.v ->> 'role', x.v ->> 'episode', x.v ->> 'relation', x.v ->> 'parent_model',
           x.v ->> 'parent_row_key', x.v ->> 'provider', x.v ->> 'source_record_type',
           x.v ->> 'source_scope_key', x.v ->> 'source_record_key', x.v ->> 'version_id',
           x.v ->> 'payload_hash', (x.v ->> 'observed_at')::timestamptz, x.v ->> 'check_snapshot_id'
    from e
    cross join lateral jsonb_array_elements(coalesce(e.history_evidence, '[]'::jsonb)) with ordinality as x(v, ord)
)

select
    p.entry_id,
    row_number() over (partition by p.entry_id order by p.ord) as contributor_seq,
    p.role, p.episode, p.relation, p.parent_model, p.parent_row_key, p.provider, p.source_record_type,
    p.source_scope_key, p.source_record_key, p.version_id, p.payload_hash, p.observed_at,
    p.check_snapshot_id,
    e.tenant, e.audit_set, e.dataset, e.rule_id, e.rule_version,
    e.build_as_of, e.build_run_id, e.build_started_at
from parents as p
join e on e.entry_id = p.entry_id
{%- endmacro %}


{#- Logical entries per scope (the AuditEntry rows of plumber.audit): an entry counts in its
    dataset's whole scope (current family), its drill-down segment, each of its field facets'
    field scope, or the history scope (history family). One logical entry per facet. -#}
{% macro plumber_audit_scope_entries(entries, populations) -%}
with logical as (
    select e.*, x.ord, x.v ->> 0 as facet, x.v ->> 1 as outcome, x.v ->> 2 as handling,
           e.entry_id || '#' || x.ord as logical_entry_id
    from {{ entries }} as e
    cross join lateral jsonb_array_elements(e.facet_details) with ordinality as x(v, ord)
)

select p.scope_id, l.logical_entry_id as entry_id, l.rule_id, l.rule_version, l.category,
       l.resolution, l.record_source, l.record_id, l.record_version, l.outcome, l.handling,
       l.validation_run_id as run_id, l.validated_at, l.evidence_ref
from logical as l
join {{ populations }} as p
    on p.dataset = l.dataset
    and (   (p.scope_kind = 'whole' and l.scope_family = 'current')
         or (p.scope_kind = 'drilldown' and l.scope_family = 'current' and p.segment = l.drill_segment)
         or (p.scope_kind = 'field' and l.scope_family = 'current' and l.facet_kind = 'field'
             and p.segment ->> 'field' = l.facet)
         or (p.scope_kind = 'history' and l.scope_family = 'history'))
{%- endmacro %}


{% macro plumber_audit_rate(n, d) -%}
    (case when ({{ d }}) is null or ({{ d }}) = 0 then null
          else (100::numeric * ({{ n }})::numeric) / ({{ d }})::numeric end)
{%- endmacro %}

{% macro plumber_audit_rate_status(d) -%}
    (case when ({{ d }}) is null then 'unknown_denominator' when ({{ d }}) = 0 then 'zero_denominator'
          else 'computed' end)
{%- endmacro %}


{#- Model 46 rows (AuditSet.rule_impact): one row per scope x rule (with an entry or a coverage
    row in the scope) x persisted resolution of the scope. Inputs (relations):
      populations   scope_id, tenant, dataset, grain, as_of, segment, resolutions text[],
                    population_records, source_last_checked, members_supplied
      coverage      scope_id, rule_id, rule_version, category, eligible_records,
                    evaluated_records, not_evaluable_records, eligible_members_supplied
      scope_entries scope_id, entry_id, rule_id, rule_version, category, resolution,
                    record_source, record_id, record_version, outcome, handling, run_id,
                    validated_at, evidence_ref -#}
{% macro plumber_audit_rule_impact(populations, coverage, scope_entries) -%}
with pop as (select * from {{ populations }}),
cov as (select * from {{ coverage }}),
ent as (select * from {{ scope_entries }}),
scope_rules as (
    select scope_id, rule_id, rule_version, min(category) as category
    from (select scope_id, rule_id, rule_version, category from cov
          union all
          select scope_id, rule_id, rule_version, category from ent) as x
    group by 1, 2, 3
),
res as (
    select p.scope_id, r.resolution from pop as p cross join lateral unnest(p.resolutions) as r(resolution)
),
grp as (
    select scope_id, rule_id, rule_version, resolution,
           count(*) as audit_entries,
           count(distinct (record_source, record_id)) as affected_records,
           array_agg(distinct outcome collate "C" order by outcome collate "C") as outcomes,
           array_agg(distinct handling collate "C" order by handling collate "C") as handlings,
           array_agg(distinct run_id collate "C" order by run_id collate "C") as validation_runs,
           min(validated_at) as first_validated_at,
           max(validated_at) as last_validated_at
    from ent
    group by 1, 2, 3, 4
)
select
    p.scope_id, p.tenant, p.dataset, p.grain, p.as_of, p.segment,
    r.rule_id, r.rule_version, r.category, s.resolution,
    coalesce(g.audit_entries, 0) as audit_entries,
    coalesce(g.affected_records, 0) as affected_records,
    p.population_records,
    {{ plumber_audit_rate('coalesce(g.affected_records, 0)', 'p.population_records') }} as impact_pct,
    {{ plumber_audit_rate_status('p.population_records') }} as impact_status,
    (c.scope_id is not null) as coverage_declared,
    c.eligible_records, c.evaluated_records, c.not_evaluable_records,
    case when c.eligible_records is not null and c.evaluated_records is not null and c.not_evaluable_records is not null
         then c.eligible_records - c.evaluated_records - c.not_evaluable_records end as unknown_evaluation_records,
    case when c.evaluated_records is null then null
         else {{ plumber_audit_rate('c.evaluated_records', 'c.eligible_records') }} end as evaluation_coverage_pct,
    case when c.evaluated_records is null then 'unknown_denominator'
         else {{ plumber_audit_rate_status('c.eligible_records') }} end as evaluation_coverage_status,
    case when s.resolution = 'open' then {{ plumber_audit_rate('coalesce(g.affected_records, 0)', 'c.evaluated_records') }} end
        as affected_of_evaluated_pct,
    case when s.resolution = 'open' then {{ plumber_audit_rate_status('c.evaluated_records') }}
         else 'not_applicable' end as affected_of_evaluated_status,
    coalesce(g.outcomes, array[]::text[]) as outcomes,
    coalesce(g.handlings, array[]::text[]) as handlings,
    coalesce(g.validation_runs, array[]::text[]) as validation_runs,
    g.first_validated_at, g.last_validated_at,
    p.source_last_checked,
    (p.members_supplied or coalesce(c.eligible_members_supplied, false)) as membership_checked
from pop as p
join scope_rules as r on r.scope_id = p.scope_id
join res as s on s.scope_id = p.scope_id
left join cov as c on c.scope_id = r.scope_id and c.rule_id = r.rule_id and c.rule_version = r.rule_version
left join grp as g on g.scope_id = r.scope_id and g.rule_id = r.rule_id and g.rule_version = r.rule_version
    and g.resolution = s.resolution
{%- endmacro %}


{#- Model 47 rows (AuditSet.dataset_impact(rules, categories)): one row per scope x persisted
    resolution x selection. selections: selection_id, dataset (null = every dataset),
    rules text[] ('id@version'; null = no rule filter), categories text[] (null = no category
    filter). Impact is the DISTINCT UNION of affected records of the chosen rules;
    rule_affected_total and records_with_multiple_rules only show the overlap. A scope with
    no chosen rule is no_rules (null rate), never 0%. -#}
{% macro plumber_audit_dataset_impact(populations, coverage, scope_entries, selections) -%}
with pop as (select * from {{ populations }}),
cov as (select * from {{ coverage }}),
ent as (select * from {{ scope_entries }}),
sel as (select * from {{ selections }}),
scope_rules as (
    select scope_id, rule_id, rule_version, min(category) as category
    from (select scope_id, rule_id, rule_version, category from cov
          union all
          select scope_id, rule_id, rule_version, category from ent) as x
    group by 1, 2, 3
),
sel_scope as (
    select p.scope_id, s.selection_id, s.rules, s.categories
    from pop as p
    join sel as s on (s.dataset is null or s.dataset = p.dataset)
        and (s.scope_family is null or s.scope_family = p.scope_family)
),
chosen as (
    select ss.scope_id, ss.selection_id, r.rule_id, r.rule_version, r.category
    from sel_scope as ss
    join scope_rules as r on r.scope_id = ss.scope_id
    where (ss.rules is null or (r.rule_id || '@' || r.rule_version) = any(ss.rules))
      and (ss.categories is null or r.category = any(ss.categories))
),
chosen_agg as (
    select c.scope_id, c.selection_id,
           array_agg(c.rule_id || '@' || c.rule_version order by c.rule_id collate "C", c.rule_version collate "C") as rules,
           array_agg(c.rule_id || '@' || c.rule_version order by c.rule_id collate "C", c.rule_version collate "C")
               filter (where v.scope_id is null or v.eligible_records is null or v.evaluated_records is null
                       or v.evaluated_records < v.eligible_records) as partial_rules,
           bool_and(coalesce(v.eligible_members_supplied, false)) as all_rules_members_supplied
    from chosen as c
    left join cov as v on v.scope_id = c.scope_id and v.rule_id = c.rule_id and v.rule_version = c.rule_version
    group by 1, 2
),
missing as (
    select ss.scope_id, ss.selection_id,
           array_agg(x.rule order by split_part(x.rule, '@', 1) collate "C", x.rule collate "C") as missing_rules
    from sel_scope as ss
    cross join lateral unnest(ss.rules) as x(rule)
    where not exists (select 1 from scope_rules as r
                      where r.scope_id = ss.scope_id and r.rule_id || '@' || r.rule_version = x.rule)
    group by 1, 2
),
res as (
    select p.scope_id, r.resolution from pop as p cross join lateral unnest(p.resolutions) as r(resolution)
),
-- one row per scope x rule x resolution x record (with its entry count) before the selections
-- are applied, so several entries of one record never multiply the selection join
ent_rec as (
    select scope_id, rule_id, rule_version, resolution, record_source, record_id, count(*) as entry_count
    from ent
    group by 1, 2, 3, 4, 5, 6
),
per_record as (
    select c.scope_id, c.selection_id, e.resolution, e.record_source, e.record_id,
           count(*) as rule_count,
           sum(e.entry_count) as entry_count
    from chosen as c
    join ent_rec as e on e.scope_id = c.scope_id and e.rule_id = c.rule_id and e.rule_version = c.rule_version
    group by 1, 2, 3, 4, 5
),
union_agg as (
    select scope_id, selection_id, resolution,
           count(*) as affected_records,
           sum(rule_count) as rule_affected_total,
           count(*) filter (where rule_count > 1) as records_with_multiple_rules,
           sum(entry_count) as audit_entries
    from per_record
    group by 1, 2, 3
)
select
    p.scope_id, p.tenant, p.dataset, p.grain, p.as_of, p.segment, ss.selection_id, s.resolution,
    coalesce(ca.rules, array[]::text[]) as rules,
    coalesce(m.missing_rules, array[]::text[]) as rules_not_in_scope,
    coalesce(ca.partial_rules, array[]::text[]) as rules_with_partial_or_unknown_coverage,
    coalesce(u.audit_entries, 0) as audit_entries,
    coalesce(u.affected_records, 0) as affected_records,
    coalesce(u.rule_affected_total, 0) as rule_affected_total,
    coalesce(u.records_with_multiple_rules, 0) as records_with_multiple_rules,
    p.population_records,
    case when ca.rules is null then null
         else {{ plumber_audit_rate('coalesce(u.affected_records, 0)', 'p.population_records') }} end as impact_pct,
    case when ca.rules is null then 'no_rules'
         else {{ plumber_audit_rate_status('p.population_records') }} end as impact_status,
    p.source_last_checked,
    (p.members_supplied or (ca.rules is not null and coalesce(ca.all_rules_members_supplied, false)))
        as membership_checked
from pop as p
join sel_scope as ss on ss.scope_id = p.scope_id
join res as s on s.scope_id = p.scope_id
left join chosen_agg as ca on ca.scope_id = ss.scope_id and ca.selection_id = ss.selection_id
left join missing as m on m.scope_id = ss.scope_id and m.selection_id = ss.selection_id
left join union_agg as u on u.scope_id = ss.scope_id and u.selection_id = ss.selection_id and u.resolution = s.resolution
{%- endmacro %}


{#- The persisted rule selections (R-AUDIT-03): all_rules; the literal category filter
    exclude_inferred_and_source_changes (drops inferred_value and source_change: a selection,
    not an error-only or quality view); one literal selection per category; and declared_rules,
    the explicit rule list a dataset declares for the scope family (a declared rule without
    an entry or coverage in a scope is listed in rules_not_in_scope). -#}
{% macro plumber_audit_selections(set) -%}
{%- set rules = football_audit_rules(set) -%}
{%- set declared = {} -%}
{%- for rule in rules -%}
    {%- set key = rule.dataset ~ '|' ~ (rule.family | default('current')) -%}
    {%- if key not in declared %}{% do declared.update({key: []}) %}{% endif -%}
    {%- set rv = rule.rule ~ '@' ~ rule.version -%}
    {%- if rv not in declared[key] %}{% do declared[key].append(rv) %}{% endif -%}
{%- endfor -%}
select * from (values
    ('all_rules', null::text, null::text, null::text[], null::text[]),
    ('exclude_inferred_and_source_changes', null, null, null,
     array['identity_link', 'missingness', 'reconciliation', 'representation']),
    {%- for cat in ['identity_link', 'missingness', 'reconciliation', 'inferred_value', 'representation', 'source_change'] %}
    ('category_{{ cat }}', null, null, null, array['{{ cat }}']),
    {%- endfor %}
    {%- for key, rvs in declared.items() %}
    ('declared_rules', '{{ key.split("|")[0] }}', '{{ key.split("|")[1] }}',
     array[{% for rv in rvs | sort %}'{{ rv }}'{% if not loop.last %}, {% endif %}{% endfor %}], null){% if not loop.last %},{% endif %}
    {%- endfor %}
) as s(selection_id, dataset, scope_family, rules, categories)
{%- endmacro %}
