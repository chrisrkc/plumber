{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Cleaned player measurements (class D; catalogue refinement: raw observations (model 10) ->
-- participation/roles (32/33) -> this model, so nothing is circular). One row per player
-- observation of the current fixture detail, anonymous (id 0 / null) observations included
-- and never merged. Grain key: row_key 'pm:<fixture_id>/<version_id>/<team_block_ordinal>/<player_ordinal>'.
-- Per registered statistic <c>: <c> and <c>_state exactly as model 10 (typed source values are
-- authoritative, never overwritten) and <c>_use, the private registry gate
-- (macros/plumber_registry.sql: usable, the row's restricted use status, held_<reason>,
-- unknown_<reason>). Standard derivations:
--   saves_clean (R-SEM-01/02): the observed saves of a keeper context (nominal keeper or
--     verified emergency keeper) when usable; an inferred 0 only when the keeper's saves are
--     null, the team's Goalkeeper Saves is a reliable observed 0 (model team_measurements),
--     the keeper has a confirmed appearance, a single shape-ok statistics row, a resolved
--     reference, his team in the fixture, the fixture eligible for ordinary performance in the
--     shared use context (status, source holds, status disputes), the saves FIELD positively
--     admitted (saves_admission: active registry row, in scope, use status standard or
--     role_restricted; a held definition/cohort never admits, whatever the value), and no
--     keeper of the team has positive observed saves (contradiction). Otherwise null with
--     saves_clean_status not_filled_<reason>. Observed 0 and positive values stay as observed.
--   passes_completed_inferred (R-SEM-04): passes.accuracy as the inferred completed-pass
--     count where the registry says inferred (assessed scope); never a percent.
--   passes_completion_pct_inferred (R-SEM-05): 100 * completed / passes_total when total > 0,
--     with both operands promoted to numeric before any arithmetic (no integer overflow at
--     the integer target's limits) and Postgres numeric division (a terminating ratio is
--     exact, e.g. 147/160 -> 91.875; a non-terminating one carries Postgres's division scale,
--     at least 16 significant digits; never rounded further, clipped or capped); total 0 ->
--     not_applicable_zero_denominator; completed > total -> impossible_relationship (the
--     unclipped ratio kept, never capped, not usable); missing inputs -> unknown_<reason>.
--   rating_standard_use (R-SEM-11/12): the registry gate (explicit usable states; nonzero
--     provider estimates usable, native precision, scale unverified); zero is always
--     held_zero_unresolved; rating_precision_cohort from the raw text.
--   conceded_role_use (R-SEM-03): gk_context_usable / outfield_uninformative / role_unknown;
--     no allocation of team goals to keepers.
-- Empirical null->0 variants are never applied here (research table, inactive).
-- Lineage: the fixture's API contributors (list and current detail), the assessed-scope rows of
-- the competition-season, the role evidence rows of the observation's player, and the
-- registry rows behind the derived values (saves, team saves, passes accuracy/total). The
-- other registry gates are an explicit parent closure: registry_field_set_key names the set
-- whose members are listed in slv_football__registry_field_sets (each member with its own
-- lineage in slv_football__registry_fields), registry_rows_hash = that set's hash.
{%- set registry = api_player_stat_registry() %}
with po as (
    select * from {{ ref('slv_api_football__player_observations') }}
),

fx as (
    select fixture_id, competition_id, season_year, status_short, status_class, contributors
    from {{ ref('slv_api_football__fixtures') }}
),

assessed as (
    select competition_id, season_year, array_agg(distinct scope_set order by scope_set) as scope_sets
    from {{ ref('slv_reference__assessed_scopes') }}
    where is_active and scope_set is not null
    group by 1, 2
),

rf_all as (
    select distinct on (bound_column) *
    from {{ ref('slv_football__registry_fields') }}
    where bound_model = 'slv_api_football__player_observations' and binding_state = 'bound'
    order by bound_column, register_row_active desc, registry_id, version_id
),

-- the explicit field set of model 10's gates (members listed in slv_football__registry_field_sets)
rf_hash as (
    select 'rfs:slv_api_football__player_observations'::text as registry_field_set_key,
           coalesce(max(set_hash), {{ plumber_sha256("''") }}) as registry_rows_hash
    from {{ ref('slv_football__registry_field_sets') }}
    where set_key = 'rfs:slv_api_football__player_observations'
),

uc as (
    select fixture_id, performance_use_state, performance_eligible, home_away_use
    from {{ ref('slv_football__fixture_use_context') }}
),

roles as (
    select fixture_id, team_id, player_ref, keeper_context, nominal_role, performed_role,
           role_evidence_state, appearance_state, row_key as role_row_key
    from {{ ref('slv_football__player_roles') }}
    where row_key like 'ftp:%'
),

team_saves as (
    select fixture_id, team_id, count(*) as team_rows, bool_and(team_value_reliable) as reliable,
           min(stat_value) as team_saves_value, min(stat_value_state) as team_saves_state,
           min(stat_use) as team_saves_use, min(registry_version_id) as team_saves_registry_version_id
    from {{ ref('slv_football__team_measurements') }}
    where stat_type = 'goalkeeper_saves'
    group by 1, 2
),

base as (
    select
        p.*,
        f.competition_id, f.season_year, f.status_short, f.status_class,
        uc.performance_use_state, coalesce(uc.performance_eligible, false) as performance_eligible,
        a.scope_sets as assessed_scope_sets,
        {{ football_registry_admission('rf_saves', 'p.saves_state',
             football_registry_scope_ok('rf_saves', "'api_football'", "'fixture_detail'", 'f.status_short', 'null', 'a.scope_sets'),
             ['standard', 'role_restricted']) }} as saves_admission,
        r.keeper_context, r.nominal_role, r.performed_role, r.role_evidence_state, r.appearance_state,
        ts.team_rows as team_saves_rows, ts.reliable as team_saves_reliable,
        ts.team_saves_value, ts.team_saves_state, ts.team_saves_use, ts.team_saves_registry_version_id,
        {%- for path, col, target, unit, kind, definition, use in registry %}
        {{ football_registry_use('rf_' ~ col, 'p.' ~ col ~ '_state',
             football_registry_scope_ok('rf_' ~ col, "'api_football'", "'fixture_detail'", 'f.status_short', 'null', 'a.scope_sets')) }}
            as {{ col }}_gate,
        rf_{{ col }}.version_id as {{ col }}_registry_version_id{% if not loop.last %},{% endif %}
        {%- endfor %}
    from po as p
    left join fx as f on f.fixture_id = p.fixture_id
    left join uc on uc.fixture_id = p.fixture_id
    left join assessed as a on a.competition_id = f.competition_id and a.season_year = f.season_year
    left join roles as r on r.fixture_id = p.fixture_id and r.team_id is not distinct from p.team_id and r.player_ref = p.player_ref
    left join team_saves as ts on ts.fixture_id = p.fixture_id and ts.team_id = p.team_id
    {%- for path, col, target, unit, kind, definition, use in registry %}
    left join rf_all as rf_{{ col }} on rf_{{ col }}.bound_column = '{{ col }}'
    {%- endfor %}
),

-- a keeper of the same team with positive observed saves contradicts an observed team 0
contradiction as (
    select b.fixture_id, b.team_id, bool_or(b.saves > 0) as keeper_positive_saves
    from base as b
    where b.keeper_context
    group by 1, 2
),

derived as (
    select
        b.*,
        coalesce(c.keeper_positive_saves, false) as team_keeper_positive_saves,
        -- role-restricted fields resolve to a use by the performed role
        case when b.saves_gate = 'role_restricted' then
                 case when b.keeper_context then 'usable_keeper_context'
                      when b.player_ref is null then 'role_unknown_unresolved_identity'
                      when b.nominal_role = 'nominal_outfield' then 'role_restricted_not_keeper'
                      else 'role_unknown' end
             else b.saves_gate end as saves_use,
        case when b.conceded_gate = 'role_restricted' then
                 case when b.keeper_context then 'gk_context_usable'
                      when b.nominal_role = 'nominal_outfield' then 'outfield_uninformative'
                      else 'role_unknown' end
             else b.conceded_gate end as conceded_role_use
    from base as b
    left join contradiction as c on c.fixture_id = b.fixture_id and c.team_id = b.team_id
),

cleaned as (
    select
        d.*,
        case
            when d.saves_use = 'usable_keeper_context' and d.saves_state in ('zero', 'positive') then 'observed'
            when d.player_ref is null then 'not_filled_identity_unresolved'
            when d.stats_shape_state <> 'shape_ok' then 'not_filled_stats_shape'
            when d.team_in_fixture is distinct from 'in_fixture' then 'not_filled_team_not_in_fixture'
            when not d.performance_eligible then 'not_filled_fixture_' || coalesce(d.performance_use_state, 'context_missing')
            when not coalesce(d.keeper_context, false) then 'not_filled_not_keeper'
            when d.appearance_state is distinct from 'confirmed_appearance' then 'not_filled_no_participation'
            when d.saves_state <> 'null' then 'not_filled_source_state_' || d.saves_state
            -- positive admission of the saves field definition/scope/use (never a blacklist)
            when d.saves_admission <> 'admitted' then 'not_filled_registry_' || d.saves_admission
            when d.team_saves_rows is null then 'not_filled_input_unavailable'
            when d.team_saves_rows > 1 then 'not_filled_team_input_ambiguous'
            when not coalesce(d.team_saves_reliable, false) then
                case when d.team_saves_state in ('zero', 'positive') then 'not_filled_team_input_unreliable'
                     else 'not_filled_input_unavailable' end
            when d.team_saves_value > 0 then 'not_filled_team_saves_positive'
            when d.team_keeper_positive_saves then 'not_filled_contradiction'
            when d.team_saves_value = 0 then 'inferred_zero'
            else 'not_filled_input_unavailable'
        end as saves_clean_status,
        case when d.passes_accuracy_gate = 'inferred' and d.passes_accuracy_state in ('zero', 'positive')
             then d.passes_accuracy end as passes_completed_inferred,
        case when d.passes_accuracy_gate = 'inferred' and d.passes_accuracy_state in ('zero', 'positive')
                 then 'inferred_count'
             else d.passes_accuracy_gate end as passes_completed_inferred_status
    from derived as d
),

final as (
    select
        c.*,
        case c.saves_clean_status when 'observed' then c.saves when 'inferred_zero' then 0 end as saves_clean,
        case when c.saves_clean_status = 'inferred_zero' then 'R-SEM-01@1'
             when c.saves_clean_status = 'observed' then 'observed' end as saves_clean_rule,
        case
            when c.passes_completed_inferred is null then 'unknown_completed_' || coalesce(c.passes_completed_inferred_status, 'missing')
            when c.passes_total_gate <> 'usable' then 'unknown_total_' || c.passes_total_gate
            when c.passes_total = 0 then 'not_applicable_zero_denominator'
            when c.passes_completed_inferred > c.passes_total then 'impossible_relationship'
            else 'computed_inferred'
        end as passes_completion_pct_status,
        case when c.passes_completed_inferred is not null and c.passes_total_gate = 'usable' and c.passes_total > 0
             then (100::numeric * c.passes_completed_inferred::numeric) / c.passes_total::numeric
        end as passes_completion_pct_inferred,
        case
            when c.rating_use_status = 'held_shape' then 'held_shape'
            when c.rating_use_status = 'rating_zero_unresolved' then 'held_zero_unresolved'
            when c.rating_gate = 'usable' then 'usable_provider_estimate'
            else c.rating_gate
        end as rating_standard_use,
        case
            when jsonb_typeof(c.rating_raw) = 'number' then 'json_number'
            when jsonb_typeof(c.rating_raw) <> 'string' then null
            when btrim(c.rating_raw #>> '{}') ~ '^[+-]?[0-9]+$' then 'integer_string'
            when btrim(c.rating_raw #>> '{}') ~ '^[+-]?[0-9]+\.[0-9]$' then 'precision_1dp'
            when btrim(c.rating_raw #>> '{}') ~ '^[+-]?[0-9]+\.[0-9]{2}$' then 'precision_2dp'
            when btrim(c.rating_raw #>> '{}') ~ '^[+-]?[0-9]+\.[0-9]{3,}$' then 'precision_3dp_or_more'
        end as rating_precision_cohort
    from cleaned as c
),

rows_out as (
    select
        'pm:' || f.fixture_id || '/' || f.version_id || '/' || f.team_block_ordinal || '/' || f.player_ordinal as row_key,
        'R-SEM-01@1+R-SEM-04@1+R-SEM-05@1+R-SEM-11@1+R-REG-01@2'::text as derivation_rule,
        f.fixture_id, f.version_id, f.team_block_ordinal, f.player_ordinal, f.team_id, f.team_in_fixture,
        f.player_ref, f.player_ref_provider, f.identity_state, f.stats_shape_state,
        f.competition_id, f.season_year, f.status_short, f.status_class, f.assessed_scope_sets,
        f.performance_use_state, f.performance_eligible,
        f.keeper_context, f.nominal_role, f.performed_role, f.role_evidence_state, f.appearance_state,
        {%- for path, col, target, unit, kind, definition, use in registry %}
        f.{{ col }}, f.{{ col }}_state, f.{{ col }}_gate as {{ col }}{{ '_registry_use' if col in ('saves', 'conceded') else '_use' }},
        {%- endfor %}
        f.saves_use, f.saves_admission, f.saves_clean, f.saves_clean_status, f.saves_clean_rule,
        f.team_saves_value, f.team_saves_state, f.team_saves_use, f.team_saves_reliable,
        f.conceded_role_use,
        f.passes_completed_inferred, f.passes_completed_inferred_status,
        f.passes_completion_pct_inferred, f.passes_completion_pct_status,
        f.rating_standard_use, f.rating_precision_cohort,
        h.registry_field_set_key,
        h.registry_rows_hash,
        f.saves_registry_version_id, f.team_saves_registry_version_id,
        f.passes_accuracy_registry_version_id, f.passes_total_registry_version_id
    from final as f
    cross join rf_hash as h
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join fx as f on f.fixture_id = o.fixture_id
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join {{ ref('slv_football__fixture_use_context') }} as u on u.fixture_id = o.fixture_id
    cross join lateral {{ plumber_contributors_of('u.contributors', 'x') }}
    union all
    select o.row_key, 'assessed_scope_row', s.provider, s.source_record_type, s.source_scope_key,
           s.source_record_key, s.version_id, s.payload_hash, 'record_last_successful_check',
           s.record_last_checked_at, s.record_last_check_snapshot_id
    from rows_out as o
    join {{ ref('slv_reference__assessed_scopes') }} as s
        on s.competition_id = o.competition_id and s.season_year = o.season_year
    union all
    select o.row_key, 'role_evidence_row', e.provider, e.source_record_type, e.source_scope_key,
           e.source_record_key, e.version_id, e.payload_hash, 'record_last_successful_check',
           e.record_last_checked_at, e.record_last_check_snapshot_id
    from rows_out as o
    join {{ ref('slv_reference__role_evidence') }} as e
        on e.fixture_id = o.fixture_id and e.player_ref = o.player_ref
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from rows_out as o
    join {{ ref('slv_football__registry_fields') }} as r
        on r.version_id in (o.saves_registry_version_id, o.team_saves_registry_version_id,
                            o.passes_accuracy_registry_version_id, o.passes_total_registry_version_id)
    cross join lateral {{ plumber_contributors_of('r.contributors', 'x') }}
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from rows_out as o
join lineage as g on g.row_key = o.row_key
