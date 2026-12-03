{{ plumber_model(requires_sources=['api_football', 'reference']) }}
-- Team measurements (class D; standard use of model 6 under the private field registry,
-- R-REG-01@2, R-VAL-01..05, R-ID-11): one row per team statistic observation of the current
-- fixture detail. Grain key: row_key 'tm:<fixture_id>/<version_id>/<team_block_ordinal>/<stat_ordinal>'.
-- The source value, raw value and state stay exactly as in model 6; stat_use is the registry
-- gate (macros/plumber_registry.sql football_registry_use): usable, a restricted use status of
-- the row (held_definition, raw_only, ...), held_<reason> or unknown_<reason>. The registry row
-- bound to the statistic type (by provider path), its predicate (provider, record type,
-- assessed scope of the fixture's competition-season, status) and its allowed/usable states
-- decide; an unregistered type is held_unregistered. team_value_reliable (input to logical
-- inferences, R-SEM-01): usable, single row for the team and type, team in the fixture,
-- the fixture eligible for ordinary performance in the shared use context (status, source
-- holds, status disputes). The value itself stays a provider fact whatever the context.
-- Lineage: the fixture's API contributors (list and current detail), the bound registry row,
-- and the assessed-scope register rows of the fixture's competition-season.
with ts as (
    select * from {{ ref('slv_api_football__team_stats') }}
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

uc as (
    select fixture_id, performance_use_state, performance_eligible, home_away_use, contributors
    from {{ ref('slv_football__fixture_use_context') }}
),

rf as (
    select * from {{ ref('slv_football__registry_fields') }}
    where bound_model = 'slv_api_football__team_stats' and binding_state = 'bound'
),

rows_out as (
    select
        'tm:' || t.fixture_id || '/' || t.version_id || '/' || t.team_block_ordinal || '/' || t.stat_ordinal as row_key,
        'R-REG-01@2'::text as derivation_rule,
        t.fixture_id, t.version_id, t.team_block_ordinal, t.stat_ordinal, t.team_id, t.team_in_fixture,
        t.stat_type_raw, t.stat_type, t.stat_value_raw, t.stat_value, t.stat_value_state,
        t.typed_target, t.unit, t.definition_status as source_definition_status, t.is_registered,
        t.stat_key_count,
        f.competition_id, f.season_year, f.status_short, f.status_class,
        u.performance_use_state, coalesce(u.performance_eligible, false) as performance_eligible,
        r.registry_id, r.version_id as registry_version_id, r.field_gate_state, r.use_status as registry_use_status,
        r.definition_status as registry_definition_status,
        {{ football_registry_use('r', 't.stat_value_state',
             football_registry_scope_ok('r', "'api_football'", "'fixture_detail'", 'f.status_short', 'null', 'a.scope_sets')) }}
            as stat_use,
        a.scope_sets as assessed_scope_sets
    from ts as t
    left join fx as f on f.fixture_id = t.fixture_id
    left join uc as u on u.fixture_id = t.fixture_id
    left join assessed as a on a.competition_id = f.competition_id and a.season_year = f.season_year
    left join lateral (
        select * from rf where rf.bound_discriminator = t.stat_type
        order by rf.register_row_active desc, rf.registry_id, rf.version_id limit 1
    ) as r on true
),

final as (
    select o.*,
        (o.stat_use = 'usable' and o.stat_key_count = 1 and o.team_in_fixture = 'in_fixture'
         and o.performance_eligible) as team_value_reliable
    from rows_out as o
),

contributor_rows as (
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from final as o
    join uc as f on f.fixture_id = o.fixture_id
    cross join lateral {{ plumber_contributors_of('f.contributors', 'x') }}
    union all
    select o.row_key, x.role, x.provider, x.source_record_type, x.source_scope_key,
           x.source_record_key, x.version_id, x.payload_hash, x.check_basis, x.last_checked_at,
           x.last_check_snapshot_id
    from final as o
    join {{ ref('slv_football__registry_fields') }} as r on r.version_id = o.registry_version_id
    cross join lateral {{ plumber_contributors_of('r.contributors', 'x') }}
    union all
    select o.row_key, 'assessed_scope_row', s.provider, s.source_record_type, s.source_scope_key,
           s.source_record_key, s.version_id, s.payload_hash, 'record_last_successful_check',
           s.record_last_checked_at, s.record_last_check_snapshot_id
    from final as o
    join {{ ref('slv_reference__assessed_scopes') }} as s
        on s.competition_id = o.competition_id and s.season_year = o.season_year
),

lineage as (
    {{ plumber_lineage('contributor_rows') }}
)

select o.*, g.contributors, g.input_set_hash, g.input_observation_fingerprint, g.contributor_count,
       g.unknown_required_contributor_count, g.oldest_contributor_last_checked_at
from final as o
join lineage as g on g.row_key = o.row_key
