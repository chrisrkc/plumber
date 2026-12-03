-- What: generic data tests for Silver models.
--     plumber_unique_key(columns)       the declared grain key is unique (rows returned = dupes)
--     plumber_hash_when_payload()       payload_hash is present exactly when the row has a
--                                       source payload: an absent transition (a record missing
--                                       from a complete snapshot) has no hash; every other
--                                       version has one (R-LIN-01/02)
--     plumber_none_where(condition)     no row violates an invariant (condition = the violation)
--     plumber_unique_key_where(columns, condition)  key unique among rows matching condition
--     plumber_parent_tuple()            class S rows carry provider, record type, scope, record
--                                       key, version id and first-observed time (R-LIN-01)
-- Why: grains are version-scoped observation keys; the tests prove they hold without
--   deduplicating anything. Tests return failing rows; nothing is stored (no store_failures).
-- Component: dbt generic tests, run by `dbt build` per tenant into <tenant>_audit (no writes).
-- Used by: models/silver/**/_*__models.yml.

{% test plumber_unique_key(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}


{% test plumber_hash_when_payload(model) %}
select version_id
from {{ model }}
where (is_absent_transition and payload_hash is not null)
   or (not is_absent_transition and payload_hash is null)
{% endtest %}


{% test plumber_parent_tuple(model) %}
select version_id
from {{ model }}
where provider is null or source_record_type is null or source_scope_key is null
   or source_record_key is null or version_id is null or version_first_observed_at is null
{% endtest %}


{#- No row satisfies `condition` (an invariant stated as its violation). -#}
{% test plumber_none_where(model, condition) %}
select *
from {{ model }}
where {{ condition }}
{% endtest %}


{#- The key is unique among the rows satisfying `condition`. -#}
{% test plumber_unique_key_where(model, columns, condition) %}
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
where {{ condition }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}


{#- Cross-table invariants of one persisted audit set, attached to its rule_impact model (built
    after the set's members, populations, coverage and entries): the inputs plumber.audit
    refuses with AuditInputError never pass silently in SQL. Violations: an entry whose record
    is not a member of its dataset's population; a record open at two versions in one dataset;
    a reconstructed history episode without its exact start and clearing evidence in the
    entry lineage; one rule version with two categories. -#}
{% test plumber_audit_invariants(model) %}
{%- set base = model.schema ~ '.' ~ (model.identifier | replace('__rule_impact', '')) %}
select 'entry_not_a_population_member' as violation, e.entry_id as detail
from {{ base }}__entries as e
left join {{ base }}__population_members as m
    on m.dataset = e.dataset and m.record_source = e.record_source and m.record_id = e.record_id
where m.record_id is null
union all
select 'open_record_at_two_versions', e.dataset || ' ' || e.record_id
from {{ base }}__entries as e
where e.resolution = 'open'
group by e.dataset, e.record_source, e.record_id
having count(distinct e.record_version) > 1
union all
select 'history_episode_without_start_and_clearing_evidence', e.entry_id || ' ' || (ep.v ->> 'episode')
from {{ base }}__entries as e
cross join lateral jsonb_array_elements(coalesce(e.episodes, '[]'::jsonb)) as ep(v)
where (select count(distinct l.role) from {{ base }}__entry_lineage as l
       where l.entry_id = e.entry_id and l.episode = ep.v ->> 'episode'
         and l.role in ('episode_start', 'episode_clearing')) <> 2
union all
select 'rule_version_with_two_categories', x.rule_id || '@' || x.rule_version
from (select rule_id, rule_version, category from {{ base }}__coverage
      union select rule_id, rule_version, category from {{ base }}__entries) as x
group by x.rule_id, x.rule_version
having count(distinct x.category) > 1
{% endtest %}
