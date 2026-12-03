# transform

The dbt project. Runs once per tenant, inside the `plumber-pipelines` image:

```powershell
just dbt <tenant>                       # dbt build for one tenant
just dbt all                            # every tenant
just dbt <tenant> test --select gold    # any dbt command and flags
```

| Path | What |
|---|---|
| `models/bronze/<source>/` | Source declarations of the tables dlt loads into `<tenant>_bronze`. No models: dbt never writes Bronze. |
| `models/silver/` | Cleaned, conformed entities (tables) in `<tenant>_silver`. |
| `models/gold/` | Metric-ready models (tables) in `<tenant>_gold`; `cube_reader` gets `SELECT`. |
| `macros/generate_schema_name.sql` | `<tenant>_<layer>` schemas; validates the tenant id and the layer. |
| `macros/grant_gold_usage.sql` | Lets `cube_reader` use the tenant's Gold schema, and nothing else. |
| `macros/plumber_applicability.sql` | `plumber_model(requires_sources=[...])`: a model runs only for tenants that enable those sources (ADR 0020). |
| `macros/plumber_values.sql`, `plumber_silver.sql` | Lossless value states and casts; record and scope checks; version rows with lineage. |
| `macros/plumber_api_football.sql`, `plumber_football_data.sql`, `plumber_reference.sql` | Public field definitions per source; reference register rows against the active manifest. |
| `macros/plumber_football.sql` | Conformed football: team-name normal form and the as-of evaluation chain (scope map, crosswalk, API identity) shared by the crosswalk, scope map and link history (ADR 0021). |
| `macros/plumber_lineage.sql` | Derived-row lineage: the contributor schema and the lineage columns (`input_set_hash`, fingerprint, freshness). |
| `macros/plumber_time.sql` | Research timing labels of a value version (observed vs kickoff, research availability; R-TIME-04/05). |
| `macros/plumber_audit.sql`, `football_audit.sql` | Persisted audit engine (assessments, populations, coverage, entries, lineage, rule and dataset impact = plumber.audit semantics) and the football audit catalogue (datasets and rule specs per audit set; ADR 0022). |
| `macros/plumber_tests.sql` | Generic data tests: grain keys, parent tuples, payload hash only with a payload, invariants (`plumber_none_where`, `plumber_unique_key_where`, `plumber_audit_invariants`). |
| `tests/` | Singular data tests (results would go to `<tenant>_audit`). |

`models/silver/<source>/` holds the source-conformed Silver models of API-Football,
Football-Data and the private reference registers (`docs/contracts/silver-cleaning.md`).
Every model declares its sources with `plumber_model(...)`, and every Bronze source
declaration is enabled only for tenants with that source: a tenant gets exactly its sources'
models, and dbt refuses a model that reads a source it doesn't declare
(`docs/adr/0020-model-applicability.md`). Runs need the `plumber_sources` var, which
`plumber dbt` / Dagster set. `models/silver/football/` holds the conformed football models:
crosswalk, links and link history, conformed fixtures, played scores and official results (all
three sources; ADR 0021); participation, roles, cleaned measurements, event counts and rollups
(API-Football + reference); registered Football-Data values (Football-Data + reference); and the
private field-registry gates (reference only); plus structural pair monitoring and shot
cohorts. `models/silver/lineage/` holds their normalised contributors and parent relations (one
model per source set), `models/silver/research/` the research variant tables (inactive) and
`models/silver/audit/` the persisted audit tables (`slv_audit__<set>__*`: two views and the six
tables of catalogue models 42-47 per required-source set; docs/contracts/audit.md, ADR 0022). Each exists only for tenants that enable its sources. Phase 3 adds `models/gold/football/fct_fixture_outcome.sql`, a current retrospective regulation-outcome candidate per fixture, with explicit exclusions and key tests (contract `docs/contracts/fixture-outcome.md`). The test
images overlay synthetic models from `scripts/smoke/fixtures/transform/` onto a copy of this
project to exercise the macros and layer config; they are never added here.

Connection settings come from the environment (`profiles.yml`), never from this folder.
Design and rules: `docs/adr/0012-medallion-schemas.md` (layers), `docs/adr/0007-modelling-dbt.md`.
