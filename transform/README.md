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
| `tests/` | Singular data tests (results would go to `<tenant>_audit`). |

No models ship yet: a build is a no-op. `models/bronze/` declares the Football-Data and
API-Football Bronze tables (declarations only, without data tests, since tenants without
those sources run `dbt build` too). Silver models come with the Phase 2 cleaning contract,
Gold with the Phase 3 methodology. The test
images overlay synthetic models from `scripts/smoke/fixtures/transform/` onto a copy of this
project to exercise the macros and layer config; they are never added here.

Connection settings come from the environment (`profiles.yml`), never from this folder.
Design and rules: `docs/adr/0012-medallion-schemas.md` (layers), `docs/adr/0007-modelling-dbt.md`.
