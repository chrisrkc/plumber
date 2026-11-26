# transform

The dbt project. Runs once per tenant, inside the `plumber-pipelines` image:

```powershell
just dbt demo_alpha                       # dbt build for one tenant
just dbt all                              # every tenant
just dbt demo_alpha test --select marts   # any dbt command and flags
```

| Path | What |
|---|---|
| `models/staging/<source>/` | Sources file plus one view per raw table: rename and cast only. |
| `models/intermediate/` | Joins and business logic (views). Unit tests live next to the models. |
| `models/marts/` | Tables read by the semantic layer; `cube_reader` gets `SELECT`. |
| `macros/generate_schema_name.sql` | `<tenant>_<layer>` schemas; validates the tenant id. |
| `macros/grant_schema_usage.sql` | Lets `cube_reader` use the marts schemas. |
| `tests/` | Singular tests: invoice arithmetic, mart-to-raw reconciliation. |

Connection settings come from the environment (`profiles.yml`), never from this folder.
Design and rules: `docs/adr/0007-modelling-dbt.md`.
