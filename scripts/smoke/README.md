# scripts/smoke

The whole-stack smoke test and every synthetic test fixture. `just smoke` runs it on a
fresh, isolated stack; it never touches your own stack, `.env` or tenant configs
(`docs/adr/0015-test-isolation-and-empty-catalogue.md`).

| Path | What |
|---|---|
| `compose.smoke.yaml` | Overlay on `compose.yaml`: project `plumber-smoke`, no host ports, labelled volumes (its own acquisition cache too), fixture mounts, plus `cube-baseline`, `mcp-empty`, `mcp-unconfigured`, `fake-provider` and the `smoke` runner. |
| `smoke.env` | Throwaway, non-secret settings for the smoke stack (used instead of `.env`), including a fake API key. |
| `smoke_test.py`, `Dockerfile`, `pyproject.toml`, `uv.lock` | The test runner (own image; shares no code with the services). |
| `fixtures/tenants/` | Synthetic tenants `smoke_alpha` and `smoke_beta` (beta also enables both provider sources, pointed at the fake provider). |
| `fixtures/providers/fake_provider.py` | Fake Football-Data and API-Football endpoints with wholly synthetic responses, a deliberate gap, a correction, a team list that is empty the first time and a `/_control/downgrade` switch (a plan below the quota reserve). |
| `fixtures/sources/plumber_fixtures/` | The synthetic dlt source (test images only). |
| `fixtures/transform/` | Synthetic dbt models: Bronze sources, Silver, Gold, a reconciliation test. |
| `fixtures/semantic/model/` | A synthetic Cube cube and view over the Gold model. |

`just smoke`: check ownership, remove any earlier smoke stack, start a fresh one and wait
until healthy, run `smoke_test.py`, remove the stack. The ownership check (`_smoke-owned` in
the `justfile`, also run by `just smoke-down`) looks at every existing volume labelled
`com.docker.compose.project=plumber-smoke` plus the names `down -v` would remove even
without labels (`plumber-smoke_pgdata`, `plumber-smoke_dagster_storage`, `plumber-smoke_cache`). Each must carry
both that project label and `org.plumber.smoke=true`; otherwise, or if a `docker` command
fails, nothing is removed. On failure the stack is left running:
`just smoke-logs [service]` to inspect, `just smoke-down` to remove. Raise the per-round
pipeline timeout with the `SMOKE_PIPELINE_TIMEOUT` environment variable (seconds).

What it checks: fresh bootstrap (roles, databases, no tenant schemas, `dagster` can't reach
the warehouse); Dagster runs for both tenants; Bronze, Silver and Gold reconcile; only
medallion schemas exist; `cube_reader` reads Gold and is refused on Bronze, dlt staging and
Silver; Cube's metric equals independent SQL on Bronze and refuses bad tokens; the MCP answer
matches, is tenant-bound, and foreign Host/Origin headers are refused; the production Cube
model serves an empty catalogue, and MCP servers with no metrics or no tenant say so; a
second run changes nothing. Sources: run 1 makes exactly the expected fake-provider
requests, Bronze payloads are JSONB and reconcile to the fake data and to the verified cached
blobs, the unreturned detail is a recorded gap, an empty team list is kept as partial
evidence and stays a gap, only a sanitized account summary is kept, the key is stored
nowhere; run 2 is held by the Football-Data refresh guard, fetches the incomplete list again
and turns the API correction into one new version; a `plumber/mode=replay` run makes no
request and changes nothing; the provider lock files persist and every session has its own
id; with the fake plan downgraded below the quota reserve, acquisition stops after
`/status`, the cache is still replayed, and the run fails.
