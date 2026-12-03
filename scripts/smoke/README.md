# scripts/smoke

The whole-stack smoke test and every synthetic test fixture. `just smoke` runs it on a
fresh, isolated stack; it never touches your own stack, `.env` or tenant configs
(`docs/adr/0015-test-isolation-and-empty-catalogue.md`).

| Path | What |
|---|---|
| `compose.smoke.yaml` | Overlay on `compose.yaml`: project `plumber-smoke`, no host ports, labelled volumes (its own acquisition cache and reference folder too; the reference volume is read-only for `dagster-code` and `pipelines`, read-write for the runner only), fixture mounts, plus `cube-baseline`, `mcp-empty`, `mcp-unconfigured`, `fake-provider` and the `smoke` runner. |
| `smoke.env` | Throwaway, non-secret settings for the smoke stack (used instead of `.env`), including a fake API key. |
| `smoke_test.py`, `Dockerfile`, `pyproject.toml`, `uv.lock` | The test runner (own image; shares no code with the services). |
| `fixtures/tenants/` | Synthetic tenants `smoke_alpha` and `smoke_beta` (alpha also enables the `reference` source; beta enables both provider sources, pointed at the fake provider). |
| `fixtures/reference/` | Synthetic reference register states (manifest + CSVs: A, B, a manifest naming another tenant, and smoke_beta's never-read folder); see its README. |
| `fixtures/providers/fake_provider.py` | Fake Football-Data and API-Football endpoints with wholly synthetic responses, a deliberate gap, a correction, a team list that is empty the first time and a `/_control/downgrade` switch (a plan below the quota reserve). |
| `fixtures/sources/plumber_fixtures/` | The synthetic dlt source and the synthetic audit scenario (`audit.py`, run by `just smoke` as an in-memory demonstration of `plumber.audit`), the synthetic Silver cases (`silver_cases.py`: scripted sessions for in-memory case tenants, replayed into their own schemas and built with real dbt, then checked with SQL; also cold three-source tenants whose loads start concurrently) and the conformed cases (`conformed_cases.py`: crosswalk, links and link history over four rounds (within-session observation points, conflict memory, replay determinism), conformed fixtures, played scores, official results, contributors; two-source tenants; a real Dagster run of the production dbt groups for a three-source tenant; teams-only absence, complete empty team list and 2->3->2 candidate evidence transitions) and the participation cases (`participation_cases.py`: synthetic registry gates, participation and roles, cleaned measurements, event counts, card candidates, rollups and inactive research variants over two rounds) and the audit cases (`audit_cases.py`: an audit case tenant over three rounds (structural pairs, shot cohorts, flagged cross-version event matching, timing labels, persisted audit tables: denominators, unions, selections, reconstructed history, idempotent rebuild), then every case tenant's persisted audit tables and the library's own scenario recomputed with `plumber.audit` and compared row by row) (test images only). |
| `fixtures/transform/` | Synthetic dbt models: Bronze sources, Silver, Gold, a reconciliation test. |
| `fixtures/semantic/model/` | A synthetic Cube cube and view over the Gold model. |

`just smoke`: check ownership, remove any earlier smoke stack, start a fresh one and wait
until healthy, run the synthetic audit demonstration (`python -m plumber_fixtures.audit` in the
smoke `dagster-code` container; in memory, prints JSON rows, exits 1 on a mismatch), run
`smoke_test.py`, run the synthetic Silver cases (`python -m plumber_fixtures.silver_cases` in
`dagster-code`; case tenant ids get a random prefix, exits 1 on a failed check) and the
conformed cases (`python -m plumber_fixtures.conformed_cases`, likewise), the participation cases (`python -m plumber_fixtures.participation_cases`, likewise), the audit cases (`python -m plumber_fixtures.audit_cases`, likewise, then the SQL-vs-library equivalence over every case tenant), remove the stack. The ownership check (`_smoke-owned` in
the `justfile`, also run by `just smoke-down`) looks at every existing volume labelled
`com.docker.compose.project=plumber-smoke` plus the names `down -v` would remove even
without labels (`plumber-smoke_pgdata`, `plumber-smoke_dagster_storage`, `plumber-smoke_cache`, `plumber-smoke_reference`). Each must carry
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
`/status`, the cache is still replayed, and the run fails. Audit library: the synthetic
scenario's rule, dataset, lineage and comparison rows equal their hand-computed answers.
Reference registers (smoke_alpha; the runner copies states into the stack's reference
volume): run 1 reads state A locally with no provider request, JSONB cells exactly as they
arrived, a compound key and verified cached blobs; run 2 adds checks but no version; state B
then A again give changed, absent, new and reappeared rows, an authoritative empty register,
a schema-version revision and A → B → A in order; with the folder gone a replay-only run
changes nothing and a refresh fails without marking anything absent; a manifest naming
another tenant is refused before any register is read; smoke_beta's folder is never read;
restoring A is an unchanged check and a final replay changes nothing.
