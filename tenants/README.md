# tenants

No tenant file is committed here. Tenant configs are private: keep them in a folder outside
this public repo and point `TENANTS_DIR` in `.env` at it, e.g.
`C:/Users/<you>/AppData/Local/Plumber/tenants`. This folder is the default `TENANTS_DIR`; with
nothing in it the platform runs with no tenants. Anything other than this README is
git-ignored, so a tenant file dropped here by mistake is never committed.

Each tenant is one `<id>.yaml` holding only what differs from the shared defaults in
`config/defaults.yaml`. Start from `config/tenant.template.yaml`:

```yaml
id: your_tenant_id          # required; ^[a-z][a-z0-9_]{1,30}$, not starting with pg_; must match the file name
name: Your tenant name      # required; display name
timezone: Europe/Dublin     # optional; IANA name, default from config/defaults.yaml; the schedule's cron runs in it
currency: EUR               # optional; only EUR is accepted for now
schedule:                   # optional; default from config/defaults.yaml: cron "0 6 * * *", enabled false
  cron: "0 18 * * 2,5"      # 5-field cron in `timezone`
  enabled: true             # true: the Dagster schedule starts running; false: off until turned on in the UI
sources: {}                 # registered source name -> settings; empty = load nothing
```

- **Precedence:** built-in defaults < `config/defaults.yaml` < this file. Mappings merge key
  by key; a list or scalar here replaces the default. `source_defaults.<source>` in the
  defaults file is merged under `sources.<source>` only if the tenant lists that source.
- **Sources:** each key must be a registered source module (`just tenants` lists them:
  `football_data`, `api_football`, `reference`). Its settings are validated by that module (see
  `docs/contracts/<source>.md`); `enabled: false` keeps them without loading. Provider limits
  set by a module (pacing, sessions per week) can be tightened here, never loosened.
- **Reference registers:** `reference: {}` reads the tenant's private registers from
  `<REFERENCE_DIR>/<id>/manifest.yaml` and the CSV files it declares (see
  `reference/README.md` and `docs/contracts/reference.md`); the registers themselves never go
  in this file or the repo. A tenant without the source needs no folder.
- **Secrets never go in these files.** A setting that needs one takes the name of an
  environment variable (e.g. `api_key_env: PROVIDER_API_KEY`), set in `.env`.
- Unknown keys are rejected, and error messages never repeat a value. Validate with
  `just tenants`. After adding or removing a file, changing `timezone` or `schedule`, or
  enabling a source no tenant used before, run
  `just reload-tenants` (between runs: it recreates the Dagster services) so Dagster's
  partitions and schedules change; `just up` doesn't recreate them for changed files.
  Changing `TENANTS_DIR` itself changes the mount and needs `just up`. Cube reads the folder
  on each request and needs nothing.

Each tenant gets its own Dagster schedule, `scheduled_pipeline_<id>`, on its `schedule.cron`
in its `timezone` (running if `schedule.enabled`, otherwise off until you turn it on in the UI;
only once there is something to run). See `docs/adr/0018-tenant-schedules-and-source-assets.md`.
`currency` is limited to EUR because every amount is reported as EUR; see
`docs/adr/0011-tenant-timezone-and-currency.md`.

Each tenant's data lands in its own schemas: `<id>_bronze`, `<id>_silver`, `<id>_gold` (see
`docs/adr/0012-medallion-schemas.md`; config rules in `docs/adr/0013-tenant-defaults-and-onboarding.md`).
