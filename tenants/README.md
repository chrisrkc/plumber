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
timezone: Europe/Dublin     # optional; IANA name, default from config/defaults.yaml; the daily schedule runs at 06:00 here
currency: EUR               # optional; only EUR is accepted for now
sources: {}                 # registered source name -> settings; empty = load nothing
```

- **Precedence:** built-in defaults < `config/defaults.yaml` < this file. Mappings merge key
  by key; a list or scalar here replaces the default. `source_defaults.<source>` in the
  defaults file is merged under `sources.<source>` only if the tenant lists that source.
- **Sources:** each key must be a registered source module (`just tenants` lists them; none
  in Phase 0). Its settings are validated by that module; `enabled: false` keeps them
  without loading.
- **Secrets never go in these files.** A setting that needs one takes the name of an
  environment variable (e.g. `api_key_env: PROVIDER_API_KEY`), set in `.env`.
- Unknown keys are rejected, and error messages never repeat a value. Validate with
  `just tenants`. After adding or removing a file, or changing `timezone`, run
  `just reload-tenants` (between runs: it recreates the Dagster services) so Dagster's
  partitions and schedules change; `just up` doesn't recreate them for changed files.
  Changing `TENANTS_DIR` itself changes the mount and needs `just up`. Cube reads the folder
  on each request and needs nothing.

Each tenant gets its own Dagster schedule, `daily_pipeline_<id>`, at 06:00 in its `timezone`
(off until you turn it on in the UI, and only once there is something to run).
`currency` is limited to EUR because every amount is reported as EUR; see
`docs/adr/0011-tenant-timezone-and-currency.md`.

Each tenant's data lands in its own schemas: `<id>_bronze`, `<id>_silver`, `<id>_gold` (see
`docs/adr/0012-medallion-schemas.md`; config rules in `docs/adr/0013-tenant-defaults-and-onboarding.md`).
