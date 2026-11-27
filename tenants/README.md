# tenants

One YAML file per tenant, named `<id>.yaml`. Only `demo_*.yaml` files are committed; real
client configs live outside this public repo (set `TENANTS_DIR` in `.env` to their folder).

```yaml
id: demo_alpha              # required; ^[a-z][a-z0-9_]{1,30}$, not starting with pg_; must match the file name
name: Demo Alpha (fictional) # required; display name
timezone: Europe/Dublin     # required; IANA name; the daily schedule runs at 06:00 here
currency: EUR               # optional; default EUR, and only EUR is accepted for now
sources:                    # which sources to load, and their settings
  dummy:                    # fake data for a fictional trades business
    seed: 1                 # same seed, same data
    customers: 60           # 1 to 10000
    start_date: 2025-01-01  # data covers start_date..end_date
    end_date: 2026-10-31
```

Unknown keys are rejected. Validate every file with `just tenants`.

Each tenant gets its own Dagster schedule, `daily_pipeline_<id>`, at 06:00 in its `timezone`
(off until you turn it on in the UI). `currency` is limited to EUR because every amount is
reported as EUR; see `docs/adr/0011-tenant-timezone-and-currency.md`.

Each tenant's data lands in its own schemas: `<id>_raw`, `<id>_staging`, `<id>_intermediate`,
`<id>_marts` (see `docs/adr/0005-multi-tenancy.md`). Secrets never go in these files.
