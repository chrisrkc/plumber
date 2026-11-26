# tenants

One YAML file per tenant, named `<id>.yaml`. Only `demo_*.yaml` files are committed; real
client configs live outside this public repo (set `TENANTS_DIR` in `.env` to their folder).

```yaml
id: demo_alpha              # required; ^[a-z][a-z0-9_]{1,30}$, not starting with pg_; must match the file name
name: Demo Alpha (fictional) # required; display name
timezone: Europe/Dublin     # required; IANA name
currency: EUR               # optional; ISO 4217, default EUR
sources:                    # which sources to load, and their settings
  dummy:                    # fake data for a fictional trades business
    seed: 1                 # same seed, same data
    customers: 60           # 1 to 10000
    start_date: 2025-01-01  # data covers start_date..end_date
    end_date: 2026-10-31
```

Unknown keys are rejected. Validate every file with `just tenants`.

Each tenant's data lands in its own schemas: `<id>_raw`, `<id>_staging`, `<id>_intermediate`,
`<id>_marts` (see `docs/adr/0005-multi-tenancy.md`). Secrets never go in these files.
