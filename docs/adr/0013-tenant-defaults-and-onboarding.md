# 0013. Tenant configuration: committed defaults, private overrides, zero tenants allowed

- Status: accepted
- Date: 2026-11-30

Shared platform defaults and a blank tenant template are committed; each tenant is one private
YAML file, outside this repo, holding only what differs from the defaults. A platform with no
tenants is valid.

## Context

[0005](0005-multi-tenancy.md) put one YAML file per tenant in `tenants/` and committed only
demo tenants. v0.1 removes the demo tenants and onboards a real (private) tenant,
`football_research`, with more to follow. Settings every tenant shares (timezone, currency,
later source pacing and caching) would otherwise be copied into every file, and the public
repo must hold no tenant, client or personal configuration.

## Options

1. Keep full tenant files, one per tenant, no defaults.
2. **Committed defaults plus private per-tenant override files, merged at load time.**
3. Tenant config in the database or a secrets manager: more moving parts than a local,
   single-operator platform needs now.

## Decision

Option 2.

- **Files:**
  - `config/defaults.yaml` (committed, baked into the pipelines image, `PLUMBER_DEFAULTS_FILE`):
    `timezone`, `currency`, `source_defaults` (per registered source).
  - `config/tenant.template.yaml` (committed): a blank, valid tenant file to copy. It lives in
    `config/`, so no loader ever reads it as a tenant.
  - `<TENANTS_DIR>/<id>.yaml` (private): `TENANTS_DIR` in `.env` points at a folder outside the
    repo, e.g. `C:/Users/<you>/AppData/Local/Plumber/tenants`. The repo's `tenants/` folder
    holds only a README and is git-ignored otherwise.
- **Precedence:** built-in field defaults < `config/defaults.yaml` < the tenant file. Mappings
  merge key by key; lists and scalars from the tenant file replace the default (a tenant's
  list of seasons replaces, never extends, a default list). `source_defaults.<source>` is
  merged under a tenant's `sources.<source>` only when the tenant lists that source; it never
  enables a source on its own.
- **Validation:** every model forbids unknown keys, at the top level and inside each source
  block (whose schema is the source module's typed config, see
  [0014](0014-source-contract.md)). The defaults file may not set
  tenant-only keys (`id`, `name`, `sources`), and `source_defaults` may only name registered
  sources. Unknown sources are refused.
- **Secrets:** never in tenant or defaults files. A source setting that needs a secret is typed
  `SecretEnvName` and holds the *name* of an environment variable (`^[A-Z][A-Z0-9_]{0,63}$`);
  the value is read at run time. There is no heuristic scan of key names: a source may
  legitimately have a setting called `token_count`. Protection comes from typed contracts
  (unknown keys refused, secret references typed).
- **No values in errors:** validation and YAML errors name the file and the setting but never
  echo a value (pydantic's `input_value` and PyYAML's line snippets are stripped), so a secret
  pasted into a file can't reach a log or terminal.
- **Zero tenants:** an empty tenants folder is valid. Dagster then has no partitions and no
  schedules, Cube refuses every token, and the CLI reports "nothing to do". A tenant with no
  sources (`sources: {}`) is valid and loads nothing. A missing folder is still an error.
- **Unchanged:** the tenant id rule and its copies, `timezone` driving the per-tenant schedule,
  and EUR as the only currency ([0011](0011-tenant-timezone-and-currency.md)).
- **Onboarding:** copy the template to `<TENANTS_DIR>/<id>.yaml`, edit, run `just tenants`,
  then `just reload-tenants` (between runs) for Dagster to pick up the new partition; the
  same after removing a file or changing `timezone`. `just up` doesn't recreate Dagster when
  only the bound folder's contents change; it is needed when `TENANTS_DIR` itself changes.

## Consequences

- Supersedes "Repo hygiene: only demo tenants (`tenants/demo_*.yaml`) are committed" and the
  location of tenant files in [0005](0005-multi-tenancy.md); the rest of 0005 stands.
- Supersedes the MCP default tenant `demo_alpha` in [0010](0010-serving-mcp.md): `MCP_TENANT`
  defaults to empty (see [0015](0015-test-isolation-and-empty-catalogue.md)).
- A tenant's effective settings are no longer in one file; `just tenants` prints the merged
  values that matter (timezone, enabled sources).
- Changing `config/defaults.yaml` needs an image rebuild (`just up`).
