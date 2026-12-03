# reference

No reference register is committed here. Reference registers are private, tenant-owned CSV
files (for example alias lists or reviewed mappings): keep them in a folder outside this
public repo and point `REFERENCE_DIR` in `.env` at it, e.g.
`C:/Users/<you>/AppData/Local/Plumber/reference`. This folder is the default `REFERENCE_DIR`;
with nothing in it, no tenant can load registers. Anything other than this README is
git-ignored and docker-ignored, so a register dropped here by mistake is never committed or
baked into an image.

Layout (one folder per tenant; only a tenant that lists `reference` under `sources` is read,
and only its own folder):

```
<REFERENCE_DIR>/<tenant id>/manifest.yaml
<REFERENCE_DIR>/<tenant id>/<register file>.csv
```

```yaml
manifest_version: 1
tenant: your_tenant_id        # must be the folder's tenant; another tenant's id is refused
registers:
  example_register:           # ^[a-z][a-z0-9_]{0,47}$, not `manifest`
    file: example_register.csv
    schema_version: 1         # bump when the meaning of the columns changes
    key: [example_id]         # declared stable row key (1-8 columns; unique, non-empty)
    columns: [example_id, example_value, note]   # the CSV header, exactly, in order
    complete: true            # false: a partial view (never marks rows absent)
```

Rules, limits and history semantics: `docs/contracts/reference.md` and
`docs/adr/0019-local-reference-acquisition.md`. The folder is mounted read-only into
`dagster-code` and `pipelines` only. Each acquisition copies the files into the private cache
(`CACHE_DIR`), so Bronze can be rebuilt (`just ingest`) even after a file is gone.
