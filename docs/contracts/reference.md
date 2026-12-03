# Source contract: private reference registers (`reference`)

Instance of [source-integration.md](source-integration.md). Module:
`pipelines/src/plumber/sources/reference.py` (paths: `plumber/sources/local.py`). Decision:
[ADR 0019](../adr/0019-local-reference-acquisition.md). This is a generic mechanism: it
holds no register names, columns or data of any tenant. Each tenant's registers, and what
they mean, are private and documented outside this repo.

| # | Item | Answer |
|---|---|---|
| 1 | Purpose and scope | Tenant-owned, hand-maintained reference data (alias lists, reviewed mappings, evidence registers) as named CSV registers, versioned in `<tenant>_bronze.reference_*` for later Silver models. Only `<REFERENCE_DIR>/<tenant>/manifest.yaml` and the CSV files it declares, in that folder. Out of scope here: typing, cleaning or applying the registers (Silver: `silver-cleaning.md`, where only rows of registers in the latest valid manifest, read under that exact declaration, are active), and any other local path. |
| 2 | Terms | The tenant's own data. It stays private: never in the repo, an image, dbt seeds or test fixtures. |
| 3 | Authentication | None, and no secret. The acquisition is `local`: no HTTP client, offline guard on. |
| 4 | Identity and grain | Declarations: record type `manifest`, scope `manifest`, key = register name. Rows: record type and scope = register name, key = the declared key column's value, or a JSON array of the values for a compound key (`["a","b"]`). Keys must be non-empty (after trimming) and unique within the file; a duplicate makes the whole file invalid (never merged or suffixed). A changed `key` declaration changes row identities. |
| 5 | Raw format | `manifest.yaml`: UTF-8 YAML, `manifest_version: 1`, `tenant: <the folder's tenant id>`, `registers: {<name>: {file, schema_version, key, columns, complete}}` (`name` `^[a-z][a-z0-9_]{0,47}$`, not `manifest`; `file` a plain `*.csv` name; `schema_version` an integer ≥ 1; `key` 1–8 of `columns`; `columns` the exact header, unique; `complete` default true). Unknown keys, YAML aliases and duplicate keys are errors; errors never echo values. Register CSV: UTF-8 (BOM allowed), RFC 4180 quoting, header exactly `columns` in order; fully blank lines skipped and counted. Payload = `{column: cell}`, every cell the original string (no trimming, typing or newline changes). Original bytes in the cache. |
| 6 | Acquisition and replay | Logical keys `manifest`, `register/<name>`. Every run reads the manifest, then every declared register, from the run tenant's folder only. Labels on each register read: `tenant`, `register`, `schema_version`, `manifest_sha256`; params: the canonical declaration (so replay parses a file exactly as acquisition did). Replay is the standard cached-source replay with the parser bound to the run tenant; it never reads `REFERENCE_DIR` and needs no variable. |
| 7 | Pagination | None. |
| 8 | Quotas and pacing | Not applicable: no provider request. Limits instead: manifest 256 KiB; 64 registers; 256 columns; 8 key columns; column names ≤ 128 characters; a cell ≤ 131072 characters; files ≤ 16 MiB and ≤ 200 000 data rows by default (`max_file_bytes`, `max_rows` in the tenant file may only tighten; hard caps 64 MiB and 1 000 000). Over a limit: refused or invalid, never truncated. |
| 9 | Schedules | The tenant's normal `schedule.cron`; no extra ticks. A run reads the files at that time. |
| 10 | Resumability | None needed: `resume_window_hours` is 0; an interrupted run is followed by a full re-read. |
| 11 | Incremental state and corrections | Each edit seen by a run is a version (`changed`, `absent`, `reappeared`; A → B → A in order). An unchanged file is a successful check: a snapshot and membership rows, no version. A row is `absent` only when a complete, authoritative register snapshot omits it; a header-only file is one (an intentionally empty register). A missing file (`local_error`), an invalid file, a register declared `complete: false` (`partial`) or one removed from the manifest never marks rows absent. Manifest-only changes (schema version, key, columns, file, `complete`, registers added or removed) are versions of the `manifest` records; rows change only when their cells do. Edits between two runs collapse into one version. |
| 12 | Content and record identity | Blob = SHA-256 of the file's bytes; payload = SHA-256 of canonical JSON; fetch and version ids as for every cached source. |
| 13 | Schema drift | Not tolerated silently: a header that differs from the declared `columns` makes the file invalid. Change the declaration (and bump `schema_version` when meaning changes) in the same edit. |
| 14 | Error handling | Missing, refused (symlink, hard link, non-regular file, unsafe name) or oversized file: `local_error`, no body. Broken file: `invalid`, bytes kept as evidence, issues give counts and line numbers only. Missing or invalid manifest (including one naming another tenant): no register read. Any of these ends the session `stopped`: the run replays the cache, then fails visibly; the last good versions stay current. |
| 15 | Provenance and time | `fetched_at` is the read time, not the edit time; registers should carry their own review dates where they matter. |
| 16 | Caveats | Hand-edited data: its correctness is the tenant's review, not something this source checks beyond structure. |
| 17 | Reconciliation | Expected scopes = `manifest` plus every register of the latest complete manifest; `envelope.rows` = records per snapshot; snapshot hashes = cached blobs. |
| 18 | Tests | `pipelines/tests/test_reference.py` (unit, synthetic states in `scripts/smoke/fixtures/reference/`); `just smoke` copies those states into the smoke stack's own reference volume (read-only for `dagster-code`) and checks history, isolation and offline replay in Postgres. |

## Tenant configuration

```yaml
sources:
  reference: {}            # or: {max_file_bytes: 1048576, max_rows: 5000}
```

Files: `<REFERENCE_DIR>/<tenant id>/manifest.yaml` plus the declared CSVs (see
`reference/README.md` for an example manifest). `REFERENCE_DIR` is set in `.env` and mounted
read-only into `dagster-code` and `pipelines` only. A tenant that doesn't list the source is
never read, and no folder is needed for it.
