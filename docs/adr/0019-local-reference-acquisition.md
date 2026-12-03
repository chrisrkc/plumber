# 0019. Private reference registers: local acquisition, versioning and tenant isolation

- Status: accepted
- Date: 2026-12-01

Tenant-owned reference registers (CSV files described by a manifest) are read from the run
tenant's own folder under a private, read-only `REFERENCE_DIR` by a new acquisition kind,
`local`, and then cached, versioned and replayed exactly like provider data.

## Context

Phase 2 cleaning needs private, tenant-owned reference data (for example name aliases,
reviewed mappings and evidence registers) that people edit by hand. It must have the same
history as provider data (every edit becomes a version with an observation time, with A → B → A,
absence and reappearance visible), be rebuildable offline, and never leave the tenant: not
into the public repo, not into an image, not into another tenant's schema.

dbt seeds don't fit: they are project-wide (one CSV would load for every tenant),
`generate_schema_name` sends non-model nodes to `<tenant>_audit`, and `pipelines/Dockerfile`
copies `transform/` into images, so private CSVs would be baked in. The acquisition contract
of [0016](0016-source-acquisition-cache-and-replay.md) only knew HTTP: `Acquisition.run`
talks to its provider only through `AcquireContext.fetch`, which paces, retries, counts
quota and sessions and applies the refresh guard. A file read is none of those, and must not
become a back door around them.

## Options

1. dbt seeds per tenant: rejected above (project-wide, baked into images, wrong schema).
2. Read the files directly in `build` (replay): no cache copy, so no offline rebuild after a
   file changes or disappears, and no observation history.
3. Pretend the files are a provider (a local HTTP server or `file://` through `fetch`): drags
   HTTP pacing, retries and guards into something that isn't a provider, and a "provider"
   that serves host files is exactly the arbitrary-file-access risk to avoid.
4. **A second acquisition kind, `local`, with its own narrow read method**, writing into the
   same cache, ledger, sessions and lock, replayed by the same machinery.

## Decision

Option 4. The contract change is generic and small; the reference source is an ordinary
registered module.

- **Contract.** `Acquisition.kind` is `provider` (default; every existing source) or `local`.
  - `provider`: unchanged. HTTP only through `AcquireContext.fetch`, with all of
    [0016](0016-source-acquisition-cache-and-replay.md)'s controls. `read_local` raises.
  - `local`: no HTTP client is created; `fetch` raises; `Acquisition.run` executes under the
    offline guard (Python socket connects and DNS lookups fail the session as
    `interrupted`). Files are read only through `AcquireContext.read_local(LocalRead)`, which
    reads one plain file name from `<REFERENCE_DIR>/<run tenant>/`, stores its exact bytes as
    a content-addressed blob and appends a ledger entry (`url` `local:<name>`, never a host
    path) with outcome `ok`, `partial` or `invalid` from the parser, or `local_error` (no
    body) when the file is missing, refused or too large. Sessions, the per-source `flock`,
    receipts (`acquisition_kind`, `local_reads`; `requests` stays 0) and statuses are the
    same. A local read is not a provider request: pacing, retries, quota, the per-session
    request cap and the refresh guard have nothing to count, so a local source's policy sets
    none, and resume is off (`resume_window_hours: 0`; the next run simply reads every file
    again). No provider default, cap, guard, lock rule or schedule changes, and the CLI,
    `ingest.py` and `definitions.py` have no source-specific branch.
- **Isolation and confinement** (`plumber/sources/local.py`). The tenant id is checked
  against the tenant id rule; the file name must be a plain name (`^[A-Za-z0-9][A-Za-z0-9_.-]*$`:
  no separator, no leading dot, so no absolute path, `..`, hidden file or subfolder). The
  tenant folder and the file are opened relative to directory descriptors with `O_NOFOLLOW`
  (a symlinked folder or file is refused); the file must be a regular file with exactly one
  hard link and fit the size limit (larger is refused, never truncated). Messages name the
  validated file name and the reason, never the host path or file contents. Only the run
  tenant's folder is opened; a manifest naming another tenant is refused before any register
  is read; the replay parser is bound to the run tenant, so another tenant's cached read can
  never be accepted.
- **Mount.** `REFERENCE_DIR` (default `./reference`, a README-only folder, git- and
  docker-ignored) is mounted read-only at `/opt/plumber/reference`
  (`PLUMBER_REFERENCE_DIR`) into `dagster-code` and `pipelines` only. It is resolved lazily,
  at the first local read: a stack where no tenant enables the source never needs it, and
  replay never reads it.
- **Source `reference`** (`plumber/sources/reference.py`; contract
  [reference.md](../contracts/reference.md)). `manifest.yaml` (`manifest_version: 1`,
  `tenant`, `registers: {<name>: {file, schema_version, key, columns, complete}}`; unknown
  keys, YAML aliases and duplicate keys are errors) declares named CSV registers with a
  stable row key and a schema version. Records: each declaration is
  `manifest|manifest|<register>`; each row is `<register>|<register>|<row key>` with the
  cells exactly as arrived (strings, untrimmed; typing is a Silver concern). A file that
  breaks its declaration (wrong header, ragged rows, empty or duplicate keys, bad encoding,
  NUL bytes, malformed CSV, over the row limit) is `invalid` as a whole: kept as evidence,
  nothing merged, dropped or marked absent. A missing or invalid manifest, or any failed
  register, ends the session `stopped` (the run replays the cache, then fails visibly);
  earlier versions stay current.
- **Versioning** reuses [0017](0017-bronze-record-versions.md) unchanged:
  - every run reads every file: an unchanged file is a new snapshot and new `records`
    membership rows (a successful check, giving per-record last-checked times) but no version;
  - a row is `absent` only after a **complete, authoritative** register snapshot omits it. A
    header-only file is such a snapshot (an intentionally empty register). A missing file
    (`local_error`), an invalid file, a register declared `complete: false` (replayed as
    `partial`) or a register dropped from the manifest never implies absence;
  - **manifest-only changes** (schema version, key, columns, `complete`, file name, a register
    added or removed) are versions of the declaration records; rows get new versions only
    when their cells change. Every register snapshot carries its `schema_version` and the
    manifest blob's hash as labels, so each row observation is tied to the declaration it
    was read under. A changed key changes row identities (old keys `absent`, new keys `new`).
- **Limits** (documented, enforced, never silent truncation): manifest 256 KiB, 64
  registers, 256 columns, 8 key columns, column names 128 characters, one cell up to Python
  csv's 131072 characters, files 16 MiB and 200 000 rows by default (tenant config may
  tighten to any lower value; hard caps 64 MiB and 1 000 000 rows).

## Consequences

- Reference edits get the same history, replay and cache backup story as provider data;
  `just ingest` rebuilds them with the folder gone and the variable unset.
- Edits between two runs collapse into one observed version; observation time is our read
  time, not the edit time (the register itself should carry review dates where they matter).
- Every run adds a snapshot and membership rows per register even when nothing changed
  (the price of per-record check times); large registers grow `records` accordingly.
- A broken register fails the tenant's run until it is fixed, by design; the last good
  versions stay current meanwhile.
- The `local` kind is generic, but this ADR approves only tenant-folder reads under
  `REFERENCE_DIR`; any other local input root needs its own decision.
