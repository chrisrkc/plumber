# 0017. Bronze keeps observed record versions, derived from cached snapshots

- Status: accepted
- Date: 2026-11-30

Cached sources load five Bronze tables per source (`fetches`, `snapshots`, `payloads`,
`records`, `versions`) that keep every observed state of every record, rebuilt
deterministically from the cache.

## Context

Corrections must add versions, not overwrite; unchanged downloads and repeated replays must
not duplicate data; a value that changes A → B → A must show the return to A in order, and a
record that disappears from a later complete list must be visible. Deduplicating on
`(source_id, payload_hash)` alone would lose that chronology.

## Options

1. One row per record and fetch: complete, but every unchanged refresh copies every payload.
2. Latest state only (merge on the record key): loses corrections.
3. **Content-addressed payloads, snapshot membership and a derived version log.**

## Decision

Option 3, generic in `plumber/sources/cached.py`; source modules only parse.

- A parser returns records `(record_type, scope_key, record_key, payload)` and the scopes the
  body covers completely (`record_type|scope_key`, e.g. `match|E0/2021`,
  `fixture_detail|fixture=123`). A record's identity is that triple everywhere: in
  `_records` (with `snapshot_id`), in `_versions` and in version ids, so the same local key
  in two scopes is two records, never merged. Absence is inferred only inside a covered
  scope.
- A valid body that is not complete (`partial`, [0016](0016-source-acquisition-cache-and-replay.md))
  is a snapshot like any other: its records are members and can be `new`, `changed` or
  `reappeared`, but it implies no absence. The set of records known present in a scope is
  replaced by each complete snapshot and extended by partial ones, so a record first seen in
  a partial view becomes `absent` when a later complete snapshot of its scope omits it.
- `<source>_fetches`: every ledger attempt (failures and retries included). `_snapshots`:
  every cached body (`snapshot_id` = its `fetch_id`), with hash, envelope, validity, issues
  and coverage. `_payloads`: distinct payloads keyed by SHA-256 of canonical JSON, JSONB.
  `_records`: which record and payload each valid snapshot held, key `(snapshot_id,
  record_type, scope_key, record_key)`. `_versions`: a row whenever a record's observed
  state changes, in fetch order: `new`, `changed`, `absent`, `reappeared`; `valid_to` and
  `is_current` close the previous version.
- Ids are stable: fetch ids come from the ledger; version ids hash
  `(source, record_type, scope_key, record_key, sequence)`. dlt merges on the declared keys,
  so a replay changes nothing unless the cache did; already loaded payloads aren't re-sent.
- Duplicate identities in one snapshot are kept, suffixed `#2`, `#3` and flagged
  `key_collision`, never merged. Payloads are kept whole: no typing, cleaning or matching.
  Nested columns are dlt `json` (Postgres `jsonb`) with `max_table_nesting=0`.

## Consequences

- Latest state per record, every correction and reversion, and records absent from later
  snapshots are all queries over `versions`; membership over time is in `records`.
- Replay re-derives everything from the cache each time (seconds to minutes per source);
  a parser change re-interprets history, recorded by the `parser` column.
- Observed time is our fetch time; it says nothing about when a provider changed the data.
