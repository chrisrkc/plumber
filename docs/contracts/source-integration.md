# Source integration contract

A reusable brief for adding a data source to Plumber. Copy the checklist into the source's own
contract (`docs/contracts/<source>.md`), fill in every item, and get it reviewed before code.
Examples: [football-data.md](football-data.md), [api-football.md](api-football.md).
Decisions behind it: ADRs [0014](../adr/0014-source-contract.md),
[0016](../adr/0016-source-acquisition-cache-and-replay.md),
[0017](../adr/0017-bronze-record-versions.md), [0018](../adr/0018-tenant-schedules-and-source-assets.md),
[0019](../adr/0019-local-reference-acquisition.md) (local sources).

## Prompt

> Integrate `<provider>` as Plumber source `<name>` into `<tenant>_bronze`. Follow
> `docs/contracts/source-integration.md` and fill in `docs/contracts/<name>.md` first. Write a
> source module (`pipelines/src/plumber/sources/<name>.py`) with a typed config, an
> `Acquisition` (run, policy, parse) and `cached_source(...)`; register it in
> `BUILTIN_SOURCE_MODULES`; declare its Bronze tables in `transform/models/bronze/<name>/`.
> No source-specific code in the CLI, `ingest.py` or `definitions.py`. Tests use synthetic
> responses only. No Silver/Gold models, no cleaning, no cross-source matching.

## Checklist

Every item needs an answer in the source contract; "not applicable" needs a reason.

1. **Purpose and scope.** What questions it serves; the exact endpoints/files and why each is
   needed; what is out of scope (endpoints, history, fields) and why.
2. **Terms.** Link to the provider's terms; permitted use (personal, research, commercial,
   AI training, redistribution); attribution; rate expectations. Raw data stays private.
3. **Authentication.** Secrets only as `SecretEnvName` fields naming an env var; resolved inside
   `Acquisition.run` only. Never in tenant files, ledger, receipts, logs, Bronze or tests.
   Replay must work with the variable unset.
4. **Identity and grain.** Record types; for each: `record_key`, `scope_key`, which response
   covers which scope completely; how a rescheduled or renamed entity keeps or changes
   identity; how duplicates in one response are detected (flagged, never merged).
5. **Raw format.** Content type, encoding, envelope, nesting; what is kept verbatim (always
   the original bytes in the cache; payloads whole, strings as strings).
6. **Acquisition and replay.** Logical keys; what a session fetches; what is reused from the
   cache (completed periods) and what is refreshed; replay never contacts the provider.
7. **Pagination and batching.** Page/total fields and how they are verified; batch sizes and
   how each returned id is matched to the requested ids. A response that isn't the whole
   answer (a page of several, an empty list, fewer items than announced, ids missing) is
   returned by the parser with `complete=False`: cached as `partial` evidence, never
   implying absence, never reused as complete, fetched again next session.
8. **Quotas and pacing.** Published limits; `min_interval_seconds`; per-session cap (every
   attempt of the session, resumed runs included); daily reserve from response headers
   (headers win over estimates); refresh guard (sessions per ISO week, minimum hours apart,
   between actual session starts; optional short `max_guard_wait_seconds` for scheduler
   jitter) if the provider asks for one. No extra accounts, no paid upgrades, no proxies,
   no disguised user agents.
9. **Schedules.** Which tenant `schedule.cron` the source expects; what a run does when the
   guard says no (replay only, `blocked`, not a failure); whether the cron's spacing equals
   the guard's minimum (then the guard wait must cover launch jitter). No accidental daily
   provider calls, no extra ticks or bypass flags.
10. **Resumability.** What a crash leaves (open session, ledger, blobs) and what the resumed
    session may do (its own plan only, within the same request cap). A session is bound to
    its config fingerprint: a resume under a changed config is refused before any request.
11. **Incremental state and corrections.** How corrections are observed (re-fetching which
    scopes, how often); versions are derived, never overwritten; A → B → A, absence and
    reappearance must be visible.
12. **Content and record identity.** Blob SHA-256 of the original bytes; payload SHA-256 of
    canonical JSON; stable fetch and version ids.
13. **Schema drift.** New, missing or renamed fields and columns are preserved and recorded
    as snapshot issues, not dropped or "fixed".
14. **Error handling.** Which HTTP statuses are retried (bounded, `Retry-After`), which are
    gaps (e.g. 404, or any 3xx: redirects are never followed; the session ends
    `complete_with_gaps`, reported, not a failure), which
    provider errors stop the session (`stopped`: the run replays the cache, then fails
    visibly); every failure stays in the ledger and Bronze `fetches`.
15. **Provenance and time.** Fetch time (UTC) is our observation time; provider publication
    or correction times are unknown unless the provider states them. Never fabricate them.
16. **Caveats.** Known data-quality warnings from the provider, preserved, documented, not
    filtered.
17. **Reconciliation.** Expected scopes (`expected` callback) vs covered scopes; rows per
    snapshot vs records; listed ids vs detail ids; blobs on disk vs Bronze snapshots.
18. **Tests.** Synthetic responses through `httpx.MockTransport` (unit) and the smoke fake
    provider (`scripts/smoke/fixtures/providers/`): parse and drift, identity, retries and
    gaps, quota stop, guard, resume, replay versions (including a correction), no secret
    stored, replay offline. No real provider data in the repo.

## Local sources (acquisition kind `local`)

A source whose input is the tenant's own private files, not a provider
([ADR 0019](../adr/0019-local-reference-acquisition.md); example:
[reference.md](reference.md)), sets `Acquisition(kind="local")`. Differences from the
checklist above:

- It reads only through `ctx.read_local(LocalRead(...))`: one plain file name in
  `<REFERENCE_DIR>/<run tenant>/` (no paths, no symlinks or hard links, size-limited, never
  truncated). `ctx.fetch` raises for it, no HTTP client exists, and the run executes under
  the offline guard. Conversely a provider source can't call `read_local`.
- Items 3, 7, 8 and 10 become "not applicable" with that reason (no secret, no pages, no
  provider quota, no resume); state the file size and row limits instead. Item 2 is the
  tenant's ownership; the data stays private.
- The tenant id must be checked wherever the files name one, and the replay parser bound to
  the run tenant (`SourceContext.tenant_id`).
- A missing or refused file is a `local_error` ledger entry; decide (and document) when a
  failed read makes the session `stopped`. Only a complete, authoritative snapshot may imply
  absence.

## Platform guarantees a source gets for free

| Concern | Where |
|---|---|
| Content-addressed blobs, fsynced ledger (torn-line safe), receipts, provider lock (`flock`, fail closed) | `plumber/sources/cache.py` |
| Pacing, retries, quota reserve, session cap, refresh guard, resume, partial outcomes, failure statuses, receipt notes | `plumber/sources/acquire.py` |
| Bronze `fetches`, `snapshots`, `payloads` (JSONB), `records`, `versions` | `plumber/sources/cached.py` |
| Offline replay guard (and offline local acquisition) | `plumber/sources/network.py` |
| Tenant-confined, read-only local file access (`read_local`, kind `local`) | `plumber/sources/local.py`, `acquire.py` |
| `just acquire|ingest|refresh`, Dagster refresh, `plumber/mode=replay` | `plumber/cli.py`, `ingest.py`, `definitions.py` |

## Done when

- `just test` and `just smoke` pass; the source's own tests cover the checklist items above.
- The first acquisition's receipt shows every expected scope fetched or each gap explained.
- `just ingest <tenant>` twice gives identical Bronze row sets and version ids, with zero
  provider requests and the secret unset.
