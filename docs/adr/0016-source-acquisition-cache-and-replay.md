# 0016. Source acquisition into a private cache, separate from replay into Bronze

- Status: accepted
- Date: 2026-11-30

A source may declare an acquisition step that downloads provider responses into a private,
content-addressed cache; loading Bronze is always a replay of that cache, which makes no
provider request and needs no provider secret.

## Context

Phase 1 adds real providers with limits: Football-Data asks for light automation (at most
twice a week) and API-Football has a daily quota. A Postgres rebuild must not spend either,
original downloads must be kept, and scheduled and manual runs must share one code path.
The [0014](0014-source-contract.md) contract had only `build`, which would fetch on every load.

## Options

1. Fetch inside `build` and rely on dlt state for incrementality: every rebuild refetches.
2. **Separate acquisition (provider → cache) from replay (cache → Bronze)**, with the cache
   outside Postgres and outside the repo.
3. Keep raw bodies only in Postgres: a warehouse rebuild loses them.

## Decision

Option 2.

- **Contract:** `SourceSpec.acquisition` (optional) = `Acquisition(run, policy, parse)`.
  `run(config, ctx)` plans requests and fetches only through `ctx.fetch`; `policy(config)`
  gives pacing, retries, quota reserve, per-session cap and the refresh guard; `parse`
  validates a body and splits it into records, at fetch time and at replay. Sources without
  it (the synthetic fixture) are unchanged. `cached_source()` builds such a spec with the
  standard Bronze tables ([0017](0017-bronze-record-versions.md)).
- **Cache** (`PLUMBER_CACHE_DIR`, host `CACHE_DIR`, mounted read-write into `dagster-code`
  and `pipelines` only): `tenants/<tenant>/<source>/blobs/sha256/..` (immutable original
  bytes), `ledger/<session>.jsonl` (one line per attempt: UTC time, endpoint, safe params,
  logical key, labels, HTTP status, outcome, SHA-256, size, quota headers, coverage, issues,
  and for an uncached call such as an account status only a sanitized `summary`),
  `receipts/` (acquire and replay receipts, `<time>-<random>-<kind>.json`);
  `providers/<source>/sessions/` and `acquire.lock`. Atomic writes, fsynced appends, no
  deletes. An append after a torn last line (a crash mid-write) starts on a new line, so
  the fragment stays as it was, is reported as unreadable, and the next observation is
  intact. Secret headers are sent, never recorded.
- **Session ids** are `<UTC second>-<tenant>-<12 random hex>`: two sessions started in the
  same second never share a session file, ledger file or fetch id.
- **Acquisition:** honest `User-Agent`; minimum interval between requests; bounded retries
  of 403/429/5xx and network errors honouring `Retry-After` (a wait above the limit is not
  attempted), then a recorded gap; stop at the per-session cap or when the provider's
  remaining-requests header reaches the reserve (headers win over any estimate); a parser
  may stop the session (provider quota or auth error). The cap counts every attempt of the
  session, retries and resumed runs included: a counter saved before each request and the
  ledger, whichever is higher. Receipts give both `requests` (this run) and
  `session_requests` (the session so far). Redirects are never followed: a 3xx is recorded
  as an `http_error` gap after one attempt, because a followed hop would be an unpaced,
  uncounted, unlogged request and httpx would forward custom credential headers (e.g.
  `x-apisports-key`) to whichever origin `Location` names. Redirect support, if a provider
  ever needs it, must fetch each hop through `ctx.fetch` and never send credentials to
  another origin.
- **Outcomes:** each body is `ok` (valid and complete), `partial` (valid but not the whole
  answer: a page of several, an empty list, fewer items than announced, ids missing or out
  of scope) or `invalid`. A partial body is cached and replayed as evidence but is never
  reused as complete: its logical key is fetched again next session, completed period or
  not, and it never serves as the reference list for expected scopes.
- **Lock:** one acquisition per provider at a time, by an exclusive non-blocking `flock` on
  `providers/<source>/acquire.lock`, held through an open file. The kernel releases it when
  the holder exits or is killed, so there is no stale-lock takeover, no heartbeat, and the
  file is never deleted or overwritten by another process. If `flock` fails, or a second open
  of the file can also take it (locking silently ineffective), acquisition is refused (fail
  closed). Verified 2026-11-30 across two containers on a Docker Desktop bind mount of a
  Windows folder, including SIGKILL of the holder process with its container still running.
- **Refresh guard:** `max_sessions_per_iso_week` and `min_hours_between_sessions`, counted
  provider-wide over session files by their actual start time (`started_at`, the first
  request). The scheduled tick (`plumber/slot` run tag) is recorded as `slot_at` but never
  shortens the gap, so a delayed or hand-set tag can't bypass it. If the next allowed start
  is at most `max_guard_wait_seconds` away the run waits for it (absorbing scheduler launch
  jitter between equally spaced ticks; Football-Data: 10 min), otherwise it is `blocked`
  and only replays. An `open` or `interrupted` session younger than 24 h is resumed with the
  same id and plan (it can't fetch keys outside its plan) and isn't counted again. Ad hoc
  runs are guarded the same way.
- **Resume scope:** a session stores `config_fingerprint`, the SHA-256 of the source name and
  its validated config (canonical JSON; config holds secret env var names, never values).
  A resume under a different fingerprint (an added league or season, another base URL, a
  changed cap, ...) is refused before any request, `stopped`, and leaves the session file
  untouched, so the original config can still resume it inside the window; no new session
  is started or counted. Work a dynamic source discovers inside the original scope (fixture
  ids from its own lists) remains allowed; a declared plan still limits keys further. An
  unfinished session without a fingerprint (written before it existed) can't be verified
  and is not resumed (`stopped`, fail closed) until its resume window ends. Finished
  sessions without one are unaffected: replay never reads sessions.
- **Statuses:** `complete`; `complete_with_gaps` (finished, with every gap listed in the
  receipt; a documented partial outcome, not a failure); `blocked` (the guard deferred;
  normal); `stopped` (a limit or provider error ended it: per-session cap, quota reserve,
  inactive subscription, token error) and `interrupted` (an unexpected error). The last two
  are failures: CLI and Dagster replay the cache first, then exit 1 / fail the run.
- **Replay:** `plumber ingest` and the replay half of every run execute under an offline
  guard (an audit hook refuses Python socket connects and DNS lookups), read blobs with
  SHA-256 verification and report torn ledger lines, mismatches and parser disagreements
  in a receipt; any such error fails the run after loading what is valid.
- **Commands:** `plumber acquire|ingest|refresh` (`just acquire|ingest|refresh`); Dagster
  ingest assets call the same `refresh_source` (acquire, then replay); a run tagged
  `plumber/mode=replay` skips acquisition.

## Consequences

- A warehouse rebuild is `just ingest <tenant>`: zero provider requests, no secret needed.
- The cache is the durable record of what providers returned and when; it must be backed up
  with the tenant config. Deleting it loses history Postgres can't rebuild.
- History starts when we first observe it; provider publication times stay unknown.
- The cache filesystem needs working `flock` (true for Docker Desktop bind mounts and
  Linux volumes, all containers sharing one Linux kernel); where it doesn't, acquisition
  refuses to run rather than run unlocked. A killed run frees the lock at once.
- With guard waits, a Football-Data run may sit up to 10 minutes before its first request.
  A scheduled run delayed by more than that is deferred to the next allowed tick.
