# Source contract: API-Football (`api_football`)

Instance of [source-integration.md](source-integration.md). Module:
`pipelines/src/plumber/sources/api_football.py`.

| # | Item | Answer |
|---|---|---|
| 1 | Purpose and scope | Match- and player-level analysis for the configured leagues and seasons: `/leagues?id` (coverage metadata), `/teams?league&season`, `/fixtures?league&season` (every fixture, any status, including upcoming and cancelled) and `/fixtures?ids=` (full detail: events, lineups, team statistics, per-player statistics). Out of scope: season `/players` pagination (per-match player stats are in the details), odds (short history; historical odds come from Football-Data), predictions, transfers, careers, injuries. |
| 2 | Terms | <https://www.api-football.com/terms> (checked 2026-11-30): no resale or redistribution of raw data. Data stays in the private cache and private Bronze; nothing is copied into the repo or tests. |
| 3 | Authentication | Header `x-apisports-key` from the env var named by `api_key_env` (`API_FOOTBALL_KEY`), read only during acquisition; passed to `dagster-code` and `pipelines` only. `/status` bodies (account details) are never cached. A sanitized summary (plan, subscription active and end, requests current and daily limit; no account name or email) is kept as dated evidence in the status attempt's ledger `summary` (Bronze `api_football_fetches.summary`), in the session file and in the acquire receipt (`notes.provider_status`). |
| 4 | Identity and grain | Records keep each `response[]` item whole. `league`: key `league.id`, scope `league=<id>`. `team`: key `team.id`, scope `league=<id>/season=<y>`. `fixture` (list entry): key `fixture.id`, same scope. `fixture_detail`: key `fixture.id`, scope `fixture=<id>`. Provider ids are not matched to Football-Data rows here (Phase 2). |
| 5 | Raw format | JSON envelope (`get`, `parameters`, `errors`, `results`, `paging`, `response`); envelope kept per snapshot, items kept whole as JSONB including nulls, unknown fields and substitutes. Units are not interpreted (e.g. `passes.accuracy`). |
| 6 | Acquisition and replay | Per session: `/status` (remaining quota), then leagues (every session), then teams and fixture lists per league-season (completed seasons until fetched once completely, current each session), then details for every id in the latest complete list (completed: until covered once; current: every session). |
| 7 | Pagination and batching | These endpoints aren't paginated for one league-season (`paging.total` 1), so no page loop is implemented. A response is complete only if `paging.current ≥ paging.total`, `results` equals the item count, the list isn't empty and every item has an id in the requested league-season; otherwise it is kept as a `partial` snapshot (evidence, no coverage, no absence), recorded as a gap and fetched again next session, even for a completed season, and the previous complete list stays the source of detail ids. Details in batches of ≤ 20 ids; returned ids are matched to requested ids; a missing id is a gap (retried next session), an unrequested id is reported. |
| 8 | Quotas and pacing | Pro plan: 7,500 requests/day, 300/minute (verified 2026-11-30 via `/status` and headers). Pacing ≤ 2 requests/s; stop when `x-ratelimit-requests-remaining` ≤ 500 (`daily_reserve`); ≤ 3,000 requests per session. Provider errors `requests`, `rateLimit`, `token`, `access`, `subscription` stop the session. No automatic purchase or extra accounts. |
| 9 | Schedule | Same tenant cron (Tue/Fri 18:00 Europe/Dublin); a current-season refresh of five leagues costs about 110 requests. No refresh guard beyond the quota. |
| 10 | Resumability | A crashed session (< 24 h) is resumed: scopes already fetched in it are skipped, and the 3,000-request cap counts the whole session, resumed runs included. The workflow is dynamic (detail ids come from the lists), so it declares no key plan; instead the session is bound to its config fingerprint (ADR 0016): added leagues or seasons, another base URL or changed limits make the resume `stopped` before any request (not even `/status`), leaving the session as it was. Fixture ids discovered inside the original league-seasons are fetched as usual. Completed-season scopes are never re-fetched once cached completely. |
| 11 | Corrections | Current-season lists and every current-season detail are re-fetched each session; changes become `changed` versions; fixtures dropped from a complete list become `absent`. Completed-season details are not re-fetched automatically. |
| 12 | Identity of content | Blob = SHA-256 of the response bytes; payload = SHA-256 of canonical JSON. |
| 13 | Schema drift | New or missing fields are kept as returned; `results` ≠ item count, unexpected league/season, missing ids and paging are recorded as snapshot issues. |
| 14 | Errors | 429/5xx and network errors: up to 3 attempts honouring `Retry-After`, then a gap. Redirects are not followed (the key is never sent to another origin): a 3xx is a one-attempt gap, and on `/status` it stops the session. Gaps (a missing detail, a partial list) end the session `complete_with_gaps`: listed in the receipt, retried next session, not a failure. Body `errors` (HTTP 200) make the snapshot invalid; stop keys, the quota reserve and the session cap end the session `stopped`, which fails the CLI command (exit 1) or Dagster run after the cache has been replayed. |
| 15 | Provenance | `fetched_at` is our observation time. Provider correction times are unknown; a detail's history starts when we first fetch it and can't show what a past match's statistics looked like earlier. |
| 16 | Caveats | Upcoming fixtures have empty `events`/`statistics`/`players` (kept). Lists include provider-listed play-off/tie-break fixtures beyond the regular-season count (kept). |
| 17 | Reconciliation | Expected scopes = leagues + teams and lists per league-season + one detail per listed fixture id; replay receipts report expected, loaded and missing. |
| 18 | Tests | `pipelines/tests/test_api_football.py`, smoke fake provider. |

**Entitlement after the paid month.** Current paid (Pro) access runs through 2026-12-30 (the
subscription end reported by `/status`). If it expires, isn't renewed or is downgraded, what
the provider returns is not guaranteed, and an inactive status is not assumed: `/status` may
report `active: false` (stops), a `token`/`access`/`subscription`/`requests` error (stops), or
a still-active free plan (100 requests a day), whose remaining quota is below the default 500
`daily_reserve`, so acquisition stops at the reserve. Each of these ends acquisition `stopped`
right after `/status`, before any data request; the run still replays the cache (Bronze keeps
everything acquired) and then fails visibly, every scheduled run, until the user renews or
disables the source. A lowered `daily_reserve` or a plan whose daily limit leaves more than the
reserve would let acquisition continue within the 3,000 cap; a scope the plan can't access then
comes back with body errors and is recorded as an invalid response (a gap) unless its error key
is a stop key. Renewal is a decision for the user, never automatic.

**Verified 2026-11-30:** all 30 league-seasons (Premier League 39, La Liga 140, Serie A 135,
Ligue 1 61, Bundesliga 78 × 2021–2026) accessible; one session of 608 requests (1 status,
5 leagues, 30 team lists, 30 fixture lists, 542 detail batches), all HTTP 200, no gaps:
every listed fixture has a detail record. Evidence: private receipts under
`CACHE_DIR/tenants/football_research/api_football/receipts/`. That session predates the
receipt `notes` and `session_requests` fields; its status summary is in the ledger entry of
its `/status` attempt, and its files are left as written (no field is back-filled).
