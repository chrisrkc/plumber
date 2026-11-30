# Source contract: Football-Data (`football_data`)

Instance of [source-integration.md](source-integration.md). Module:
`pipelines/src/plumber/sources/football_data.py`.

| # | Item | Answer |
|---|---|---|
| 1 | Purpose and scope | Season CSVs with results, match statistics and historical bookmaker odds, for the configured divisions and season start years. Only `mmz4281/<yyYY>/<division>.csv`. No other pages are fetched or scraped. |
| 2 | Terms | <https://www.football-data.co.uk/contact.php> (checked 2026-11-30): free for personal betting/research use; manual or light automated downloads, at most twice a week; not for commercial or AI-training products. Plumber's use is private personal analysis; raw files stay in the private cache and private Bronze, never in the repo. |
| 3 | Authentication | None. |
| 4 | Identity and grain | One record per CSV row, type `match`, scope `<division>/<season start>` (the whole file covers it), key `HomeTeam\|AwayTeam` (older `HT\|AT`). Each pairing plays once per division-season, so a rescheduled date or time is a `changed` version of the same match. Rows without both names are keyed `line:<n>` and reported. Duplicate keys are kept as `key#2` and flagged. A renamed team is a new key (and the old one `absent`). |
| 5 | Raw format | CSV, UTF-8 (BOM removed by decoding) or cp1252 fallback (recorded per snapshot). Payload = JSON object of original header → original string; nothing typed or trimmed. Fully blank rows are skipped (counted); unnamed columns are kept only where a cell has a value (`__col<i>`); duplicate headers become `<name>__<i>` and are reported. |
| 6 | Acquisition and replay | Logical key `csv/<yyYY>/<division>`. Seasons before `current_season` are fetched once completely and reused; the current season is re-fetched each session. A file with a header but no rows is kept (`partial`), implies no absence, and is fetched again next session. |
| 7 | Pagination | None. |
| 8 | Quotas and pacing | ≥ 1 s between requests; ≤ 100 requests per session (every attempt, retries and resumed runs included); refresh guard: ≤ 2 sessions per ISO week (UTC) and ≥ 72 h apart between actual session starts, provider-wide (all tenants, CLI and Dagster). Config can tighten but not loosen these. Honest `User-Agent` (`Plumber/0.1 ...`). |
| 9 | Schedule | Tenant cron `0 18 * * 2,5` (Tue/Fri 18:00 Europe/Dublin, which is UTC in winter and UTC+1 in summer). The first session started Mon 2026-11-30 15:27:08 UTC, so the Tue 1 Dec tick replays only (next due Thu 3 Dec 15:27:08 UTC); Fri 4 Dec 18:00 acquires (second session of that ISO week); then Tue and Fri. Tue → Fri is exactly 72 h between ticks, but sessions are measured by their actual start, so a Friday run that starts up to 10 min before the session is due waits for it (scheduler launch jitter); one that is earlier, or a Tuesday run started more than 10 min late, defers Friday's download to the next allowed tick. Next due = max(last start + 72 h, start of the next ISO week if the current one has 2 sessions); every acquire receipt states it. |
| 10 | Resumability | A crashed session (status `open`/`interrupted`, < 24 h old) is resumed under the same id and may fetch only its planned files, within the same 100-request cap, and only under the config it started with (a changed config is refused before any request); a session that finished with gaps is closed, and its gaps wait for the next allowed session. |
| 11 | Corrections | Current-season files are re-fetched each allowed session; a changed cell is a `changed` version of that match. Completed seasons are not re-fetched automatically (a later correction to a completed file would need a deliberate re-acquisition). |
| 12 | Identity of content | Blob = SHA-256 of the downloaded bytes; payload = SHA-256 of canonical JSON. |
| 13 | Schema drift | Header sets differ between seasons (the 2024/25 and 2025/26 files have more odds columns than 2021/22–2023/24; the 2026/27 file fewer than 2025/26). Every header is kept per snapshot (`envelope.header`); payloads keep whatever columns a file has. |
| 14 | Errors | 403/429/5xx and network errors: up to 3 attempts, honouring `Retry-After` up to 120 s, then a recorded gap (`complete_with_gaps`, reported, not a failure). 404 or a non-CSV body (e.g. HTML): gap, no retry. The session cap ends a session as `stopped`, which fails the CLI command or Dagster run after the cache is replayed. A guard deferral (`blocked`) is normal. No workaround for a block. |
| 15 | Provenance | `fetched_at` is our observation time; the provider publishes no per-file update time, so none is recorded. History starts at our first fetch. |
| 16 | Caveats | Pinnacle: the provider's data notes (<https://football-data.co.uk/data.php>) say that Pinnacle's public odds feed became unreliable (from 2025-07-23, the date recorded in our 2026-11-30 review), leaving both its pre-closing and closing prices systematically stale relative to other bookmakers, and that Football-Data excludes Pinnacle from its market average and maximum columns. The raw Pinnacle columns are kept as published and are not cleaned, flagged or filtered here (a Phase 2 question). Odds columns differ by season (see 13). |
| 17 | Reconciliation | Expected scopes = divisions × seasons; per snapshot `envelope.rows` = records; Bronze snapshot hashes = cached blobs. |
| 18 | Tests | `pipelines/tests/test_football_data.py`, smoke fake provider. |

**Verified 2026-11-30:** 30 of 30 files (E0, SP1, I1, F1, D1 × 2021/22–2026/27) fetched in one
session, all HTTP 200, no gaps; replayed into `football_research_bronze` with every row
accounted for. Evidence: private receipts under `CACHE_DIR/tenants/football_research/football_data/receipts/`.
