"""Football-Data.co.uk season CSVs (results, match statistics and bookmaker odds).

What: SOURCE, a cached source (plumber.sources.cached) with acquisition:
    - acquire: one GET per configured division and season start year,
      `<base_url>/<yyYY>/<division>.csv` (e.g. 2122/E0.csv for 2021/22). Completed seasons
      (before current_season) are fetched once and then reused from the cache; current and
      later seasons are re-fetched each session. At most two sessions per ISO week and 72
      hours apart (between actual session starts), provider-wide (the provider's
      light-automation request); requests at least 1 s apart. A run that starts up to
      GUARD_WAIT_SECONDS before the session is due waits for it (scheduler jitter on the
      Tue/Fri ticks); a later one is deferred.
    - parse: decodes the CSV (UTF-8, else cp1252), keeps every original header and string
      value; one `match` record per row, keyed by its HomeTeam|AwayTeam in the
      division/season scope, so a rescheduled date is the same match; duplicates are
      flagged, not merged. A file with a header but no rows is kept but not complete (no
      absence inferred, retried next session). No typing, cleaning or cross-provider
      matching here.
Why: docs/contracts/football-data.md (terms, scope, identity, caveats such as the Pinnacle
    odds warning), docs/contracts/source-integration.md, ADRs 0016 and 0017.
Component: dlt ingestion, in the plumber-pipelines image.
Used by: plumber/sources/registry.py (BUILTIN_SOURCE_MODULES); tenant files under
    `sources.football_data`.
Uses: plumber.sources (contract, cached, acquire).
"""

from __future__ import annotations

import csv
import io
from typing import Annotated, Any

from pydantic import Field, StringConstraints, model_validator

from plumber.sources.acquire import AcquireContext, Request
from plumber.sources.cached import Parsed, Record, ResponseMeta, cached_source, cover_id
from plumber.sources.contract import Acquisition, AcquisitionPolicy, SourceConfig

NAME = "football_data"
PARSER = "football_data.csv/1"
DEFAULT_BASE_URL = "https://football-data.co.uk/mmz4281"
RECORD = "match"
# How long a run that starts just before the next allowed session waits for it. Tue 18:00 ->
# Fri 18:00 is exactly 72 h, so seconds of launch delay on Tuesday would otherwise defer every
# Friday. Larger delays defer honestly.
GUARD_WAIT_SECONDS = 600.0

Division = Annotated[str, StringConstraints(pattern=r"^[A-Z][A-Z0-9]{0,3}$")]
Season = Annotated[int, Field(ge=1993, le=2100)]


class FootballDataConfig(SourceConfig):
    """`sources.football_data` in a tenant file. Seasons are start years (2021 = 2021/22)."""

    divisions: list[Division] = Field(min_length=1)
    seasons: list[Season] = Field(min_length=1)
    # Seasons from this one on are refreshed each session; earlier ones are fetched once.
    current_season: Season
    base_url: str = Field(DEFAULT_BASE_URL, pattern=r"^https?://[^\s?#]+[^/\s?#]$")
    # The provider asks for light automation: these can be tightened, never loosened.
    min_request_interval_seconds: float = Field(1.0, ge=1.0)
    max_sessions_per_week: int = Field(2, ge=1, le=2)
    min_hours_between_sessions: float = Field(72.0, ge=72.0)
    max_requests_per_session: int = Field(100, ge=1, le=300)

    @model_validator(mode="after")
    def _unique(self) -> FootballDataConfig:
        if len(set(self.divisions)) != len(self.divisions) or len(set(self.seasons)) != len(
            self.seasons
        ):
            raise ValueError("divisions and seasons must not repeat")
        return self


def season_code(start: int) -> str:
    """2021 -> '2122'."""
    return f"{start % 100:02d}{(start + 1) % 100:02d}"


def logical_key(division: str, season: int) -> str:
    return f"csv/{season_code(season)}/{division}"


def scope_key(division: str, season: int | str) -> str:
    return f"{division}/{season}"


def _decode(body: bytes) -> tuple[str, str]:
    try:
        return body.decode("utf-8-sig"), "utf-8"
    except UnicodeDecodeError:
        return body.decode("cp1252", errors="replace"), "cp1252"


def parse(meta: ResponseMeta, body: bytes) -> Parsed:
    division, season = meta.labels["division"], meta.labels["season"]
    scope = scope_key(division, season)
    text, encoding = _decode(body)
    if not text.strip():
        return Parsed(valid=False, issues=["empty body"])
    if text.lstrip()[:1] == "<":
        return Parsed(valid=False, issues=["body is not CSV (looks like HTML)"])
    rows = list(csv.reader(io.StringIO(text, newline="")))
    header = rows[0]
    if not any(h.strip() for h in header):
        return Parsed(valid=False, issues=["no header row"])
    issues: list[str] = []
    names: list[str] = []
    for i, h in enumerate(header):
        name = h if h.strip() else f"__col{i}"
        if name in names:
            issues.append(f"duplicate header {h!r} at column {i}")
            name = f"{name}__{i}"
        names.append(name)
    home = next((h for h in ("HomeTeam", "HT") if h in names), None)
    away = next((h for h in ("AwayTeam", "AT") if h in names), None)
    if not (home and away):
        issues.append("identity columns HomeTeam/AwayTeam missing; rows keyed by position")
    records: list[Record] = []
    blank = ragged = wrong_div = unkeyed = 0
    for line, row in enumerate(rows[1:], start=2):
        if all(not c.strip() for c in row):
            blank += 1
            continue
        if len(row) != len(names):
            ragged += 1
        payload: dict[str, str] = {}
        for i, value in enumerate(row):
            name = names[i] if i < len(names) else f"__col{i}"
            if name.startswith("__col") and value == "":
                continue  # padding under an unnamed column
            payload[name] = value
        if "Div" in payload and payload["Div"] != division:
            wrong_div += 1
        h, a = payload.get(home or "", ""), payload.get(away or "", "")
        if h and a:
            key = f"{h}|{a}"
        else:
            key, unkeyed = f"line:{line}", unkeyed + 1
        records.append(Record(RECORD, scope, key, payload))
    for count, what in ((ragged, "rows with a different column count than the header"),
                        (wrong_div, f"rows whose Div is not {division}"),
                        (unkeyed, "rows without both team names (keyed by line)")):
        if count:
            issues.append(f"{count} {what}")
    envelope = {"header": header, "encoding": encoding, "rows": len(records),
                "blank_rows": blank}
    if not records:
        # A header-only file may be a provider glitch: kept, but it neither marks every
        # earlier match absent nor counts as a fetched season.
        issues.append("no rows; not treated as complete")
        return Parsed(valid=True, records=[], covers=[], envelope=envelope, issues=issues,
                      complete=False)
    return Parsed(valid=True, records=records, covers=[(RECORD, scope)], envelope=envelope,
                  issues=issues)


def policy(config: FootballDataConfig) -> AcquisitionPolicy:
    return AcquisitionPolicy(
        min_interval_seconds=config.min_request_interval_seconds,
        max_requests_per_session=config.max_requests_per_session,
        max_sessions_per_iso_week=config.max_sessions_per_week,
        min_hours_between_sessions=config.min_hours_between_sessions,
        max_guard_wait_seconds=GUARD_WAIT_SECONDS,
    )


def acquire(config: FootballDataConfig, ctx: AcquireContext) -> None:
    todo: list[tuple[str, int]] = []
    for season in config.seasons:
        for division in config.divisions:
            key = logical_key(division, season)
            ctx.scope("expected", key)
            completed = season < config.current_season
            if (completed and ctx.has_success(key)) or ctx.fetched_in_session(key):
                ctx.scope("reused", key)
            else:
                todo.append((division, season))
    ctx.plan([logical_key(d, s) for d, s in todo])
    for division, season in todo:
        key = logical_key(division, season)
        result = ctx.fetch(Request(
            endpoint="season_csv", url=f"{config.base_url}/{season_code(season)}/{division}.csv",
            logical_key=key, labels={"division": division, "season": str(season)}))
        if result.ok:
            ctx.scope("fetched", key)
        else:
            ctx.scope("missing", key, result.entry["reason"] or result.entry["outcome"])


def expected(config: FootballDataConfig, latest_keys: Any) -> list[str]:
    return [cover_id(RECORD, scope_key(d, s)) for s in config.seasons for d in config.divisions]


SOURCE = cached_source(
    name=NAME,
    description="Football-Data.co.uk season CSVs: results, match statistics, odds.",
    config_model=FootballDataConfig,
    acquisition=Acquisition(run=acquire, policy=policy, parse=parse),
    parser=PARSER,
    expected=expected,
)
