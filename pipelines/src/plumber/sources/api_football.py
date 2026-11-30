"""API-Football (v3, api-sports.io): league coverage, teams, fixtures and full fixture details.

What: SOURCE, a cached source (plumber.sources.cached) with acquisition. Per session:
    1. GET /status: remaining daily requests (the body holds account details, so only the
       request counts and subscription state are recorded; it is never cached).
    2. GET /leagues?id=<league> for each league (coverage metadata; refreshed every session).
    3. GET /teams and /fixtures?league=<league>&season=<season> for each league-season
       (every fixture, any status, including upcoming and cancelled ones).
    4. GET /fixtures?ids=<id>-<id>-... in batches of up to 20 ids taken from the latest
       fixture list: full detail with events, lineups, team and player statistics.
    Completed seasons (before current_season) are fetched once completely and then reused
    from the cache; the current season's lists and details are re-fetched each session. A
    list that is empty, one page of several, short of its `results` count or holds items
    from another league-season is kept as a `partial` snapshot, never reused as complete,
    and fetched again next session; detail ids come only from the latest complete list.
    Requests are paced (2/s at most), stop at the daily reserve or the per-session cap, and
    every returned id is checked against the requested ids; missing details are recorded as
    gaps. The /status summary is added to the receipt and session as a note.
    parse() keeps each response item whole (records: league, team, fixture, fixture_detail).
Why: docs/contracts/api-football.md (terms, endpoints, caveats), docs/contracts/
    source-integration.md, ADRs 0016 and 0017.
Component: dlt ingestion, in the plumber-pipelines image. The API key is read only here, at
    acquisition time, from the env var the tenant file names; replay never needs it.
Used by: plumber/sources/registry.py; tenant files under `sources.api_football`.
Uses: plumber.sources (contract, cached, acquire); env var named by api_key_env.
"""

from __future__ import annotations

import json
from typing import Annotated, Any

from pydantic import Field, model_validator

from plumber.sources.acquire import AcquireContext, AcquisitionStopped, Request
from plumber.sources.cached import Parsed, Record, ResponseMeta, cached_source, cover_id
from plumber.sources.contract import (
    Acquisition,
    AcquisitionPolicy,
    SecretEnvName,
    SourceConfig,
    resolve_secret,
)

NAME = "api_football"
PARSER = "api_football.v3/1"
DEFAULT_BASE_URL = "https://v3.football.api-sports.io"
QUOTA_HEADER = "x-ratelimit-requests-remaining"
# Provider error keys that mean "stop this session" (quota, auth, subscription).
STOP_ERRORS = {"requests", "ratelimit", "token", "access", "subscription"}
LIST_ENDPOINTS = {"teams": "team", "fixtures": "fixture"}

Season = Annotated[int, Field(ge=2000, le=2100)]


class ApiFootballConfig(SourceConfig):
    """`sources.api_football` in a tenant file. Seasons are start years (2021 = 2021/22)."""

    api_key_env: SecretEnvName
    leagues: list[Annotated[int, Field(ge=1)]] = Field(min_length=1)
    seasons: list[Season] = Field(min_length=1)
    current_season: Season
    base_url: str = Field(DEFAULT_BASE_URL, pattern=r"^https?://[^\s?#]+[^/\s?#]$")
    requests_per_second: float = Field(2.0, gt=0, le=2.0)
    # Stop when the provider's remaining daily requests reach this.
    daily_reserve: int = Field(500, ge=0)
    max_requests_per_session: int = Field(3000, ge=1, le=7000)
    detail_batch_size: int = Field(20, ge=1, le=20)

    @model_validator(mode="after")
    def _unique(self) -> ApiFootballConfig:
        if len(set(self.leagues)) != len(self.leagues) or len(set(self.seasons)) != len(
            self.seasons
        ):
            raise ValueError("leagues and seasons must not repeat")
        return self


def list_key(endpoint: str, league: int | str, season: int | str) -> str:
    return f"{endpoint}/league={league}/season={season}"


def _scope(labels: dict[str, str]) -> str:
    return f"league={labels['league']}/season={labels['season']}"


def _get(item: Any, *path: str) -> Any:
    for part in path:
        item = item.get(part) if isinstance(item, dict) else None
    return item


def _errors(data: dict[str, Any]) -> tuple[list[str], str | None]:
    errors = data.get("errors")
    if not errors:
        return [], None
    keys = sorted(errors) if isinstance(errors, dict) else ["errors"]
    stop = next((k for k in keys if k.lower() in STOP_ERRORS), None)
    return [f"provider errors: {', '.join(keys)}"], (f"provider error '{stop}'" if stop else None)


def parse(meta: ResponseMeta, body: bytes) -> Parsed:
    try:
        data = json.loads(body)
    except ValueError:
        return Parsed(valid=False, issues=["body is not JSON"])
    if not isinstance(data, dict):
        return Parsed(valid=False, issues=["body is not a JSON object"])
    envelope = {k: v for k, v in data.items() if k != "response"}
    issues, stop = _errors(data)
    if issues:
        return Parsed(valid=False, envelope=envelope, issues=issues, stop=stop)
    items = data.get("response")
    if not isinstance(items, list):
        return Parsed(valid=False, envelope=envelope, issues=["no response list"])
    # A response is complete only if it is the whole answer to its request: every page, as
    # many items as `results` says, nothing missing or out of scope. Otherwise it is kept as
    # evidence (outcome `partial`) but covers nothing and is fetched again next session.
    complete = True
    if data.get("results") != len(items):
        issues.append(f"results {data.get('results')} != {len(items)} items")
        complete = False
    paging = data.get("paging") or {}
    if (paging.get("total") or 1) > (paging.get("current") or 1):
        issues.append(f"page {paging.get('current')} of {paging.get('total')}")
        complete = False

    labels, records, covers = meta.labels, [], []
    if meta.endpoint == "leagues":
        scope = f"league={labels['league']}"
        for i, item in enumerate(items):
            key = _get(item, "league", "id")
            if str(key) != labels["league"]:
                issues.append(f"league id {key} not requested")
                complete = False
            records.append(Record("league", scope, str(key) if key is not None else f"pos:{i}", item))
        if not items:
            issues.append("empty list; not treated as complete")
            complete = False
        covers = [("league", scope)] if complete else []
    elif meta.endpoint in LIST_ENDPOINTS:
        record_type = LIST_ENDPOINTS[meta.endpoint]
        scope = _scope(labels)
        for i, item in enumerate(items):
            key = _get(item, record_type, "id")
            if key is None:
                issues.append(f"item {i} has no {record_type}.id")
                complete = False
            if record_type == "fixture" and (
                str(_get(item, "league", "id")) != labels["league"]
                or str(_get(item, "league", "season")) != labels["season"]
            ):
                issues.append(f"fixture {key} is not in the requested league-season")
                complete = False
            records.append(Record(record_type, scope, str(key) if key is not None else f"pos:{i}", item))
        # An empty list is kept but not taken as complete, so a glitch can't mark every
        # earlier record absent or empty the list of fixtures to fetch details for.
        if not items:
            issues.append("empty list; not treated as complete")
            complete = False
        covers = [(record_type, scope)] if complete else []
    elif meta.endpoint == "fixture_details":
        requested = meta.params["ids"].split("-")
        returned = []
        for i, item in enumerate(items):
            key = _get(item, "fixture", "id")
            key = str(key) if key is not None else f"pos:{i}"
            returned.append(key)
            records.append(Record("fixture_detail", f"fixture={key}", key, item))
        missing = [i for i in requested if i not in returned]
        extra = [i for i in returned if i not in requested]
        if missing:
            issues.append(f"missing ids: {'-'.join(missing)}")
            complete = False
        if extra:
            issues.append(f"ids not requested: {'-'.join(extra)}")
            complete = False
        # Each detail is its own scope: the ones returned are covered even in a short batch.
        covers = [("fixture_detail", f"fixture={k}") for k in returned if k in requested]
    else:
        return Parsed(valid=False, envelope=envelope, issues=[f"unknown endpoint {meta.endpoint}"])
    return Parsed(valid=True, records=records, covers=covers, envelope=envelope, issues=issues,
                  complete=complete)


def parse_status(meta: ResponseMeta, body: bytes) -> Parsed:
    """Account status: keep only request counts and subscription state (no account details)."""
    try:
        data = json.loads(body)
    except ValueError:
        return Parsed(valid=False, issues=["body is not JSON"])
    issues, stop = _errors(data) if isinstance(data, dict) else (["not an object"], None)
    if issues:
        return Parsed(valid=False, issues=issues, stop=stop or "status check failed")
    response = data.get("response") or {}
    summary = {
        "requests_current": _get(response, "requests", "current"),
        "requests_limit_day": _get(response, "requests", "limit_day"),
        "subscription_active": _get(response, "subscription", "active"),
        "subscription_end": _get(response, "subscription", "end"),
        "plan": _get(response, "subscription", "plan"),
    }
    ok = isinstance(summary["requests_current"], int) and isinstance(
        summary["requests_limit_day"], int)
    return Parsed(valid=ok, envelope=summary, issues=[] if ok else ["no request counts"])


def policy(config: ApiFootballConfig) -> AcquisitionPolicy:
    return AcquisitionPolicy(
        min_interval_seconds=1.0 / config.requests_per_second,
        max_requests_per_session=config.max_requests_per_session,
        quota_remaining_header=QUOTA_HEADER,
        quota_reserve=config.daily_reserve,
        retry_statuses=(429, 500, 502, 503, 504),
    )


def _fixture_ids(ctx: AcquireContext, key: str) -> list[str] | None:
    meta, body = ctx.latest_meta(key), ctx.latest_body(key)
    if meta is None or body is None:
        return None
    return [r.record_key for r in parse(meta, body).records]


def acquire(config: ApiFootballConfig, ctx: AcquireContext) -> None:
    auth = {"x-apisports-key": resolve_secret(config.api_key_env)}
    base = config.base_url

    status = ctx.fetch(Request("status", f"{base}/status", "status", secret_headers=auth,
                               store=False, parse=parse_status))
    if not status.ok or status.parsed is None:
        raise AcquisitionStopped(f"status check failed ({status.entry['reason']})")
    summary = status.parsed.envelope
    # Sanitized (plan, subscription active/end, request counts; no account details): kept
    # in the ledger entry's `summary`, the session file and the receipt as dated evidence.
    ctx.note("provider_status", summary)
    if summary.get("subscription_active") is False:
        raise AcquisitionStopped("subscription is not active")
    ctx.observe_quota(summary["requests_limit_day"] - summary["requests_current"])

    def get(endpoint: str, path: str, key: str, params: dict[str, str],
            labels: dict[str, str]) -> None:
        result = ctx.fetch(Request(endpoint, f"{base}{path}", key, params=params, labels=labels,
                                   secret_headers=auth))
        # ok = valid and complete; a partial body (page of several, empty list, ...) is kept
        # but stays a gap, so the key is fetched again next session, completed season or not.
        if result.ok:
            ctx.scope("fetched", key)
        else:
            ctx.scope("missing", key, result.entry["reason"] or result.entry["outcome"])

    for league in config.leagues:
        key = f"leagues/league={league}"
        ctx.scope("expected", key)
        if ctx.fetched_in_session(key):
            ctx.scope("reused", key)
        else:
            get("leagues", "/leagues", key, {"id": str(league)}, {"league": str(league)})

    for league in config.leagues:
        for season in config.seasons:
            completed = season < config.current_season
            labels = {"league": str(league), "season": str(season)}
            for endpoint in ("teams", "fixtures"):
                key = list_key(endpoint, league, season)
                ctx.scope("expected", key)
                if (completed and ctx.has_success(key)) or ctx.fetched_in_session(key):
                    ctx.scope("reused", key)
                else:
                    get(endpoint, f"/{endpoint}", key,
                        {"league": str(league), "season": str(season)}, labels)

    for league in config.leagues:
        for season in config.seasons:
            completed = season < config.current_season
            labels = {"league": str(league), "season": str(season)}
            ids = _fixture_ids(ctx, list_key("fixtures", league, season))
            if ids is None:
                ctx.scope("missing", f"fixture_details/{_scope(labels)}", "no fixture list")
                continue
            ids = sorted(set(ids), key=lambda i: (len(i), i))
            need = []
            for fid in ids:
                ctx.scope("expected", f"fixture={fid}")
                if ctx.covered("fixture_detail", f"fixture={fid}", in_session=not completed):
                    ctx.scope("reused", f"fixture={fid}")
                else:
                    need.append(fid)
            size = config.detail_batch_size
            for start in range(0, len(need), size):
                batch = need[start:start + size]
                key = f"fixture_details/{_scope(labels)}/{batch[0]}-{batch[-1]}"
                result = ctx.fetch(Request("fixture_details", f"{base}/fixtures", key,
                                           params={"ids": "-".join(batch)}, labels=labels,
                                           secret_headers=auth))
                got = {c.split("fixture=", 1)[1] for c in result.entry["covers"]}
                for fid in batch:
                    if fid in got:
                        ctx.scope("fetched", f"fixture={fid}")
                    elif result.entry["outcome"] in ("ok", "partial"):
                        ctx.scope("missing", f"fixture={fid}", "not returned by the provider")
                    else:
                        ctx.scope("missing", f"fixture={fid}",
                                  result.entry["reason"] or result.entry["outcome"])


def expected(config: ApiFootballConfig, latest_keys: Any) -> list[str]:
    covers = [cover_id("league", f"league={lg}") for lg in config.leagues]
    for league in config.leagues:
        for season in config.seasons:
            scope = f"league={league}/season={season}"
            covers += [cover_id("team", scope), cover_id("fixture", scope)]
            ids = latest_keys(list_key("fixtures", league, season)) or []
            covers += [cover_id("fixture_detail", f"fixture={i}") for i in ids]
    return covers


SOURCE = cached_source(
    name=NAME,
    description="API-Football v3: league coverage, teams, fixtures and full fixture details.",
    config_model=ApiFootballConfig,
    acquisition=Acquisition(run=acquire, policy=policy, parse=parse),
    parser=PARSER,
    expected=expected,
)
