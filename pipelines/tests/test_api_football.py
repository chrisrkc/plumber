"""The API-Football source against a synthetic, in-process fake API (no network, no real key).

What: a full acquisition covers status (quota from its counts; body never cached), leagues,
    teams, fixture lists and fixture details in batches of at most 20, each returned id
    checked against the requested ids; a missing detail is a recorded gap and is retried
    next session; completed seasons are reused and the current one refreshed; a provider
    quota error stops the session; an interrupted session resumes only under its original
    config (an added league, season, base URL or cap sends nothing and leaves the session as
    it was; the same config resumes it and reuses its work); the key is sent but never
    stored and never follows a redirect to another origin; replay produces JSONB
    payload versions, including a correction; replay needs no key.
Why: docs/contracts/api-football.md, ADRs 0016 and 0017.
Component: unit tests in the pipelines-test container.
Used by: `just test`.
Uses: plumber.sources.api_football; conftest helpers.
"""

import json
from datetime import UTC, datetime

import httpx
import pytest
from conftest import FakeTime, tenant_with

from plumber.ingest import ingest_source
from plumber.sources import SourceRegistry
from plumber.sources.acquire import acquire_source
from plumber.sources.api_football import SOURCE, ResponseMeta, parse
from plumber.sources.cache import SourceCache

KEY = "synthetic-test-key-never-stored"
CONFIG = {"api_key_env": "TEST_API_FOOTBALL_KEY", "leagues": [7], "seasons": [2024, 2026],
          "current_season": 2026, "base_url": "https://api.invalid", "daily_reserve": 10}
FIXTURES = 25  # per league-season: two batches of 20 and 5


class FakeApi:
    """list_faults: season -> queue of "empty" / "paged" faults for its next fixture lists.
    status: overrides of the /status response (e.g. a downgraded plan)."""

    def __init__(self, missing=(), corrected=(), quota_error_after=None, list_faults=None,
                 status=None):
        self.missing, self.corrected = set(missing), set(corrected)
        self.quota_error_after = quota_error_after
        self.list_faults = {k: list(v) for k, v in (list_faults or {}).items()}
        self.status = status or {}
        self.requests: list[httpx.Request] = []
        self.detail_calls: dict[int, int] = {}

    def fixture(self, league, season, n, detail=False):
        fid = league * 1000000 + season * 100 + n
        item = {"fixture": {"id": fid, "status": {"short": "FT"}},
                "league": {"id": league, "season": season}, "goals": {"home": 1, "away": 0}}
        if detail:
            if fid in self.corrected and self.detail_calls[fid] > 1:
                item["goals"] = {"home": 2, "away": 0}
            item.update(events=[], lineups=[], statistics=[],
                        players=[{"players": [{"statistics": [{"passes": {"accuracy": None}}]}]}])
        return item

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        q = dict(request.url.params)
        path = request.url.path.strip("/")
        headers = {"x-ratelimit-requests-remaining": str(5000 - len(self.requests))}
        if request.headers.get("x-apisports-key") != KEY:
            body = {"errors": {"token": "Missing application key"}, "response": []}
        elif self.quota_error_after and len(self.requests) > self.quota_error_after:
            body = {"errors": {"requests": "You have reached the request limit for the day"},
                    "response": []}
        elif path == "status":
            body = {"errors": [], "response": {
                "account": {"email": "someone@example.invalid"},
                "requests": {"current": 10, "limit_day": self.status.get("limit_day", 7500)},
                "subscription": {"active": True, "plan": self.status.get("plan", "Pro"),
                                 "end": "2026-12-30T00:00:00+00:00"}}}
        elif path == "leagues":
            body = {"response": [{"league": {"id": int(q["id"])}, "seasons": []}]}
        elif path == "teams":
            body = {"response": [{"team": {"id": i}} for i in (1, 2)]}
        elif path == "fixtures" and "ids" in q:
            items = []
            for raw in q["ids"].split("-"):
                fid = int(raw)
                self.detail_calls[fid] = self.detail_calls.get(fid, 0) + 1
                if fid not in self.missing:
                    items.append(self._detail(fid))
            body = {"response": items}
        elif path == "fixtures":
            items = [self.fixture(int(q["league"]), int(q["season"]), n)
                     for n in range(1, FIXTURES + 1)]
            faults = self.list_faults.get(int(q["season"])) or []
            fault = faults.pop(0) if faults else None
            if fault == "empty":
                body = {"response": []}
            elif fault == "paged":  # page 1 of 2: the first 10 fixtures only
                body = {"response": items[:10], "paging": {"current": 1, "total": 2}}
            else:
                body = {"response": items}
        else:
            return httpx.Response(404)
        body = {"get": path, "parameters": q, "errors": [], "paging": {"current": 1, "total": 1},
                **body}
        body["results"] = len(body["response"]) if isinstance(body["response"], list) else 1
        return httpx.Response(200, content=json.dumps(body).encode(), headers=headers)

    def _detail(self, fid):
        league, rest = divmod(fid, 1000000)
        season, n = divmod(rest, 100)
        return self.fixture(league, season, n, detail=True)


def fid(season, n, league=7):
    return league * 1000000 + season * 100 + n


@pytest.fixture
def key(monkeypatch):
    monkeypatch.setenv("TEST_API_FOOTBALL_KEY", KEY)


def acquire(cache_dir, api, when=datetime(2026, 11, 30, 10, tzinfo=UTC), config=None,
            handler=None):
    t = tenant_with(SourceRegistry([SOURCE]), {"api_football": config or CONFIG})
    cache = SourceCache(cache_dir, t.id, "api_football")
    receipt = acquire_source(SOURCE, t.sources["api_football"], t.id, cache,
                             transport=httpx.MockTransport(handler or api.handler),
                             **FakeTime(when).kwargs())
    return receipt, t


def paths(api):
    return [(r.url.path, dict(r.url.params)) for r in api.requests]


def test_full_acquisition_batches_and_gaps(cache_dir, key):
    api = FakeApi(missing={fid(2024, 3)})
    receipt, _ = acquire(cache_dir, api)
    calls = paths(api)
    assert calls[0][0] == "/status"
    details = [p["ids"].split("-") for path, p in calls if "ids" in p]
    assert [len(b) for b in details] == [20, 5, 20, 5]
    assert receipt["requests"] == 1 + 1 + 4 + 4  # status, league, 2x teams/fixtures, 4 batches
    assert receipt["quota_remaining"] == 5000 - 10
    assert receipt["status"] == "complete_with_gaps"
    assert receipt["missing"] == [{"key": f"fixture={fid(2024, 3)}",
                                   "reason": "not returned by the provider"}]
    for path in cache_dir.rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            assert KEY.encode() not in data and b"someone@example.invalid" not in data


def test_next_session_reuses_completed_season_and_retries_gaps(cache_dir, key):
    api = FakeApi(missing={fid(2024, 3)})
    acquire(cache_dir, api)
    api.requests.clear()
    receipt, _ = acquire(cache_dir, api, datetime(2026, 12, 1, 18, tzinfo=UTC))
    calls = paths(api)
    lists = [(p, q.get("season")) for p, q in calls if "ids" not in q and p != "/status"]
    assert lists == [("/leagues", None), ("/teams", "2026"), ("/fixtures", "2026")]
    details = [q["ids"] for p, q in calls if "ids" in q]
    # The current season is refreshed in full; the completed one only retries its gap.
    assert details[0] == str(fid(2024, 3)) and len(details) == 3
    assert receipt["scopes"]["reused"] >= FIXTURES - 1


def test_provider_quota_error_stops_the_session(cache_dir, key):
    api = FakeApi(quota_error_after=3)
    receipt, _ = acquire(cache_dir, api)
    assert receipt["status"] == "stopped" and "requests" in receipt["reason"]
    assert receipt["requests"] == 4


def test_resume_is_bound_to_the_original_config(cache_dir, key):
    api = FakeApi()

    def crash_on_sixth(request):  # status, league, teams+fixtures 2024, teams 2026; crash
        if len(api.requests) >= 5:
            api.requests.append(request)
            raise RuntimeError("killed mid-session")
        return api.handler(request)

    with pytest.raises(RuntimeError):
        acquire(cache_dir, api, handler=crash_on_sixth)
    cache = SourceCache(cache_dir, "test_tenant", "api_football")
    [before] = cache.sessions()
    assert before["status"] == "interrupted" and before["plan"] is None
    done = {e["logical_key"] for e in cache.read_ledger()[0] if e["outcome"] == "ok"}
    sent = len(api.requests)

    later = datetime(2026, 11, 30, 11, tzinfo=UTC)
    for change in ({"leagues": [7, 8]}, {"seasons": [2023, 2024, 2026]},
                   {"base_url": "https://other.invalid"}, {"max_requests_per_session": 6000}):
        receipt, _ = acquire(cache_dir, api, later, config={**CONFIG, **change})
        assert receipt["status"] == "stopped" and "config changed" in receipt["reason"]
        assert receipt["requests"] == 0
    assert len(api.requests) == sent  # not even /status
    assert cache.sessions() == [before]

    receipt, _ = acquire(cache_dir, api, later)
    assert receipt["resumed"] and receipt["session_id"] == before["session_id"]
    assert receipt["status"] == "complete"
    resumed = paths(api)[sent:]
    keys = [e["logical_key"] for e in cache.read_ledger()[0]][-len(resumed):]
    assert not (set(keys) - {"status"}) & done  # nothing already fetched is fetched again
    # Fixture ids discovered inside the original league-seasons are still fetched.
    assert sum(1 for _, q in resumed if "ids" in q) == 4
    assert len(cache.sessions()) == 1


def test_redirect_to_another_origin_gets_no_key(cache_dir, key):
    api = FakeApi()
    seen = []

    def redirect(request):
        seen.append((request.url.host, request.headers.get("x-apisports-key")))
        if request.url.host == "api.invalid":
            return httpx.Response(301, headers={"Location": "https://evil.invalid/status"})
        return api.handler(request)

    receipt, t = acquire(cache_dir, api, handler=redirect)
    assert receipt["status"] == "stopped" and "redirect not followed" in receipt["reason"]
    assert seen == [("api.invalid", KEY)]  # one attempt, nothing sent to the other origin
    [entry] = SourceCache(cache_dir, t.id, "api_football").read_ledger()[0]
    assert entry["http_status"] == 301 and entry["attempt"] == 1


def test_status_summary_is_kept_as_safe_evidence(cache_dir, key):
    receipt, t = acquire(cache_dir, FakeApi())
    note = receipt["notes"]["provider_status"]
    assert note == {"plan": "Pro", "subscription_active": True,
                    "subscription_end": "2026-12-30T00:00:00+00:00",
                    "requests_current": 10, "requests_limit_day": 7500}
    cache = SourceCache(cache_dir, t.id, "api_football")
    [session] = cache.sessions()
    assert session["notes"]["provider_status"] == note
    [status] = [e for e in cache.read_ledger()[0] if e["endpoint"] == "status"]
    assert status["summary"] == note and status["sha256"] is None  # body never cached


def test_downgraded_plan_stops_at_the_reserve_and_fails_visibly(cache_dir, key,
                                                                 duckdb_destination, tmp_path):
    from plumber.ingest import refresh_source
    from plumber.sources.acquire import AcquisitionFailed

    # Still "active", but a free plan's 100/day is below the configured reserve.
    api = FakeApi(status={"plan": "Free", "limit_day": 100})
    t = tenant_with(SourceRegistry([SOURCE]), {"api_football": {**CONFIG, "daily_reserve": 500}})
    result = refresh_source(t, SOURCE, t.sources["api_football"], duckdb_destination,
                            str(tmp_path / "dlt"), transport=httpx.MockTransport(api.handler))
    assert result.acquisition["status"] == "stopped" and "reserve" in result.acquisition["reason"]
    assert len(api.requests) == 1  # /status only
    assert isinstance(result.error, AcquisitionFailed)
    assert result.ingest.totals["api_football_fetches"] == 1  # replay still ran


@pytest.mark.parametrize("fault", ["empty", "paged"])
def test_incomplete_list_is_kept_but_fetched_again_until_complete(cache_dir, key, fault,
                                                                  duckdb_destination, tmp_path):
    # The completed season's first fixture list is empty or one page of two.
    api = FakeApi(list_faults={2024: [fault]})
    first, t = acquire(cache_dir, api)
    assert first["status"] == "complete_with_gaps"
    gaps = {m["key"] for m in first["missing"]}
    assert "fixtures/league=7/season=2024" in gaps
    assert "fixture_details/league=7/season=2024" in gaps  # no complete list to take ids from
    cache = SourceCache(cache_dir, t.id, "api_football")
    [entry] = [e for e in cache.read_ledger()[0]
               if e["logical_key"] == "fixtures/league=7/season=2024"]
    assert entry["outcome"] == "partial" and entry["sha256"]  # kept as evidence
    replay1 = ingest_source(t, SOURCE, t.sources["api_football"], duckdb_destination,
                            str(tmp_path / "dlt"))
    assert "fixture|league=7/season=2024" in replay1.receipt["missing_scope_list"]

    api.requests.clear()
    second, _ = acquire(cache_dir, api, datetime(2026, 12, 1, 18, tzinfo=UTC))
    calls = paths(api)
    assert ("/fixtures", {"league": "7", "season": "2024"}) in calls  # completed, yet re-fetched
    assert second["status"] == "complete" and second["missing"] == []
    replay2 = ingest_source(t, SOURCE, t.sources["api_football"], duckdb_destination,
                            str(tmp_path / "dlt"))
    assert replay2.receipt["missing_scopes"] == 0 and not replay2.errors
    assert replay2.receipt["expected_scopes"] == 1 + 4 + 2 * FIXTURES

    # Once complete, the completed season is reused, not fetched again.
    api.requests.clear()
    acquire(cache_dir, api, datetime(2026, 12, 2, 18, tzinfo=UTC))
    assert ("/fixtures", {"league": "7", "season": "2024"}) not in paths(api)


def test_later_empty_list_does_not_shrink_the_fixture_set(cache_dir, key, duckdb_destination,
                                                          tmp_path):
    api = FakeApi(list_faults={2026: [None, "empty"]})
    _, t = acquire(cache_dir, api)
    api.requests.clear()
    second, _ = acquire(cache_dir, api, datetime(2026, 12, 1, 18, tzinfo=UTC))
    # Details are still refreshed for every fixture of the last complete list.
    details = [q["ids"] for p, q in paths(api) if "ids" in q]
    assert sum(len(d.split("-")) for d in details) == FIXTURES
    assert [m["key"] for m in second["missing"]] == ["fixtures/league=7/season=2026"]
    result = ingest_source(t, SOURCE, t.sources["api_football"], duckdb_destination,
                           str(tmp_path / "dlt"))
    rc = result.receipt
    assert rc["expected_scopes"] == 1 + 4 + 2 * FIXTURES and rc["missing_scopes"] == 0
    assert "absent" not in rc["version_changes"]  # an empty list never implies absence


def test_missing_key_fails_before_any_request(cache_dir, monkeypatch):
    monkeypatch.delenv("TEST_API_FOOTBALL_KEY", raising=False)
    api = FakeApi()
    with pytest.raises(Exception, match="TEST_API_FOOTBALL_KEY"):
        acquire(cache_dir, api)
    assert api.requests == []


def test_parse_checks_ids_and_keeps_items_whole():
    meta = ResponseMeta("fixture_details", {"ids": "1-2-3"}, {"league": "7", "season": "2024"},
                        "k")
    body = {"errors": [], "results": 2, "paging": {"current": 1, "total": 1},
            "response": [{"fixture": {"id": 1}, "new_field": {"x": None}},
                         {"fixture": {"id": 9}}]}
    parsed = parse(meta, json.dumps(body).encode())
    assert parsed.valid and not parsed.complete
    assert "missing ids: 2-3" in parsed.issues and "ids not requested: 9" in parsed.issues
    assert parsed.covers == [("fixture_detail", "fixture=1")]
    assert parsed.records[0].payload == body["response"][0]
    paged = {**body, "paging": {"current": 1, "total": 3}}
    list_meta = ResponseMeta("fixtures", {}, {"league": "7", "season": "2024"}, "k")
    assert parse(list_meta, json.dumps(paged).encode()).covers == []
    # A list holding a fixture of another league-season, or fewer items than `results`
    # says, is valid evidence but not complete.
    other = {"errors": [], "results": 1, "paging": {"current": 1, "total": 1},
             "response": [{"fixture": {"id": 5}, "league": {"id": 8, "season": 2024}}]}
    wrong = parse(list_meta, json.dumps(other).encode())
    assert wrong.valid and not wrong.complete and wrong.covers == []
    short = parse(list_meta, json.dumps({**other, "results": 2, "response": [
        {"fixture": {"id": 5}, "league": {"id": 7, "season": 2024}}]}).encode())
    assert short.valid and not short.complete and short.covers == []


def test_replay_versions_a_correction_without_a_key(cache_dir, key, duckdb_destination,
                                                     tmp_path, monkeypatch):
    api = FakeApi(corrected={fid(2026, 1)})
    acquire(cache_dir, api)
    _, t = acquire(cache_dir, api, datetime(2026, 12, 1, 18, tzinfo=UTC))
    monkeypatch.delenv("TEST_API_FOOTBALL_KEY")
    result = ingest_source(t, SOURCE, t.sources["api_football"], duckdb_destination,
                           str(tmp_path / "dlt"))
    rc = result.receipt
    # league 1, teams 2 per season, fixture list and detail entries 25 per season each.
    assert rc["version_changes"] == {"new": 1 + 2 * 2 + 2 * FIXTURES * 2, "changed": 1}
    assert rc["current_records"]["fixture_detail"] == 2 * FIXTURES
    assert rc["missing_scopes"] == 0 and not result.errors
