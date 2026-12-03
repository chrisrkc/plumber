"""Synthetic Silver cases: real acquisition, replay, dbt and SQL checks on the smoke warehouse.

Every identifier, name and number here is invented and means nothing: no provider data, no real
tenant, no private register. The scripted responses imitate the provider shapes only.

What: for in-memory case tenants (never tenant files, so Dagster never sees them; ids
    `<random prefix>_<case>`, fresh per run):
      cases_full  api_football + football_data + reference: three rounds of scripted sessions
                  (fake clocks, httpx MockTransport for the providers, a temporary reference
                  folder), each replayed into <tenant>_bronze by the production ingest code and
                  built by the production dbt project (`plumber dbt` command line), then checked
                  with SQL on <tenant>_silver;
      cases_api / cases_fd / cases_ref  one source each (round 1): only that source's models
                  are built, nothing reads or creates the others' tables;
      cases_cold<k>  api_football + football_data + reference, new tenants (no Bronze schema
                  yet): each source acquired, then the three replays/loads started at once
                  behind a barrier; every load must succeed (the dataset load lock, ADR 0023);
      cases_none  no source: dbt builds nothing and creates no schema.
    Round checks cover lossless states and casts (absent / null / blank / invalid / cast_failed
    / zero / signed), array observation cardinality (anonymous and repeated events, id 0
    players, two statistics blocks), list/detail precedence by successful check time including
    an unchanged recheck, absent and reappeared history, score periods (shootout never goals),
    FD clock assumption flags, long odds (phases, AH lines, aggregates, Pinnacle period, header
    absent vs blank), and reference registers (removed register, changed declaration held
    until a compatible read, manifest-only change visible).
    Prints one line per check and exits 1 on any failure.
Why: the Silver SQL must be proven on Postgres with real Bronze produced by the real pipeline,
    and the source-applicability contract (ADR 0020) with real dbt
    (docs/adr/0015-test-isolation-and-empty-catalogue.md: synthetic fixtures only).
Component: smoke stack only; `just smoke` runs `python -m plumber_fixtures.silver_cases` in the
    dagster-code container after the smoke test (its schemas never exist during that test).
Used by: justfile (smoke).
Uses: plumber.ingest, plumber.sources (acquire, cache, registry), plumber.tenants,
    plumber.transform; env WAREHOUSE_* (dagster-code); psycopg2 (dlt's Postgres driver).
"""

from __future__ import annotations

import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import psycopg2

from plumber.ingest import ingest_source
from plumber.sources import default_registry
from plumber.sources.acquire import acquire_source
from plumber.sources.cache import SourceCache
from plumber.tenants import PlatformDefaults, Tenant, build_tenant
from plumber.transform import dbt_command

KEY_ENV = "SMOKE_CASES_API_KEY"
KEY = "synthetic-cases-key"
LEAGUE, SEASON = 7001, 2026
HOME, AWAY, OTHER = 700101, 700102, 700103
F_AGREE, F_PREC, F_ABSENT, F_PEN, F_LISTONLY, F_UNSEEN = (7001001, 7001002, 7001003, 7001004,
                                                          7001005, 7001006)
# Same final goals as their detail, but a different half-time (HT) or shootout (PEN) block.
F_HTDIFF, F_PENDIFF = 7001007, 7001008
# A decimal string that matches the numeric pattern but has more fractional digits than
# Postgres numeric can hold (16383): must be cast_failed with the raw value kept.
HUGE_DECIMAL = "0." + "0" * 19999 + "1"
HUGE_SCHEMA_VERSION = 12345678901234567890  # a valid manifest schema_version beyond bigint
API_BASE = "http://cases.invalid/api"
FD_BASE = "http://cases.invalid/fd"
REGISTRY = default_registry()
# Case tenant ids get a fresh random prefix per run, so a rerun on a running stack never mixes
# with an earlier run's schemas (and nothing has to be dropped).
PREFIX = "c" + secrets.token_hex(3)


# --- clocks --------------------------------------------------------------------------------

class Clock:
    """Fake monotonic clock and UTC now that move only when slept (pacing)."""

    def __init__(self, start: datetime) -> None:
        self.start, self.t = start, 0.0

    def kwargs(self) -> dict[str, Any]:
        return {"clock": lambda: self.t, "sleep": self._sleep, "now": lambda: self.start + timedelta(seconds=self.t)}

    def _sleep(self, seconds: float) -> None:
        self.t += seconds


def at(day: int, hour: int) -> datetime:
    return datetime(2026, 11, day, hour, tzinfo=UTC)


# --- API-Football scenario -----------------------------------------------------------------

def team(tid: int) -> dict:
    return {"id": tid, "name": f"Case Team {tid % 100}"}


def fixture_block(fid: int, *, status: str = "FT", long: str = "Match Finished",
                  referee: str | None = "Case Referee", round_: str = "Regular Season - 7",
                  goals: tuple = (2, 1), home: int = HOME, away: int = AWAY) -> dict:
    return {
        "fixture": {"id": fid, "referee": referee, "timezone": "UTC",
                    "date": "2026-10-03T14:00:00+00:00", "timestamp": 1791036000,
                    "periods": {"first": 1791036000, "second": 1791039600},
                    "venue": {"id": 55, "name": "Case Ground", "city": "Nowhere"},
                    "status": {"long": long, "short": status, "elapsed": 90, "extra": None}},
        "league": {"id": LEAGUE, "name": "Case League", "country": "Nowhere", "season": SEASON,
                   "round": round_},
        "teams": {"home": {**team(home), "winner": True}, "away": {**team(away), "winner": False}},
        "goals": {"home": goals[0], "away": goals[1]},
        "score": {"halftime": {"home": 1, "away": 0}, "fulltime": {"home": goals[0], "away": goals[1]},
                  "extratime": {"home": None, "away": None}, "penalty": {"home": None, "away": None}},
    }


def ev(elapsed, team_id, player_id, type_, detail, extra=None, assist=None, comments=None):
    return {"time": {"elapsed": elapsed, "extra": extra}, "team": {"id": team_id, "name": "x"},
            "player": {"id": player_id, "name": None if player_id in (0, None) else f"P{player_id}"},
            "assist": {"id": assist, "name": None}, "type": type_, "detail": detail,
            "comments": comments}


def detail_agree() -> dict:
    item = fixture_block(F_AGREE)
    card = ev(45, AWAY, 0, "Card", "Yellow Card", extra=2)
    item.update(
        events=[ev(10, HOME, 501, "Goal", "Normal Goal", assist=502), card, dict(card),
                ev(60, HOME, 503, "subst", "Substitution 1", assist=504),
                ev("75", HOME, 501, "Goal", "Normal Goal"),
                ev(90, OTHER, -3, "Card", "Red Card", extra=4)],
        lineups=[
            {"team": team(HOME), "formation": "4-4-2", "coach": {"id": 9001, "name": "Coach A"},
             "startXI": [{"player": {"id": 501, "name": "P501", "number": 9, "pos": "F", "grid": "4:1"}},
                         {"player": {"id": 0, "name": "Anon", "number": None, "pos": "G", "grid": None}},
                         {"player": {"id": 0, "name": "Anon2", "number": 3, "pos": "D", "grid": "2:1"}}],
             "substitutes": [{"player": {"id": 503, "name": "P503", "number": 12, "pos": "M", "grid": None}}]},
            {"team": team(AWAY), "formation": None, "coach": {"id": 0, "name": None}, "startXI": []},
        ],
        statistics=[
            {"team": team(HOME), "statistics": [
                {"type": "Shots on Goal", "value": 3}, {"type": "Ball Possession", "value": "55%"},
                {"type": "expected_goals", "value": "1.37"}, {"type": "goals_prevented", "value": -0.42},
                {"type": "Fouls", "value": 0}, {"type": "Yellow Cards", "value": None},
                {"type": "Mystery Stat", "value": "x7"}, {"type": "Total passes", "value": "12.5"}]},
            {"team": team(AWAY), "statistics": [
                {"type": "Shots on Goal", "value": "2"}, {"type": "Corner Kicks", "value": True},
                {"type": "Shots on Goal", "value": 4}]},
            {"team": team(OTHER), "statistics": [
                {"type": "Offsides", "value": 1}, {"type": "Passes %", "value": "56"},
                {"type": "Ball Possession", "value": 45}, {"type": "Passes %", "value": "56%"},
                {"type": "expected_goals", "value": HUGE_DECIMAL}]},
        ],
        players=[
            {"team": team(HOME), "players": [
                {"player": {"id": 501, "name": "P501"}, "statistics": [{
                    "games": {"minutes": 93, "number": 9, "position": "F", "rating": "7.25",
                              "captain": True, "substitute": False},
                    "offsides": None, "shots": {"total": 3, "on": 2},
                    "goals": {"total": 1, "conceded": 0, "assists": None, "saves": None},
                    "passes": {"total": 30, "key": 2, "accuracy": "24"},
                    "duels": {"total": 5, "won": 3}, "fouls": {"drawn": 1, "committed": 0},
                    "cards": {"yellow": 0, "red": 0},
                    "penalty": {"won": None, "commited": None, "scored": 0, "missed": 0, "saved": None},
                    "mystery": {"x": 1}}]},
                {"player": {"id": 0, "name": "Anon"}, "statistics": [{
                    "games": {"minutes": 45, "rating": "0", "position": "G"},
                    "goals": {"saves": None, "conceded": 1}}]},
                {"player": {"id": 0, "name": "Anon2"}, "statistics": [{"games": {"minutes": "abc", "rating": "6.9"}}]},
                {"player": {"id": None, "name": "Nobody"}, "statistics": [{"games": {"minutes": 12.5}}]},
                {"player": {"id": 503, "name": "P503"}, "statistics": [{"games": {"minutes": 30}},
                                                                        {"games": {"minutes": 30}}]},
            ]},
            {"team": team(AWAY), "players": [
                {"player": {"id": 601, "name": "P601"}, "statistics": [{
                    "games": {"minutes": 90, "rating": None}, "passes": {"accuracy": 77},
                    "goals": {"saves": 3}}]}]},
        ],
    )
    return item


def detail_pen() -> dict:
    item = fixture_block(F_PEN, status="PEN", long="Match Finished After Penalty", goals=(3, 3))
    item["score"] = {"halftime": {"home": 1, "away": 1}, "fulltime": {"home": 2, "away": 2},
                     "extratime": {"home": 1, "away": 1}, "penalty": {"home": 4, "away": 3}}
    item.update(events=[ev(120, HOME, 501, "Goal", "Penalty", comments="Penalty Shootout"),
                        ev(120, AWAY, 601, "Goal", "Missed Penalty", comments="Penalty Shootout"),
                        ev(95, HOME, 501, "Goal", "Normal Goal")],
                lineups=[], statistics=[], players=[])
    return item


def list_items(session: int) -> list[dict]:
    items = [fixture_block(F_AGREE),
             fixture_block(F_PREC, status="AWD", long="Technical Loss", referee="Ref A", goals=(3, 0)),
             fixture_block(F_PEN, status="PEN", long="Match Finished After Penalty", goals=(3, 3)),
             fixture_block(F_LISTONLY, goals=(1, 1)),
             fixture_block(F_UNSEEN, status="PST", long="Postponed", round_="Week X", goals=(None, None))]
    if session != 2:
        items.insert(2, fixture_block(F_ABSENT, home=AWAY, away=OTHER))
    pen = next(i for i in items if i["fixture"]["id"] == F_PEN)
    pen["score"] = detail_pen()["score"]
    ht = fixture_block(F_HTDIFF)
    ht["score"]["halftime"] = {"home": 0, "away": 0}  # detail says 1-0; goals/full time agree
    pdiff = fixture_block(F_PENDIFF, status="PEN", long="Match Finished After Penalty", goals=(3, 3))
    pdiff["score"] = {**detail_pen()["score"], "penalty": {"home": 5, "away": 4}}  # detail 4-3
    return items + [ht, pdiff]


def detail_item(fid: int, session: int) -> dict | None:
    if fid == F_AGREE:
        return detail_agree()
    if fid == F_PREC:
        if session > 1:
            return None  # only the first detail request is answered: the detail gets older
        item = fixture_block(F_PREC, referee="Ref B", goals=(2, 1))
        item.update(events=[], lineups=[], statistics=[], players=[])
        return item
    if fid == F_ABSENT:
        item = fixture_block(F_ABSENT, home=AWAY, away=OTHER)
        item.update(events=[ev(5, AWAY, 601, "Goal", "Normal Goal")], lineups=[], statistics=[], players=[])
        return item
    if fid == F_PEN:
        return detail_pen()
    if fid in (F_HTDIFF, F_PENDIFF):
        if session > 1:
            return None  # answered once: from round 2 on the list record is the newer check
        item = fixture_block(F_HTDIFF) if fid == F_HTDIFF else {
            **fixture_block(F_PENDIFF, status="PEN", long="Match Finished After Penalty", goals=(3, 3)),
            "score": detail_pen()["score"]}
        item.update(events=[], lineups=[], statistics=[], players=[])
        return item
    if fid == F_UNSEEN:
        item = fixture_block(F_UNSEEN, status="PST", long="Postponed", round_="Week X", goals=(None, None))
        item.update(lineups=[], statistics=[], players=[])  # no events key at all
        return item
    return None  # F_LISTONLY: never returned


def api_envelope(get: str, params: dict, response: Any) -> dict:
    n = len(response) if isinstance(response, list) else 1
    return {"get": get, "parameters": params, "errors": [], "results": n,
            "paging": {"current": 1, "total": 1}, "response": response}


def api_transport(session: int) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.headers.get("x-apisports-key") != KEY:
            return httpx.Response(200, json={"errors": {"token": "missing"}, "response": []})
        path = request.url.path.rsplit("/", 1)[-1]
        q = dict(request.url.params)
        headers = {"x-ratelimit-requests-remaining": "7000"}
        if path == "status":
            body = {"errors": [], "response": {"subscription": {"active": True, "plan": "Case", "end": "2099-01-01"},
                                               "requests": {"current": 1, "limit_day": 7500}}}
        elif path == "leagues":
            body = api_envelope("leagues", q, [{
                "league": {"id": LEAGUE, "name": "Case League", "type": "League"},
                "country": {"name": "Nowhere", "code": None},
                "seasons": [{"year": 2025, "start": "2025-02-30", "end": "2026-05-30", "current": False},
                            {"year": SEASON, "start": "2026-08-01", "end": "2027-05-30", "current": True,
                             "coverage": {"fixtures": {"events": True, "lineups": True,
                                                       "statistics_fixtures": True,
                                                       "statistics_players": False},
                                          "standings": True, "odds": False}}]}])
        elif path == "teams":
            body = api_envelope("teams", q, [{"team": {**team(t), "code": None, "country": "Nowhere",
                                                       "founded": None, "national": False},
                                              "venue": {"id": None}} for t in (HOME, AWAY, OTHER)])
        elif path == "fixtures" and "ids" in q:
            items = [d for d in (detail_item(int(i), session) for i in q["ids"].split("-")) if d]
            body = api_envelope("fixtures", q, items)
        elif path == "fixtures":
            body = api_envelope("fixtures", q, list_items(session))
        else:
            return httpx.Response(404, text="not found")
        return httpx.Response(200, json=body, headers=headers)
    return httpx.MockTransport(handler)


# --- Football-Data scenario ----------------------------------------------------------------

FD_HEADER = ["Div", "Date", "Time", "HomeTeam", "AwayTeam", "FTHG", "FTAG", "FTR", "HTHG", "HTAG",
             "HTR", "Referee", "HS", "AS", "HST", "AST", "HF", "AF", "HC", "AC", "HY", "AY", "HR",
             "AR", "B365H", "B365D", "B365A", "B365CH", "PSH", "PSCH", "MaxH", "AvgH", "AvgCH",
             "B365>2.5", "P<2.5", "AvgC>2.5", "AHh", "B365AHH", "B365AHA", "AHCh", "PCAHH",
             "AvgCAHA", "Mystery", ""]  # the last header is blank (padding)
FD_ROWS = {
    "r1": {"Date": "22/07/25", "Time": "15:00", "HomeTeam": "Alpha Town", "AwayTeam": "Beta Town",
           "FTHG": "2", "FTAG": "1", "FTR": "H", "HTHG": "1", "HTAG": "0", "HTR": "H", "Referee": "Ref X",
           "HS": "10", "AS": "5", "HST": "4", "AST": "2", "HF": "0", "AF": "12", "HC": "3", "AC": "1",
           "HY": "0", "AY": "1", "HR": "0", "AR": "0", "B365H": "2.375", "B365D": "3.40", "B365A": "3.50",
           "B365CH": "2.10", "PSH": "2.05", "PSCH": "2.00", "MaxH": "2.50", "AvgH": "2.20", "AvgCH": "2.15",
           "B365>2.5": "1.90", "P<2.5": "1.95", "AvgC>2.5": "1.88", "AHh": "-0.25", "B365AHH": "1.95",
           "B365AHA": "1.95", "AHCh": "-0.5", "PCAHH": "1.00", "AvgCAHA": "1;5", "Mystery": "keep-me"},
    "r2": {"Date": "23/07/2025", "Time": "01:30", "HomeTeam": "Gamma Town", "AwayTeam": "Delta Town",
           "FTHG": "0", "FTAG": "0", "FTR": "D", "B365H": "2.0", "PSH": "2.0", "B365AHH": "1.9"},
    "r3": {"Date": "26/10/2025", "Time": "01:30", "HomeTeam": "Alpha Town", "AwayTeam": "Gamma Town",
           "FTHG": "1", "FTAG": "1", "FTR": "D", "HTHG": "0", "HTAG": "0", "HTR": "D",
           # a usable pre-closing line beside a malformed closing one; signed zero and negative prices
           "AHh": "-0.0", "B365AHH": "-0", "B365AHA": "-2.5", "AHCh": "abc", "PCAHH": "1.90", "AvgCAHA": "1.0001"},
    "r4": {"Date": "29/03/2026", "Time": "01:30", "HomeTeam": "Beta Town", "AwayTeam": "Delta Town",
           "FTHG": "1", "FTAG": "0", "FTR": "H", "HTHG": "0", "HTAG": "0", "HTR": "D",
           # a blank pre-closing line beside a usable closing one
           "AHh": "  ", "B365AHH": "2.0", "AHCh": "+0.75", "PCAHH": " 1.85 "},
    "r5": {"Date": "31/02/2026", "Time": "25:00", "HomeTeam": "Delta Town", "AwayTeam": "Alpha Town",
           "PSCH": "1.5"},
    "r6": {"Date": "02/05/2026", "Time": "15:00", "HomeTeam": "Gamma Town", "AwayTeam": "Beta Town",
           "FTHG": "2", "FTAG": "2", "FTR": "D", "HTHG": "1", "HTAG": "1", "HTR": "D"},
}


def fd_csv(session: int) -> bytes:
    """The season file: every row has every header's cell (blank when not given)."""
    names = ["r1", "r2", "r3", "r4", "r5" if session == 1 else "r6"]
    lines = [",".join(FD_HEADER)]
    for name in names:
        row = {"Div": "ZA", **FD_ROWS[name]}
        if name == "r1" and session > 1:
            row["FTHG"] = "3"  # a correction: a new version of the same match
        lines.append(",".join(row.get(h, "") for h in FD_HEADER))
    return ("\r\n".join(lines) + "\r\n").encode()


def fd_transport(session: int) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/2526/ZA.csv"):
            return httpx.Response(200, content=fd_csv(session), headers={"content-type": "text/csv"})
        return httpx.Response(404, text="not found")
    return httpx.MockTransport(handler)


# --- reference scenario --------------------------------------------------------------------

ALIASES_V1 = ("fd_scope_key,fd_team_name,api_team_id,alias_version,status,reviewer,reviewed_at,evidence_ref\n"
              "ZA/2025,Alpha Town,700101,v1,active,reviewer_x,2026-10-01,ev-1\n"
              "ZA/2025,Beta Town,abc,v1,retired,reviewer_x,2026-13-01,ev-2\n"
              "ZA/2025,Gamma Town,700103,v1,maybe,,,\n")
ALIASES_V2 = ("fd_scope_key,fd_team_name,api_team_id,alias_version,status,reviewer,reviewed_at,evidence_ref,note\n"
              "ZA/2025,Alpha Town,700101,v2,active,reviewer_x,2026-10-01,ev-1,\n"
              "ZA/2025,Beta Town,700102,v2,retired,reviewer_x,2026-10-02,ev-2,fixed\n")
ALIAS_COLS = "[fd_scope_key, fd_team_name, api_team_id, alias_version, status, reviewer, reviewed_at, evidence_ref]"
ALIAS_COLS_V2 = ALIAS_COLS[:-1] + ", note]"


def manifest(tenant: str, state: int) -> str:
    aliases_version, aliases_cols = (1, ALIAS_COLS) if state == 1 else (2, ALIAS_COLS_V2)
    scopes_version = 2 if state == 3 else 1
    lines = [
        "manifest_version: 1", f"tenant: {tenant}", "registers:",
        f"  team_aliases: {{file: team_aliases.csv, schema_version: {aliases_version}, "
        f"key: [fd_scope_key, fd_team_name], columns: {aliases_cols}}}",
        f"  assessed_scopes: {{file: assessed_scopes.csv, schema_version: {scopes_version}, "
        "key: [scope_set, competition_id, season_year], columns: [scope_set, competition_id, season_year, assessed_at]}",
    ]
    # A valid, very large schema version; its file is emptied (header only) from state 2 on.
    lines.append(f"  role_evidence: {{file: role_evidence.csv, schema_version: {HUGE_SCHEMA_VERSION}, "
                 "key: [fixture_id, team_id, player_ref], columns: [fixture_id, team_id, player_ref, "
                 "performed_role, from_minute, evidence_ref, reviewer]}")
    if state == 1:
        lines.append("  feed_evidence: {file: feed_evidence.csv, schema_version: 1, key: [fixture_id, feed], "
                     "columns: [fixture_id, feed, state, evidence_ref, reviewer]}")
    return "\n".join(lines) + "\n"


def place_reference(root: Path, tenant: str, state: int) -> None:
    folder = root / tenant
    folder.mkdir(parents=True, exist_ok=True)
    files = {
        "manifest.yaml": manifest(tenant, state),
        # State 2 declares the v2 aliases columns but still has the v1 file: the read is refused.
        "team_aliases.csv": ALIASES_V2 if state == 3 else ALIASES_V1,
        "assessed_scopes.csv": ("scope_set,competition_id,season_year,assessed_at\n"
                                "assessed_v1,7001,2026,2026-11-01T00:00:00Z\n"
                                "assessed_v1,7002,2026,2026-11-01\n"
                                "assessed_v1,7003,2026,2026-01-01T10:00:00+99:99\n"),
        "role_evidence.csv": ("fixture_id,team_id,player_ref,performed_role,from_minute,evidence_ref,reviewer\n"
                              + (f"{F_AGREE},{HOME},501,emergency_gk,80,ev-4,reviewer_z\n" if state == 1 else "")),
        "feed_evidence.csv": ("fixture_id,feed,state,evidence_ref,reviewer\n"
                              f"{F_UNSEEN},events,usable_empty_verified,ev-3,reviewer_y\n"),
    }
    for name, text in files.items():
        path = folder / name
        if path.exists():
            path.unlink()  # a fresh inode each time (never a second hard link)
        path.write_text(text, encoding="utf-8")


# --- tenants, runs, SQL --------------------------------------------------------------------

def make_tenant(tid: str, sources: set[str]) -> Tenant:
    data: dict[str, Any] = {"id": tid, "name": f"Synthetic {tid}", "sources": {}}
    if "api_football" in sources:
        data["sources"]["api_football"] = {"api_key_env": KEY_ENV, "leagues": [LEAGUE],
                                           "seasons": [SEASON], "current_season": SEASON,
                                           "base_url": API_BASE}
    if "football_data" in sources:
        data["sources"]["football_data"] = {"divisions": ["ZA"], "seasons": [2025],
                                            "current_season": 2025, "base_url": FD_BASE}
    if "reference" in sources:
        data["sources"]["reference"] = {}
    return build_tenant(data, PlatformDefaults(), REGISTRY)


def run_round(tenant: Tenant, work: Path, session: int, api_day: int, fd_day: int | None) -> None:
    cache = work / "cache"
    for name, config in tenant.enabled_sources.items():
        spec = REGISTRY.get(name)
        if name == "football_data" and fd_day is None:
            continue
        start = at(api_day, 10) if name != "football_data" else at(fd_day, 9)
        clock = Clock(start)
        kwargs: dict[str, Any] = clock.kwargs()
        if name == "api_football":
            kwargs["transport"] = api_transport(session)
        elif name == "football_data":
            kwargs["transport"] = fd_transport(session)
        else:
            place_reference(work / "reference", tenant.id, session)
            kwargs["reference_dir"] = work / "reference"
        acquire_source(spec, config, tenant.id, SourceCache(cache, tenant.id, name), **kwargs)
        ingest_source(tenant, spec, config, pipelines_dir=str(work / "dlt"), cache_dir=cache)


def cold_concurrent_case(c: "Checks", conn, root: Path, tenants: int = 3) -> None:
    """Cold multi-source bootstrap: fresh tenants with three sources whose Bronze schema does
    not exist yet; each source is acquired, then the three replays/loads start at the same
    instant (a barrier), as Dagster runs a tenant's ingest assets in parallel. Without the
    dataset load lock (plumber.ingest.dataset_load_lock) their first loads race creating the
    shared schema, its staging schema and dlt's tables. Every load must succeed, each source's
    tables must land in the one tenant schema, and other tenants are independent."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    for k in range(tenants):
        tenant = make_tenant(f"{PREFIX}_cold{k}", {"api_football", "football_data", "reference"})
        work = root / f"cold{k}"
        cache = work / "cache"
        c.check(f"cold{k}: the tenant's Bronze schema does not exist before the first load",
                not schema_has(conn, f"{tenant.id}_bronze"))
        for name, config in tenant.enabled_sources.items():
            kwargs: dict[str, Any] = Clock(at(2, 10)).kwargs()
            if name == "api_football":
                kwargs["transport"] = api_transport(1)
            elif name == "football_data":
                kwargs["transport"] = fd_transport(1)
            else:
                place_reference(work / "reference", tenant.id, 1)
                kwargs["reference_dir"] = work / "reference"
            acquire_source(REGISTRY.get(name), config, tenant.id, SourceCache(cache, tenant.id, name), **kwargs)
        barrier = threading.Barrier(len(tenant.enabled_sources))

        def load(name: str, tenant=tenant, cache=cache, work=work, barrier=barrier):
            barrier.wait()
            return ingest_source(tenant, REGISTRY.get(name), tenant.enabled_sources[name],
                                 pipelines_dir=str(work / "dlt"), cache_dir=cache)

        errors, results = [], {}
        with ThreadPoolExecutor(max_workers=len(tenant.enabled_sources)) as pool:
            futures = {name: pool.submit(load, name) for name in tenant.enabled_sources}
            for name, fut in futures.items():
                try:
                    results[name] = fut.result()
                except Exception as exc:  # noqa: BLE001 - reported as a failed check
                    errors.append(f"{name}: {type(exc).__name__}: {str(exc)[:300]}")
        c.check(f"cold{k}: three sources loaded concurrently into a new tenant all succeed", not errors, errors)
        got = tables(conn, f"{tenant.id}_bronze")
        c.check(f"cold{k}: every source's Bronze tables are in the one tenant schema",
                all(any(t.startswith(f"{name}_") for t in got) for name in tenant.enabled_sources)
                and all(r.dataset == f"{tenant.id}_bronze" for r in results.values()), sorted(got)[:6])


def run_dbt(tenant: Tenant, work: Path) -> tuple[int, str]:
    # Own target and log folders: the image's target/manifest.json (read by Dagster) is never
    # overwritten by a case run.
    args = ["build", "--target-path", str(work / "dbt-target"), "--log-path", str(work / "dbt-logs")]
    proc = subprocess.run(dbt_command(tenant, args), capture_output=True, text=True, check=False)
    return proc.returncode, proc.stdout[-4000:]


def connect():
    return psycopg2.connect(host=os.environ["WAREHOUSE_HOST"], port=int(os.environ.get("WAREHOUSE_PORT", "5432")),
                            dbname=os.environ["WAREHOUSE_DB"], user=os.environ["WAREHOUSE_USER"],
                            password=os.environ["WAREHOUSE_PASSWORD"])


class Checks:
    def __init__(self) -> None:
        self.passed, self.failed = 0, []

    def check(self, name: str, ok: bool, detail: Any = "") -> None:
        print(f"{'ok  ' if ok else 'FAIL'} {name}" + ("" if ok else f"  [{detail}]"), flush=True)
        if ok:
            self.passed += 1
        else:
            self.failed.append(name)


def q(conn, sql: str, *args) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(sql, args or None)
        return cur.fetchall()


def tables(conn, schema: str) -> set[str]:
    return {r[0] for r in q(conn, "select table_name from information_schema.tables where table_schema = %s", schema)}


def one(conn, sql: str, *args) -> tuple | None:
    rows = q(conn, sql, *args)
    return rows[0] if rows else None


# --- checks per round ------------------------------------------------------------------------

FD_PRICE = re.compile(r"(1XB|B365|BFD|BFE|BMGM|SKB|Avg|Max|BF|BV|BW|CL|IW|LB|PP|PS|VC|WH|P)(C?)(AHH|AHA|>2\.5|<2\.5|H|D|A)")


def fd_number(cell: str | None) -> tuple:
    """(value, state) of one CSV cell read as a number; None is a column the file does not have."""
    if cell is None:
        return None, "absent_key"
    text = cell.strip(" ")
    if not text:
        return None, "blank"
    if not re.fullmatch(r"[+-]?[0-9]+(\.[0-9]+)?", text):
        return None, "cast_failed"
    value = Decimal(text)
    return value, "zero" if value == 0 else "positive" if value > 0 else "negative"


def fd_odds_recount(c: Checks, conn, s: str, label: str) -> None:
    """Every odds row against its own match payload, one cell at a time: exactly the price headers
    of the file, each with its own price, its phase's line and its match's date."""
    bronze = f"{s.replace('_silver', '_bronze')}"
    want = {}
    for version, payload, date in q(conn, f"""
            select v.version_id, p.payload, m.fd_date from {bronze}.football_data_versions as v
            join {bronze}.football_data_payloads as p on p.payload_hash = v.payload_hash
            join {s}.slv_football_data__matches as m on m.version_id = v.version_id
            where v.record_type = 'match' and v.is_current and v.change <> 'absent'"""):
        for header, cell in payload.items():
            found = FD_PRICE.fullmatch(header)
            if not found:
                continue
            family, closing, kind = found.groups()
            price, state = fd_number(cell)
            line = (None, None, None, None, "not_applicable")
            if kind in ("AHH", "AHA"):
                name = "AHCh" if closing else "AHh"
                value, line_state = fd_number(payload.get(name))
                line = (name, payload.get(name), value, line_state, "held_missing_line" if value is None else "line_present")
            elif kind.endswith("2.5"):
                line = (None, None, Decimal("2.5"), "from_header", "not_applicable")
            validity = None if price is None else "not_above_one" if price <= 1 else "valid_price"
            want[(version, header)] = (family, "closing" if closing else "pre_closing", cell, price, state, validity, *line, date)
    got = {r[:2]: r[2:] for r in q(conn, f"""
        select version_id, source_header, bookmaker_family, phase, price_raw, price, price_state, price_validity,
               line_header, line_raw, line, line_state, ah_line_use, fd_date from {s}.slv_football_data__odds""")}
    differs = [(k, got.get(k), want.get(k)) for k in sorted(set(got) | set(want)) if got.get(k) != want.get(k)]
    c.check(f"{label} odds: every row equals its own cell, phase line and match date; no header added or lost",
            bool(want) and not differs, differs[:3])


def checks_round1(c: Checks, conn, s: str) -> None:
    fx = f"{s}.slv_api_football__fixtures"
    # list/detail precedence: the detail is newer in round 1
    row = one(conn, f"select status_short, referee_name_raw, recency_source, status_outcome, referee_outcome, score_hold_reason from {fx} where fixture_id = %s", F_PREC)
    c.check("R1 precedence: newer detail wins status and referee, disagreement flagged",
            row == ("FT", "Ref B", "detail", "disagree", "disagree", None), row)
    row = one(conn, f"select status_outcome, referee_outcome, kickoff_outcome, scope_outcome, teams_outcome, unknown_required_contributor_count, contributor_count, oldest_contributor_last_checked_at = least(list_record_last_checked_at, detail_record_last_checked_at) from {fx} where fixture_id = %s", F_AGREE)
    c.check("R1 equal list and detail -> agree; two contributors with known checks", row == ("agree", "agree", "agree", "agree", "agree", 0, 2, True), row)
    row = one(conn, f"select score_source, detail_missing, events_feed_state, jsonb_array_length(contributors) from {fx} where fixture_id = %s", F_LISTONLY)
    c.check("R1 detail missing -> list score, feeds detail_missing, one contributor", row == ("fixture_list", True, "detail_missing", 1), row)
    row = one(conn, f"select status_class, status_held, round_class, events_feed_state, lineups_feed_state from {fx} where fixture_id = %s", F_UNSEEN)
    c.check("R1 unseen status and unrecognised round held; absent events key vs empty lineups",
            row == ("unseen_code", True, "unrecognized", "absent_key", "empty"), row)
    row = one(conn, f"select round_class, round_number, kickoff_meaning, kickoff_utc = to_timestamp(1791036000) from {fx} where fixture_id = %s", F_AGREE)
    c.check("R1 round class/number, kickoff UTC from timestamp, meaning unknown", row == ("regular", 7, "unknown_scheduled_or_actual", True), row)
    hashes = one(conn, f"select count(*) filter (where input_set_hash is null), count(distinct input_set_hash) = count(*) from {fx}")
    c.check("R1 every fixture has its own input_set_hash", hashes == (0, True), hashes)

    sc = f"{s}.slv_api_football__fixture_scores"
    rows = dict((r[0], r[1:]) for r in q(conn, f"select score_period, score_home, score_away, unit, use_status, period_applicability from {sc} where fixture_id = %s", F_PEN))
    c.check("R1 PEN periods distinct: regulation 2-2, AET cumulative 3-3, extratime held, shootout 4-3 in its own unit",
            rows.get("regulation", ())[:2] == (2, 2) and rows.get("after_extra_time_cumulative", ())[:2] == (3, 3)
            and rows.get("extratime_raw", ())[2:4] == ("goals", "held_definition")
            and rows.get("shootout") == (4, 3, "shootout_penalties", "standard", "applicable"), rows)
    rows = dict((r[0], r[1]) for r in q(conn, f"select score_period, period_applicability from {sc} where fixture_id = %s", F_AGREE))
    c.check("R1 FT: no AET row; extra time and shootout not applicable (established)",
            "after_extra_time_cumulative" not in rows and rows.get("shootout") == "not_applicable_established"
            and rows.get("extratime_raw") == "not_applicable_established", rows)
    bad = one(conn, f"select count(*) from {sc} where unit = 'goals' and score_path = 'score.penalty'")
    c.check("R1 shootout values never carry the goals unit", bad == (0,), bad)

    st = f"{s}.slv_api_football__team_stats"
    rows = {r[0]: r[1:] for r in q(conn, f"select stat_type, stat_value, stat_value_state, use_status, team_in_fixture from {st} where fixture_id = %s and team_block_ordinal = 0", F_AGREE)}
    c.check("R1 team stats: zero, percent, exact decimal, signed estimate, null, cast_failed, unregistered raw",
            rows.get("fouls", ())[:2] == (Decimal(0), "zero")
            and rows.get("ball_possession", ())[:2] == (Decimal(55), "positive")
            and rows.get("expected_goals", ())[:2] == (Decimal("1.37"), "positive")
            and rows.get("goals_prevented", ())[:3] == (Decimal("-0.42"), "negative", "held_definition")
            and rows.get("yellow_cards", ())[:2] == (None, "null")
            and rows.get("total_passes", ())[:2] == (None, "cast_failed")
            and rows.get("unregistered:mystery_stat", ())[:3] == (None, "text_present", "raw_only"), rows)
    rows = q(conn, f"select stat_type, stat_value_state, stat_key_count from {st} where fixture_id = %s and team_block_ordinal = 1 order by stat_ordinal", F_AGREE)
    c.check("R1 duplicate stat type kept twice and flagged; boolean for a count is invalid",
            rows == [("shots_on_goal", "positive", 2), ("corner_kicks", "invalid", 1), ("shots_on_goal", "positive", 2)], rows)
    row = one(conn, f"select team_in_fixture from {st} where fixture_id = %s and team_block_ordinal = 2", F_AGREE)
    c.check("R1 statistics block of a third team -> not_in_fixture", row == ("not_in_fixture",), row)

    evt = f"{s}.slv_api_football__events"
    rows = q(conn, f"select event_ordinal, elapsed_minute, elapsed_minute_state, event_player_identity_state, identical_representation_count, event_team_in_fixture from {evt} where fixture_id = %s order by 1", F_AGREE)
    c.check("R1 events: six ordinals, identical pair kept and flagged, id 0 and negative unresolved, numeric string minute typed, third team flagged",
            [r[0] for r in rows] == [0, 1, 2, 3, 4, 5] and rows[1][3] == "unidentified_zero"
            and rows[1][4] == 2 and rows[2][4] == 2 and rows[4][1:3] == (75, "positive")
            and rows[5][3] == "unidentified_negative" and rows[5][5] == "not_in_fixture", rows)
    row = one(conn, f"select event_detail_raw from {evt} where fixture_id = %s and event_ordinal = 3", F_AGREE)
    c.check("R1 'Substitution N' detail kept raw", row == ("Substitution 1",), row)
    row = one(conn, f"select count(*) filter (where shootout_marker), count(*) from {evt} where fixture_id = %s", F_PEN)
    c.check("R1 shootout marker observed on two of three PEN events", row == (2, 3), row)
    n = one(conn, f"select count(*) from {evt} where fixture_id = %s", F_UNSEEN)
    c.check("R1 absent events key -> no event rows", n == (0,), n)

    ls = f"{s}.slv_api_football__lineup_slots"
    rows = q(conn, f"select section, slot_ordinal, slot_player_ref, identity_state from {ls} where fixture_id = %s and lineup_team_ordinal = 0 order by section desc, slot_ordinal", F_AGREE)
    c.check("R1 lineup slots: two id-0 starters stay two unresolved slots; bench separate",
            rows == [("start_xi", 0, 501, "resolved_ref"), ("start_xi", 1, None, "unidentified_zero"),
                     ("start_xi", 2, None, "unidentified_zero"), ("bench", 0, 503, "resolved_ref")], rows)
    row = one(conn, f"select start_xi_state, bench_state, coach_identity_state from {s}.slv_api_football__lineups where fixture_id = %s and lineup_team_ordinal = 1", F_AGREE)
    c.check("R1 lineup block: empty XI vs absent substitutes key; coach id 0 unresolved", row == ("empty", "absent_key", "unidentified_zero"), row)

    po = f"{s}.slv_api_football__player_observations"
    rows = q(conn, f"select team_block_ordinal, player_ordinal, player_ref, identity_state, stats_shape_state, minutes, minutes_state, rating, rating_state, rating_use_status, passes_accuracy, passes_accuracy_state, extra_stats_raw from {po} where fixture_id = %s order by 1, 2", F_AGREE)
    by = {(r[0], r[1]): r[2:] for r in rows}
    c.check("R1 players: six observations, nothing merged", len(rows) == 6, len(rows))
    p = by.get((0, 0), ())
    c.check("R1 player: 93 minutes kept (no cap), rating 7.25 exact, accuracy typed count, unregistered stats raw",
            p[:8] == (501, "resolved_ref", "shape_ok", 93, "positive", Decimal("7.25"), "positive", "rating_usable")
            and p[8:10] == (24, "positive") and p[10] == {"mystery": {"x": 1}}, p)
    p = by.get((0, 1), ())
    c.check("R1 player id 0, rating '0' kept and held as rating_zero_unresolved",
            p[:2] == (None, "unidentified_zero") and p[5:8] == (Decimal(0), "zero", "rating_zero_unresolved"), p)
    c.check("R1 player minutes 'abc' cast_failed; fractional minutes for an integer cast_failed; null id unresolved",
            by.get((0, 2), ())[3:5] == (None, "cast_failed") and by.get((0, 3), ())[1] == "unidentified_null"
            and by.get((0, 3), ())[3:5] == (None, "cast_failed"), (by.get((0, 2)), by.get((0, 3))))
    p = by.get((0, 4), ())
    c.check("R1 two statistics blocks -> held, nothing typed", p[2:5] == ("unexpected_block_count", None, "held_shape"), p)
    p = by.get((1, 0), ())
    c.check("R1 numeric accuracy 77 typed; null rating unknown", p[8:10] == (77, "positive") and p[7] == "rating_unknown", p)

    lg = one(conn, f"select count(*), count(*) filter (where season_start_date_state = 'cast_failed'), max(coverage_other_raw::text) filter (where season_year = 2026) from {s}.slv_api_football__leagues")
    c.check("R1 league seasons flattened; impossible start date cast_failed; other coverage raw",
            lg is not None and lg[:2] == (2, 1) and json.loads(lg[2]) == {"standings": True, "odds": False}, lg)
    n = one(conn, f"select count(*), count(distinct team_id) from {s}.slv_api_football__teams")
    c.check("R1 teams: three teams in one competition-season", n == (3, 3), n)

    # Football-Data
    m = f"{s}.slv_football_data__matches"
    rows = {r[0]: r[1:] for r in q(conn, f"select fd_record_key, fd_date, fd_date_state, fd_local_time_state, fd_clock_assumption_state, fd_dst_transition_day, fd_london_dublin_agree, fd_kickoff_utc_assumed_london, extra_columns_raw from {m}")}
    import datetime as dt
    r1 = rows.get("Alpha Town|Beta Town", ())
    c.check("R1 FD two-digit year resolved by season; clock kept; London candidate; unregistered and padding columns raw",
            r1[:3] == (dt.date(2025, 7, 22), "text_present", "text_present") and r1[3] == "assumed_unambiguous"
            and r1[6] == dt.datetime(2025, 7, 22, 14, 0, tzinfo=dt.timezone.utc)
            and r1[7] == {"Mystery": "keep-me"}, r1)
    c.check("R1 FD 26/10/2025 01:30 is ambiguous (DST day, no candidate)",
            rows.get("Alpha Town|Gamma Town", ())[3:7] == ("local_time_ambiguous", True, True, None), rows.get("Alpha Town|Gamma Town"))
    c.check("R1 FD 29/03/2026 01:30 does not exist in London",
            rows.get("Beta Town|Delta Town", ())[3:7] == ("local_time_nonexistent", True, True, None), rows.get("Beta Town|Delta Town"))
    c.check("R1 FD impossible date and time cast_failed, no candidate",
            rows.get("Delta Town|Alpha Town", ())[:4] == (None, "cast_failed", "cast_failed", "no_date"), rows.get("Delta Town|Alpha Town"))
    ts = f"{s}.slv_football_data__team_stats"
    rows = {(r[0], r[1]): r[2:] for r in q(conn, f"select fd_record_key, source_header, value, value_state from {ts}")}
    c.check("R1 FD team stats: zero kept, blank vs header absent distinct",
            rows.get(("Alpha Town|Beta Town", "HF")) == (Decimal(0), "zero")
            and rows.get(("Gamma Town|Delta Town", "HS")) == (None, "blank")
            and rows.get(("Gamma Town|Delta Town", "HxG")) == (None, "absent_key"), {k: v for k, v in rows.items() if k[1] in ("HF", "HS", "HxG")})
    od = f"{s}.slv_football_data__odds"
    rows = {(r[0], r[1]): r[2:] for r in q(conn, f"select fd_record_key, source_header, bookmaker_family, market, selection, phase, price, price_state, price_validity, line, line_state, ah_line_use, price_kind, pinnacle_period_state, excluded_from_default_benchmarks, benchmark_role from {od}")}
    a = "Alpha Town|Beta Town"
    c.check("R1 odds: exact price 2.375, phases pre_closing/closing, never opening",
            rows.get((a, "B365H"), ())[:7] == ("B365", "1x2", "home", "pre_closing", Decimal("2.375"), "positive", "valid_price")
            and rows.get((a, "B365CH"), ())[3] == "closing"
            and one(conn, f"select count(*) from {od} where phase not in ('pre_closing', 'closing')") == (0,), rows.get((a, "B365H")))
    c.check("R1 odds: AH price takes its phase line (AHh -0.25 pre-closing, AHCh -0.5 closing)",
            rows.get((a, "B365AHH"), ())[7:10] == (Decimal("-0.25"), "negative", "line_present")
            and rows.get((a, "PCAHH"), ())[7:10] == (Decimal("-0.5"), "negative", "line_present"), (rows.get((a, "B365AHH")), rows.get((a, "PCAHH"))))
    c.check("R1 odds: over/under line from header; Avg/Max aggregates; price 1.00 not_above_one; '1;5' cast_failed",
            rows.get((a, "B365>2.5"), ())[:4] == ("B365", "over_under", "over", "pre_closing")
            and rows.get((a, "B365>2.5"), ())[7:9] == (Decimal("2.5"), "from_header")
            and rows.get((a, "MaxH"), ())[10] == "market_aggregate" and rows.get((a, "AvgCH"), ())[13] == "default_market_reference"
            and rows.get((a, "PCAHH"), ())[6] == "not_above_one" and rows.get((a, "AvgCAHA"), ())[5:7] == ("cast_failed", None),
            {k: v for k, v in rows.items() if k[0] == a and k[1] in ("B365>2.5", "MaxH", "AvgCH", "PCAHH", "AvgCAHA")})
    g = "Gamma Town|Delta Town"
    c.check("R1 odds: Pinnacle before 2025-07-23 usable, on/after flagged and excluded; missing AH line held; blank cell is a blank row",
            rows.get((a, "PSH"), ())[11:13] == ("pinnacle_before_flagged_period", False)
            and rows.get((g, "PSH"), ())[11:13] == ("pinnacle_flagged_period", True)
            and rows.get((g, "B365AHH"), ())[9] == "held_missing_line"
            and rows.get((g, "B365D"), ())[5] == "blank"
            and rows.get(("Delta Town|Alpha Town", "PSCH"), ())[11:13] == ("pinnacle_period_unknown", True),
            {k: v for k, v in rows.items() if k[1] in ("PSH", "PSCH", "B365AHH", "B365D") and k[0] != "Beta Town|Delta Town"})
    fd_odds_recount(c, conn, s, "R1")
    b, z = "Beta Town|Delta Town", "Alpha Town|Gamma Town"
    c.check("R1 odds: one match's two phase lines stay apart (malformed or blank one, usable other); signed zero and negative prices",
            rows.get((z, "B365AHH"), ())[4:10] == (Decimal(0), "zero", "not_above_one", Decimal(0), "zero", "line_present")
            and rows.get((z, "B365AHA"), ())[4:7] == (Decimal("-2.5"), "negative", "not_above_one")
            and rows.get((z, "PCAHH"), ())[7:10] == (None, "cast_failed", "held_missing_line")
            and rows.get((z, "AvgCAHA"), ())[4:7] == (Decimal("1.0001"), "positive", "valid_price")
            and rows.get((b, "B365AHH"), ())[7:10] == (None, "blank", "held_missing_line")
            and rows.get((b, "PCAHH"), ())[7:10] == (Decimal("0.75"), "positive", "line_present"),
            {k: v for k, v in rows.items() if k[0] in (b, z) and "AH" in k[1]})
    hd = one(conn, f"select header_count, unregistered_headers, header_class_counts ->> 'odds_price', header_class_counts ->> 'padding' from {s}.slv_football_data__file_headers")
    c.check("R1 file headers classified; unregistered header listed", hd is not None and hd[1] == ["Mystery"] and hd[3] == "1", hd)

    # Reference
    ta = f"{s}.slv_reference__team_aliases"
    rows = {r[0]: r[1:] for r in q(conn, f"select fd_team_name, register_state, api_team_id, api_team_id_state, alias_status_valid, reviewed_at_state, observed_schema_version from {ta}")}
    c.check("R1 aliases active under the active declaration; bad id/date cast_failed; invalid enum flagged",
            rows.get("Alpha Town") == ("active", 700101, "positive", True, "text_present", 1)
            and rows.get("Beta Town", ())[1:5] == (None, "cast_failed", True, "cast_failed")
            and rows.get("Gamma Town", ())[3:5] == (False, "blank"), rows)
    asc = {r[0]: r[1:] for r in q(conn, f"select register_row_key, assessed_at_state, register_state from {s}.slv_reference__assessed_scopes")}
    c.check("R1 assessed_at needs a valid ISO instant with offset (date only, offset +99:99 cast_failed)",
            sorted(v[0] for v in asc.values()) == ["cast_failed", "cast_failed", "text_present"], asc)
    raw = one(conn, f"select assessed_at_raw #>> '{{}}', assessed_at from {s}.slv_reference__assessed_scopes where assessed_at_raw #>> '{{}}' like %s", "%+99:99")
    c.check("R1 impossible offset keeps its raw value, typed null", raw == ("2026-01-01T10:00:00+99:99", None), raw)
    rv = one(conn, f"select register_state, active_schema_version, observed_schema_version, observed_schema_version_raw from {s}.slv_reference__role_evidence")
    c.check("R1 schema_version beyond bigint is exact and the register active",
            rv == ("active", Decimal(HUGE_SCHEMA_VERSION), Decimal(HUGE_SCHEMA_VERSION), str(HUGE_SCHEMA_VERSION)), rv)
    rows = q(conn, f"select stat_type, stat_value_raw #>> '{{}}' = %s, stat_value, stat_value_state from {s}.slv_api_football__team_stats where fixture_id = %s and team_block_ordinal = 2 order by stat_ordinal", HUGE_DECIMAL, F_AGREE)
    c.check("R1 percent: '56' and bare 45 are percent_sign_missing and held; '56%' is 56; a 20000-digit decimal is cast_failed with raw kept",
            [r[0] for r in rows] == ["offsides", "passes_pct", "ball_possession", "passes_pct", "expected_goals"]
            and rows[1][2:] == (None, "percent_sign_missing") and rows[2][2:] == (None, "percent_sign_missing")
            and rows[3][2:] == (Decimal(56), "positive") and rows[4][1:] == (True, None, "cast_failed"),
            [(r[0], r[2], r[3]) for r in rows])
    sc = f"{s}.slv_api_football__fixture_scores"
    rows = {(r[0], r[1]): r[2:] for r in q(conn, f"select fixture_id, score_period, score_comparison, period_hold_reason, is_held from {sc} where fixture_id in (%s, %s)", F_HTDIFF, F_PENDIFF)}
    c.check("R1 HT and shootout conflicts with a newer detail: flagged per period, nothing held",
            rows.get((F_HTDIFF, "halftime")) == ("disagree", None, False)
            and rows.get((F_HTDIFF, "regulation")) == ("agree", None, False)
            and rows.get((F_PENDIFF, "shootout")) == ("disagree", None, False)
            and rows.get((F_PENDIFF, "after_extra_time_cumulative")) == ("agree", None, False), rows)
    fx = f"{s}.slv_api_football__fixtures"
    row = one(conn, f"select contributors -> 0 ->> 'check_basis', contributors -> 0 ->> 'last_check_snapshot_id' is not null, input_observation_fingerprint is not null, goals_outcome from {fx} where fixture_id = %s", F_AGREE)
    c.check("R1 contributors carry check basis and check snapshot; observation fingerprint present",
            row == ("record_last_successful_check", True, True, "agree"), row)
    fe = q(conn, f"select register_state, evidence_state_valid from {s}.slv_reference__feed_evidence")
    c.check("R1 feed evidence active", fe == [("active", True)], fe)
    other = one(conn, f"select count(*) from {s}.slv_reference__identity_mappings")
    c.check("R1 undeclared register model exists and is empty", other == (0,), other)
    ck = one(conn, f"select count(*) filter (where record_check_state = 'known'), count(*) from {s}.slv_api_football__record_checks")
    c.check("R1 every API record has a known last check", ck is not None and ck[0] == ck[1] > 0, ck)
    sc = one(conn, f"select scope_check_state, scope_last_complete_check_at is not null from {s}.slv_football_data__scope_checks where source_scope_key = 'ZA/2025'")
    c.check("R1 FD scope failure attribution is limited to its own key (no failures)",
            one(conn, f"select failure_attribution, same_key_failed_checks_since_complete from {s}.slv_football_data__scope_checks where source_scope_key = 'ZA/2025'")
            == ("same_logical_key_only", 0))
    c.check("R1 FD scope has a complete check", sc == ("complete_seen", True), sc)


def checks_round2(c: Checks, conn, s: str, r1: dict) -> None:
    fx = f"{s}.slv_api_football__fixtures"
    sc = f"{s}.slv_api_football__fixture_scores"
    rows = {(r[0], r[1]): r[2:] for r in q(conn, f"select fixture_id, score_period, score_comparison, period_hold_reason, is_held, score_hold_reason, list_score_pair_raw from {sc} where fixture_id in (%s, %s)", F_HTDIFF, F_PENDIFF)}
    c.check("R2 newer list with a different HT only: half time held, full time usable, no whole-fixture hold",
            rows.get((F_HTDIFF, "halftime"), ())[:4] == ("disagree", "newer_list_differs", True, None)
            and rows.get((F_HTDIFF, "halftime"), ())[4] == {"home_present": True, "home": 0, "away_present": True, "away": 0}
            and rows.get((F_HTDIFF, "regulation"), ())[:4] == ("agree", None, False, None), rows)
    c.check("R2 newer list with a different shootout only: shootout held, goals and regulation usable",
            rows.get((F_PENDIFF, "shootout"), ())[:3] == ("disagree", "newer_list_differs", True)
            and rows.get((F_PENDIFF, "after_extra_time_cumulative"), ())[:3] == ("agree", None, False)
            and rows.get((F_PENDIFF, "regulation"), ())[:3] == ("agree", None, False), rows)
    row = one(conn, f"select input_set_hash, input_observation_fingerprint from {fx} where fixture_id = %s", F_PREC)
    c.check("R2 unchanged list recheck: same value-version set hash, new observation fingerprint",
            row is not None and row[0] == r1["prec"][0] and row[1] != r1["prec"][1], row)
    row = one(conn, f"select contributor_count, input_set_hash <> %s, (select jsonb_agg(e) from jsonb_array_elements(contributors) e where e ->> 'role' = 'api_list_absent') from {fx} where fixture_id = %s", r1["absent"], F_ABSENT)
    absent = (row[2] or [{}])[0] if row else {}
    c.check("R2 absence transition is a contributor: no payload hash, scope-check basis, known time, new set hash",
            row is not None and row[0] == 2 and row[1] and absent.get("payload_hash") is None
            and absent.get("check_basis") == "scope_last_complete_check"
            and absent.get("last_checked_at") is not None and absent.get("version_id"), row)
    rs = one(conn, f"select scope_last_complete_check_at = scope_last_valid_check_at, scope_last_valid_check_at > %s from {s}.slv_reference__scope_checks where source_record_type = 'role_evidence'", r1["role_check"])
    c.check("R2 header-only register: its empty complete read is the last valid and last complete check", rs == (True, True), rs)
    ta = one(conn, f"select scope_last_valid_check_at = %s, scope_last_complete_check_at = %s, failure_attribution, same_key_failed_checks_since_complete from {s}.slv_reference__scope_checks where source_record_type = 'team_aliases'", r1["alias_check"], r1["alias_check"])
    c.check("R2 refused register read never freshens its scope; the failure is counted for its own key",
            ta == (True, True, "same_logical_key_only", 1), ta)
    row = one(conn, f"select status_short, status_class, referee_name_raw, recency_source, status_outcome, score_hold_reason, list_record_last_checked_at > detail_record_last_checked_at, list_version_first_observed_at < detail_version_first_observed_at from {fx} where fixture_id = %s", F_PREC)
    c.check("R2 unchanged list recheck is newer than the old detail: list status and referee win, detail kept, scores held",
            row == ("AWD", "awarded", "Ref A", "list", "detail_older_than_list", "detail_older_than_list", True, True), row)
    versions = one(conn, f"select count(*) from {s}.slv_api_football__fixture_versions where fixture_id = %s and source_record_type = 'fixture'", F_PREC)
    c.check("R2 the unchanged list check made no new version", versions == (1,), versions)
    row = one(conn, f"select list_record_state, detail_record_state, score_hold_reason from {fx} where fixture_id = %s", F_ABSENT)
    c.check("R2 fixture absent from the complete list: detail kept, held", row == ("absent_from_current_list", "current", "absent_from_current_list"), row)
    hist = q(conn, f"select version_change, payload_present, payload_hash is null from {s}.slv_api_football__fixture_versions where fixture_id = %s and source_record_type = 'fixture' order by version_seq", F_ABSENT)
    c.check("R2 history keeps the absent transition with no payload hash", hist == [("new", True, False), ("absent", False, True)], hist)
    mv = q(conn, f"select fd_record_key, version_change, is_current_version, fd_ft_home_goals from {s}.slv_football_data__match_versions where fd_record_key in ('Alpha Town|Beta Town', 'Delta Town|Alpha Town') order by 1, version_seq")
    c.check("R2 FD correction is a new version; removed row absent in history",
            mv == [("Alpha Town|Beta Town", "new", False, 2), ("Alpha Town|Beta Town", "changed", True, 3),
                   ("Delta Town|Alpha Town", "new", False, None), ("Delta Town|Alpha Town", "absent", True, None)], mv)
    cur = one(conn, f"select count(*), count(*) filter (where fd_record_key = 'Delta Town|Alpha Town') from {s}.slv_football_data__matches")
    c.check("R2 current FD matches exclude the absent record", cur == (5, 0), cur)
    odds = one(conn, f"select count(*) from {s}.slv_football_data__odds where fd_record_key = 'Delta Town|Alpha Town'")
    c.check("R2 no current odds for an absent match", odds == (0,), odds)
    fd_odds_recount(c, conn, s, "R2")

    ta = q(conn, f"select fd_team_name, register_state, is_active, observed_schema_version, active_schema_version from {s}.slv_reference__team_aliases order by 1")
    c.check("R2 changed declaration with a refused read: old rows held, not relabelled",
            ta == [("Alpha Town", "held_declaration_changed", False, 1, 2), ("Beta Town", "held_declaration_changed", False, 1, 2),
                   ("Gamma Town", "held_declaration_changed", False, 1, 2)], ta)
    fe = q(conn, f"select register_state, is_active, declaration_version_id is null from {s}.slv_reference__feed_evidence")
    c.check("R2 register removed from the manifest: rows kept but not active", fe == [("removed_from_manifest", False, True)], fe)
    asc = q(conn, f"select distinct register_state, observed_schema_version from {s}.slv_reference__assessed_scopes")
    c.check("R2 unchanged register stays active", asc == [("active", 1)], asc)
    bronze = one(conn, f"select count(*) from {s.replace('_silver', '_bronze')}.reference_versions where record_type = 'feed_evidence' and is_current and change <> 'absent'")
    c.check("R2 the removed register's rows are still current in Bronze (no absence inferred)", bronze == (1,), bronze)


def checks_round3(c: Checks, conn, s: str, before: dict) -> None:
    fx = f"{s}.slv_api_football__fixtures"
    row = one(conn, f"select list_record_state, score_hold_reason from {fx} where fixture_id = %s", F_ABSENT)
    c.check("R3 reappeared fixture is current again", row == ("current", None), row)
    hist = [r[0] for r in q(conn, f"select version_change from {s}.slv_api_football__fixture_versions where fixture_id = %s and source_record_type = 'fixture' order by version_seq", F_ABSENT)]
    c.check("R3 history new -> absent -> reappeared", hist == ["new", "absent", "reappeared"], hist)
    ta = q(conn, f"select fd_team_name, register_state, observed_schema_version, extra_columns_raw ->> 'note', version_change from {s}.slv_reference__team_aliases order by 1")
    c.check("R3 compatible read under the new declaration: aliases active again (cells changed; undeclared column raw)",
            ta == [("Alpha Town", "active", 2, "", "changed"), ("Beta Town", "active", 2, "fixed", "changed")], ta)
    asc = q(conn, f"select distinct register_state, observed_schema_version, active_schema_version, version_change from {s}.slv_reference__assessed_scopes")
    ids = {r[0] for r in q(conn, f"select version_id from {s}.slv_reference__assessed_scopes")}
    decl = {r[0] for r in q(conn, f"select declaration_version_id from {s}.slv_reference__assessed_scopes")}
    c.check("R3 manifest-only change: same row versions, new declaration version and schema version visible",
            asc == [("active", 2, 2, "new")] and ids == before["scope_ids"] and decl.isdisjoint(before["scope_decl"]), (asc, len(ids)))

# --- synthetic ledger edits (case tenant only) ---------------------------------------------

def copy_failed_fetch(conn, bronze: str, logical_key: str, fetched_at_sql: str) -> None:
    """Add a failed fetch row to a case tenant's Bronze ledger: a copy of an existing fetch row
    (all dlt columns included) with a new id, the given logical key and time, outcome
    http_error. Structural fixture for attribution only; never used on real data."""
    cols = [r[0] for r in q(conn, "select column_name from information_schema.columns where "
                            "table_schema = %s and table_name = 'api_football_fetches' order by ordinal_position", bronze)]
    override = {"fetch_id": "md5(random()::text)", "_dlt_id": "md5(random()::text)",
                "logical_key": "%s", "fetched_at": fetched_at_sql, "outcome": "'http_error'"}
    select = ", ".join(override.get(col, col) for col in cols)
    with conn.cursor() as cur:
        cur.execute(f"insert into {bronze}.api_football_fetches ({', '.join(cols)}) "
                    f"select {select} from {bronze}.api_football_fetches limit 1", (logical_key,))


def ledger_cases(c: Checks, conn, root: Path) -> None:
    """Unknown and tied check times, and failure attribution, on a synthetic ledger: a case
    tenant replayed normally, then edited in its own Bronze (records' check times, snapshot
    validity, covers, extra failed fetches), and rebuilt with dbt each time."""
    tenant = make_tenant(f"{PREFIX}_ledger", {"api_football"})
    work = root / "ledger"
    run_round(tenant, work, 1, 2, None)
    b, s = f"{tenant.id}_bronze", f"{tenant.id}_silver"
    fx = f"{s}.slv_api_football__fixtures"
    key = str(F_AGREE)

    def build(label: str) -> bool:
        code, out = run_dbt(tenant, work)
        c.check(f"ledger {label}: dbt build succeeds", code == 0, out[-1500:])
        return code == 0

    def row():
        return one(conn, f"select recency_source, list_record_last_checked_at is null, detail_record_last_checked_at is null, "
                         f"unknown_required_contributor_count, oldest_contributor_last_checked_at is null from {fx} where fixture_id = %s", F_AGREE)

    with conn.cursor() as cur:  # tie: the list record checked at exactly the detail's time
        cur.execute(f"update {b}.api_football_records set fetched_at = (select max(fetched_at) from {b}.api_football_records "
                    f"where record_type = 'fixture_detail' and record_key = %s) where record_type = 'fixture' and record_key = %s", (key, key))
    if build("tie"):
        r = row()
        c.check("ledger tie: equal successful check times -> detail", r == ("detail", False, False, 0, False), r)
    with conn.cursor() as cur:  # the detail's only snapshot is no longer valid: its check is unknown
        cur.execute(f"update {b}.api_football_snapshots set valid = false where snapshot_id in (select snapshot_id from "
                    f"{b}.api_football_records where record_type = 'fixture_detail' and record_key = %s)", (key,))
    if build("unknown detail check"):
        r = row()
        c.check("ledger unknown detail check: a known list check outranks it; freshness null, one unknown",
                r == ("list", False, True, 1, True), r)
        st = one(conn, f"select record_check_state from {s}.slv_api_football__record_checks where source_record_type = 'fixture_detail' and source_record_key = %s", key)
        c.check("ledger unknown detail check: record check state unknown (not filled)", st == ("unknown",), st)
    with conn.cursor() as cur:  # restore the detail; now the list snapshot is the invalid one
        cur.execute(f"update {b}.api_football_snapshots set valid = true where snapshot_id in (select snapshot_id from "
                    f"{b}.api_football_records where record_type = 'fixture_detail' and record_key = %s)", (key,))
        cur.execute(f"update {b}.api_football_snapshots set valid = false where snapshot_id in (select snapshot_id from "
                    f"{b}.api_football_records where record_type = 'fixture' and record_key = %s)", (key,))
    if build("unknown list check"):
        r = row()
        c.check("ledger unknown list check: the known detail check wins; freshness null, one unknown",
                r == ("detail", True, False, 1, True), r)
    with conn.cursor() as cur:  # restore; drop the teams list coverage; add failed fetches
        cur.execute(f"update {b}.api_football_snapshots set valid = true")
        cur.execute(f"update {b}.api_football_snapshots set covers = '[]'::jsonb where logical_key like 'teams/%%'")
    detail_key = one(conn, f"select logical_key from {b}.api_football_snapshots s join {b}.api_football_records r using (snapshot_id) "
                           f"where r.record_type = 'fixture_detail' and r.record_key = %s", key)[0]
    copy_failed_fetch(conn, b, detail_key, "now()")
    copy_failed_fetch(conn, b, detail_key + "/another-batch", "now()")
    copy_failed_fetch(conn, b, "teams/league=7001/season=2026", "now()")
    if build("attribution"):
        r = one(conn, f"select failure_attribution, same_key_failed_checks_since_complete from {s}.slv_api_football__scope_checks "
                      f"where source_record_type = 'fixture_detail' and source_scope_key = %s", f"fixture={key}")
        c.check("ledger attribution: only the failure with the scope's own key is counted (a changed batch key is not)",
                r == ("same_logical_key_only", 1), r)
        r = one(conn, f"select failure_attribution, same_key_failed_checks_since_complete, same_key_last_failed_check_at, "
                      f"scope_check_state, scope_last_valid_check_at is not null from {s}.slv_api_football__scope_checks "
                      f"where source_record_type = 'team'")
        c.check("ledger attribution: a scope never seen complete has unknown attribution and null counts, not zero",
                r == ("unknown_no_complete_check", None, None, "never_complete", True), r)


def static_manifest_checks(c: Checks) -> None:
    """After the Dagster runs of the smoke test (mixed-source tenants), the code location's
    static manifest is still the complete one, and dbt wrote each run to its own target."""
    project = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform"))
    manifest = json.loads((project / "target" / "manifest.json").read_text(encoding="utf-8"))
    models = [n for n in manifest["nodes"].values() if n["resource_type"] == "model"]
    required = {s for n in models for s in n["config"]["meta"]["plumber"]["requires_sources"]}
    c.check("static manifest still lists every model of every source (nothing disabled)",
            not manifest.get("disabled") and {"api_football", "football_data", "reference", "synthetic"} <= required
            and all(n["config"].get("enabled", True) for n in models), len(models))
    runs = [d.name for d in (project / "target").iterdir() if d.is_dir() and d.name.startswith("dbt_models")]
    c.check("Dagster dbt runs used their own target folders (target/<group>-<run>-<id>)",
            len(runs) > 0, sorted(runs)[:4])


def schema_has(conn, schema: str) -> bool:
    return one(conn, "select count(*) from pg_namespace where nspname = %s", schema) == (1,)


def main() -> int:
    os.environ[KEY_ENV] = KEY
    c = Checks()
    conn = connect()
    conn.autocommit = True
    with tempfile.TemporaryDirectory(prefix="silver-cases-") as tmp:
        root = Path(tmp)
        # Mixed-source tenants: only their own models are built.
        # the reference-only tenant also gets the reference-only registry field rules and
        # their normalised lineage (they read nothing but the reference source)
        audit = ("assessments", "population_members", "populations", "coverage", "entries",
                 "entry_lineage", "rule_impact", "dataset_impact")
        ref_extra = {"slv_football__registry_fields", "slv_lineage__registry_contributors",
                     "slv_football__registry_field_sets", "slv_lineage__registry_parents"} | {
            f"slv_audit__ref__{x}" for x in audit}
        # API-only and FD-only tenants also get their own source set's derived lineage and audit set
        api_extra = {"slv_lineage__api_contributors"} | {f"slv_audit__api__{x}" for x in audit}
        fd_extra = {"slv_lineage__fd_contributors"} | {f"slv_audit__fd__{x}" for x in audit}
        expect = {f"{PREFIX}_api": ("api_football", 13, api_extra), f"{PREFIX}_fd": ("football_data", 8, fd_extra),
                  f"{PREFIX}_ref": ("reference", 12, ref_extra)}
        for tid, (source, n, extra) in expect.items():
            tenant = make_tenant(tid, {source})
            run_round(tenant, root / tid, 1, 2, 2)
            code, out = run_dbt(tenant, root / tid)
            got = tables(conn, f"{tid}_silver")
            own = {t for t in got if t.startswith(f"slv_{source}__")}
            c.check(f"{tid[len(PREFIX) + 1:]}: dbt build succeeds with only {source} enabled", code == 0, out[-1500:])
            c.check(f"{tid[len(PREFIX) + 1:]}: exactly the {n} {source} Silver tables (and its source-set models), no other source's",
                    len(own) == n and got - own == extra, sorted(got))
            c.check(f"{tid[len(PREFIX) + 1:]}: no Gold schema", not schema_has(conn, f"{tid}_gold"))
        cold_concurrent_case(c, conn, root)
        none = make_tenant(f"{PREFIX}_none", set())
        code, out = run_dbt(none, root / "none")
        c.check("no-source tenant: dbt with no enabled source succeeds and creates no schema",
                code == 0 and not schema_has(conn, f"{none.id}_silver")
                and not schema_has(conn, f"{none.id}_bronze"), out[-800:])

        static_manifest_checks(c)
        ledger_cases(c, conn, root)

        full = make_tenant(f"{PREFIX}_full", {"api_football", "football_data", "reference"})
        work = root / "full"
        silver = f"{full.id}_silver"
        run_round(full, work, 1, 2, 2)
        code, out = run_dbt(full, work)
        c.check("full R1: dbt build (models and tests) succeeds", code == 0, out[-3000:])
        r1: dict = {}
        if code == 0:
            checks_round1(c, conn, silver)
            fxs = f"{silver}.slv_api_football__fixtures"
            r1 = {"prec": one(conn, f"select input_set_hash, input_observation_fingerprint from {fxs} where fixture_id = %s", F_PREC),
                  "absent": one(conn, f"select input_set_hash from {fxs} where fixture_id = %s", F_ABSENT)[0],
                  "role_check": one(conn, f"select scope_last_valid_check_at from {silver}.slv_reference__scope_checks where source_record_type = 'role_evidence'")[0],
                  "alias_check": one(conn, f"select scope_last_valid_check_at from {silver}.slv_reference__scope_checks where source_record_type = 'team_aliases'")[0]}
        run_round(full, work, 2, 4, 5)
        code, out = run_dbt(full, work)
        c.check("full R2: dbt build succeeds", code == 0, out[-3000:])
        before = {}
        if code == 0:
            checks_round2(c, conn, silver, r1)
            before = {"scope_ids": {r[0] for r in q(conn, f"select version_id from {silver}.slv_reference__assessed_scopes")},
                      "scope_decl": {r[0] for r in q(conn, f"select declaration_version_id from {silver}.slv_reference__assessed_scopes")}}
        run_round(full, work, 3, 6, None)
        code, out = run_dbt(full, work)
        c.check("full R3: dbt build succeeds", code == 0, out[-3000:])
        if code == 0 and before:
            checks_round3(c, conn, silver, before)
        leak = one(conn, "select count(*) from information_schema.tables where table_schema like %s",
                   PREFIX + "\\_%\\_gold")
        c.check("only the full three-source case has the declared Gold outcome projection",
                leak == (1,) and tables(conn, f"{full.id}_gold") == {"fct_fixture_outcome"}, leak)
    conn.close()
    print(f"\nsilver cases: {c.passed} passed, {len(c.failed)} failed")
    for name in c.failed:
        print(f"  failed: {name}")
    return 0 if not c.failed else 1


if __name__ == "__main__":
    sys.exit(main())
