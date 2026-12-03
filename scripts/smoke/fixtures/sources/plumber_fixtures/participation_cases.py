"""Synthetic participation, measurement, event and rollup cases, built by real acquisition, replay
and dbt on Postgres (catalogue models 32-40 and the registry gates).

Every identifier, name, date and number here is invented and means nothing: no provider data,
no real tenant, no private register. The field registry rows are SYNTHETIC examples in the
register's generic schema (ids SYN-*, scope set syn_scopes); they are not the private
registry and carry none of its rows, ids or season lists.

What: one case tenant (`<random prefix>_pt`, api_football + football_data + reference), two
      rounds: round 1 all sources; round 2 reference only (a role evidence row retired, an
      identity mapping changed). Checks: id 0 and identical observations kept; same id for two
      teams; XI + bench once; unused bench vs card-only vs true substitute; minutes 0 with an
      appearance, > 90 FT and AET; nominal forward verified as emergency keeper (from_minute
      unknown) and the retired/invalid evidence cases; saves observed/inferred 0/contradiction,
      multiple keepers; passes 147/160, zero/missing denominator, numerator > denominator;
      rating 7.25 / 0 / null / signed; assessed vs unregistered cohort; registry vocabulary,
      predicate and usable-state holds; percent with and without the % sign; decimal prices in
      and out of a registered season; feed missing/empty/usable/verified-empty; 45+3, 90+7,
      120+2, unknown minute, PEN 120+1 ambiguity and shootout markers; duplicates and rescinded
      cards; unresolved actor team counts; own-goal/assist holds; rollups complete, incomplete,
      held and by construction; no empirical fill; lineage of every derived row.
    Prints one line per check; exits 1 on any failure.
Why: docs/contracts/silver-cleaning.md (participation stage) proven on Postgres with Bronze from
    the real pipeline (docs/adr/0015-test-isolation-and-empty-catalogue.md: synthetic only).
Component: smoke stack only; `just smoke` runs `python -m plumber_fixtures.participation_cases`
    in the dagster-code container after the conformed cases.
Used by: justfile (smoke).
Uses: plumber.ingest, plumber.sources, plumber.tenants, plumber.transform; helpers of
    plumber_fixtures.silver_cases and plumber_fixtures.conformed_cases.
"""

from __future__ import annotations

import os
import sys
import tempfile
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx

from plumber.ingest import ingest_source
from plumber.sources.acquire import acquire_source
from plumber.sources.cache import SourceCache
from plumber.tenants import PlatformDefaults, Tenant, build_tenant
from plumber_fixtures.conformed_cases import API_BASE, FD_BASE, PREFIX, csv_text, dbt, ts
from plumber_fixtures.silver_cases import KEY, KEY_ENV, REGISTRY, Checks, Clock, api_envelope, connect, one, q

L5, L6, SEASON = 7106, 7107, 2026
L7 = 7108  # a list scope that (wrongly) also lists P14: the same fixture id in two list scopes
H, A = 710601, 710602  # teams of L5
H6, A6 = 710701, 710702  # teams of L6 (not in the assessed scope set)
# players (invented ids)
GK1, D1, F1, S1, GK2, TWO = 81001, 81002, 81003, 81004, 81005, 89999
AG, AF1, AD, AB1, AB2, AS, AC = 82001, 82002, 82003, 82004, 82005, 82006, 82007
P = {n: 7106000 + n for n in range(1, 9)}
P9 = 7107001
P10 = 7106009
TR = 81007  # plays for H in P1 and for A in P2 (a transfer within the season)
# shared use context cases (each: GK1 null saves, team saves 0, one goal):
#   P12 absent from the complete list in round 2; P13 newer list status (AET) than its detail (FT)
#   in round 2; P14 the same fixture id in two list scopes; P15 open status dispute; P16 open
#   orientation-only flag; P17 an unusable status discrepancy row (review unknown)
P12, P13, P14, P15, P16, P17 = 7106012, 7106013, 7106014, 7106015, 7106016, 7106017
P11 = 7106011  # rollup identified 430 + anonymous 20 vs team 450; integer-limit pass ratio
BIG = 2147483647


def stat(minutes=None, number=None, position=None, rating=None, saves=None, conceded=None, passes_total=None,
         passes_acc=None, shots_total=None, yellow=None, red=None, substitute=False, goals=None) -> dict:
    return {"games": {"minutes": minutes, "number": number, "position": position, "rating": rating,
                      "captain": False, "substitute": substitute},
            "offsides": None, "shots": {"total": shots_total, "on": None},
            "goals": {"total": goals, "conceded": conceded, "assists": None, "saves": saves},
            "passes": {"total": passes_total, "key": None, "accuracy": passes_acc},
            "tackles": {"total": None, "blocks": None, "interceptions": None},
            "duels": {"total": None, "won": None}, "dribbles": {"attempts": None, "success": None, "past": None},
            "fouls": {"drawn": None, "committed": None}, "cards": {"yellow": yellow, "red": red},
            "penalty": {"won": None, "commited": None, "scored": None, "missed": None, "saved": None}}


def pl(pid, name, s: dict | None) -> dict:
    return {"player": {"id": pid, "name": name}, "statistics": [s] if s is not None else []}


def slot(pid, pos, number=1):
    return {"player": {"id": pid, "name": f"P{pid}", "number": number, "pos": pos, "grid": None}}


def evt(elapsed, extra, team, player, type_, detail, assist=None, comments=None):
    return {"time": {"elapsed": elapsed, "extra": extra}, "team": {"id": team, "name": f"T{team}"},
            "player": {"id": player, "name": None if player is None else f"P{player}"},
            "assist": {"id": assist, "name": None}, "type": type_, "detail": detail, "comments": comments}


def team_stats(team, saves, possession, passes_pct, shots_total=5, shots_on=2, yellow=1, red=0, total_passes=400,
               accurate=350, offsides=1, free_kicks=3):
    vals = {"Goalkeeper Saves": saves, "Ball Possession": possession, "Passes %": passes_pct,
            "Total Shots": shots_total, "Shots on Goal": shots_on, "Yellow Cards": yellow, "Red Cards": red,
            "Total passes": total_passes, "Passes accurate": accurate, "Offsides": offsides, "Free Kicks": free_kicks,
            "Blocked Shots": 1}
    return {"team": {"id": team, "name": f"T{team}"}, "statistics": [{"type": k, "value": v} for k, v in vals.items()]}


def fixture_body(fid, league, home, away, status, kick, *, detail: bool, events=None, lineups=None, players=None,
                 statistics=None, ht=(0, 0), ft=(1, 0), et=(None, None), pen=(None, None)) -> dict:
    pair = lambda p: {"home": p[0], "away": p[1]}  # noqa: E731
    body = {"fixture": {"id": fid, "referee": None, "timezone": "UTC",
                        "date": datetime.fromtimestamp(kick, UTC).isoformat(), "timestamp": kick,
                        "venue": {"id": None, "name": None, "city": None},
                        "status": {"long": status, "short": status, "elapsed": 90, "extra": None}},
            "league": {"id": league, "name": "Case League", "season": SEASON, "round": "Regular Season - 1"},
            "teams": {"home": {"id": home, "name": f"T{home}", "winner": None},
                      "away": {"id": away, "name": f"T{away}", "winner": None}},
            "goals": pair(ft), "score": {"halftime": pair(ht), "fulltime": pair(ft), "extratime": pair(et),
                                         "penalty": pair(pen)}}
    if detail:
        body.update(events=[] if events is None else events, lineups=lineups or [], statistics=statistics or [],
                    players=players or [])
        if events == "absent":
            del body["events"]
    return body


def p1_detail() -> dict:
    lineups = [
        {"team": {"id": H, "name": "TH"}, "formation": "4-4-2", "coach": {"id": 0, "name": None},
         "startXI": [slot(GK1, "G"), slot(D1, "D"), slot(F1, "F"), slot(0, "M"), slot(TWO, "M")],
         "substitutes": [slot(S1, "M"), slot(GK2, "G"), slot(D1, "D"), slot(0, "D")]},
        {"team": {"id": A, "name": "TA"}, "formation": "4-3-3", "coach": {"id": 7, "name": "C"},
         "startXI": [slot(AG, "G"), slot(AF1, "F"), slot(AD, "D"), slot(TWO, "D")],
         "substitutes": [slot(AB1, "M"), slot(AB2, "M"), slot(AS, "F")]},
    ]
    players = [
        {"team": {"id": H, "name": "TH"}, "players": [
            pl(GK1, "GK1", stat(minutes=90, position="G", rating="6.8", saves=None, conceded=0)),
            pl(D1, "D1", stat(minutes=93, position="D", rating="7.25", passes_total=160, passes_acc="147", conceded=0,
                              goals=1, yellow=2, red=1)),
            pl(F1, "F1", stat(minutes=0, position="F", rating="0", goals=0)),
            pl(S1, "S1", stat(minutes=25, position="M", rating=None, passes_total=0, passes_acc=0)),
            pl(0, "Anon", stat(minutes=10, position="M")),
            pl(0, "Anon", stat(minutes=10, position="M")),
            pl(TWO, "Two", stat(minutes=90, position="M", rating="-0.5")),
            pl(TR, "Tr", stat(minutes=15, position="M")),
        ]},
        {"team": {"id": A, "name": "TA"}, "players": [
            pl(AG, "AG", stat(minutes=60, position="G", saves=1, conceded=1)),
            pl(AF1, "AF1", stat(minutes=90, position="F", saves=2, conceded=0)),
            pl(AD, "AD", stat(minutes=90, position="D", passes_total=10, passes_acc=12, shots_total=1)),
            pl(AS, "AS", stat(minutes=30, position="F", rating=None)),
            pl(TWO, "Two", stat(minutes=90, position="D")),
        ]},
    ]
    events = [
        evt(45, 3, H, F1, "Goal", "Normal Goal"),
        evt(90, 7, H, D1, "Goal", "Normal Goal"),
        evt(80, None, H, None, "Goal", "Normal Goal"),
        evt(30, None, H, D1, "Card", "Yellow Card"),
        evt(60, None, H, D1, "Card", "Yellow Card"),
        evt(61, None, H, D1, "Card", "Red Card"),
        evt(70, None, H, GK1, "Card", "Yellow Card"),
        evt(70, None, H, GK1, "Card", "Yellow Card"),
        evt(75, None, H, S1, "Card", "Yellow Card", comments="Rescinded Card"),
        evt(50, None, A, AB2, "Card", "Yellow Card"),
        evt(55, None, A, AC, "Card", "Yellow Card"),  # card only: no slot, no statistics row
        evt(65, None, A, AD, "subst", "Substitution 1", assist=AS),
        evt(88, None, H, AD, "Goal", "Own Goal"),
    ]
    return fixture_body(P[1], L5, H, A, "FT", ts(2026, 9, 5, 15), detail=True, events=events, lineups=lineups,
                        players=players, statistics=[team_stats(H, 0, "56%", "88"), team_stats(A, 3, "44%", "81%")],
                        ft=(3, 0))


def ctx_body(fid: int, kick: int, session: int) -> dict:
    """An otherwise ordinary completed fixture: GK1 (start XI, null saves), team saves 0, a goal."""
    status = "AET" if (fid == P13 and session >= 2) else "FT"
    return fixture_body(fid, L5, H, A, status, kick, detail=True,
                        events=[evt(10, None, H, D1, "Goal", "Normal Goal")],
                        lineups=[{"team": {"id": H, "name": "TH"}, "formation": "4-4-2", "coach": {"id": 0, "name": None},
                                  "startXI": [slot(GK1, "G"), slot(D1, "D")], "substitutes": []}],
                        players=[{"team": {"id": H, "name": "TH"}, "players": [
                            pl(GK1, "GK1", stat(minutes=90, position="G", saves=None)),
                            pl(D1, "D1", stat(minutes=90, position="D"))]}],
                        statistics=[team_stats(H, 0, "50%", "80%"), team_stats(A, 1, "50%", "80%")])


def details(session: int) -> dict[int, dict]:
    k = ts(2026, 9, 12, 15)
    return {
        P[1]: p1_detail(),
        # AET: ET goal at 105 and 120+2, regulation goal at 90+4
        P[2]: fixture_body(P[2], L5, H, A, "AET", k, detail=True, ft=(1, 1), et=(1, 0), events=[
            evt(90, 4, H, D1, "Goal", "Normal Goal"), evt(105, None, A, AF1, "Goal", "Normal Goal"),
            evt(120, 2, H, F1, "Goal", "Normal Goal")],
            # H: observed team saves 0, keeper GK1 null but keeper GK2 positive -> contradiction
            statistics=[team_stats(H, 0, "50%", "80%"), team_stats(A, 1, "50%", "80%")],
            players=[{"team": {"id": H, "name": "TH"}, "players": [
                         pl(D1, "D1", stat(minutes=120, position="D", passes_total=None, passes_acc=5)),
                         pl(GK1, "GK1", stat(minutes=120, position="G", saves=None)),
                         pl(GK2, "GK2", stat(minutes=30, position="G", saves=1))]},
                     {"team": {"id": A, "name": "TA"}, "players": [pl(TR, "Tr", stat(minutes=90, position="M"))]}]),
        # PEN: shootout-marked penalties, an unmarked goal at 120+1 (ambiguous)
        P[3]: fixture_body(P[3], L5, H, A, "PEN", k + 7 * 86400, detail=True, ft=(0, 0), et=(1, 1), pen=(4, 3), events=[
            evt(30, None, H, D1, "Goal", "Normal Goal"), evt(100, None, A, AF1, "Goal", "Normal Goal"),
            evt(120, 1, H, F1, "Goal", "Penalty"),
            evt(120, None, H, D1, "Goal", "Penalty", comments="Penalty Shootout"),
            evt(120, None, A, AD, "Goal", "Missed Penalty", comments="Penalty Shootout")]),
        # usable feed shape but an empty array without evidence; and with reviewed evidence
        P[4]: fixture_body(P[4], L5, H, A, "FT", k + 14 * 86400, detail=True, events=[]),
        P[5]: fixture_body(P[5], L5, H, A, "FT", k + 21 * 86400, detail=True, events=[]),
        # unknown minute (all scopes held) and FT event at 95 (inconsistent)
        P[6]: fixture_body(P[6], L5, H, A, "FT", k + 28 * 86400, detail=True, events=[
            evt(None, None, H, D1, "Goal", "Normal Goal"), evt(95, None, A, AD, "Card", "Yellow Card"),
            evt(20, None, A, AD, "Card", "Red Card")]),
        # team unknown, unrecognised detail, a shootout marker on an FT fixture
        P[7]: fixture_body(P[7], L5, H, A, "FT", k + 35 * 86400, detail=True, events=[
            evt(10, None, None, D1, "Card", "Yellow Card"), evt(20, None, H, D1, "Goal", "Goal cancelled"),
            evt(30, None, H, F1, "Goal", "Penalty", comments="Penalty Shootout"),
            evt(40, None, A, AD, "subst", "Substitution 1", assist=AS)]),
        # completed, events key absent (whole feed missing)
        P10: fixture_body(P10, L5, H, A, "FT", k + 49 * 86400, detail=True, events="absent"),
        # not started
        P[8]: fixture_body(P[8], L5, H, A, "NS", k + 42 * 86400, detail=True, events="absent"),
        # another competition-season, outside the assessed scope set
        P11: fixture_body(P11, L5, H, A, "FT", k + 56 * 86400, detail=True, events=[],
                          statistics=[team_stats(H, 1, "50%", "80%", total_passes=450), team_stats(A, 1, "50%", "80%")],
                          players=[{"team": {"id": H, "name": "TH"}, "players": [
                                       pl(D1, "D1", stat(minutes=90, position="D", passes_total=200)),
                                       pl(F1, "F1", stat(minutes=90, position="F", passes_total=230)),
                                       pl(0, "Anon", stat(minutes=90, position="M", passes_total=20))]},
                                   {"team": {"id": A, "name": "TA"}, "players": [
                                       pl(AD, "AD", stat(minutes=90, position="D", passes_total=BIG, passes_acc=BIG))]}]),
        **{fid: ctx_body(fid, k + (60 + i) * 86400, session) for i, fid in enumerate((P12, P13, P14, P15, P16, P17))},
        P9: fixture_body(P9, L6, H6, A6, "FT", k, detail=True, events=[evt(10, None, H6, 83001, "Card", "Yellow Card")],
                         players=[{"team": {"id": H6, "name": "T6"}, "players": [
                             pl(83001, "Q", stat(minutes=90, position="M", passes_total=50, passes_acc=40, rating="7.1"))]}],
                         statistics=[team_stats(H6, 0, "60%", "70%")]),
    }


def api_transport(session: int) -> httpx.MockTransport:
    det = details(session)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.headers.get("x-apisports-key") != KEY:
            return httpx.Response(200, json={"errors": {"token": "missing"}, "response": []})
        path = request.url.path.rsplit("/", 1)[-1]
        qp = dict(request.url.params)
        headers = {"x-ratelimit-requests-remaining": "7000"}
        if path == "status":
            body = {"errors": [], "response": {"subscription": {"active": True, "plan": "Case", "end": "2099-01-01"},
                                               "requests": {"current": 1, "limit_day": 7500}}}
        elif path == "leagues":
            lid = int(qp["id"])
            body = api_envelope("leagues", qp, [{
                "league": {"id": lid, "name": "Case League", "type": "League"},
                "country": {"name": "Nowhere", "code": None},
                "seasons": [{"year": SEASON, "start": "2026-08-01", "end": "2027-05-30", "current": True,
                             "coverage": {"fixtures": {"events": True, "lineups": True,
                                                       "statistics_fixtures": True, "statistics_players": True}}}]}])
        elif path == "teams":
            lid = int(qp["league"])
            ids = (H, A) if lid == L5 else (H6, A6)
            body = api_envelope("teams", qp, [{"team": {"id": i, "name": f"T{i}", "code": None, "country": "Nowhere",
                                                        "founded": None, "national": False}, "venue": {"id": None}}
                                              for i in ids])
        elif path == "fixtures" and "ids" in qp:
            want = {int(i) for i in qp["ids"].split("-")}
            body = api_envelope("fixtures", qp, [b for i, b in det.items() if i in want
                                                 and not (i == P13 and session >= 2)])
        elif path == "fixtures":
            lid = int(qp["league"])
            items = []
            for i, b in det.items():
                if i == P12 and session >= 2:
                    continue  # absent from the complete list from round 2 on (its detail stays)
                if b["league"]["id"] == lid or (i == P14 and lid == L7):
                    lst = {k: v for k, v in b.items() if k not in ("events", "lineups", "statistics", "players")}
                    items.append(lst)
            body = api_envelope("fixtures", qp, items)
        else:
            return httpx.Response(404, text="not found")
        return httpx.Response(200, json=body, headers=headers)
    return httpx.MockTransport(handler)


FD_HEADER = ["Div", "Date", "Time", "HomeTeam", "AwayTeam", "FTHG", "FTAG", "FTR", "HTHG", "HTAG", "HS", "AS",
             "HST", "AST", "B365H", "PSH", "AvgH", "B365AHH", "AHh"]
FD_H, FD_A = f"T{H}", f"T{A}"  # the FD file spells the L5 teams exactly as the API team list


def fd_transport() -> httpx.MockTransport:
    rows = [  # P1 (linked): API H shots 5 = HS 5; API A shots 5 vs AS blank; HST 2 = API shots on goal 2
            ["ZK", "05/09/2026", "15:00", FD_H, FD_A, "3", "0", "H", "1", "0", "5", "", "2", "6", "2.10", "1.95", "2.05", "1.90", "-0.25"],
            # inconsistent FD row: FTR A with 1-0, half time 2 > full time 1, HST 6 > HS 4
            ["ZK", "12/09/2026", "15:00", "Home Z", "Away W", "1", "0", "A", "2", "0", "4", "4", "6", "1", "0.95", "", "1.00", "2.00", ""]]
    text = ",".join(FD_HEADER) + "\r\n" + "".join(",".join(r) + "\r\n" for r in rows)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/2627/ZK.csv"):
            return httpx.Response(200, content=text.encode(), headers={"content-type": "text/csv"})
        return httpx.Response(404, text="not found")
    return httpx.MockTransport(handler)


# --- synthetic reference registers -------------------------------------------------------------

REG_COLS = ["registry_id", "registry_version", "provider", "record_type", "source_path", "alias_family",
            "silver_model", "silver_column", "typed_target", "unit", "value_kind", "allowed_states",
            "usable_states", "definition_status", "use_status", "scope_predicate", "relationship_rules",
            "evidence_ref", "inventory_ref", "note"]
API = "provider = 'api_football' AND source_record_type = 'fixture_detail'"
ASSESSED = API + " AND in_assessed_scope('syn_scopes')"
NUM = "zero|positive|negative|null|absent_key|cast_failed"


def reg_rows(session: int = 1) -> list[list[Any]]:
    rows: list[list[Any]] = []
    saves_use = {3: "held_definition", 4: "held_cohort"}.get(session, "role_restricted")

    def add(rid, provider, rtype, path, target, unit, kind, allowed, usable, definition, use, pred):
        rows.append([rid, 2, provider, rtype, path, "none", "doc_only", "doc_only", target, unit, kind, allowed,
                     usable, definition, use, pred, "", "syn", "syn", "synthetic example"])

    pp = "players[].players[].statistics[0]."
    add("SYN-P-01", "api_football", "fixture_detail", pp + "games.minutes", "integer", "minutes", "measure", NUM, "zero|positive", "provider_stated", "standard", ASSESSED)
    add("SYN-P-02", "api_football", "fixture_detail", pp + "games.rating", "numeric", "rating_unverified_scale", "model_estimate", NUM, "positive|negative", "provider_model_estimate", "standard", ASSESSED)
    add("SYN-P-03", "api_football", "fixture_detail", pp + "goals.saves", "integer", "saves", "measure", NUM, "zero|positive", "provider_stated", saves_use, ASSESSED)
    add("SYN-P-04", "api_football", "fixture_detail", pp + "goals.conceded", "integer", "goals", "measure", NUM, "zero|positive", "provider_stated", "role_restricted", ASSESSED)
    add("SYN-P-05", "api_football", "fixture_detail", pp + "passes.total", "integer", "passes", "measure", NUM, "zero|positive", "provider_stated", "standard", ASSESSED)
    add("SYN-P-06", "api_football", "fixture_detail", pp + "passes.accuracy", "integer", "passes", "measure", NUM, "zero|positive", "inferred_from_reconciliation", "inferred", ASSESSED)
    add("SYN-P-07", "api_football", "fixture_detail", pp + "shots.total", "integer", "shots", "measure", NUM, "zero|positive", "unknown", "held_cohort", ASSESSED)
    add("SYN-P-08", "api_football", "fixture_detail", pp + "cards.yellow", "integer", "cards", "measure", NUM, "zero|positive", "provider_stated", "standard", ASSESSED)
    add("SYN-P-09", "api_football", "fixture_detail", pp + "cards.red", "integer", "cards", "measure", NUM, "zero|positive", "provider_stated", "standard", ASSESSED)
    add("SYN-P-10", "api_football", "fixture_detail", pp + "offsides", "integer", "count", "measure", NUM, "zero|positive", "provider_stated", "standard", ASSESSED)
    add("SYN-P-12", "api_football", "fixture_detail", pp + "goals.total", "integer", "goals", "measure", NUM, "zero|positive", "provider_stated", "standard", ASSESSED)
    add("SYN-P-11", "api_football", "fixture_detail", pp + "shots.on", "integer", "shots", "measure", NUM, "zero|positive", "provider_stated", "standard", ASSESSED)
    ts_ = "statistics[].statistics[type='{}'].value"
    for rid, t, unit, use in [("SYN-T-01", "Goalkeeper Saves", "saves", "standard"), ("SYN-T-02", "Total Shots", "shots", "standard"),
                              ("SYN-T-03", "Shots on Goal", "shots", "standard"), ("SYN-T-04", "Yellow Cards", "cards", "standard"),
                              ("SYN-T-05", "Red Cards", "cards", "standard"), ("SYN-T-06", "Total passes", "passes", "standard"),
                              ("SYN-T-07", "Passes accurate", "passes", "standard")]:
        add(rid, "api_football", "fixture_detail", ts_.format(t), "integer", unit, "measure", NUM, "zero|positive", "provider_stated", use, ASSESSED)
    add("SYN-T-08", "api_football", "fixture_detail", ts_.format("Ball Possession"), "numeric", "percent", "measure", NUM + "|percent_sign_missing", "zero|positive", "provider_stated", "standard", ASSESSED)
    add("SYN-T-09", "api_football", "fixture_detail", ts_.format("Passes %"), "numeric", "percent", "measure", NUM + "|percent_sign_missing", "zero|positive", "provider_stated", "standard", ASSESSED)
    # prototype vocabulary left unaligned: the whole field is held, never silently passed
    add("SYN-T-10", "api_football", "fixture_detail", ts_.format("Free Kicks"), "integer", "count", "measure", "text_present|null", "", "provider_stated", "standard", ASSESSED)
    # declared usable_states column: blank -> held (no inheritance); unknown token -> held
    add("SYN-T-12", "api_football", "fixture_detail", ts_.format("Blocked Shots"), "integer", "shots", "measure", NUM, "", "provider_stated", "standard", ASSESSED)
    add("SYN-T-13", "api_football", "fixture_detail", ts_.format("Shots insidebox"), "integer", "shots", "measure", NUM, "zero|positive|bogus", "provider_stated", "standard", ASSESSED)
    # a predicate outside the grammar: held, raw text kept
    add("SYN-T-11", "api_football", "fixture_detail", ts_.format("Offsides"), "integer", "count", "measure", NUM, "zero|positive", "provider_stated", "standard", API + " AND custom_rule(1)")
    fd = "provider = 'football_data' AND source_record_type = 'match'"
    add("SYN-F-01", "football_data", "match", "HS", "integer", "shots", "measure", "absent_key|zero|positive|blank|cast_failed", "zero|positive", "provider_stated", "standard", fd)
    add("SYN-F-06", "football_data", "match", "AS", "integer", "shots", "measure", "absent_key|zero|positive|blank|cast_failed", "zero|positive", "provider_stated", "standard", fd)
    add("SYN-F-08", "football_data", "match", "AST", "integer", "shots", "measure", "absent_key|zero|positive|blank|cast_failed", "zero|positive", "provider_stated", "standard", fd)
    add("SYN-F-07", "football_data", "match", "HST", "integer", "shots", "measure", "absent_key|zero|positive|blank|cast_failed", "zero|positive", "provider_stated", "standard", fd)
    add("SYN-F-02", "football_data", "match", "B365H", "numeric", "decimal_odds", "price", "absent_key|zero|positive|negative|blank|cast_failed", "positive", "provider_stated", "standard", fd + " AND fd_season_start IN (2025|2026) AND fd_header_present('B365H')")
    add("SYN-F-03", "football_data", "match", "PSH", "numeric", "decimal_odds", "price", "absent_key|zero|positive|negative|blank|cast_failed", "positive", "provider_stated", "standard", fd + " AND fd_season_start IN (2021|2022) AND fd_header_present('PSH')")
    add("SYN-F-04", "football_data", "match", "AHh", "numeric", "goals_handicap", "line", "absent_key|zero|positive|negative|blank|cast_failed", "zero|positive|negative", "provider_stated", "standard", fd + " AND fd_header_present('AHh')")
    add("SYN-F-05", "football_data", "match", "B365AHH", "numeric", "decimal_odds", "price", "absent_key|zero|positive|negative|blank|cast_failed", "positive", "provider_stated", "standard", fd + " AND fd_header_present('B365AHH')")
    return rows


def register_files(session: int) -> dict[str, str]:
    role_cols = ["fixture_id", "team_id", "player_ref", "performed_role", "from_minute", "evidence_ref", "reviewer"]
    roles = [[P[1], H, GK1, "striker", "", "syn-ev-r2", "reviewer_a"],      # invalid enum
             [P[1], H, S1, "emergency_gk", "", "syn-ev-r3", ""],             # no reviewer
             [P[1], H, F1, "emergency_gk", "", "syn-ev-r4", "reviewer_a"]]   # wrong team? no: valid, but F1 is H
    roles[2][1] = A  # F1 plays for H: evidence names A -> team mismatch
    if session == 1:
        roles.append([P[1], A, AF1, "emergency_gk", "", "syn-ev-r1", "reviewer_a"])  # verified, from_minute unknown
    else:
        roles[1] = [P[1], H, S1, "emergency_gk", 70, "syn-ev-r3", "reviewer_b"]  # changed: now reviewed, from 70
    map_cols = ["candidate_id", "source_player_id", "target_player_id", "scope", "state", "evidence_ref",
                "counter_evidence_ref", "reviewer", "reviewed_at"]
    in_scope = f"competition={L5}/season={SEASON}"
    maps = [["m1", S1, 81904, in_scope, "verified", "syn-ev-m1", "", "reviewer_a", "2026-10-01"],
            ["m2", F1, 81903, "", "candidate_unverified", "syn-ev-m2", "", "", ""],
            ["m3", AS, 82906, in_scope, "verified", "syn-ev-m3", "", "reviewer_a", "2026-10-01"],
            ["m4", AS, 82907, in_scope, "verified", "syn-ev-m4", "", "reviewer_a", "2026-10-01"],
            ["m5", AG, 82901, f"competition={L6}/season={SEASON}", "verified", "syn-ev-m5", "", "reviewer_a", "2026-10-01"],
            ["m6", AD, 82903, in_scope, "verified", "syn-ev-m6", "", "", ""],
            ["m7", AB1, 82904, "league:7106", "verified", "syn-ev-m7", "", "reviewer_a", "2026-10-01"],
            ["m8", D1, 81902, f"fixture={P[1]}", "verified", "syn-ev-m8", "syn-counter-1", "reviewer_a", "2026-10-01"],
            ["m9", GK1, 81901, f"fixture={P[1]}", "verified", "syn-ev-m9", "", "reviewer_a", "2026-10-01"]]
    if session >= 2:
        maps[1][4] = "rejected"
    return {
        "field_registry.csv": csv_text(REG_COLS, reg_rows(session)),
        "fixture_discrepancies.csv": csv_text(["fixture_id", "attribute", "flag", "evidence_source", "checked_at", "resolution", "reviewer"],
                                              [[P15, "status", "attribute_disputed", "syn-src", "2026-11-01", "open", "reviewer_a"],
                                               [P16, "home_away", "orientation_suspect", "syn-src", "2026-11-01", "open", "reviewer_a"],
                                               [P17, "status", "bogus_flag", "syn-src", "2026-11-01", "open", "reviewer_a"]]),
        "assessed_scopes.csv": csv_text(["scope_set", "competition_id", "season_year", "assessed_at"],
                                        [["syn_scopes", L5, SEASON, "2026-10-01T00:00:00Z"]]),
        "role_evidence.csv": csv_text(role_cols, roles),
        "identity_mappings.csv": csv_text(map_cols, maps),
        "competition_scopes.csv": csv_text(["fd_scope_key", "fd_division", "fd_season_start", "competition_id", "season_year",
                                            "mapping_version", "status", "reviewer", "reviewed_at", "evidence_ref"],
                                           [["ZK/2026", "ZK", 2026, L5, SEASON, "1", "active", "reviewer_a", "2026-10-01", "syn-ev-s1"]]),
        "feed_evidence.csv": csv_text(["fixture_id", "feed", "state", "evidence_ref", "reviewer"],
                                      [[P[5], "events", "usable_empty_verified", "syn-ev-f1", "reviewer_a"]]),
    }


def manifest(tenant: str) -> str:
    decl = {
        "field_registry": (REG_COLS, ["registry_id"]),
        "assessed_scopes": (["scope_set", "competition_id", "season_year", "assessed_at"], ["scope_set", "competition_id", "season_year"]),
        "role_evidence": (["fixture_id", "team_id", "player_ref", "performed_role", "from_minute", "evidence_ref", "reviewer"], ["fixture_id", "team_id", "player_ref"]),
        "identity_mappings": (["candidate_id", "source_player_id", "target_player_id", "scope", "state", "evidence_ref",
                               "counter_evidence_ref", "reviewer", "reviewed_at"], ["candidate_id"]),
        "feed_evidence": (["fixture_id", "feed", "state", "evidence_ref", "reviewer"], ["fixture_id", "feed"]),
        "fixture_discrepancies": (["fixture_id", "attribute", "flag", "evidence_source", "checked_at", "resolution", "reviewer"],
                                  ["fixture_id", "attribute"]),
        "competition_scopes": (["fd_scope_key", "fd_division", "fd_season_start", "competition_id", "season_year",
                                "mapping_version", "status", "reviewer", "reviewed_at", "evidence_ref"],
                               ["fd_scope_key", "mapping_version"]),
    }
    lines = ["manifest_version: 1", f"tenant: {tenant}", "registers:"]
    for name, (cols, key) in decl.items():
        version = 2 if name == "field_registry" else 1
        lines.append(f"  {name}: {{file: {name}.csv, schema_version: {version}, key: [{', '.join(key)}], columns: [{', '.join(cols)}]}}")
    return "\n".join(lines) + "\n"


def place_reference(root: Path, tenant: str, session: int) -> None:
    folder = root / tenant
    folder.mkdir(parents=True, exist_ok=True)
    for name, text in {"manifest.yaml": manifest(tenant), **register_files(session)}.items():
        path = folder / name
        if path.exists():
            path.unlink()
        path.write_text(text, encoding="utf-8")


def make_tenant(tenant_id: str) -> Tenant:
    data = {"id": tenant_id, "name": f"Synthetic {tenant_id}", "sources": {
        "api_football": {"api_key_env": KEY_ENV, "leagues": [L5, L6, L7], "seasons": [SEASON], "current_season": SEASON,
                         "base_url": API_BASE},
        "football_data": {"divisions": ["ZK"], "seasons": [SEASON], "current_season": SEASON, "base_url": FD_BASE},
        "reference": {}}}
    return build_tenant(data, PlatformDefaults(), REGISTRY)


def run_round(tenant: Tenant, work: Path, session: int) -> None:
    cache = work / "cache"
    names = {1: ["football_data", "api_football", "reference"], 2: ["api_football", "reference"]}.get(session, ["reference"])
    for name in names:
        config = tenant.enabled_sources[name]
        spec = REGISTRY.get(name)
        start = {"football_data": datetime(2026, 11, 2 * session, 9, tzinfo=UTC),
                 "api_football": datetime(2026, 11, 2 * session, 10, tzinfo=UTC),
                 "reference": datetime(2026, 11, 2 * session, 11, tzinfo=UTC)}[name]
        kwargs: dict[str, Any] = Clock(start).kwargs()
        if name == "api_football":
            kwargs["transport"] = api_transport(session)
        elif name == "football_data":
            kwargs["transport"] = fd_transport()
        else:
            place_reference(work / "reference", tenant.id, session)
            kwargs["reference_dir"] = work / "reference"
        acquire_source(spec, config, tenant.id, SourceCache(cache, tenant.id, name), **kwargs)
        ingest_source(tenant, spec, config, pipelines_dir=str(work / "dlt"), cache_dir=cache)


# --- checks ------------------------------------------------------------------------------------

def by(conn, sql: str, *args) -> dict:
    return {r[0]: r[1:] for r in q(conn, sql, *args)}


# stem -> (event type, details or None for any)
PLAYER_RULES = {"GOAL": ("Goal", {"Normal Goal", "Penalty"}), "YELLOW": ("Card", {"Yellow Card"}), "RED": ("Card", {"Red Card"}),
                "OWNGOAL": ("Goal", {"Own Goal"}), "ASSIST": ("Goal", None)}
PLAYER_PERIODS = {"REG": {"PER-REG"}, "ET": {"PER-ET"}, "REG_ET": {"PER-REG", "PER-ET"}}
OBSERVATION = ("provider", "source_record_type", "source_scope_key", "source_record_key", "version_id", "payload_hash",
               "check_basis", "last_checked_at", "last_check_snapshot_id")


def lineage_set(*contributor_lists) -> dict:
    """Distinct contributor observations of several parents -> the union of their roles."""
    out: dict = {}
    for item in (x for contributors in contributor_lists for x in contributors or []):
        checked = item["last_checked_at"]
        key = tuple(datetime.fromisoformat(checked) if k == "last_checked_at" and checked else item[k] for k in OBSERVATION)
        out.setdefault(key, set()).update(item["role"].split("+"))
    return out


def player_counts_recount(c: Checks, conn, s: str) -> None:
    """Every player count row against its parents, one row at a time (no shared SQL): rule grid,
    matched events, and the exact union of its three parents' contributors."""
    events = q(conn, f"""select fixture_id, event_player_ref, event_type, event_detail_raw, event_assist_ref, rescinded_card,
                         period_assignment from {s}.slv_football__event_observations where event_player_ref is not null""")
    parts = {r[0]: r[1:] for r in q(conn, f"select row_key, fixture_id, team_id, player_ref, contributors from {s}.slv_football__player_participation")}
    feeds = dict(q(conn, f"select row_key, contributors from {s}.slv_football__event_feeds"))
    fed = {r[0] for r in q(conn, f"select fixture_id from {s}.slv_football__event_feeds")}
    uses = dict(q(conn, f"select fixture_id, contributors from {s}.slv_football__fixture_use_context"))
    got = q(conn, f"""select row_key, part_row_key, fixture_id, team_id, player_ref, count_rule_id, matched_events, feed_row_key,
                      contributors, contributor_count, unknown_required_contributor_count, oldest_contributor_last_checked_at
                      from {s}.slv_football__player_event_counts""")
    bad, rules = [], {r[5] for r in got}
    for key, part, fixture, team, player, rule, matched, feed, contributors, n, unknown, oldest in got:
        stem, variant, period = rule.removeprefix("ECR-P-").split("-")
        type_, details = PLAYER_RULES[stem]
        want = sum(1 for f, p, t, d, assist, rescinded, assigned in events
                   if (f, p, t) == (fixture, player, type_) and (details is None or d in details)
                   and (stem != "ASSIST" or assist is not None) and not (variant == "ADJ" and rescinded)
                   and assigned in PLAYER_PERIODS[period])
        lineage = lineage_set(parts[part][3], feeds[feed], uses.get(fixture))
        times = [k[7] for k in lineage]
        ok = (matched == want and parts[part][:3] == (fixture, team, player)
              and key == f"epc:{fixture}/{'unknown' if team is None else team}/{player}/{rule}"
              and lineage_set(contributors) == lineage and n == len(contributors) == len(lineage)
              and unknown == times.count(None) and oldest == (None if None in times else min(times)))
        if not ok:
            bad.append((key, matched, want, n, len(lineage)))
    c.check("EVENT person counts: every row equals a row-by-row recount of its events and the union of its parents' contributors",
            bool(got) and not bad, bad[:3])
    c.check("EVENT person counts: one row per participation row with an event feed and player rule",
            len(rules) == 17 and {(r[1], r[5]) for r in got} == {(k, r) for k, v in parts.items() if v[0] in fed for r in rules}
            and len(got) == len({r[0] for r in got}), f"{len(got)} rows, {len(rules)} rules")


def checks_round1(c: Checks, conn, s: str) -> None:
    rf = by(conn, f"select registry_id, field_gate_state, usable_states_source, binding_state from {s}.slv_football__registry_fields")
    c.check("REG registry rows: aligned rows active; prototype vocabulary held; unsupported predicate held (raw kept); declared usable states used",
            rf.get("SYN-P-01", ())[:2] == ("active", "declared") and rf.get("SYN-T-10", ())[0] == "held_state_vocabulary_mismatch"
            and rf.get("SYN-T-11", ())[0] == "held_predicate_unsupported" and rf.get("SYN-F-02", ())[0] == "active", rf)
    raw = one(conn, f"select unsupported_conjuncts from {s}.slv_football__registry_fields where registry_id = 'SYN-T-11'")
    c.check("REG the unsupported conjunct is kept as raw text, never executed", raw == (["custom_rule(1)"],), raw)

    tm = by(conn, f"select stat_type || '/' || team_id, stat_value, stat_value_state, stat_use from {s}.slv_football__team_measurements where fixture_id = %s", P[1])
    c.check("TM percent with % is a usable displayed number; without % it is percent_sign_missing and held (raw kept)",
            tm.get(f"ball_possession/{H}") == (Decimal(56), "positive", "usable")
            and tm.get(f"passes_pct/{H}") == (None, "percent_sign_missing", "held_percent_sign_missing")
            and tm.get(f"passes_pct/{A}") == (Decimal(81), "positive", "usable"), tm)
    c.check("TM unaligned vocabulary and unsupported predicate hold their fields; observed team 0 kept",
            tm.get(f"free_kicks/{H}", ())[2] == "held_state_vocabulary_mismatch"
            and tm.get(f"offsides/{H}", ())[2] == "held_predicate_unsupported"
            and tm.get(f"goalkeeper_saves/{H}") == (Decimal(0), "zero", "usable"), tm)
    row = one(conn, f"select stat_use from {s}.slv_football__team_measurements where fixture_id = %s and stat_type = 'goalkeeper_saves'", P9)
    c.check("TM competition-season outside the assessed scope set: held_out_of_registered_scope", row == ("held_out_of_registered_scope",), row)

    pa = by(conn, f"select player_ref::text || '/' || team_id, lineup_role, xi_bench_conflict, appearance_state, counts_as_starter, evidence_categories, minutes, minutes_context_flags, per90_gate from {s}.slv_football__player_participation where fixture_id = %s", P[1])
    c.check("PART same person in XI and bench: one starter unit, conflict flagged, both slots kept",
            pa.get(f"{D1}/{H}", ())[:4] == ("starter", True, "confirmed_appearance", True)
            and "conflict" in pa.get(f"{D1}/{H}", ((),) * 5)[4], pa.get(f"{D1}/{H}"))
    c.check("PART unused bench (unconfirmed) vs card-only (never an appearance) vs true substitute (substitution reference)",
            pa.get(f"{AB1}/{A}", ())[2] == "bench_only_unconfirmed"
            and pa.get(f"{AC}/{A}", ())[2:4] == ("card_only", False) and pa.get(f"{AC}/{A}", ((),) * 5)[4] == ["card_only"]
            and pa.get(f"{AB2}/{A}", ())[2] == "bench_only_unconfirmed" and pa.get(f"{AB2}/{A}", ())[3] is False
            and pa.get(f"{AS}/{A}", ())[2] == "confirmed_appearance" and "substitution_reference" in pa.get(f"{AS}/{A}", ((),) * 5)[4],
            (pa.get(f"{AB1}/{A}"), pa.get(f"{AB2}/{A}"), pa.get(f"{AC}/{A}"), pa.get(f"{AS}/{A}")))
    c.check("PART minutes 0 with a start: kept, flagged, excluded from per90; 93 FT kept with gt_90 flag, per90 eligible",
            pa.get(f"{F1}/{H}", ())[5:] == (0, ["minutes_zero_with_participation"], "excluded_minutes_nonpositive")
            and pa.get(f"{D1}/{H}", ())[5:] == (93, ["minutes_gt_90_ft"], "eligible_per90"),
            (pa.get(f"{F1}/{H}"), pa.get(f"{D1}/{H}")))
    c.check("PART the same id listed for both teams: a row per team, both held_membership_conflict, no starter credit",
            pa.get(f"{TWO}/{H}", ())[2:4] == ("held_membership_conflict", False)
            and pa.get(f"{TWO}/{A}", ())[2:4] == ("held_membership_conflict", False), (pa.get(f"{TWO}/{H}"), pa.get(f"{TWO}/{A}")))
    n = one(conn, f"select count(*) from {s}.slv_api_football__player_observations where fixture_id = %s and player_ref is null", P[1])
    m = one(conn, f"select count(*) from {s}.slv_football__player_measurements where fixture_id = %s and player_ref is null", P[1])
    c.check("PART id 0 observations: two identical anonymous rows kept in source and measurements, no person row",
            n == (2,) and m == (2,) and not any(k.startswith("0/") for k in pa), (n, m))
    row = one(conn, f"select minutes, minutes_context_flags from {s}.slv_football__player_participation where fixture_id = %s and player_ref = %s", P[2], D1)
    c.check("PART AET minutes 120 kept (no cap) with the gt_90 AET context flag", row == (120, ["minutes_gt_90_et"]), row)
    im = by(conn, f"select player_ref, person_ref, identity_mapping_state from {s}.slv_football__player_participation where fixture_id = %s and player_ref in (%s, %s, %s)", P[1], S1, F1, AS)
    c.check("PART identity: one reviewed in-scope verified mapping changes person_ref; a candidate stays split; two verified targets held",
            im.get(S1) == (81904, "verified_mapping") and im.get(F1) == (F1, "candidate_unverified")
            and im.get(AS) == (AS, "held_conflicting_verified_mappings"), im)
    im2 = by(conn, f"select player_ref, person_ref, identity_mapping_state, identity_mapping_version_id is not null from {s}.slv_football__player_participation where fixture_id = %s and player_ref in (%s, %s, %s, %s, %s)", P[1], AG, AD, AB1, D1, GK1)
    c.check("PART identity: outside the mapping's competition-season not applied; unreviewed, unsupported scope and counter-evidence held; fixture-scoped reviewed row applied; provider refs kept",
            im2.get(AG) == (AG, "mapping_outside_scope", False) and im2.get(AD) == (AD, "held_unreviewed", False)
            and im2.get(AB1) == (AB1, "held_scope_unsupported", False) and im2.get(D1) == (D1, "held_counter_evidence", False)
            and im2.get(GK1) == (81901, "verified_mapping", True), im2)
    im3 = one(conn, f"select identity_mapping_state, person_ref from {s}.slv_football__player_participation where fixture_id = %s and player_ref = %s", P[2], GK1)
    c.check("PART identity: a fixture-scoped mapping does not apply to another fixture", im3 == ("no_mapping", GK1) or im3 == ("mapping_outside_scope", GK1), im3)

    ro = by(conn, f"select player_ref::text || '/' || coalesce(team_id::text, '?'), nominal_role, role_evidence_state, performed_role, role_from_minute_state, keeper_context, unexpected_role_case from {s}.slv_football__player_roles where fixture_id = %s", P[1])
    c.check("ROLE nominal forward with verified evidence: emergency_gk_verified, from_minute unknown, keeper context",
            ro.get(f"{AF1}/{A}") == ("nominal_outfield", "verified", "emergency_gk_verified", "unknown", True, "emergency_gk_verified"), ro.get(f"{AF1}/{A}"))
    c.check("ROLE invalid evidence (bad enum, missing reviewer, team mismatch) is held: nominal roles stay",
            ro.get(f"{GK1}/{H}", ())[:3] == ("nominal_gk", "held_invalid_evidence", "nominal_gk")
            and ro.get(f"{S1}/{H}", ())[1] == "held_invalid_evidence"
            and ro.get(f"{F1}/{H}", ())[1:3] == ("held_team_mismatch", "nominal_outfield"), ro)

    pm = by(conn, f"select player_ref, saves, saves_state, saves_clean, saves_clean_status, passes_completed_inferred, passes_completion_pct_inferred, passes_completion_pct_status, rating, rating_standard_use, rating_precision_cohort, conceded_role_use from {s}.slv_football__player_measurements where fixture_id = %s and player_ref is not null and team_id = %s", P[1], H)
    pmA = by(conn, f"select player_ref, saves, saves_clean, saves_clean_status, saves_use, passes_completion_pct_status, passes_completion_pct_inferred, conceded_role_use from {s}.slv_football__player_measurements where fixture_id = %s and player_ref is not null and team_id = %s", P[1], A)
    c.check("SAVES keeper null + reliable observed team 0 -> inferred 0 (R-SEM-01); raw null kept",
            pm.get(GK1, ())[:4] == (None, "null", 0, "inferred_zero"), pm.get(GK1))
    c.check("SAVES observed 0/positive kept; verified emergency keeper's saves usable in keeper context; no fill for outfield",
            pmA.get(AG, ())[:3] == (1, 1, "observed") and pmA.get(AF1, ())[:4] == (2, 2, "observed", "usable_keeper_context")
            and pm.get(D1, ())[3:4] == ("not_filled_not_keeper",), (pmA.get(AG), pmA.get(AF1), pm.get(D1)))
    c.check("PASSES 147/160 -> 147 inferred completed (count) and 91.875 inferred percent (exact, not rounded)",
            pm.get(D1, ())[4:7] == (147, Decimal("91.875"), "computed_inferred"), pm.get(D1))
    c.check("PASSES zero denominator -> not_applicable; numerator > denominator flagged, unclipped, not usable",
            pm.get(S1, ())[4:7] == (0, None, "not_applicable_zero_denominator")
            and pmA.get(AD, ())[4] == "impossible_relationship" and pmA.get(AD, ())[5] == Decimal(120), (pm.get(S1), pmA.get(AD)))
    c.check("RATING 7.25 usable at native precision (2dp); 0 kept and held; null unknown; signed nonzero usable per explicit usable states",
            pm.get(D1, ())[7:10] == (Decimal("7.25"), "usable_provider_estimate", "precision_2dp")
            and pm.get(F1, ())[7:9] == (Decimal(0), "held_zero_unresolved")
            and pm.get(S1, ())[8] == "unknown_source_null"
            and pm.get(TWO, ())[7:9] == (Decimal("-0.5"), "usable_provider_estimate"), (pm.get(D1), pm.get(F1), pm.get(S1), pm.get(TWO)))
    c.check("CONCEDED role-aware: keeper usable; outfield 0 uninformative (not a clean sheet)",
            pm.get(GK1, ())[10] == "gk_context_usable" and pm.get(D1, ())[10] == "outfield_uninformative", (pm.get(GK1), pm.get(D1)))
    p2 = by(conn, f"select player_ref, saves_clean, saves_clean_status, passes_completed_inferred, passes_completion_pct_status from {s}.slv_football__player_measurements where fixture_id = %s and team_id = %s", P[2], H)
    c.check("SAVES contradiction: team 0 observed but another keeper has positive saves -> no inferred 0 for the null keeper; observed 1 kept",
            p2.get(GK1, ())[:2] == (None, "not_filled_contradiction") and p2.get(GK2, ())[:2] == (1, "observed"), p2)
    c.check("PASSES missing denominator: completed count inferred, percent unknown (never 0 or 100)",
            p2.get(D1, ())[2:] == (5, "unknown_total_unknown_source_null"), p2.get(D1))
    rc2 = one(conn, f"select comparison_outcome, observed_sum, missing_count from {s}.slv_football__team_rollup_comparisons where fixture_id = %s and team_id = %s and measure = 'goalkeeper_saves'", P[2], H)
    c.check("ROLLUP contradictory keeper input: incomplete (a keeper without a usable value), the gap never filled", rc2 == ("incomplete", 1, 1), rc2)
    row = one(conn, f"select feed_state from {s}.slv_football__event_feeds where fixture_id = %s", P10)
    cnt = one(conn, f"select value, value_status from {s}.slv_football__team_event_counts where fixture_id = %s and team_id = %s and count_rule_id = 'ECR-T-RED-RAW-REG'", P10, H)
    c.check("FEED a completed fixture whose detail has no events key: unknown_absent_key, counts unknown (never 0)",
            row == ("unknown_absent_key",) and cnt == (None, "unknown_absent_key"), (row, cnt))
    tr = q(conn, f"select team_id, fixtures_with_evidence from {s}.slv_football__player_team_seasons where player_ref = %s order by team_id", TR)
    c.check("PTS transfer: one player with two clubs in one competition-season -> two membership rows", tr == [(H, 1), (A, 1)], tr)
    row = one(conn, f"select passes_completed_inferred_status, rating_standard_use from {s}.slv_football__player_measurements where fixture_id = %s", P9)
    c.check("COHORT unregistered competition-season: passes inference and rating held out of registered scope (not blanket released)",
            row == ("held_out_of_registered_scope", "held_out_of_registered_scope"), row)
    row = one(conn, f"select shots_total, shots_total_use from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P[1], AD)
    c.check("COHORT held_cohort field (shots.total) kept but held", row == (1, "held_cohort"), row)
    n = one(conn, f"select count(*) from {s}.slv_research__null_zero_variants")
    v = one(conn, f"select count(*), count(*) filter (where activation_status = 'inactive_held' and value is null and not applied) from {s}.slv_research__event_count_variants")
    c.check("RESEARCH no empirical fill: null->0 variants table empty; dedup count rules listed inactive with no value",
            n == (0,) and v is not None and v[0] > 0 and v[0] == v[1], (n, v))

    tc = by(conn, f"select fixture_id || '/' || team_id || '/' || count_rule_id, value, value_status from {s}.slv_football__team_event_counts where fixture_id in (%s, %s, %s, %s, %s, %s, %s, %s)", *[P[i] for i in range(1, 9)])
    g = lambda f, t, r: tc.get(f"{P[f]}/{t}/{r}", ())  # noqa: E731
    c.check("EVENT goals at 45+3 and 90+7 are regulation; an unresolved scorer and the own goal (raw event team) count for the team",
            g(1, H, "ECR-T-GOAL-RAW-REG")[0] == 4 and g(1, H, "ECR-T-GOAL-RAW-ET")[1] == "not_applicable_established",
            (g(1, H, "ECR-T-GOAL-RAW-REG"), g(1, H, "ECR-T-GOAL-RAW-ET")))
    c.check("EVENT identical duplicate cards both counted raw; rescinded card in raw, not in adjusted",
            g(1, H, "ECR-T-YELLOW-RAW-REG")[0] == 5 and g(1, H, "ECR-T-YELLOW-ADJ-REG")[0] == 4, (g(1, H, "ECR-T-YELLOW-RAW-REG"), g(1, H, "ECR-T-YELLOW-ADJ-REG")))
    c.check("EVENT usable feed with no matching event -> recorded 0", g(1, A, "ECR-T-RED-RAW-REG")[:2] == (0, "recorded_count"), g(1, A, "ECR-T-RED-RAW-REG"))
    c.check("EVENT AET: 90+4 regulation, 105 and 120+2 extra time, REG_ET both",
            g(2, H, "ECR-T-GOAL-RAW-REG")[0] == 1 and g(2, H, "ECR-T-GOAL-RAW-ET")[0] == 1 and g(2, A, "ECR-T-GOAL-RAW-ET")[0] == 1
            and g(2, H, "ECR-T-GOAL-RAW-REG_ET")[0] == 2, [g(2, H, "ECR-T-GOAL-RAW-REG"), g(2, H, "ECR-T-GOAL-RAW-ET"), g(2, A, "ECR-T-GOAL-RAW-ET")])
    c.check("EVENT PEN: shootout-marked penalties never in REG/ET; unmarked goal at 120+1 ambiguous -> ET and REG_ET unknown, REG unaffected; SO counts held",
            g(3, H, "ECR-T-GOAL-RAW-REG")[:2] == (1, "recorded_count") and g(3, H, "ECR-T-GOAL-RAW-ET")[1] == "unknown_period"
            and g(3, H, "ECR-T-GOAL-RAW-REG_ET")[1] == "unknown_period" and g(3, H, "ECR-T-SO-SCORED-RAW-SO")[1] == "held_rule"
            and g(3, A, "ECR-T-MISSPEN-RAW-REG_ET")[:2] == (0, "recorded_count"), [g(3, H, "ECR-T-GOAL-RAW-REG"), g(3, H, "ECR-T-GOAL-RAW-ET"), g(3, H, "ECR-T-SO-SCORED-RAW-SO")])
    c.check("EVENT empty feed without evidence -> unknown (never 0); with reviewed evidence -> recorded 0; absent feed on NS -> unknown status",
            g(4, H, "ECR-T-GOAL-RAW-REG") == (None, "unknown_empty_unverified") and g(5, H, "ECR-T-GOAL-RAW-REG") == (0, "recorded_count")
            and g(8, H, "ECR-T-GOAL-RAW-REG") == (None, "unknown_status_not_completed"),
            [g(4, H, "ECR-T-GOAL-RAW-REG"), g(5, H, "ECR-T-GOAL-RAW-REG"), g(8, H, "ECR-T-GOAL-RAW-REG")])
    c.check("EVENT unknown minute holds every scope of its rule; FT event at 95 holds REG; other rules unaffected",
            g(6, H, "ECR-T-GOAL-RAW-REG")[1] == "unknown_period" and g(6, A, "ECR-T-YELLOW-RAW-REG")[1] == "unknown_period"
            and g(6, A, "ECR-T-RED-RAW-REG")[:2] == (1, "recorded_count"), [g(6, H, "ECR-T-GOAL-RAW-REG"), g(6, A, "ECR-T-YELLOW-RAW-REG"), g(6, A, "ECR-T-RED-RAW-REG")])
    c.check("EVENT wrong/unknown team holds both teams' count; unrecognised goal detail holds goal counts; marker outside PEN excluded",
            g(7, H, "ECR-T-YELLOW-RAW-REG")[1] == "held_team_unknown" and g(7, A, "ECR-T-YELLOW-RAW-REG")[1] == "held_team_unknown"
            and g(7, H, "ECR-T-GOAL-RAW-REG")[1] == "held_unrecognized_detail" and g(7, A, "ECR-T-SUBST-RAW-REG")[:2] == (1, "recorded_count"),
            [g(7, H, "ECR-T-YELLOW-RAW-REG"), g(7, H, "ECR-T-GOAL-RAW-REG"), g(7, A, "ECR-T-SUBST-RAW-REG")])
    row = one(conn, f"select period_assignment from {s}.slv_football__event_observations where fixture_id = %s and event_comments_raw = 'Penalty Shootout'", P[7])
    c.check("EVENT a shootout marker on an FT fixture is flagged shootout_marker_outside_pen", row == ("shootout_marker_outside_pen",), row)
    og = one(conn, f"select own_goal_convention from {s}.slv_football__event_observations where fixture_id = %s and event_detail_raw = 'Own Goal'", P[1])
    c.check("EVENT own goal: actor of the other team under the benefiting event team = observed convention (never certified)",
            og == ("matches_observed_convention",), og)
    pc = by(conn, f"select player_ref || '/' || count_rule_id, value, value_status from {s}.slv_football__player_event_counts where fixture_id = %s", P[1])
    c.check("EVENT person counts: scorer credited; no person credit for the unresolved scorer; own-goal and assist person counts held",
            pc.get(f"{D1}/ECR-P-GOAL-RAW-REG", ())[:2] == (1, "recorded_count") and pc.get(f"{F1}/ECR-P-GOAL-RAW-REG", ())[0] == 1
            and pc.get(f"{AD}/ECR-P-OWNGOAL-RAW-REG_ET", ())[1] == "held_rule"
            and pc.get(f"{D1}/ECR-P-ASSIST-RAW-REG_ET", ())[1] == "held_rule", pc)
    c.check("EVENT the same id for both teams: person counts held (actor team role), not split or merged",
            pc.get(f"{TWO}/ECR-P-YELLOW-RAW-REG", ())[1] == "held_actor_team_role", pc.get(f"{TWO}/ECR-P-YELLOW-RAW-REG"))
    tcc = by(conn, f"select team_id || '/' || count_rule_id, value, provider_counter_value, provider_counter_comparison from {s}.slv_football__team_event_counts where fixture_id = %s and count_rule_id in ('ECR-T-YELLOW-RAW-REG_ET', 'ECR-T-RED-RAW-REG_ET')", P[1])
    c.check("COUNTERS team provider counter beside the event count: kept both, agree / disagree flagged, nothing corrected",
            tcc.get(f"{A}/ECR-T-RED-RAW-REG_ET") == (0, Decimal(0), "agree")
            and tcc.get(f"{H}/ECR-T-YELLOW-RAW-REG_ET") == (5, Decimal(1), "disagree"), tcc)
    pcc = by(conn, f"select player_ref || '/' || count_rule_id, value, provider_counter_value, provider_counter_comparison from {s}.slv_football__player_event_counts where fixture_id = %s and count_rule_id in ('ECR-P-GOAL-RAW-REG_ET', 'ECR-P-YELLOW-RAW-REG_ET', 'ECR-P-RED-RAW-REG_ET')", P[1])
    c.check("COUNTERS player: goals/cards counters agree with events; observed goals 0 but a goal event credited -> disagree, the 0 kept",
            pcc.get(f"{D1}/ECR-P-GOAL-RAW-REG_ET") == (1, 1, "agree") and pcc.get(f"{D1}/ECR-P-YELLOW-RAW-REG_ET") == (2, 2, "agree")
            and pcc.get(f"{D1}/ECR-P-RED-RAW-REG_ET") == (1, 1, "agree") and pcc.get(f"{F1}/ECR-P-GOAL-RAW-REG_ET") == (1, 0, "disagree"), pcc)
    sd = by(conn, f"select fixture_id, substitution_direction from {s}.slv_football__event_observations where event_type = 'subst' and fixture_id in (%s, %s)", P[1], P[7])
    c.check("SUBST direction is a labelled inference only with an XI player and a bench assist; otherwise unresolved",
            sd.get(P[1]) == ("inferred_outgoing_player_incoming_assist",) and sd.get(P[7]) == ("direction_unresolved",), sd)
    cov = by(conn, f"select team_id, team_fixture_id_coverage from {s}.slv_football__team_rollup_comparisons where fixture_id = %s and measure = 'total_passes'", P[1])
    c.check("COVERAGE team-fixture with unidentified observations is incomplete_ids; the other complete_ids",
            cov.get(H) == ("incomplete_ids",) and cov.get(A) == ("complete_ids",), cov)
    cc = by(conn, f"select player_ref, yellow_events, red_events, rescinded_events, card_candidate_class, dismissal_sequence_asserted from {s}.slv_football__card_candidates where fixture_id = %s", P[1])
    c.check("CARDS Y Y R -> second_yellow_candidate (raw types unchanged, no sequence asserted); duplicate yellows counted raw",
            cc.get(D1) == (2, 1, 0, "second_yellow_candidate", False) and cc.get(GK1, ())[:2] == (2, 0), cc)
    row = one(conn, f"select card_candidate_class from {s}.slv_football__card_candidates where fixture_id = %s and player_ref = %s", P[6], AD)
    c.check("CARDS Y R -> red_after_one_yellow_ambiguous", row == ("red_after_one_yellow_ambiguous",), row)

    rc = by(conn, f"select team_id || '/' || measure, team_value, population_count, identified_count, unresolved_count, observed_sum, inferred_sum, missing_count, comparison_outcome, comparison_basis, difference_unattributed from {s}.slv_football__team_rollup_comparisons where fixture_id = %s", P[1])
    c.check("ROLLUP multi-keeper saves: AG 1 + verified emergency AF1 2 = team 3 -> agrees (observed only)",
            rc.get(f"{A}/goalkeeper_saves", ())[:3] == (Decimal(3), 2, 2)
            and rc.get(f"{A}/goalkeeper_saves", ())[3:9] == (0, 3, None, 0, "agrees", "observed_only"),
            rc.get(f"{A}/goalkeeper_saves"))
    c.check("ROLLUP team H saves 0 with an inferred keeper 0 but two anonymous rows: incomplete (unresolved contributors), inferred portion separate, by construction",
            rc.get(f"{H}/goalkeeper_saves", ())[3] == 2 and rc.get(f"{H}/goalkeeper_saves", ())[7] == "incomplete"
            and rc.get(f"{H}/goalkeeper_saves", ())[5] == 0 and rc.get(f"{H}/goalkeeper_saves", ())[8] == "inferred_from_this_team_value",
            rc.get(f"{H}/goalkeeper_saves"))
    c.check("ROLLUP held player field (shots.total cohort) -> not comparable; unaligned team field -> not comparable",
            rc.get(f"{A}/total_shots", ())[7] == "not_comparable_player_field_held", rc.get(f"{A}/total_shots"))
    row = one(conn, f"select count(*) from {s}.slv_football__team_rollup_comparisons where comparison_dataset <> 'api_player_rollup' or provider <> 'api_football'")
    c.check("ROLLUP no cross-provider comparison or fallback (FD figures never an input)", row == (0,), row)

    fv = by(conn, f"select fd_record_key || '/' || source_header, value, value_state, value_use, price_validity, line_use from {s}.slv_football__fd_value_uses")
    c.check("FD price in a registered season with the header present: usable decimal price, unrounded",
            fv.get(f"{FD_H}|{FD_A}/B365H") == (Decimal("2.10"), "positive", "usable", "valid_price", "not_applicable"), fv.get(f"{FD_H}|{FD_A}/B365H"))
    c.check("FD price of a bookmaker family registered for other seasons only: held_out_of_registered_scope",
            fv.get(f"{FD_H}|{FD_A}/PSH", ())[2] == "held_out_of_registered_scope", fv.get(f"{FD_H}|{FD_A}/PSH"))
    c.check("FD price <= 1 stays a usable recorded state with its separate validity flag; blank cell unknown; AH line gated by its own row",
            fv.get("Home Z|Away W/B365H", ())[2:4] == ("usable", "not_above_one")
            and fv.get("Home Z|Away W/PSH", ())[1:3] == ("blank", "held_out_of_registered_scope")
            and fv.get(f"{FD_H}|{FD_A}/B365AHH", ())[4] == "usable" and fv.get("Home Z|Away W/B365AHH", ())[4] == "unknown_blank",
            (fv.get("Home Z|Away W/B365H"), fv.get(f"{FD_H}|{FD_A}/B365AHH"), fv.get("Home Z|Away W/B365AHH")))
    c.check("FD team stat: observed value usable; blank cell unknown_blank (never 0)",
            fv.get(f"{FD_H}|{FD_A}/HS", ())[:3] == (Decimal(5), "positive", "usable") and fv.get(f"{FD_H}|{FD_A}/AS", ())[2] == "unknown_blank",
            (fv.get(f"{FD_H}|{FD_A}/HS"), fv.get(f"{FD_H}|{FD_A}/AS")))

    lk = one(conn, f"select link_state, fd_record_key from {s}.slv_football__fixture_links where fixture_id = %s and link_kind = 'api_anchor'", P[1])
    c.check("XPROV the synthetic FD row links to P1 (reviewed scope map, exact team names, same date)",
            lk == ("linked", f"{FD_H}|{FD_A}"), lk)
    tsc = by(conn, f"select side || '/' || measure, api_value, fd_value, comparison from {s}.slv_football__team_stat_comparisons where fixture_id = %s", P[1])
    c.check("XPROV team statistics stay provider-specific: agree when equal; a blank FD cell is not comparable (never 0 or an API fill)",
            tsc.get("home/shots") == (Decimal(5), Decimal(5), "agree") and tsc.get("home/shots_on_target") == (Decimal(2), Decimal(2), "agree")
            and tsc.get("away/shots", ())[2] == "not_comparable_fd_unknown_blank"
            and tsc.get("away/shots_on_target", ())[:3] == (Decimal(2), Decimal(6), "disagree"), tsc)
    fc = by(conn, f"select fd_record_key, shots_check, ftr_check, ht_ft_check from {s}.slv_football_data__match_checks")
    c.check("FDCHECK internal consistency flags only (values kept): target > shots, FTR inconsistent, half time > full time; consistent row ok",
            fc.get("Home Z|Away W") == ("target_exceeds_shots", "ftr_inconsistent", "ht_exceeds_ft")
            and fc.get(f"{FD_H}|{FD_A}", ())[1:] == ("ok", "ok"), fc)
    rf2 = by(conn, f"select registry_id, field_gate_state, usable_states_source from {s}.slv_football__registry_fields where registry_id in ('SYN-T-12', 'SYN-T-13', 'SYN-P-03')")
    c.check("USABLE declared blank usable_states -> held (never the default), unknown token -> held; declared list labelled declared",
            rf2.get("SYN-T-12") == ("held_usable_states_missing", "declared_blank")
            and rf2.get("SYN-T-13") == ("held_usable_states_invalid", "declared") and rf2.get("SYN-P-03") == ("active", "declared"), rf2)
    tmb = one(conn, f"select stat_use from {s}.slv_football__team_measurements where fixture_id = %s and team_id = %s and stat_type = 'blocked_shots'", P[1], H)
    c.check("USABLE a declared-blank field is held for every value", tmb == ("held_usable_states_missing",), tmb)
    r11 = one(conn, f"select team_value, identified_sum, difference_unattributed, unresolved_count, unresolved_known_count, unresolved_known_sum, comparison_outcome from {s}.slv_football__team_rollup_comparisons where fixture_id = %s and team_id = %s and measure = 'total_passes'", P11, H)
    c.check("ROLLUP team 450 vs identified 430 with an anonymous known 20: identified sum 430, gap 20 unallocated, incomplete; anonymous 20 shown separately",
            r11 == (Decimal(450), 430, Decimal(20), 1, 1, 20, "incomplete"), r11)
    big = one(conn, f"select passes_completed_inferred, passes_total, passes_completion_pct_inferred, passes_completion_pct_status from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P11, AD)
    c.check("RATIO integer-limit completed/total: no overflow, exactly 100 (operands promoted before arithmetic)",
            big == (BIG, BIG, Decimal(100), "computed_inferred"), big)
    ctx = by(conn, f"select fixture_id, performance_use_state, home_away_use from {s}.slv_football__fixture_use_context where fixture_id in (%s, %s, %s, %s, %s)", P[1], P14, P15, P16, P17)
    c.check("CTX shared use context: ordinary eligible; ambiguous identity, open status dispute and unusable status row held; orientation-only restricts sides only",
            ctx.get(P[1]) == ("eligible_full_match", "usable") and ctx.get(P14, ())[0] == "held_source_api_identity_ambiguous"
            and ctx.get(P15, ())[0] == "excluded_discrepancy" and ctx.get(P17, ())[0] == "excluded_discrepancy"
            and ctx.get(P16) == ("eligible_full_match", "restricted_orientation_suspect"), ctx)
    ctx_uses(c, conn, s, {P14: "held_source_api_identity_ambiguous", P15: "excluded_discrepancy", P17: "excluded_discrepancy"})
    sv = one(conn, f"select saves_clean, saves_clean_status from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P16, GK1)
    ec = one(conn, f"select value, value_status, side_use from {s}.slv_football__team_event_counts where fixture_id = %s and team_id = %s and count_rule_id = 'ECR-T-GOAL-RAW-REG'", P16, H)
    c.check("CTX orientation-only flag: team-keyed totals and the saves inference stay usable; the oriented side label is restricted",
            sv == (0, "inferred_zero") and ec == (1, "recorded_count", "restricted_orientation_suspect"), (sv, ec))
    sv = one(conn, f"select saves_clean, saves_clean_status, saves_admission, saves_registry_use from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P[1], GK1)
    c.check("ADMIT approved role_restricted saves field: null keeper saves + reliable team 0 -> inferred 0 (admitted)",
            sv == (0, "inferred_zero", "admitted", "unknown_source_null"), sv)
    for model in ("slv_football__player_participation", "slv_football__player_roles", "slv_football__team_measurements",
                  "slv_football__player_measurements", "slv_football__team_event_counts", "slv_football__player_event_counts",
                  "slv_football__card_candidates", "slv_football__team_rollup_comparisons", "slv_football__player_team_seasons",
                  "slv_football__event_feeds", "slv_football__fd_value_uses", "slv_football__registry_fields",
                  "slv_football__team_stat_comparisons", "slv_football_data__match_checks"):
        row = one(conn, f"select count(*), count(*) filter (where contributor_count is null or contributor_count = 0 or input_set_hash is null) from {s}.{model}")
        c.check(f"LINEAGE {model}: every row has contributors and a value-version set hash", row is not None and row[0] > 0 and row[1] == 0, row)
    row = one(conn, f"select count(*) from {s}.slv_lineage__player_contributors where derived_model = 'slv_football__player_measurements' and row_key like %s and role like '%%role_evidence_row%%'", f"pm:{P[1]}/%")
    c.check("LINEAGE the verified role evidence row is a contributor of the emergency keeper's measurement", row is not None and row[0] >= 1, row)
    row = one(conn, f"select count(*) from {s}.slv_lineage__player_contributors where derived_model = 'slv_football__player_measurements' and row_key like %s and source_record_type = 'field_registry'", f"pm:{P[1]}/%")
    c.check("LINEAGE registry rows behind derived values (saves, team saves, passes) are measurement contributors", row is not None and row[0] >= 4, row)
    row = one(conn, f"select count(*) filter (where last_checked_at is null), count(*) from {s}.slv_lineage__player_contributors")
    c.check("LINEAGE every contributor of a fully observed build has a known check", row is not None and row[0] == 0 and row[1] > 0, row)
    pts = one(conn, f"select fixtures_with_evidence, confirmed_appearances, starts from {s}.slv_football__player_team_seasons where player_ref = %s and team_id = %s", D1, H)
    c.check("PTS player-team-season facts count fixtures by evidence (no merge across teams)", pts is not None and pts[0] >= 2 and pts[1] >= 2 and pts[2] >= 1, pts)
    two = q(conn, f"select team_id from {s}.slv_football__player_team_seasons where player_ref = %s order by team_id", TWO)
    c.check("PTS the same id for two teams gives two membership rows, never merged", two == [(H,), (A,)], two)


def ctx_uses(c: Checks, conn, s: str, expected: dict) -> None:
    """Every standard performance use is blocked by the shared context state; facts stay."""
    for fid, state in expected.items():
        sv = one(conn, f"select saves, saves_clean_status from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", fid, GK1)
        pa = one(conn, f"select per90_gate, counts_as_starter, appearance_state, minutes from {s}.slv_football__player_participation where fixture_id = %s and player_ref = %s", fid, GK1)
        ec = one(conn, f"select value, value_status from {s}.slv_football__team_event_counts where fixture_id = %s and team_id = %s and count_rule_id = 'ECR-T-GOAL-RAW-REG'", fid, H)
        tm = one(conn, f"select stat_value, team_value_reliable from {s}.slv_football__team_measurements where fixture_id = %s and team_id = %s and stat_type = 'goalkeeper_saves'", fid, H)
        c.check(f"CTX {state}: no saves inference, per90 or starter credit, count held; the provider facts (minutes 90, appearance, team saves 0) stay",
                sv == (None, f"not_filled_fixture_{state}") and pa == (f"excluded_fixture_{state}", False, "confirmed_appearance", 90)
                and ec == (None, f"held_fixture_{state}") and tm == (Decimal(0), False), (fid, sv, pa, ec, tm))


def checks_round3(c: Checks, conn, s: str) -> None:
    sv = one(conn, f"select saves, saves_clean, saves_clean_status, saves_admission, saves_registry_use from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P[1], GK1)
    c.check("ADMIT held_definition saves field: null saves + reliable team 0 is NOT inferred; the hold is kept for the null value",
            sv == (None, None, "not_filled_registry_held_definition", "held_definition", "held_definition"), sv)
    ag = one(conn, f"select saves, saves_clean, saves_clean_status from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P[1], AG)
    c.check("ADMIT held_definition: an observed keeper value is kept raw, never a standard saves value", ag is not None and ag[0] == 1 and ag[1] is None, ag)


def checks_round4(c: Checks, conn, s: str) -> None:
    sv = one(conn, f"select saves_clean, saves_clean_status, saves_admission, saves_registry_use from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P[1], GK1)
    c.check("ADMIT held_cohort saves field: no inferred 0, hold kept for the null value",
            sv == (None, "not_filled_registry_held_cohort", "held_cohort", "held_cohort"), sv)
    n = one(conn, f"select count(*) from {s}.slv_football__player_measurements where saves_clean_status = 'inferred_zero'")
    c.check("ADMIT held_cohort: no inferred saves 0 anywhere in the tenant", n == (0,), n)


def checks_round2(c: Checks, conn, s: str) -> None:
    ctx = by(conn, f"select fixture_id, performance_use_state from {s}.slv_football__fixture_use_context where fixture_id in (%s, %s)", P12, P13)
    c.check("CTX round 2: absent from the complete list and a newer list status class are source holds",
            ctx.get(P12) == ("held_source_absent_from_current_list",) and ctx.get(P13) == ("held_source_detail_older_than_list",), ctx)
    ctx_uses(c, conn, s, {P12: "held_source_absent_from_current_list", P13: "held_source_detail_older_than_list"})
    ro = one(conn, f"select role_evidence_state, performed_role, keeper_context from {s}.slv_football__player_roles where fixture_id = %s and player_ref = %s", P[1], AF1)
    c.check("ROLE retired evidence row (removed from the register): nominal outfield again, no keeper context", ro == ("none", "nominal_outfield", False), ro)
    pm = one(conn, f"select saves, saves_use, saves_clean, saves_clean_status from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s", P[1], AF1)
    c.check("SAVES the former emergency keeper's observed 2 is kept raw, role restricted, not a keeper measure", pm == (2, "role_restricted_not_keeper", None, "not_filled_not_keeper"), pm)
    rc = one(conn, f"select population_count, observed_sum, comparison_outcome from {s}.slv_football__team_rollup_comparisons where fixture_id = %s and team_id = %s and measure = 'goalkeeper_saves'", P[1], A)
    c.check("ROLLUP keeper population follows the evidence: AG alone 1 vs team 3 -> differs (gap shown, not attributed)", rc == (1, 1, "differs"), rc)
    im = one(conn, f"select identity_mapping_state from {s}.slv_football__player_participation where fixture_id = %s and player_ref = %s", P[1], F1)
    c.check("PART a rejected mapping never changes person identity", im == ("rejected_mapping",), im)
    row = one(conn, f"select role_evidence_state from {s}.slv_football__player_roles where fixture_id = %s and player_ref = %s", P[1], GK1)
    c.check("ROLE unchanged invalid evidence stays held after a register refresh", row == ("held_invalid_evidence",), row)
    row = one(conn, f"select role_evidence_state, performed_role, role_from_minute, role_from_minute_state, keeper_context from {s}.slv_football__player_roles where fixture_id = %s and player_ref = %s", P[1], S1)
    c.check("ROLE changed evidence row (now reviewed, from minute 70): the new version is used", row == ("verified", "emergency_gk_verified", 70, "known", True), row)


def undeclared_case(c: Checks, conn, root: Path) -> None:
    """A register declaration WITHOUT the optional usable_states column: the explicit default
    (allowed ∩ {zero, positive, true, false, text_present}, negative never) applies and is
    labelled default_undeclared_column; diagnostic states never usable."""
    tenant = build_tenant({"id": f"{PREFIX}_ptu", "name": "Synthetic undeclared", "sources": {"reference": {}}},
                          PlatformDefaults(), REGISTRY)
    work = root / "ptu"
    cols = [c_ for c_ in REG_COLS if c_ != "usable_states"]
    idx = REG_COLS.index("usable_states")
    rows = [r[:idx] + r[idx + 1:] for r in reg_rows()]
    folder = work / "reference" / tenant.id
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "manifest.yaml").write_text(
        "\n".join(["manifest_version: 1", f"tenant: {tenant.id}", "registers:",
                   f"  field_registry: {{file: field_registry.csv, schema_version: 1, key: [registry_id], columns: [{', '.join(cols)}]}}"]) + "\n",
        encoding="utf-8")
    (folder / "field_registry.csv").write_text(csv_text(cols, rows), encoding="utf-8")
    kwargs: dict[str, Any] = Clock(datetime(2026, 11, 2, 11, tzinfo=UTC)).kwargs()
    kwargs["reference_dir"] = work / "reference"
    spec = REGISTRY.get("reference")
    config = tenant.enabled_sources["reference"]
    acquire_source(spec, config, tenant.id, SourceCache(work / "cache", tenant.id, "reference"), **kwargs)
    ingest_source(tenant, spec, config, pipelines_dir=str(work / "dlt"), cache_dir=work / "cache")
    code, out = dbt(tenant, work, ["build"])
    c.check("USABLE undeclared column: dbt build succeeds", code == 0, out[-1500:])
    if code != 0:
        return
    row = one(conn, f"select field_gate_state, usable_states_source, usable_state_list from {tenant.id}_silver.slv_football__registry_fields where registry_id = 'SYN-P-02'")
    c.check("USABLE undeclared column: explicit default (zero, positive; never negative or a diagnostic state), labelled as such",
            row == ("active", "default_undeclared_column", ["zero", "positive"]), row)


def main() -> int:
    os.environ[KEY_ENV] = KEY
    c = Checks()
    conn = connect()
    conn.autocommit = True
    with tempfile.TemporaryDirectory(prefix="participation-cases-") as tmp:
        work = Path(tmp)
        tenant = make_tenant(f"{PREFIX}_pt")
        s = f"{tenant.id}_silver"
        for session, checks in ((1, checks_round1), (2, checks_round2), (3, checks_round3), (4, checks_round4)):
            run_round(tenant, work, session)
            code, out = dbt(tenant, work, ["build"])
            c.check(f"PT R{session}: dbt build (models and tests) succeeds", code == 0, out[-3000:])
            if code == 0:
                checks(c, conn, s)
                player_counts_recount(c, conn, s)
        undeclared_case(c, conn, work)
        before = one(conn, f"select md5(string_agg(row_key || coalesce(input_observation_fingerprint, ''), ',' order by row_key)) from {s}.slv_football__player_measurements")
        code, out = dbt(tenant, work, ["build"])
        after = one(conn, f"select md5(string_agg(row_key || coalesce(input_observation_fingerprint, ''), ',' order by row_key)) from {s}.slv_football__player_measurements")
        c.check("PT replay: a rebuild of unchanged Bronze reproduces the measurement rows and lineage", code == 0 and before == after, out[-1500:])
    conn.close()
    print(f"\nparticipation cases: {c.passed} passed, {len(c.failed)} failed")
    for name in c.failed:
        print(f"  failed: {name}")
    return 0 if not c.failed else 1


if __name__ == "__main__":
    sys.exit(main())
