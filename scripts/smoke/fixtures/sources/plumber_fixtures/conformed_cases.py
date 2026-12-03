"""Synthetic conformed-fixture cases: crosswalk, links and their history, conformed fixtures,
played scores and official results, built by real acquisition, replay and dbt on Postgres.

Every identifier, name, date and number here is invented and means nothing: no provider data,
no real tenant, no private register, no real competition. Scripted responses imitate the
provider shapes only.

What: in-memory case tenants (ids `<random prefix>_<case>`, never tenant files):
      cf_full  api_football + football_data + reference, four rounds of sessions (fake clocks,
               httpx MockTransport, a temporary reference folder): each round replayed by the
               production ingest and built by the production dbt project (`plumber dbt`, run
               with the libpq session time zone set far from UTC to prove that link dates are
               UTC calendar dates), then checked with SQL; a final Bronze ledger edit makes one
               source's checks unknown to prove unknown freshness propagates.
      cf_dag   all three sources, round 1 Bronze, then a real Dagster run (dagster.materialize)
               of the six production dbt asset groups with the real dbt CLI: source groups before
               the conformed group, positive conformed output, own target folders.
      cf_api_fd / cf_api_ref / cf_fd_ref  two of the three sources (round 1): the conformed
               models are not built, never read a missing relation, and the source models of
               the enabled sources are.
    Cases: normalised exact / alias / collision / unmatched / retired alias / alias target out
    of scope; alias removal and register declaration hold; explicit competition scope map (valid,
    season mismatch, retired); same-date unique link, reversed teams, different date, two
    candidates, near-midnight UTC date; established link rescheduled (current disagreement,
    then cleared, with history rows), team identity change, FD key reassignment conflict, API
    fixture absent from the list, the same fixture id in two list scopes (all candidates as
    contributors, identity ambiguous, no link); regular, reviewed non-regular, scoped 'Final',
    classification conflict and unrecognised rounds; zero and null scores/status/round; AET and
    PEN periods (shootout never goals); half-time-only conflict vs agreeing full time; awarded
    played 1-1 vs verified official 0-2 vs FD 0-2, interruption 0-0 verified, candidate,
    conflicting, unknown concept and unknown fixture evidence, settlement unknown and no
    availability before the evidence was observed; typed-equivalent score encodings vs an
    absent key against a literal 'absent_key' string; discrepancy restrictions; contributor
    closure without duplicates.
    Prints one line per check; exits 1 on any failure.
Why: the conformed Silver contract (docs/contracts/silver-cleaning.md) must be proven on
    Postgres with Bronze produced by the real pipeline (docs/adr/0015-test-isolation-and-empty-
    catalogue.md: synthetic fixtures only).
Component: smoke stack only; `just smoke` runs `python -m plumber_fixtures.conformed_cases` in
    the dagster-code container after the source-stage Silver cases.
Used by: justfile (smoke).
Uses: plumber.ingest, plumber.sources, plumber.tenants, plumber.transform; the helpers of
    plumber_fixtures.silver_cases; env WAREHOUSE_* (dagster-code).
"""

from __future__ import annotations

import os
import secrets
import subprocess
import sys
import tempfile
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx

from plumber.ingest import ingest_source
from plumber.sources.acquire import acquire_source
from plumber.sources.cache import SourceCache
from plumber.tenants import PlatformDefaults, Tenant, build_tenant
from plumber.transform import dbt_command
from plumber_fixtures.silver_cases import (
    KEY,
    KEY_ENV,
    REGISTRY,
    Checks,
    Clock,
    api_envelope,
    connect,
    one,
    q,
    tables,
)

PREFIX = "f" + secrets.token_hex(3)
API_BASE = "http://conformed.invalid/api"
FD_BASE = "http://conformed.invalid/fd"
L1, L2, SEASON = 7101, 7102, 2026
FD_SCOPE = "ZB/2026"
# A session time zone far from UTC (UTC+14): a date taken from the session clock instead of
# the UTC calendar would move a 23:30 UTC kickoff to the next day.
SESSION_TZ = "Pacific/Kiritimati"

# API teams (L1 list: T1..T8, T11; L2 list: T9, T10). FD spells some names differently.
T = {1: (710101, "Ärburg City"), 2: (710102, "Bexley Rovers"), 3: (710103, "Corton-Athletic"),
     4: (710104, "Corton Athletic"), 5: (710105, "Dunmore"), 6: (710106, "Eastfield"),
     7: (710107, "Fairhaven"), 8: (710108, "Glenrock"), 9: (710201, "Harlow"),
     10: (710202, "Ivybridge"), 11: (710109, "Northwick")}
L2_TEAMS = {9, 10}
FD_NAME = {1: "Arburg City", 2: "Bexley Rov.", 5: "Dunmore Town", 6: "Eastfield", 8: "Glenrock",
           7: "Fair Haven", 11: "Northwick"}


def tid(n: int) -> int:
    return T[n][0]


def ts(y: int, m: int, d: int, hh: int, mm: int = 0) -> int:
    return int(datetime(y, m, d, hh, mm, tzinfo=UTC).timestamp())


# --- API fixtures ------------------------------------------------------------------------------
# id -> dict(home, away, round, status, kick (epoch), ht, ft, et, pen, goals, league)
X = {n: 7101000 + n for n in range(1, 28)}
Y1, Y2 = 7102001, 7102002


def fx(n: int, home: int, away: int, round_: str | None, status: str | None, kick: int, *,
       ht=(0, 0), ft=(0, 0), et=(None, None), pen=(None, None), goals=None, league=L1,
       elapsed=90) -> dict:
    return {"home": home, "away": away, "round": round_, "status": status, "kick": kick, "ht": ht,
            "ft": ft, "et": et, "pen": pen, "goals": goals if goals is not None else ft,
            "league": league, "elapsed": elapsed, "id": n}


def scenario(session: int) -> dict[int, dict]:
    """The API fixtures as the provider describes them in this session."""
    s = {
        X[1]: fx(X[1], 1, 6, "Regular Season - 1", "FT",
                 ts(2026, 9, 5, 15) if session == 1 else ts(2026, 9, 6, 15), ht=(1, 0), ft=(2, 1)),
        X[2]: fx(X[2], 2, 6 if session == 1 else 5, "Regular Season - 2", "FT", ts(2026, 9, 12, 14),
                 ht=(0, 0), ft=(1, 1)),
        X[3]: fx(X[3], 1, 6, "Regular Season - 3", "FT", ts(2026, 9, 26, 15), ft=(3, 0)),
        X[4]: fx(X[4], 6, 2, "Regular Season - 4", "FT", ts(2026, 10, 10, 19), ft=(1, 0)),
        X[5]: fx(X[5], 2, 1, "Regular Season - 5", "FT", ts(2026, 10, 3, 23, 30)),
        X[6]: fx(X[6], 8, 6, "Relegation Round", "NS", ts(2026, 10, 17, 15), ht=(None, None),
                 ft=(None, None)),
        X[7]: fx(X[7], 8, 6, "Relegation Round", "NS", ts(2026, 10, 17, 15), ht=(None, None),
                 ft=(None, None)),
        X[8]: fx(X[8], 5, 1, "Regular Season - 6", "FT", ts(2026, 10, 24, 15), ft=(1, 2)),
        X[9]: fx(X[9], 3, 6, "Regular Season - 7", "FT", ts(2026, 10, 31, 15), ft=(0, 1)),
        X[10]: fx(X[10], 6, 8, "Relegation Round", "FT", ts(2026, 11, 7, 15), ft=(2, 0)),
        X[11]: fx(X[11], 6, 8, "Relegation Decider", "NS", ts(2026, 11, 14, 15), ht=(None, None),
                  ft=(None, None)),
        X[12]: fx(X[12], 6, 5, "Regular Season - 8", "FT", ts(2026, 11, 21, 15), ft=(1, 1)),
        X[13]: fx(X[13], 1, 2, "Final", "PEN", ts(2026, 11, 28, 18), ht=(0, 0), ft=(1, 1), et=(1, 1),
                  pen=(4, 3), goals=(2, 2)),
        X[14]: fx(X[14], 2, 6, "Relegation Decider", "AET", ts(2026, 11, 29, 18), ht=(0, 0),
                  ft=(1, 1), et=(1, 0), goals=(2, 1)),
        X[15]: fx(X[15], 6, 7, None, None, ts(2026, 12, 2, 15), ht=(None, None), ft=(None, None)),
        X[16]: fx(X[16], 7, 1, "Regular Season - 10", "NS", ts(2027, 3, 6, 15), ht=(None, None),
                  ft=(None, None)),
        X[17]: fx(X[17], 1, 7, "Regular Season - 11", "FT", ts(2026, 12, 9, 15), ft=(1, 0)),
        X[18]: fx(X[18], 7, 6, "Regular Season - 12", "FT", ts(2026, 12, 10, 15), ht=(0, 0), ft=(0, 2)),
        X[19]: fx(X[19], 2, 8, "Relegation Round", "AWD", ts(2026, 9, 19, 15), ht=(1, 0), ft=(1, 1)),
        X[20]: fx(X[20], 8, 1, "Relegation Round", "ABD", ts(2026, 10, 20, 15), ht=(0, 0), ft=(0, 0),
                  elapsed=55),
        X[21]: fx(X[21], 1, 8, "Relegation Round", "FT", ts(2026, 12, 12, 15), ft=(2, 2)),
        X[22]: fx(X[22], 5, 6, "Regular Season - 13", "NS", ts(2027, 1, 9, 15), ht=(None, None),
                  ft=(None, None)),
        # scheduled between rounds 1 and 2, then gone from the list: its status was last checked
        # before kickoff (R-SCOPE-07)
        X[23]: fx(X[23], 7, 2, "Regular Season - 14", "NS", ts(2026, 11, 3, 15), ht=(None, None),
                  ft=(None, None)),
        # new in round 2: its list record (date A) establishes the link, its detail later in the
        # same session moves it to date B (within-session observations)
        X[24]: fx(X[24], 8, 1, "Relegation Round", "NS", ts(2026, 12, 5, 15), ht=(None, None),
                  ft=(None, None)),
        # list says date A, detail (answered in round 1 only) date B: an unchanged list recheck in
        # round 2 flips recency to the list
        X[25]: fx(X[25], 11, 1, "Regular Season - 16", "NS", ts(2027, 1, 2, 15), ht=(None, None),
                  ft=(None, None)),
        # linked by an alias whose target later changes, then whose register is held, then is
        # readable again with the original target
        X[26]: fx(X[26], 7, 11, "Regular Season - 17", "NS", ts(2027, 1, 16, 15), ht=(None, None),
                  ft=(None, None)),
        # FT with null scores, linked to an FD row with a full-time score
        X[27]: fx(X[27], 11, 6, "Regular Season - 18", "FT", ts(2026, 12, 27, 15), ht=(None, None),
                  ft=(None, None)),
        Y1: fx(Y1, 9, 10, "Regular Season - 1", "FT", ts(2026, 9, 5, 15), ft=(1, 0), league=L2),
        Y2: fx(Y2, 9, 10, "Final", "FT", ts(2026, 12, 20, 15), ft=(2, 1), league=L2),
    }
    if session == 1:
        del s[X[22]], s[X[24]]  # appear from round 2 on
    return s


# Detail kickoffs that differ from the list's (list date A, detail date B).
DETAIL_KICK = {X[24]: ts(2026, 12, 6, 15), X[25]: ts(2027, 1, 3, 15)}


STATUS_LONG = {"FT": "Match Finished", "AET": "Match Finished After Extra Time",
               "PEN": "Match Finished After Penalty", "NS": "Not Started", "AWD": "Technical Loss",
               "ABD": "Match Abandoned", None: None}


def item(f: dict, *, detail: bool) -> dict:
    status = None if f["status"] is None else {"long": STATUS_LONG[f["status"]], "short": f["status"],
                                                "elapsed": f["elapsed"], "extra": None}
    pair = lambda p: {"home": p[0], "away": p[1]}  # noqa: E731
    body = {
        "fixture": {"id": f["id"], "referee": None, "timezone": "UTC",
                    "date": datetime.fromtimestamp(f["kick"], UTC).isoformat(),
                    "timestamp": f["kick"], "venue": {"id": None, "name": None, "city": None},
                    "status": status if status else {"long": None, "short": None, "elapsed": None, "extra": None}},
        "league": {"id": f["league"], "name": "Case League", "season": SEASON, "round": f["round"]},
        "teams": {"home": {"id": tid(f["home"]), "name": T[f["home"]][1], "winner": None},
                  "away": {"id": tid(f["away"]), "name": T[f["away"]][1], "winner": None}},
        "goals": pair(f["goals"]),
        "score": {"halftime": pair(f["ht"]), "fulltime": pair(f["ft"]), "extratime": pair(f["et"]),
                  "penalty": pair(f["pen"])},
    }
    if detail:
        body.update(events=[], lineups=[], statistics=[], players=[])
    return body


def list_items(league: int, session: int) -> list[dict]:
    fixtures = scenario(session)
    out = []
    for f in fixtures.values():
        if f["league"] != league and not (league == L2 and f["id"] == X[12]):
            continue
        if f["id"] in (X[21], X[23]) and session > 1:
            continue  # absent from the complete list from round 2 on (its detail stays)
        body = item(f, detail=False)
        if f["id"] == X[17]:
            body["goals"] = {"home": "1", "away": 0}  # the same integer as the detail's 1
            body["score"]["fulltime"] = {"home": "1", "away": 0}
        if f["id"] == X[18]:
            body["score"]["halftime"] = {"home": "absent_key", "away": 0}  # a literal string
        out.append(body)
    return out


def detail_items(ids: list[int], session: int) -> list[dict]:
    fixtures = scenario(session)
    out = []
    for i in ids:
        if i in (X[17], X[18], X[25]) and session > 1:
            continue  # answered in round 1 only: from round 2 on the list is the newer check
        f = fixtures.get(i) or scenario(1).get(i)
        if f is None:
            continue
        body = item({**f, "kick": DETAIL_KICK.get(i, f["kick"])}, detail=True)
        if i == X[18]:
            body["score"]["halftime"] = {"away": 0}  # the home key is absent
        out.append(body)
    return out


def api_transport(session: int) -> httpx.MockTransport:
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
                "league": {"id": lid, "name": f"Case League {lid}", "type": "League"},
                "country": {"name": "Nowhere", "code": None},
                "seasons": [{"year": SEASON, "start": "2026-08-01", "end": "2027-05-30", "current": True}]}])
        elif path == "teams":
            lid = int(qp["league"])
            members = [n for n in T if (n in L2_TEAMS) == (lid == L2)]
            body = api_envelope("teams", qp, [{"team": {"id": tid(n), "name": T[n][1], "code": None,
                                                        "country": "Nowhere", "founded": None,
                                                        "national": False}, "venue": {"id": None}}
                                              for n in members])
        elif path == "fixtures" and "ids" in qp:
            body = api_envelope("fixtures", qp, detail_items([int(i) for i in qp["ids"].split("-")], session))
        elif path == "fixtures":
            body = api_envelope("fixtures", qp, list_items(int(qp["league"]), session))
        else:
            return httpx.Response(404, text="not found")
        return httpx.Response(200, json=body, headers=headers)
    return httpx.MockTransport(handler)


# --- Football-Data -----------------------------------------------------------------------------

FD_HEADER = ["Div", "Date", "Time", "HomeTeam", "AwayTeam", "FTHG", "FTAG", "FTR", "HTHG", "HTAG", "HTR"]


def fd_rows(session: int) -> list[dict]:
    def r(home, away, d, t="16:00", ft=("", ""), ht=("", "")):
        return {"HomeTeam": home, "AwayTeam": away, "Date": d, "Time": t, "FTHG": str(ft[0]),
                "FTAG": str(ft[1]), "HTHG": str(ht[0]), "HTAG": str(ht[1])}
    n = FD_NAME
    rows = [
        r(n[1], n[6], "05/09/2026" if session < 3 else "06/09/2026", ft=(2, 1), ht=(1, 0)),  # X1
        r(n[2], n[6], "12/09/2026", "15:00", ft=(1, 1), ht=(1, 0)),  # X2 (HT differs)
        r(n[6], n[1], "26/09/2026"),  # X3 reversed
        r(n[6], n[2], "11/10/2026"),  # X4 a day later
        *([r(n[2], n[1], "03/10/2026", "23:30", ft=(0, 0), ht=(0, 0))] if session < 3 else []),  # X5 near midnight UTC; gone in round 3
        r(n[8], n[6], "17/10/2026"),  # X6 / X7: two candidates
        r(n[5], n[1], "24/10/2026", ft=(1, 2)),  # X8 via alias (removed in round 2)
        r("Corton Athletic", n[6], "31/10/2026"),  # X9: collision
        r(n[6], n[8], "07/11/2026" if session == 1 else "14/11/2026", ft=(2, 0)),  # X10 -> X11
        r(n[6], n[5], "21/11/2026"),  # X12: API identity ambiguous
        r(n[1], n[2], "28/11/2026", ft=(2, 2), ht=(0, 0)),  # X13 (PEN)
        r(n[2], n[8], "19/09/2026", ft=(0, 2)),  # X19 awarded
        r(n[1], n[8], "12/12/2026", ft=(1, 2)),  # X21: FT differs (API 2-2); absent later
        r(n[8], n[2], "19/12/2026"),  # no API fixture at all
        r("Kestrel Vale", n[6], "02/01/2027"),  # unmatched name
        r(n[7], n[6], "03/01/2027"),  # retired alias
        r("Hollow Bay", n[6], "04/01/2027"),  # alias target not in scope
        r(n[8], n[1], "05/12/2026"),  # X24 (API from round 2): date A
        r(n[11], n[1], "03/01/2027"),  # X25: the detail's date B
        r("Fairhaven Utd", n[11], "16/01/2027"),  # X26 via alias
        r(n[11], n[6], "27/12/2026", ft=(1, 0)),  # X27: FD has a score, API none
        r("Dunmore", n[8], "20/01/2027"),  # exact name contradicted by an alias
        r("Mossgate", n[6], "21/01/2027"),  # two alias rows for one name
    ]
    if session > 1:
        rows.append(r(n[5], n[6], "09/01/2027"))  # X22, after the alias was removed
    return rows


def fd_csv(session: int) -> bytes:
    lines = [",".join(FD_HEADER)]
    for row in fd_rows(session):
        row = {"Div": "ZB", **row}
        lines.append(",".join(row.get(h, "") for h in FD_HEADER))
    return ("\r\n".join(lines) + "\r\n").encode()


def fd_transport(session: int) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/2627/ZB.csv"):
            return httpx.Response(200, content=fd_csv(session), headers={"content-type": "text/csv"})
        return httpx.Response(404, text="not found")
    return httpx.MockTransport(handler)


# --- reference registers -------------------------------------------------------------------------

ALIAS_COLS = ["fd_scope_key", "fd_team_name", "api_team_id", "alias_version", "status", "reviewer",
              "reviewed_at", "evidence_ref"]
SCOPE_COLS = ["fd_scope_key", "fd_division", "fd_season_start", "competition_id", "season_year",
              "mapping_version", "status", "reviewer", "reviewed_at", "evidence_ref"]
ROUND_COLS = ["competition_id", "season_year", "round_raw", "round_class", "classification_version",
              "status", "reviewer", "reviewed_at", "evidence_ref"]
DISC_COLS = ["fixture_id", "attribute", "flag", "evidence_source", "checked_at", "resolution", "reviewer"]
EV_COLS = ["evidence_id", "fixture_id", "concept", "home", "away", "authority", "evidence_level",
           "effective_date", "case_ref", "reviewer"]


def csv_text(cols: list[str], rows: list[list[Any]]) -> str:
    return "\n".join([",".join(cols)] + [",".join(str(v) for v in r) for r in rows]) + "\n"


def register_files(session: int) -> dict[str, str]:
    # From round 2 the Bexley alias is re-reviewed (same target): a register-only change.
    bexley = ("reviewer_a", "2026-10-01") if session == 1 else ("reviewer_b", "2026-11-03")
    aliases = [[FD_SCOPE, "Bexley Rov.", tid(2), "1", "active", *bexley, "case-ev-1"],
               [FD_SCOPE, "Fair Haven", tid(7), "1", "retired", "reviewer_a", "2026-10-01", "case-ev-2"],
               [FD_SCOPE, "Hollow Bay", 799999, "1", "active", "reviewer_a", "2026-10-01", "case-ev-3"]]
    if session == 1:
        aliases.append([FD_SCOPE, "Dunmore Town", tid(5), "1", "active", "reviewer_a", "2026-10-01", "case-ev-4"])
    # round 1 and 4: the original target; rounds 2-3: another team (known counterevidence)
    fairhaven = tid(7) if session in (1, 4) else tid(5)
    aliases += [[FD_SCOPE, "Fairhaven Utd", fairhaven, "1", "active", "reviewer_a", "2026-10-01", "case-ev-12"],
                [FD_SCOPE, "Dunmore", tid(6), "1", "active", "reviewer_a", "2026-10-01", "case-ev-13"],
                [FD_SCOPE, "Mossgate", tid(1), "1", "active", "reviewer_a", "2026-10-01", "case-ev-14"],
                [FD_SCOPE, "Mossgate", tid(6), "2", "active", "reviewer_a", "2026-10-02", "case-ev-15"]]
    if session == 4:  # the declaration (with a note column) and the file agree again
        aliases = [row + [""] for row in aliases]
    scopes = [[FD_SCOPE, "ZB", 2026, L1, 2026, "1", "active", "reviewer_a", "2026-10-01", "case-ev-5"],
              ["ZC/2026", "ZC", 2026, L2, 2025, "1", "active", "reviewer_a", "2026-10-01", "case-ev-6"],
              ["ZD/2026", "ZD", 2026, L2, 2026, "1", "retired", "reviewer_a", "2026-10-01", "case-ev-7"],
              # two valid rows mapping two FD scopes to one competition-season: ambiguous target
              ["ZE/2026", "ZE", 2026, 7103, 2026, "1", "active", "reviewer_a", "2026-10-01", "case-ev-16"],
              ["ZF/2026", "ZF", 2026, 7103, 2026, "1", "active", "reviewer_a", "2026-10-01", "case-ev-17"],
              # two rows for one FD scope (the register's key includes the mapping version)
              ["ZG/2026", "ZG", 2026, 7104, 2026, "1", "active", "reviewer_a", "2026-10-01", "case-ev-18"],
              ["ZG/2026", "ZG", 2026, 7104, 2026, "2", "active", "reviewer_a", "2026-10-02", "case-ev-19"]]
    rounds = [[L1, 2026, "Relegation Round", "non_regular", "1", "active", "reviewer_a", "2026-10-01", "case-ev-8"],
              [L1, 2026, "Final", "non_regular", "1", "active", "reviewer_a", "2026-10-01", "case-ev-9"],
              [L1, 2026, "Regular Season - 3", "non_regular", "1", "active", "reviewer_a", "2026-10-01", "case-ev-10"],
              [L1, 2026, "Relegation Decider", "non_regular", "1", "retired", "reviewer_a", "2026-10-01", "case-ev-11"]]
    disc = [[X[16], "home_away", "orientation_suspect", "case-src", "2026-11-01", "open", "reviewer_a"],
            [X[5], "kickoff", "attribute_disputed", "case-src", "2026-11-01", "resolved", "reviewer_a"],
            [X[4], "status", "attribute_disputed", "case-src", "2026-11-01", "open", "reviewer_a"],
            [X[17], "home_away", "orientation_suspect", "case-src", "2026-11-01", "open", "reviewer_a"]]
    evidence = [["ev-awd", X[19], "official_result", 0, 2, "case-authority", "authority_verified", "2026-10-01", "case-1", "reviewer_a"],
                ["ev-int", X[20], "score_at_interruption", 0, 0, "case-authority", "authority_verified", "2026-10-20", "case-2", "reviewer_a"],
                ["ev-sec", X[20], "official_result", 0, 3, "case-press", "secondary_report", "", "case-3", "reviewer_a"],
                ["ev-odd", X[19], "replay_ordered", 0, 0, "case-authority", "authority_verified", "2026-10-02", "case-4", "reviewer_a"],
                ["ev-unk", 7199999, "official_result", 1, 0, "case-authority", "authority_verified", "2026-10-03", "case-5", "reviewer_a"],
                ["ev-c1", X[5], "official_result", 1, 0, "case-authority", "authority_verified", "2026-10-04", "case-6", "reviewer_a"],
                ["ev-c2", X[5], "official_result", 0, 1, "case-authority", "authority_verified", "2026-10-05", "case-7", "reviewer_a"]]
    files = {"team_aliases.csv": csv_text(ALIAS_COLS + (["note"] if session == 4 else []), aliases),
             "competition_scopes.csv": csv_text(SCOPE_COLS, scopes),
             "round_classifications.csv": csv_text(ROUND_COLS, rounds),
             "fixture_discrepancies.csv": csv_text(DISC_COLS, disc)}
    if session > 1:
        files["official_result_evidence.csv"] = csv_text(EV_COLS, evidence)
    return files


def manifest(tenant: str, session: int) -> str:
    def decl(name: str, cols: list[str], key: list[str], version: int = 1) -> str:
        return (f"  {name}: {{file: {name}.csv, schema_version: {version}, key: [{', '.join(key)}], "
                f"columns: [{', '.join(cols)}]}}")
    # round 3: declaration changed while the file still has the old header (read refused);
    # round 4: a file matching the new declaration
    alias_cols = ALIAS_COLS + (["note"] if session >= 3 else [])
    lines = ["manifest_version: 1", f"tenant: {tenant}", "registers:",
             decl("team_aliases", alias_cols, ["fd_scope_key", "fd_team_name", "alias_version"],
                  2 if session >= 3 else 1),
             decl("competition_scopes", SCOPE_COLS, ["fd_scope_key", "mapping_version"]),
             decl("round_classifications", ROUND_COLS, ["competition_id", "season_year", "round_raw"]),
             decl("fixture_discrepancies", DISC_COLS, ["fixture_id", "attribute"])]
    if session > 1:
        lines.append(decl("official_result_evidence", EV_COLS, ["evidence_id"]))
    return "\n".join(lines) + "\n"


def place_reference(root: Path, tenant: str, session: int) -> None:
    folder = root / tenant
    folder.mkdir(parents=True, exist_ok=True)
    files = {"manifest.yaml": manifest(tenant, session), **register_files(session)}
    for name, text in files.items():
        path = folder / name
        if path.exists():
            path.unlink()  # a fresh inode each time (never a second hard link)
        path.write_text(text, encoding="utf-8")


# --- tenants, rounds, dbt ------------------------------------------------------------------------

def make_tenant(tenant_id: str, sources: set[str]) -> Tenant:
    data: dict[str, Any] = {"id": tenant_id, "name": f"Synthetic {tenant_id}", "sources": {}}
    if "api_football" in sources:
        data["sources"]["api_football"] = {"api_key_env": KEY_ENV, "leagues": [L1, L2], "seasons": [SEASON],
                                           "current_season": SEASON, "base_url": API_BASE}
    if "football_data" in sources:
        data["sources"]["football_data"] = {"divisions": ["ZB"], "seasons": [SEASON],
                                            "current_season": SEASON, "base_url": FD_BASE}
    if "reference" in sources:
        data["sources"]["reference"] = {}
    return build_tenant(data, PlatformDefaults(), REGISTRY)


# Session clocks per round: API (day d, 10:00), then reference (d, 11:00), FD on its own day
# (09:00), so evaluation points never see half a session of another source. Round 3's FD session
# is in the next ISO week: the source allows only so many sessions per week (refresh guard).
# Round 4 needs no FD change: its FD session is refused by the source's own guard (at least 72 h
# between sessions), which is expected and changes nothing.
ROUNDS = {1: (2, 2), 2: (4, 5), 3: (9, 10), 4: (11, 12)}  # round -> (API/reference day, FD day)


def run_round(tenant: Tenant, work: Path, session: int) -> None:
    api_day, fd_day = ROUNDS[session]
    cache = work / "cache"
    for name, config in tenant.enabled_sources.items():
        spec = REGISTRY.get(name)
        start = {"football_data": datetime(2026, 11, fd_day, 9, tzinfo=UTC),
                 "api_football": datetime(2026, 11, api_day, 10, tzinfo=UTC),
                 "reference": datetime(2026, 11, api_day, 11, tzinfo=UTC)}[name]
        kwargs: dict[str, Any] = Clock(start).kwargs()
        if name == "api_football":
            kwargs["transport"] = api_transport(session)
        elif name == "football_data":
            kwargs["transport"] = fd_transport(session)
        else:
            place_reference(work / "reference", tenant.id, session)
            kwargs["reference_dir"] = work / "reference"
        acquire_source(spec, config, tenant.id, SourceCache(cache, tenant.id, name), **kwargs)
        ingest_source(tenant, spec, config, pipelines_dir=str(work / "dlt"), cache_dir=cache)


def dbt(tenant: Tenant, work: Path, args: list[str]) -> tuple[int, str]:
    """`plumber dbt` with its own target/log folders and the libpq session time zone SESSION_TZ."""
    full = [*args, "--target-path", str(work / "dbt-target"), "--log-path", str(work / "dbt-logs")]
    proc = subprocess.run(dbt_command(tenant, full), capture_output=True, text=True, check=False,
                          env={**os.environ, "PGTZ": SESSION_TZ})
    return proc.returncode, proc.stdout[-6000:]


# --- checks ------------------------------------------------------------------------------------

def rows_by(conn, sql: str, *args) -> dict:
    return {r[0]: r[1:] for r in q(conn, sql, *args)}


def checks_round1(c: Checks, conn, s: str) -> None:
    xw = rows_by(conn, f"select fd_team_name, mapping_state, api_team_id, exact_candidate_count, alias_state from {s}.slv_football__team_crosswalk")
    c.check("R1 crosswalk: accents/case normalised exact; punctuation collision held; reviewed alias; retired, out-of-scope and unknown names explicit",
            xw.get("Arburg City", ())[:2] == ("matched_exact", tid(1)) and xw.get("Eastfield", ())[:2] == ("matched_exact", tid(6))
            and xw.get("Bexley Rov.", ())[:2] == ("matched_alias", tid(2))
            and xw.get("Corton Athletic", ())[:3] == ("collision", None, 2)
            and xw.get("Dunmore Town", ())[:2] == ("matched_alias", tid(5))
            and xw.get("Fair Haven", ())[:1] == ("alias_retired",)
            and xw.get("Hollow Bay", ())[:2] == ("alias_target_not_in_scope", None)
            and xw.get("Kestrel Vale", ())[:2] == ("unmatched", None)
            and xw.get("Glenrock", ())[:2] == ("matched_exact", tid(8)), xw)
    csm = rows_by(conn, f"select fd_scope_key, mapping_state, competition_id, fd_scope_observed from {s}.slv_football__competition_scopes")
    c.check("R1 competition scopes: reviewed map used; season mismatch and retired rows reviewable, never mapped",
            csm.get(FD_SCOPE) == ("mapped", L1, True) and csm.get("ZC/2026") == ("season_mismatch", None, False)
            and csm.get("ZD/2026") == ("retired", None, False), csm)
    c.check("R1 competition scopes: two FD scopes on one competition-season -> both ambiguous_target; two rows for one scope -> duplicate_rows; no winner",
            csm.get("ZE/2026") == ("ambiguous_target", None, False) and csm.get("ZF/2026") == ("ambiguous_target", None, False)
            and csm.get("ZG/2026") == ("duplicate_rows", None, False), csm)
    row = one(conn, f"select count(*) from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__competition_scopes' and row_key = 'csm:ZG/2026' and role = 'scope_map_row'")
    c.check("R1 duplicate scope rows: both register rows are contributors", row == (2,), row)
    xw2 = rows_by(conn, f"select fd_team_name, mapping_state, api_team_id, alias_state from {s}.slv_football__team_crosswalk")
    c.check("R1 crosswalk: an alias contradicting a unique exact name -> conflict_exact_alias (no team); two alias rows for one name -> none applies",
            xw2.get("Dunmore") == ("conflict_exact_alias", None, "usable")
            and xw2.get("Mossgate") == ("alias_not_usable", None, "ambiguous_rows"), (xw2.get("Dunmore"), xw2.get("Mossgate")))
    row = one(conn, f"select count(*) from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__team_crosswalk' and row_key = %s and role = 'alias_row'",
              "xw:" + FD_SCOPE + "/" + one(conn, "select left(encode(sha256(convert_to('Mossgate', 'UTF8')), 'hex'), 16)")[0])
    c.check("R1 ambiguous alias rows: both rows are contributors", row == (2,), row)

    lk = rows_by(conn, f"select case when link_kind = 'api_anchor' then fixture_id::text else fd_record_key end, link_state, link_reason, revalidation_state from {s}.slv_football__fixture_links")
    g = lambda k: lk.get(str(k), ())  # noqa: E731
    c.check("R1 links: exact and alias same-date unique pairs linked (new_link)",
            g(X[1]) == ("linked", "date_agrees", "new_link") and g(X[2]) == ("linked", "date_agrees", "new_link")
            and g(X[8]) == ("linked", "date_agrees", "new_link"), (g(X[1]), g(X[2]), g(X[8])))
    c.check("R1 links: reversed teams and a day later are not linked (fd_only with reason; API api_only)",
            lk.get("Eastfield|Arburg City", ())[:2] == ("fd_only", "orientation_reversed")
            and lk.get("Eastfield|Bexley Rov.", ())[:2] == ("fd_only", "date_disagrees")
            and g(X[3])[:2] == ("api_only", "no_fd_counterpart") and g(X[4])[:2] == ("api_only", "no_fd_counterpart"),
            (lk.get("Eastfield|Arburg City"), lk.get("Eastfield|Bexley Rov."), g(X[3]), g(X[4])))
    c.check("R1 links: two same-date candidates -> ambiguous on both sides, nothing linked",
            lk.get("Glenrock|Eastfield", ())[:2] == ("ambiguous", "multiple_api_candidates")
            and g(X[6])[:2] == ("ambiguous", "fd_candidate_ambiguous") and g(X[7])[:2] == ("ambiguous", "fd_candidate_ambiguous"),
            (lk.get("Glenrock|Eastfield"), g(X[6]), g(X[7])))
    c.check("R1 links: collision, unmatched, retired-alias and out-of-scope names stay fd_only; no API candidate at all -> no_api_candidate",
            lk.get("Corton Athletic|Eastfield", ())[:2] == ("fd_only", "home_team_not_mapped")
            and lk.get("Kestrel Vale|Eastfield", ())[:2] == ("fd_only", "home_team_not_mapped")
            and lk.get("Fair Haven|Eastfield", ())[:2] == ("fd_only", "home_team_not_mapped")
            and lk.get("Hollow Bay|Eastfield", ())[:2] == ("fd_only", "home_team_not_mapped")
            and lk.get("Glenrock|Bexley Rov.", ())[:2] == ("fd_only", "no_api_candidate"), lk)
    c.check("R1 links: same fixture id in two list scopes -> identity ambiguous, held, no link",
            g(X[12])[:2] == ("held_for_review", "api_identity_ambiguous")
            and lk.get("Eastfield|Dunmore Town", ())[:2] == ("held_for_review", "api_identity_ambiguous"),
            (g(X[12]), lk.get("Eastfield|Dunmore Town")))
    c.check("R1 links: competition-season without a mapped FD scope -> api_only no_mapped_fd_scope",
            g(Y1)[:2] == ("api_only", "no_mapped_fd_scope") and g(Y2)[:2] == ("api_only", "no_mapped_fd_scope"), (g(Y1), g(Y2)))
    row = one(conn, f"select link_state, api_kickoff_date_utc, fd_date, date_diagnostic, time_diagnostic, fd_vs_api_kickoff_diff_min, score_diagnostic from {s}.slv_football__fixture_links where fixture_id = %s and link_kind = 'api_anchor'", X[5])
    c.check("R1 near-midnight kickoff 23:30 UTC links on its UTC date under a UTC+14 session; time differs only as a diagnostic",
            row == ("linked", date(2026, 10, 3), date(2026, 10, 3), "date_agrees", "time_differs", Decimal(-60), "score_agrees"), row)
    row = one(conn, f"select time_diagnostic, fd_vs_api_kickoff_diff_min, score_diagnostic from {s}.slv_football__fixture_links where fixture_id = %s and link_kind = 'api_anchor'", X[1])
    c.check("R1 kickoff and score diagnostics agree for the exact link", row == ("time_agrees", Decimal(0), "score_agrees"), row)

    fx3 = one(conn, f"select multiple_list_records, list_record_count, list_candidate_scope_keys, (select array_agg(e ->> 'role' order by e ->> 'source_scope_key') from jsonb_array_elements(contributors) e where e ->> 'role' like 'api_list%%') from {s}.slv_api_football__fixtures where fixture_id = %s", X[12])
    c.check("R1 duplicate list records across scopes: both are contributors (selected list + candidate), both scopes listed",
            fx3 is not None and fx3[0] is True and fx3[1] == 2
            and fx3[2] == [f"league={L1}/season={SEASON}", f"league={L2}/season={SEASON}"]
            and sorted(fx3[3]) == ["api_list", "api_list_candidate"], fx3)

    cf = rows_by(conn, f"select fixture_id, round_category, round_class_basis, regular_comparison_state, status_eligibility, performance_use_state, home_away_use, disputed_attributes from {s}.slv_football__fixtures")
    c.check("R1 rounds: standard label regular; reviewed Relegation Round non_regular; scoped Final non_regular here and unknown in another competition-season",
            cf.get(X[1], ())[:3] == ("regular", "standard_label", "included_regular")
            and cf.get(X[6], ())[:3] == ("non_regular", "reviewed_classification", "excluded_non_regular")
            and cf.get(X[13], ())[:2] == ("non_regular", "reviewed_classification")
            and cf.get(Y2, ())[:3] == ("unknown", "unrecognized_label", "held_round_unknown"),
            {k: cf.get(k) for k in (X[1], X[6], X[13], Y2)})
    c.check("R1 rounds: a reviewed row reclassifying a standard label -> conflict held; a retired row classifies nothing; null round unknown",
            cf.get(X[3], ())[:2] == ("unknown", "classification_conflict")
            and cf.get(X[11], ())[:2] == ("unknown", "classification_not_usable")
            and cf.get(X[15], ())[:2] == ("unknown", "round_missing"), {k: cf.get(k) for k in (X[3], X[11], X[15])})
    c.check("R1 status: FT eligible; AET/PEN with extra-time context; NS kept and excluded; awarded/abandoned excluded; null status excluded as unseen",
            cf.get(X[1], ())[3:5] == ("eligible_full_match", "eligible_full_match")
            and cf.get(X[13], ())[3] == "eligible_with_extra_time_context" and cf.get(X[14], ())[3] == "eligible_with_extra_time_context"
            and cf.get(X[16], ())[3] == "excluded_scheduled" and cf.get(X[19], ())[4] == "excluded_awarded"
            and cf.get(X[20], ())[4] == "excluded_abandoned" and cf.get(X[15], ())[4] == "excluded_unseen_status",
            {k: cf.get(k) for k in (X[1], X[13], X[16], X[19], X[20], X[15])})
    c.check("R1 discrepancies: open orientation restricts home/away only; open disputed status excludes performance; resolved row restricts nothing",
            cf.get(X[16], ())[5] == "restricted_orientation_suspect" and cf.get(X[16], ())[3] == "excluded_scheduled"
            and cf.get(X[4], ())[4] == "excluded_discrepancy" and cf.get(X[4], ())[6] == ["status"]
            and cf.get(X[5], ())[4:7] == ("eligible_full_match", "usable", []),
            {k: cf.get(k) for k in (X[16], X[4], X[5])})
    c.check("R1 ambiguous API identity is an explicit source hold on the conformed fixture",
            cf.get(X[12], ())[4] == "held_source_api_identity_ambiguous", cf.get(X[12]))
    n = one(conn, f"select count(*) from {s}.slv_football__fixtures")
    c.check("R1 every source fixture is conformed (future, non-regular, held, unlinked included)", n == (27,), n)
    row = one(conn, f"select status_possibly_stale from {s}.slv_football__fixtures where fixture_id = %s", X[23])
    c.check("R1 scheduled fixture checked before its kickoff, kickoff still ahead of the latest check: not stale", row == (False,), row)

    ps = {(r[0], r[1]): r[2:] for r in q(conn, f"select fixture_id, score_period, score_home, score_away, cross_provider_comparison, cross_provider_state, played_value_use, outcome, counts_as_goals, unit from {s}.slv_football__played_scores where fixture_id in (%s, %s, %s, %s, %s, %s, %s)", X[1], X[2], X[5], X[13], X[14], X[15], X[19])}
    c.check("R1 played: agreeing linked FT is usable; zeros are values (0-0 draw)",
            ps.get((X[1], "regulation"), ())[2:6] == ("agree", None, "usable", "home_win")
            and ps.get((X[5], "regulation"), ())[:6] == (0, 0, "agree", None, "usable", "draw"),
            (ps.get((X[1], "regulation")), ps.get((X[5], "regulation"))))
    c.check("R1 played: a half-time-only conflict holds half time only; full time stays usable",
            ps.get((X[2], "halftime"), ())[2:5] == ("disagree", "held_unexplained_disagreement", "held_cross_provider")
            and ps.get((X[2], "regulation"), ())[2:6] == ("agree", None, "usable", "draw"),
            (ps.get((X[2], "halftime")), ps.get((X[2], "regulation"))))
    c.check("R1 played: PEN keeps regulation, after-ET cumulative and shootout apart; FD FT is not compared with API regulation; shootout never goals",
            ps.get((X[13], "regulation"), ())[:3] == (1, 1, "not_comparable_concept")
            and ps.get((X[13], "after_extra_time_cumulative"), ())[:3] == (2, 2, "not_applicable_no_fd_period")
            and ps.get((X[13], "shootout"), ())[:2] == (4, 3) and ps.get((X[13], "shootout"), ())[5:] == (None, False, "shootout_penalties")
            and ps.get((X[13], "halftime"), ())[2] == "agree",
            {k: v for k, v in ps.items() if k[0] == X[13]})
    c.check("R1 played: AET after-extra-time cumulative usable without FD (single source), extratime raw held",
            ps.get((X[14], "after_extra_time_cumulative"), ())[:6] == (2, 1, "not_applicable_no_fd_period", None, "usable", "home_win")
            and ps.get((X[14], "regulation"), ())[2] == "single_source_api"
            and ps.get((X[14], "extratime_raw"), ())[4] == "held_definition",
            {k: v for k, v in ps.items() if k[0] == X[14]})
    ft = {r[0]: r[1:] for r in q(conn, f"select score_period, score_home, score_away, fd_home, fd_away, cross_provider_comparison, cross_provider_state, played_value_use, outcome from {s}.slv_football__played_scores where fixture_id = %s", X[21])}
    lk21 = one(conn, f"select link_state, score_diagnostic from {s}.slv_football__fixture_links where fixture_id = %s and link_kind = 'api_anchor'", X[21])
    c.check("R1 played: unexplained full-time conflict (API 2-2, FD 1-2) holds regulation outcome, both values kept; the link is unaffected (score is a diagnostic)",
            ft.get("regulation") == (2, 2, 1, 2, "disagree", "held_unexplained_disagreement", "held_cross_provider", None)
            and ft.get("halftime", ())[4] == "not_comparable_missing_value" and lk21 == ("linked", "score_differs"), (ft, lk21))
    p27 = one(conn, f"select api_value_state, cross_provider_comparison, played_value_use, outcome from {s}.slv_football__played_scores where fixture_id = %s and score_period = 'regulation'", X[27])
    l27 = one(conn, f"select link_state, score_diagnostic from {s}.slv_football__fixture_links where fixture_id = %s and link_kind = 'api_anchor'", X[27])
    c.check("R1 linked FT with a null API score and an FD score: unknown value, not comparable, never a score difference or an FD fill",
            p27 == ("missing", "not_comparable_missing_value", "unknown_value", None) and l27 == ("linked", "not_comparable"), (p27, l27))
    ou = rows_by(conn, f"select fixture_id, played_value_use, outcome, outcome_use_state from {s}.slv_football__played_scores where score_period = 'regulation' and fixture_id in (%s, %s, %s)", X[17], X[4], X[1])
    c.check("R1 per-use gate: a usable played outcome is not an oriented-use approval (orientation suspect, disputed status restrict it; the played fact stays)",
            ou.get(X[17]) == ("usable", "home_win", "restricted_orientation_suspect")
            and ou.get(X[4]) == ("usable", "home_win", "excluded_discrepancy")
            and ou.get(X[1]) == ("usable", "home_win", "usable"), ou)
    c.check("R1 played: null score with null status is unknown, never 0; awarded match is not ordinary performance",
            ps.get((X[15], "regulation"), ())[:2] == (None, None) and ps.get((X[15], "regulation"), ())[4] == "unknown_status"
            and ps.get((X[19], "regulation"), ())[:5] == (1, 1, "not_comparable_status", None, "not_ordinary_performance"),
            (ps.get((X[15], "regulation")), ps.get((X[19], "regulation"))))

    sc = {(r[0], r[1]): r[2:] for r in q(conn, f"select fixture_id, score_period, score_comparison, is_held, score_home_state from {s}.slv_api_football__fixture_scores where fixture_id in (%s, %s)", X[17], X[18])}
    c.check("R1 source scores (detail newer): '1' vs 1 is an equivalent encoding; literal 'absent_key' vs an absent key disagrees (flag only)",
            sc.get((X[17], "regulation"), ())[:2] == ("agree_equivalent_encoding", False)
            and sc.get((X[17], "after_extra_time_cumulative")) is None
            and sc.get((X[18], "halftime"), ())[:3] == ("disagree", False, "absent_key"), sc)

    dup = one(conn, f"select count(*) - count(distinct (derived_model, row_key, provider, source_record_type, source_scope_key, source_record_key, version_id)) from {s}.slv_lineage__football_contributors")
    c.check("R1 normalised contributors: no duplicate contributor in any derived row", dup == (0,), dup)
    row = one(conn, f"select count(*) filter (where role like '%%api_list_candidate%%'), count(*) filter (where provider = 'football_data'), count(*) filter (where provider = 'reference' and source_record_type = 'manifest') from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__fixture_links' and row_key = %s", f"lnk:{X[12]}")
    c.check("R1 ambiguous link lineage: the other list candidate, the FD candidate and register declarations are contributors",
            row is not None and row[0] == 1 and row[1] >= 1 and row[2] >= 1, row)
    row = one(conn, f"select count(*), count(*) filter (where payload_hash is null and version_id is null), count(*) filter (where provider = 'reference' and source_record_type = 'team_aliases') from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__team_crosswalk' and row_key like %s", f"xw:{FD_SCOPE}/%")
    c.check("R1 crosswalk lineage: every alias row (8 names with rows) and scope checks (no payload hash) are contributors", row is not None and row[1] > 0 and row[2] == 8, row)
    row = one(conn, f"select count(*) filter (where role like '%%score_value%%'), count(*) filter (where provider = 'api_football' and source_record_type = 'fixture'), count(*) from {s}.slv_lineage__football_contributors where derived_model = 'slv_api_football__fixture_scores' and row_key = %s", f"fs:{X[2]}/halftime")
    c.check("R1 score row lineage closes over its context (value version merged with its context entry, list record)", row == (1, 1, 2), row)
    row = one(conn, f"select unknown_required_contributor_count, oldest_contributor_last_checked_at is not null from {s}.slv_football__played_scores where fixture_id = %s and score_period = 'regulation'", X[1])
    c.check("R1 played score freshness known when every required check is known", row == (0, True), row)
    for model in ("slv_football__fixtures", "slv_football__played_scores", "slv_football__fixture_links", "slv_football__team_crosswalk", "slv_football__official_results"):
        cols = {r[0] for r in q(conn, "select column_name from information_schema.columns where table_schema = %s and table_name = %s", s, model)}
        c.check(f"R1 {model}: derived row has row_key, rule, input_set_hash and no payload hash of its own",
                {"row_key", "derivation_rule", "input_set_hash", "input_observation_fingerprint"} <= cols and "payload_hash" not in cols, sorted(cols)[:5])


def api_session_of(conn, s: str, t) -> str | None:
    b = s.replace("_silver", "_bronze")
    row = one(conn, f"select f.session_id from {b}.api_football_snapshots s join {b}.api_football_fetches f on f.fetch_id = s.snapshot_id where s.fetched_at = %s limit 1", t)
    return row[0] if row else None


def checks_round2(c: Checks, conn, s: str) -> None:
    b = s.replace("_silver", "_bronze")
    h24 = q(conn, f"select valid_from, link_state, link_reason, revalidation_state, established_at = valid_from from {s}.slv_football__fixture_link_history where link_id = %s order by valid_from", f"lnk:{X[24]}")
    linked24 = [h for h in h24 if h[1] == "linked"]
    c.check("R2 within one API session: the new list record (date A) establishes the link, the later detail (date B) keeps it in current disagreement; two points, one session",
            len(linked24) >= 2 and linked24[0][2:5] == ("date_agrees", "new_link", True)
            and linked24[1][2:4] == ("date_disagrees", "current_disagreement") and linked24[0][0] < linked24[1][0]
            and api_session_of(conn, s, linked24[0][0]) is not None
            and api_session_of(conn, s, linked24[0][0]) == api_session_of(conn, s, linked24[1][0]), h24)
    h25 = q(conn, f"select valid_from, link_state, link_reason, revalidation_state from {s}.slv_football__fixture_link_history where link_id = %s order by valid_from", f"lnk:{X[25]}")
    flip = [h for h in h25 if h[3] == "current_disagreement"]
    vers = {r[0] for r in q(conn, f"select observed_at from {b}.api_football_versions where record_key = %s", str(X[25]))}
    checks = {r[0] for r in q(conn, f"select r.fetched_at from {b}.api_football_records r join {b}.api_football_snapshots s using (snapshot_id) where s.valid and r.record_type = 'fixture' and r.record_key = %s", str(X[25]))}
    c.check("R2 an unchanged list recheck that flips list/detail recency is its own point (a check, not a version observation)",
            bool(flip) and flip[0][0] in checks and flip[0][0] not in vers and flip[0][2] == "date_disagrees", (h25, sorted(vers)))
    lk = rows_by(conn, f"select case when link_kind = 'api_anchor' then fixture_id::text else fd_record_key end, link_state, link_reason, revalidation_state from {s}.slv_football__fixture_links")
    g = lambda k: lk.get(str(k), ())  # noqa: E731
    c.check("R2 rescheduled API fixture keeps its established link: current_disagreement date_disagrees",
            g(X[1]) == ("linked", "date_disagrees", "current_disagreement"), g(X[1]))
    c.check("R2 changed team identity of a linked fixture -> held_for_review, no re-link",
            g(X[2])[:2] == ("held_for_review", "team_identity_changed"), g(X[2]))
    c.check("R2 alias removed: the established link stays (mapping unavailable flagged); a new FD row with that name is not linked",
            g(X[8]) == ("linked", "team_mapping_unavailable", "current_disagreement")
            and lk.get("Dunmore Town|Eastfield", ())[:2] == ("fd_only", "home_team_not_mapped")
            and g(X[22])[:2] == ("api_only", "no_fd_counterpart"), (g(X[8]), lk.get("Dunmore Town|Eastfield"), g(X[22])))
    c.check("R2 FD record now matching another fixture: reassignment conflict held on both fixtures, no new link",
            g(X[10])[:2] == ("held_for_review", "reassignment_conflict") and g(X[11])[:2] == ("held_for_review", "reassignment_conflict")
            and "Eastfield|Glenrock" not in lk, (g(X[10]), g(X[11])))
    row = one(conn, f"select status_class, status_possibly_stale, performance_use_state from {s}.slv_football__fixtures where fixture_id = %s", X[23])
    c.check("R2 scheduled fixture whose kickoff passed after its status' last check: possibly stale, still scheduled (never assumed played)",
            row == ("scheduled", True, "excluded_scheduled"), row)
    c.check("R2 linked fixture absent from the complete list -> held_for_review (detail kept)",
            g(X[21])[:2] == ("held_for_review", "api_absent_from_list"), g(X[21]))
    row = one(conn, f"select count(*) filter (where e ->> 'role' = 'api_list_absent' and e ->> 'payload_hash' is null) from {s}.slv_football__fixture_links, jsonb_array_elements(contributors) e where fixture_id = %s and link_kind = 'api_anchor'", X[21])
    c.check("R2 the list absence is a link contributor without a payload hash", row == (1,), row)
    xw = rows_by(conn, f"select fd_team_name, mapping_state from {s}.slv_football__team_crosswalk")
    hist = q(conn, f"select link_state, link_reason, change_kind, home_alias_version_id, home_alias_reviewer, list_version_id, detail_version_id, fd_version_id from {s}.slv_football__fixture_link_history where link_id = %s order by valid_from", f"lnk:{X[5]}")
    linked = [h for h in hist if h[0] == "linked"]
    c.check("R2 alias re-reviewed (register-only change): a new history row with the new alias version, same state, provider versions unchanged",
            len(linked) >= 2 and linked[1][2] == "inputs_changed_state_same" and linked[1][:2] == linked[0][:2]
            and linked[1][3] != linked[0][3] and (linked[0][4], linked[1][4]) == ("reviewer_a", "reviewer_b")
            and linked[1][5:] == linked[0][5:], hist)
    first = one(conn, f"select home_alias_version_id is not null, home_alias_reviewer, home_alias_reviewed_at from {s}.slv_football__fixture_link_history where link_id = %s and link_state = 'linked' order by valid_from limit 1", f"lnk:{X[8]}")
    c.check("R2 history keeps the alias version and review that established a link even after the alias row was removed",
            first == (True, "reviewer_a", date(2026, 10, 1)), first)
    c.check("R2 crosswalk after alias removal: unmatched (explicit), others unchanged",
            xw.get("Dunmore Town") == ("unmatched",) and xw.get("Bexley Rov.") == ("matched_alias",), xw)

    sc = {(r[0], r[1]): r[2:] for r in q(conn, f"select fixture_id, score_period, score_comparison, period_hold_reason, is_held, list_score_pair_raw from {s}.slv_api_football__fixture_scores where fixture_id in (%s, %s)", X[17], X[18])}
    c.check("R2 newer list in another lossless encoding ('1' vs 1): equivalent, not held",
            sc.get((X[17], "regulation"), ())[:3] == ("agree_equivalent_encoding", None, False), sc.get((X[17], "regulation")))
    c.check("R2 newer list with a literal 'absent_key' string vs the detail's absent key: a real disagreement, held; presence kept in evidence",
            sc.get((X[18], "halftime"), ())[:3] == ("disagree", "newer_list_differs", True)
            and sc.get((X[18], "halftime"), ())[3] == {"home_present": True, "home": "absent_key", "away_present": True, "away": 0},
            sc.get((X[18], "halftime")))
    row = one(conn, f"select goals_outcome from {s}.slv_api_football__fixtures where fixture_id = %s", X[17])
    c.check("R2 source fixture goals in another encoding: agree_equivalent_encoding", row == ("agree_equivalent_encoding",), row)

    of = rows_by(conn, f"select evidence_id, evidence_state, official_value_state, played_relation, fd_relation, performance_use_state, settlement_state, observed_since > effective_date::timestamptz from {s}.slv_football__official_results")
    c.check("R2 official: awarded 0-2 verified vs played 1-1 -> explained concept difference; FD 0-2 official-aligned; still excluded_awarded; settlement unknown; observed after its effective date",
            of.get("ev-awd") == ("verified", "official_verified", "explained_concept_difference", "fd_official_aligned",
                                 "excluded_awarded", "unknown_no_settlement_source", True), of.get("ev-awd"))
    c.check("R2 official: interruption 0-0 verified agrees with the played 0-0 and keeps the match excluded_abandoned",
            of.get("ev-int", ())[:5] == ("verified", "official_verified", "concept_values_agree", "not_evaluated", "excluded_abandoned"), of.get("ev-int"))
    c.check("R2 official: secondary report -> candidate; unknown concept, unknown fixture and conflicting verified rows held, none dropped",
            of.get("ev-sec", ())[:2] == ("candidate_unverified", "official_candidate_unverified")
            and of.get("ev-odd", ())[0] == "held_concept_unrecognized" and of.get("ev-unk", ())[0] == "held_fixture_unknown"
            and of.get("ev-c1", ())[0] == "held_conflicting_evidence" and of.get("ev-c2", ())[0] == "held_conflicting_evidence"
            and len(of) == 7, of)
    ps = one(conn, f"select score_home, score_away, played_value_use, cross_provider_comparison from {s}.slv_football__played_scores where fixture_id = %s and score_period = 'regulation'", X[19])
    c.check("R2 played score of the awarded match stays the played 1-1 (no official or FD fill)", ps == (1, 1, "not_ordinary_performance", "not_comparable_status"), ps)
    cols = {r[0] for r in q(conn, "select column_name from information_schema.columns where table_schema = %s and table_name like 'slv_football__%%' and (column_name like '%%settle%%' or column_name like '%%available_from%%')", s)}
    c.check("R2 no settlement value or pre-observation availability column exists anywhere in the conformed models",
            cols == {"settlement_state"}, cols)


def checks_round3(c: Checks, conn, s: str) -> None:
    lk = rows_by(conn, f"select case when link_kind = 'api_anchor' then fixture_id::text else fd_record_key end, link_state, link_reason, revalidation_state from {s}.slv_football__fixture_links")
    g = lambda k: lk.get(str(k), ())  # noqa: E731
    c.check("R3 FD catches up with the new date: cleared_after_revalidation", g(X[1]) == ("linked", "date_agrees", "cleared_after_revalidation"), g(X[1]))
    hist = q(conn, f"select link_state, link_reason, revalidation_state, change_kind, is_current from {s}.slv_football__fixture_link_history where link_id = %s order by valid_from", f"lnk:{X[1]}")
    linked = [h for h in hist if h[0] == "linked"]
    seq = [h[2] for i, h in enumerate(linked) if i == 0 or h[2] != linked[i - 1][2]]
    c.check("R3 link history of the rescheduled fixture: new link -> current disagreement (list, then detail of the same session) -> cleared, current row last",
            seq == ["new_link", "current_disagreement", "cleared_after_revalidation"]
            and linked[-1][3] == "state_changed" and hist[-1][4] is True and all(h[0] == "linked" for h in linked), hist)
    vf = q(conn, f"select valid_from from {s}.slv_football__fixture_link_history")
    b = s.replace("_silver", "_bronze")
    times: set = set()
    for src in ("api_football", "football_data", "reference"):
        times |= {r[0] for r in q(conn, f"select observed_at from {b}.{src}_versions")}
        times |= {r[0] for r in q(conn, f"select r.fetched_at from {b}.{src}_records r join {b}.{src}_snapshots s using (snapshot_id) where s.valid")}
    c.check("R3 every history valid_from is a Bronze observation time (a version observation or a successful check; no build or query time)",
            bool(vf) and all(r[0] in times for r in vf), (len(vf), len(times)))
    c.check("R3 alias register read under an older declaration (held): established alias links stay, mapping unavailable",
            g(X[13]) == ("linked", "team_mapping_unavailable", "current_disagreement"), g(X[13]))
    row = one(conn, f"select link_state, link_reason, score_diagnostic, date_diagnostic, fd_version_id from {s}.slv_football__fixture_links where fixture_id = %s and link_kind = 'api_anchor'", X[5])
    c.check("R3 retained link whose FD record is gone: held fd_record_absent; diagnostics not_comparable, never score_differs",
            row == ("held_for_review", "fd_record_absent", "not_comparable", "not_comparable", None), row)
    xw = one(conn, f"select mapping_state, alias_state from {s}.slv_football__team_crosswalk where fd_team_name = 'Bexley Rov.'")
    c.check("R3 crosswalk: the held alias is not usable", xw == ("alias_not_usable", "register_not_active"), xw)
    hist2 = q(conn, f"select link_state, link_reason from {s}.slv_football__fixture_link_history where link_id = %s order by valid_from", f"lnk:{X[2]}")
    states = [h for h in hist2 if h[0] in ("linked", "held_for_review")]
    c.check("R3 identity-change history: linked, then held_for_review (list/detail teams first disagree within the session, then team identity changed), never re-linked",
            states[0] == ("linked", "date_agrees") and all(h[0] == "held_for_review" for h in states[1:])
            and ("held_for_review", "team_identity_changed") in states and states[-1] == ("held_for_review", "team_identity_changed"), hist2)
    row = one(conn, f"select link_state, link_reason from {s}.slv_football__fixture_links where fixture_id = %s and link_kind = 'api_anchor'", X[26])
    c.check("R3 known identity counterevidence, then an unusable mapping: still held (identity_conflict_unresolved), not linked",
            row == ("held_for_review", "identity_conflict_unresolved"), row)
    fd_hist = q(conn, f"select link_state, link_reason from {s}.slv_football__fixture_link_history where link_kind = 'fd_record' and fd_record_key = 'Arburg City|Eastfield' order by valid_from")
    c.check("R3 FD record history ends linked_to_api once its pair is established", fd_hist[-1:] == [("linked_to_api", "established")], fd_hist)
    cur = one(conn, f"select count(*) from {s}.slv_football__fixture_link_history h where h.is_current and h.link_kind = 'api_anchor' and not exists (select 1 from {s}.slv_football__fixture_links l where l.link_id = h.link_id)")
    c.check("R3 current links are the current history rows of every current fixture", cur == (0,), cur)


def checks_round4(c: Checks, conn, s: str) -> None:
    hist = q(conn, f"select link_state, link_reason, revalidation_state from {s}.slv_football__fixture_link_history where link_id = %s and link_state in ('linked', 'held_for_review') order by valid_from", f"lnk:{X[26]}")
    c.check("R4 held -> unknown -> still held -> positive revalidation: the link is linked again only after the mapping agrees",
            hist == [("linked", "date_agrees", "new_link"), ("held_for_review", "team_identity_changed", None),
                     ("held_for_review", "identity_conflict_unresolved", None), ("linked", "date_agrees", "revalidated")], hist)
    b = s.replace("_silver", "_bronze")
    obs = q(conn, f"select version_id, check_basis, last_checked_at, last_check_snapshot_id, role from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__fixture_links' and row_key = %s and provider = 'football_data' and source_record_type = 'match' and version_id is not null order by last_checked_at", f"lnk:{X[8]}")
    pairs = {(r[0], r[1]) for r in q(conn, f"select snapshot_id, fetched_at from {b}.football_data_records where record_type = 'match'")}
    c.check("R4 same FD version under its establishing check and its current check: two observations, each a real (snapshot, time) pair",
            len(obs) == 2 and obs[0][0] == obs[1][0] and obs[0][3] != obs[1][3]
            and all((o[3], o[2]) in pairs for o in obs)
            and obs[0][4].startswith("origin_") and not obs[1][4].startswith("origin_") and "origin_fd_match" in obs[0][4], obs)
    row = one(conn, f"select count(distinct version_id) filter (where version_id is not null), count(*) from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__fixture_links' and row_key = %s", f"lnk:{X[8]}")
    hs = one(conn, f"select input_set_hash, input_observation_fingerprint from {s}.slv_football__fixture_links where link_id = %s", f"lnk:{X[8]}")
    vs = [r[0] for r in q(conn, f"select distinct version_id from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__fixture_links' and row_key = %s and version_id is not null order by 1", f"lnk:{X[8]}")]
    expect = one(conn, "select encode(sha256(convert_to(%s, 'UTF8')), 'hex')", ",".join(vs))
    c.check("R4 value-version set hash = hash of the distinct versions; the observation fingerprint differs from it and covers both checks",
            row is not None and row[1] > row[0] and hs[0] == expect[0] and hs[1] != hs[0], (row, hs))
    bad = one(conn, f"select count(*) from {s}.slv_lineage__football_contributors where (last_checked_at is null) <> (last_check_snapshot_id is null)")
    c.check("R4 every contributor check is a whole pair (time and snapshot both known or both unknown)", bad == (0,), bad)


def snapshot_outputs(conn, s: str) -> tuple:
    return tuple(one(conn, f"select md5(coalesce(string_agg(x, ',' order by x), '')) from (select concat_ws('|', {cols}) as x from {s}.{t}) as y")[0]
                 for t, cols in (("slv_football__fixture_link_history", "row_key, link_state, link_reason, revalidation_state, input_set_hash, input_observation_fingerprint, contributors::text"),
                                 ("slv_football__fixture_links", "link_id, link_state, input_set_hash, input_observation_fingerprint, contributors::text"),
                                 ("slv_lineage__football_contributors", "derived_model, row_key, contributor_seq, role, version_id, last_checked_at, last_check_snapshot_id")))


def unknown_check_case(c: Checks, conn, tenant: Tenant, work: Path) -> None:
    """Every FD snapshot made invalid in this case tenant's own Bronze: FD record checks become
    unknown, so derived rows with an FD contributor have unknown freshness; rows without one
    keep theirs."""
    b, s = f"{tenant.id}_bronze", f"{tenant.id}_silver"
    with conn.cursor() as cur:
        cur.execute(f"update {b}.football_data_snapshots set valid = false")
    code, out = dbt(tenant, work, ["build"])
    c.check("unknown checks: dbt build succeeds", code == 0, out[-1500:])
    if code != 0:
        return
    row = one(conn, f"select unknown_required_contributor_count > 0, oldest_contributor_last_checked_at is null from {s}.slv_football__fixture_links where fixture_id = %s", X[1])
    c.check("unknown checks: a link with an FD contributor of unknown check time has unknown freshness", row == (True, True), row)
    row = one(conn, f"select unknown_required_contributor_count > 0, oldest_contributor_last_checked_at is null from {s}.slv_football__played_scores where fixture_id = %s and score_period = 'regulation'", X[1])
    c.check("unknown checks: so does its played score", row == (True, True), row)
    row = one(conn, f"select unknown_required_contributor_count, oldest_contributor_last_checked_at is not null from {s}.slv_api_football__fixtures where fixture_id = %s", Y1)
    c.check("unknown checks: an API-only source row keeps known freshness", row == (0, True), row)
    bad = one(conn, f"select count(*) from {s}.slv_lineage__football_contributors where (last_checked_at is null) <> (last_check_snapshot_id is null)")
    c.check("unknown checks: unknown checks stay whole (no time without its snapshot or the reverse)", bad == (0,), bad)


def dagster_case(c: Checks, conn, root: Path) -> None:
    """A real Dagster run of the production dbt asset groups (real dbt, no stub) for a fresh case
    tenant with all three sources, whose Bronze was loaded from the synthetic scripted sessions
    (no provider request here). The source groups run before the conformed group; every dbt step
    writes to its own target folder and the code location's static manifest is untouched."""
    import dagster as dg
    from dagster_dbt import DbtCliResource, DbtProject

    from plumber.definitions import build_definitions

    tenant = make_tenant(f"{PREFIX}_dag", {"api_football", "football_data", "reference"})
    run_round(tenant, root / "dag", 1)
    project_dir = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform"))
    manifest = project_dir / "target" / "manifest.json"
    manifest_before = manifest.read_bytes()
    targets_before = {d.name for d in (project_dir / "target").iterdir() if d.is_dir()}
    c.check("dagster: the case tenant has no Silver before the run", not tables(conn, f"{tenant.id}_silver"))
    defs = build_definitions({tenant.id: tenant}, REGISTRY, project_dir, load=lambda _tid: tenant)
    groups = [a for a in defs.assets if a.node_def.name.startswith("dbt_models")]
    names = sorted(a.node_def.name for a in groups)
    c.check("dagster: one dbt group per required-source set, the three-source group included",
            names == ["dbt_models__api_football", "dbt_models__api_football__football_data__reference",
                      "dbt_models__api_football__reference", "dbt_models__football_data",
                      "dbt_models__football_data__reference", "dbt_models__reference"], names)
    result = dg.materialize(groups, partition_key=tenant.id,
                            resources={"dbt": DbtCliResource(project_dir=DbtProject(project_dir=str(project_dir)))},
                            raise_on_error=False)
    c.check("dagster: the run of the six real dbt groups (one per required-source set) succeeds", result.success,
            [e.message for e in result.all_events if e.event_type_value == "STEP_FAILURE"][:2])
    order = {}
    for i, e in enumerate(result.all_events):
        if e.event_type_value in ("STEP_START", "STEP_SUCCESS"):
            order.setdefault((e.step_key, e.event_type_value), i)
    conformed = "dbt_models__api_football__football_data__reference"
    sources = ["dbt_models__api_football", "dbt_models__football_data", "dbt_models__reference"]
    c.check("dagster: every source group finished before the conformed group started",
            (conformed, "STEP_START") in order
            and all(order.get((g, "STEP_SUCCESS"), 10**9) < order[(conformed, "STEP_START")] for g in sources),
            sorted(order.items(), key=lambda kv: kv[1]))
    built = {e.asset_key.path[-1] for e in result.get_asset_materialization_events()}
    c.check("dagster: the conformed models and lineage were materialized with the source models",
            {"slv_football__fixture_links", "slv_football__fixture_link_history", "slv_football__fixtures",
             "slv_football__played_scores", "slv_football__official_results", "slv_football__team_crosswalk",
             "slv_football__competition_scopes", "slv_lineage__football_contributors",
             "slv_api_football__fixtures", "slv_football_data__matches", "slv_reference__team_aliases"} <= built,
            sorted(built)[:8])
    n = one(conn, f"select count(*) filter (where link_state = 'linked'), count(*) from {tenant.id}_silver.slv_football__fixture_links")
    c.check("dagster: positive conformed output (linked fixtures) in the tenant's Silver", n is not None and n[0] > 0, n)
    new_targets = {d.name for d in (project_dir / "target").iterdir() if d.is_dir()} - targets_before
    c.check("dagster: each dbt step wrote to its own new target folder; the static manifest is unchanged",
            len(new_targets) >= 4 and manifest.read_bytes() == manifest_before, sorted(new_targets))


# --- evidence transitions: teams-only removals, a complete empty team list, 2 -> 3 -> 2 --------
# Its own case tenant (cf_ev) and competition-season L3, so the main rounds are untouched.
# Football-Data and the reference registers are observed once (round 1); every later round is an
# API session only. Rounds 3 and 6 are TEAMS-ONLY: the fixture list and details answer with a
# provider error (an invalid snapshot is no check and no version), so the team list is the only
# new observation of the competition-season and nothing else can mask its transition.
L3 = 7105
EV_SCOPE = "ZH/2026"
EV_T = {"A": (710501, "Alder"), "B": (710502, "Birchwood"), "C": (710503, "Cedar"),
        "D": (710504, "Dunwick"), "E": (710505, "Elmstead"), "G": (710507, "Dunwick")}
EV_F = {1: (7105001, "A", "B", ts(2026, 9, 5, 15)), 3: (7105003, "E", "A", ts(2026, 9, 19, 15)),
        5: (7105005, "C", "D", ts(2026, 9, 26, 15)), 6: (7105006, "C", "E", ts(2026, 10, 3, 15)),
        7: (7105007, "C", "E", ts(2026, 10, 3, 15)), 8: (7105008, "C", "E", ts(2026, 10, 3, 15))}
EV_DAYS = {1: 2, 2: 4, 3: 6, 4: 8, 5: 10, 6: 12}
EV_TEAMS_ONLY = {3, 6}


def ev_teams(session: int) -> list[tuple[int, str]]:
    """Team list of L3 per session: round 2 renames D and adds G under D's old name (the FD name
    now maps to another team: known identity counterevidence for F5); round 3 removes B and G
    (teams-only); round 6 answers a complete EMPTY list."""
    if session == 1:
        keys = "ABCDE"
    elif session == 2:
        keys = "ABCDEG"
    elif session < 6:
        keys = "ACDE"
    else:
        return []
    out = []
    for k in keys:
        team_id, name = EV_T[k]
        if k == "D" and session >= 2:
            name = "Dunwick Old"
        out.append((team_id, name))
    return out


def ev_fixture_ids(session: int) -> list[int]:
    """F6/F7: two valid candidates of one FD record (same teams, same date); F8 a third from
    round 2 that moves to another date in round 4 (2 -> 3 -> 2 match candidates)."""
    keys = [1, 3, 5, 6, 7] + ([8] if session >= 2 else [])
    return [EV_F[k][0] for k in keys]


def ev_item(n: int, session: int, *, detail: bool) -> dict:
    key = next(k for k, v in EV_F.items() if v[0] == n)
    _, h, a, kick = EV_F[key]
    if key == 8 and session >= 4:
        kick = ts(2026, 10, 10, 15)  # the third alternative moves a week: no longer a same-date candidate
    f = {"id": n, "home": 1, "away": 2, "round": "Regular Season - 1", "status": "NS", "kick": kick,
         "ht": (None, None), "ft": (None, None), "et": (None, None), "pen": (None, None),
         "goals": (None, None), "league": L3, "elapsed": None}
    body = item(f, detail=detail)
    body["teams"] = {"home": {"id": EV_T[h][0], "name": EV_T[h][1], "winner": None},
                     "away": {"id": EV_T[a][0], "name": EV_T[a][1], "winner": None}}
    if key == 7 and session >= 5:
        body["fixture"]["referee"] = "Case Referee"  # a non-selected alternative changes (round 5)
    return body


def ev_api_transport(session: int) -> httpx.MockTransport:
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
            body = api_envelope("leagues", qp, [{
                "league": {"id": L3, "name": "Case League", "type": "League"},
                "country": {"name": "Nowhere", "code": None},
                "seasons": [{"year": SEASON, "start": "2026-08-01", "end": "2027-05-30", "current": True}]}])
        elif path == "teams":
            body = api_envelope("teams", qp, [{"team": {"id": i, "name": nm, "code": None, "country": "Nowhere",
                                                        "founded": None, "national": False}, "venue": {"id": None}}
                                              for i, nm in ev_teams(session)])
        elif path == "fixtures" and session in EV_TEAMS_ONLY:
            body = {"get": "fixtures", "parameters": qp, "errors": {"case": "temporarily unavailable"},
                    "results": 0, "paging": {"current": 1, "total": 1}, "response": []}
        elif path == "fixtures" and "ids" in qp:
            want = {int(i) for i in qp["ids"].split("-")}
            body = api_envelope("fixtures", qp, [ev_item(n, session, detail=True)
                                                 for n in ev_fixture_ids(session) if n in want])
        elif path == "fixtures":
            body = api_envelope("fixtures", qp, [ev_item(n, session, detail=False) for n in ev_fixture_ids(session)])
        else:
            return httpx.Response(404, text="not found")
        return httpx.Response(200, json=body, headers=headers)
    return httpx.MockTransport(handler)


def ev_fd_transport() -> httpx.MockTransport:
    rows = [("Alder", "Birchwood", "05/09/2026"), ("Elmstead", "Alder", "19/09/2026"),
            ("Cedar", "Dunwick", "26/09/2026"), ("Cedar", "Elmstead", "03/10/2026")]
    text = ",".join(FD_HEADER) + "\r\n" + "".join(
        f"ZH,{d},15:00,{h},{a},,,,,,\r\n" for h, a, d in rows)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/2627/ZH.csv"):
            return httpx.Response(200, content=text.encode(), headers={"content-type": "text/csv"})
        return httpx.Response(404, text="not found")
    return httpx.MockTransport(handler)


def ev_api_spec():
    """The API-Football source with one synthetic difference: a complete EMPTY team list is
    accepted as complete (every earlier team becomes absent). The real parser keeps an empty
    list as a partial answer (an outage must not erase a competition's teams; unit-tested in
    test_sources); this variant lets the case prove that the conformed models handle a complete
    empty scope generically, through the real acquisition, replay and version derivation."""
    import dataclasses

    from plumber.sources import api_football as af
    from plumber.sources.cached import cached_source

    def parse(meta, body: bytes):
        parsed = af.parse(meta, body)
        if (meta.endpoint == "teams" and parsed.valid and not parsed.records
                and parsed.issues == ["empty list; not treated as complete"]):
            scope = f"league={meta.labels['league']}/season={meta.labels['season']}"
            return dataclasses.replace(parsed, complete=True, issues=[], covers=[("team", scope)])
        return parsed

    acquisition = dataclasses.replace(af.SOURCE.acquisition, parse=parse)
    return cached_source(name=af.SOURCE.name, description=af.SOURCE.description,
                         config_model=af.SOURCE.config_model, acquisition=acquisition,
                         parser=af.PARSER + "+case-empty-complete", expected=af.expected)


def ev_tenant(tenant_id: str) -> Tenant:
    data = {"id": tenant_id, "name": f"Synthetic {tenant_id}", "sources": {
        "api_football": {"api_key_env": KEY_ENV, "leagues": [L3], "seasons": [SEASON],
                         "current_season": SEASON, "base_url": API_BASE},
        "football_data": {"divisions": ["ZH"], "seasons": [SEASON], "current_season": SEASON,
                          "base_url": FD_BASE},
        "reference": {}}}
    return build_tenant(data, PlatformDefaults(), REGISTRY)


def ev_place_reference(root: Path, tenant: str) -> None:
    folder = root / tenant
    folder.mkdir(parents=True, exist_ok=True)
    files = {
        "manifest.yaml": "\n".join([
            "manifest_version: 1", f"tenant: {tenant}", "registers:",
            f"  team_aliases: {{file: team_aliases.csv, schema_version: 1, key: [fd_scope_key, fd_team_name, alias_version], columns: [{', '.join(ALIAS_COLS)}]}}",
            f"  competition_scopes: {{file: competition_scopes.csv, schema_version: 1, key: [fd_scope_key, mapping_version], columns: [{', '.join(SCOPE_COLS)}]}}"]) + "\n",
        "team_aliases.csv": csv_text(ALIAS_COLS, [["ZQ/2026", "Nobody", 799998, "1", "active", "reviewer_a", "2026-10-01", "case-ev-ev1"]]),
        "competition_scopes.csv": csv_text(SCOPE_COLS, [[EV_SCOPE, "ZH", 2026, L3, 2026, "1", "active", "reviewer_a", "2026-10-01", "case-ev-ev2"]]),
    }
    for name, text in files.items():
        path = folder / name
        if path.exists():
            path.unlink()
        path.write_text(text, encoding="utf-8")


def ev_round(tenant: Tenant, work: Path, session: int, api_spec) -> None:
    day = EV_DAYS[session]
    cache = work / "cache"
    order = ["football_data", "api_football", "reference"] if session == 1 else ["api_football"]
    for name in order:
        config = tenant.enabled_sources[name]
        spec = api_spec if name == "api_football" else REGISTRY.get(name)
        start = {"football_data": datetime(2026, 11, day, 9, tzinfo=UTC),
                 "api_football": datetime(2026, 11, day, 10, tzinfo=UTC),
                 "reference": datetime(2026, 11, day, 11, tzinfo=UTC)}[name]
        kwargs: dict[str, Any] = Clock(start).kwargs()
        if name == "api_football":
            kwargs["transport"] = ev_api_transport(session)
        elif name == "football_data":
            kwargs["transport"] = ev_fd_transport()
        else:
            ev_place_reference(work / "reference", tenant.id)
            kwargs["reference_dir"] = work / "reference"
        acquire_source(spec, config, tenant.id, SourceCache(cache, tenant.id, name), **kwargs)
        ingest_source(tenant, spec, config, pipelines_dir=str(work / "dlt"), cache_dir=cache)


def ev_history(conn, s: str, link_id: str) -> list[tuple]:
    return q(conn, f"select valid_from, link_state, link_reason, revalidation_state, candidate_count, candidate_keys, home_mapping_state, away_mapping_state from {s}.slv_football__fixture_link_history where link_id = %s order by valid_from", link_id)


def ev_team_change_at(conn, b: str, team_id: int, change: str):
    row = one(conn, f"select observed_at from {b}.api_football_versions where record_type = 'team' and record_key = %s and change = %s order by observed_at desc limit 1", str(team_id), change)
    return row[0] if row else None


def ev_anchor(conn, s: str, link_id: str):
    """(state, reason, own FD candidate_count, compared fixture ids, contributing fixture list
    records, input_set_hash) of a current API link."""
    return one(conn, f"""select l.link_state, l.link_reason, l.candidate_count, l.compared_fixture_ids,
               (select array_agg(distinct (x.source_record_key)::bigint order by (x.source_record_key)::bigint)
                from {s}.slv_lineage__football_contributors x
                where x.derived_model = 'slv_football__fixture_links' and x.row_key = l.link_id
                  and x.provider = 'api_football' and x.source_record_type = 'fixture' and x.source_record_key is not null),
               l.input_set_hash
        from {s}.slv_football__fixture_links l where l.link_id = %s""", link_id)


def ev_consistency(c: Checks, conn, s: str, label: str) -> None:
    """Current links (= current history rows) agree with the current crosswalk for both FD names."""
    bad = q(conn, f"""
        select l.link_id from {s}.slv_football__fixture_links l
        join {s}.slv_football_data__matches m on m.fd_scope_key = l.fd_scope_key and m.fd_record_key = l.fd_record_key
        left join {s}.slv_football__team_crosswalk h on h.fd_scope_key = m.fd_scope_key and h.fd_team_name = m.fd_home_team_name
        left join {s}.slv_football__team_crosswalk a on a.fd_scope_key = m.fd_scope_key and a.fd_team_name = m.fd_away_team_name
        where (l.home_mapping_state, l.away_mapping_state, l.fd_mapped_home_team_id, l.fd_mapped_away_team_id)
              is distinct from (h.mapping_state, a.mapping_state, h.api_team_id, a.api_team_id)""")
    c.check(f"EV{label} current links agree with the current crosswalk (mapping states and mapped teams of both FD names)",
            bad == [], bad)


def evidence_case(c: Checks, conn, root: Path) -> None:
    tenant = ev_tenant(f"{PREFIX}_ev")
    work = root / "ev"
    s, b = f"{tenant.id}_silver", f"{tenant.id}_bronze"
    api_spec = ev_api_spec()
    state: dict = {}
    f1, f3, f5, f6, f7, f8 = (f"lnk:{EV_F[k][0]}" for k in (1, 3, 5, 6, 7, 8))
    for session in range(1, 7):
        ev_round(tenant, work, session, api_spec)
        code, out = dbt(tenant, work, ["build"])
        c.check(f"EV{session}: dbt build succeeds", code == 0, out[-3000:])
        if code != 0:
            return
        if session in EV_TEAMS_ONLY:
            n = one(conn, f"select count(*) filter (where valid and endpoint in ('fixtures', 'fixture_details')), count(*) filter (where valid and endpoint = 'teams'), count(*) filter (where not valid) from {b}.api_football_snapshots where fetched_at >= %s", datetime(2026, 11, EV_DAYS[session], 0, tzinfo=UTC))
            c.check(f"EV{session} teams-only session: a valid team list, no valid fixture list/detail snapshot (refused answers kept, invalid)",
                    n is not None and n[0] == 0 and n[1] == 1 and n[2] >= 1, n)
        fd_link = one(conn, f"select link_id from {s}.slv_football__fixture_links where link_kind = 'fd_record' and fd_record_key = 'Cedar|Elmstead'")
        hist_ce = ev_history(conn, s, fd_link[0]) if fd_link else []
        a6 = ev_anchor(conn, s, f6)
        h6 = ev_history(conn, s, f6)
        if session == 1:
            state["h6_hash"] = a6[5] if a6 else None
            c.check("EV1 existing API anchor F6: held ambiguous fd_candidate_ambiguous, its own FD candidate_count 1, F7 (the reverse alternative) compared and contributing",
                    a6 is not None and a6[:3] == ("ambiguous", "fd_candidate_ambiguous", 1)
                    and a6[3] == [EV_F[7][0]] and a6[4] == [EV_F[6][0], EV_F[7][0]], a6)
            lk = rows_by(conn, f"select link_id, link_state, link_reason, revalidation_state from {s}.slv_football__fixture_links")
            c.check("EV1 links: F1, F3, F5 linked; F6/F7 same-date candidates ambiguous",
                    lk.get(f1) == ("linked", "date_agrees", "new_link") and lk.get(f3) == ("linked", "date_agrees", "new_link")
                    and lk.get(f5) == ("linked", "date_agrees", "new_link")
                    and lk.get(f6, ())[:2] == ("ambiguous", "fd_candidate_ambiguous"), lk)
            c.check("EV1 FD record with two valid API candidates: ambiguous, candidate_count 2",
                    bool(hist_ce) and hist_ce[-1][1:3] == ("ambiguous", "multiple_api_candidates") and hist_ce[-1][4] == 2
                    and hist_ce[-1][5] == sorted([str(EV_F[6][0]), str(EV_F[7][0])]), hist_ce)
        if session == 2:
            row = one(conn, f"select link_state, link_reason, candidate_count, candidate_keys from {s}.slv_football__fixture_links where link_id = %s", fd_link[0])
            c.check("EV2 a third otherwise identical candidate (F8): still ambiguous, current link reports 3 candidates and keys",
                    row == ("ambiguous", "multiple_api_candidates", 3, sorted(str(EV_F[k][0]) for k in (6, 7, 8))), row)
            t8 = one(conn, f"select min(observed_at) from {b}.api_football_versions where record_type = 'fixture' and record_key = %s", str(EV_F[8][0]))[0]
            c.check("EV2 history: a row at F8's first list observation with candidate_count 3 (state unchanged: inputs_changed_state_same)",
                    any(h[0] == t8 and h[4] == 3 and h[1] == "ambiguous" for h in hist_ce), (t8, hist_ce))
            cnt = one(conn, f"select count(*) from {s}.slv_lineage__football_contributors where derived_model = 'slv_football__fixture_links' and row_key = %s and provider = 'api_football' and source_record_type = 'fixture' and source_record_key is not null", fd_link[0])
            c.check("EV2 the three candidates' list records are contributors of the FD link", cnt == (3,), cnt)
            row = one(conn, f"select link_state, link_reason from {s}.slv_football__fixture_links where link_id = %s", f5)
            c.check("EV2 existing API anchor F6: state and its own candidate_count (1) unchanged; reverse alternatives F7+F8 compared and contributing; a history row at F8's first observation; value-version hash changed",
                    a6 is not None and a6[:3] == ("ambiguous", "fd_candidate_ambiguous", 1)
                    and a6[3] == [EV_F[7][0], EV_F[8][0]] and a6[4] == [EV_F[6][0], EV_F[7][0], EV_F[8][0]]
                    and any(h[0] == t8 and h[1:3] == ("ambiguous", "fd_candidate_ambiguous") and h[4] == 1 for h in h6)
                    and a6[5] != state.get("h6_hash"), (a6, t8, h6))
            c.check("EV2 FD name now maps to another team (renamed D, new G): F5 held team_identity_changed", row == ("held_for_review", "team_identity_changed"), row)
        if session == 3:
            tb = ev_team_change_at(conn, b, EV_T["B"][0], "absent")
            h1 = ev_history(conn, s, f1)
            c.check("EV3 teams-only removal of a mapped team: F1 history gets a row AT the team's absence (linked, team_mapping_unavailable, current_disagreement)",
                    tb is not None and h1[-1][0] == tb and h1[-1][1:4] == ("linked", "team_mapping_unavailable", "current_disagreement")
                    and h1[-1][7] == "unmatched", (tb, h1))
            h5 = ev_history(conn, s, f5)
            c.check("EV3 known counterevidence, then the mapping is lost (unknown): F5 stays held identity_conflict_unresolved, never re-linked or cleared",
                    h5[-1][0] == tb and h5[-1][1:3] == ("held_for_review", "identity_conflict_unresolved")
                    and all(h[1] != "linked" for h in h5 if h[0] > h5[0][0] and h[0] >= tb), h5)
            xw = one(conn, f"select mapping_state, api_team_id, (select count(*) from jsonb_array_elements(contributors) e where e ->> 'role' = 'api_team_absent' and e ->> 'payload_hash' is null and e ->> 'check_basis' = 'scope_last_complete_check') from {s}.slv_football__team_crosswalk where fd_team_name = 'Birchwood'")
            c.check("EV3 crosswalk: the removed team's name is unmatched; its absence (no payload hash, complete-list check) is a contributor",
                    xw == ("unmatched", None, 1), xw)
            row = one(conn, f"select count(*) from {s}.slv_lineage__football_contributors x join {s}.slv_football__fixture_link_history h on h.row_key = x.row_key where x.derived_model = 'slv_football__fixture_link_history' and h.link_id = %s and h.valid_from = %s and x.role like '%%api_team_absent%%'", f1, tb)
            c.check("EV3 the history row at the absence names the absence as a contributor", row is not None and row[0] >= 1, row)
            ev_consistency(c, conn, s, "3")
        if session == 4:
            row = one(conn, f"select link_state, candidate_count, candidate_keys from {s}.slv_football__fixture_links where link_id = %s", fd_link[0])
            c.check("EV4 the third candidate moves to another date: current FD link back to 2 candidates/keys, still ambiguous (no forced winner)",
                    row == ("ambiguous", 2, sorted(str(EV_F[k][0]) for k in (6, 7))), row)
            counts = [h[4] for h in hist_ce if h[1] == "ambiguous"]
            dedup = [x for i, x in enumerate(counts) if i == 0 or x != counts[i - 1]]
            c.check("EV4 FD history preserves the evidence transitions 2 -> 3 -> 2", dedup == [2, 3, 2], hist_ce)
            n = one(conn, f"select count(*) from {b}.api_football_versions where record_type in ('fixture', 'fixture_detail') and record_key = %s", str(EV_F[8][0]))
            c.check("EV4 every raw observation of the moved candidate is kept in Bronze (list and detail, both dates; no dedup)", n == (4,), n)
            cmp = one(conn, f"select compared_fixture_ids from {s}.slv_football__fixture_links where link_id = %s", fd_link[0])
            c.check("EV4 the moved alternative stays a compared (date_differs) fixture of the FD record: still a contributor",
                    cmp is not None and EV_F[8][0] in (cmp[0] or []), cmp)
            t8b = one(conn, f"select max(observed_at) from {b}.api_football_versions where record_type = 'fixture' and record_key = %s", str(EV_F[8][0]))[0]
            c.check("EV4 existing API anchor F6: back to one reverse alternative (F7), own candidate_count still 1, history row at F8's move",
                    a6 is not None and a6[:3] == ("ambiguous", "fd_candidate_ambiguous", 1) and a6[3] == [EV_F[7][0]]
                    and any(h[0] == t8b and h[4] == 1 for h in h6), (a6, t8b, h6))
        if session == 5:
            t7 = one(conn, f"select max(observed_at) from {b}.api_football_versions where record_type = 'fixture' and record_key = %s", str(EV_F[7][0]))[0]
            c.check("EV5 a non-selected alternative's new version (same candidates, same state) is an evidence change: history row at its observation",
                    any(h[0] == t7 and h[1] == "ambiguous" and h[4] == 2 for h in hist_ce), (t7, hist_ce))
            c.check("EV5 the same alternative's change is reverse-uniqueness evidence of the existing API anchor F6: history row at its observation, state unchanged",
                    any(h[0] == t7 and h[1:3] == ("ambiguous", "fd_candidate_ambiguous") and h[4] == 1 for h in h6), (t7, h6))
        if session == 6:
            te = ev_team_change_at(conn, b, EV_T["E"][0], "absent")
            ta = ev_team_change_at(conn, b, EV_T["A"][0], "absent")
            h3 = ev_history(conn, s, f3)
            c.check("EV6 complete EMPTY team list (teams-only): every team absent at one time; F3 history row AT it (linked, team_mapping_unavailable)",
                    te is not None and te == ta and h3[-1][0] == te
                    and h3[-1][1:4] == ("linked", "team_mapping_unavailable", "current_disagreement"), (te, ta, h3))
            xw = rows_by(conn, f"select fd_team_name, mapping_state from {s}.slv_football__team_crosswalk")
            c.check("EV6 crosswalk after the empty complete list: every FD name unmatched", set(xw.values()) == {("unmatched",)}, xw)
            sc = one(conn, f"select count(*) from {b}.api_football_snapshots where valid and covers ? %s and record_count = 0", f"team|league={L3}/season={SEASON}")
            c.check("EV6 the empty list is a valid complete snapshot with no records", sc is not None and sc[0] == 1, sc)
            ev_consistency(c, conn, s, "6")
    before = snapshot_outputs(conn, s)
    code, out = dbt(tenant, work, ["build"])
    c.check("EV replay: a rebuild reproduces history, links and contributors exactly", code == 0 and snapshot_outputs(conn, s) == before, out[-1500:])


def partial_tenants(c: Checks, conn, root: Path) -> None:
    # two-source tenants: no three-source conformed model; the models of their own source sets
    # (participation/measurement/event models for api + reference, registered FD values for
    # FD + reference, registry field rules for every reference tenant) and nothing else
    # (each source set also has its audit set: 2 views + 6 tables, counted under slv_audit)
    expect = {"api_fd": ({"api_football", "football_data"}, {"slv_api_football": 13, "slv_football_data": 8,
                                                             "slv_lineage": 2, "slv_audit": 16}),
              "api_ref": ({"api_football", "reference"}, {"slv_api_football": 13, "slv_reference": 12,
                                                          "slv_football": 15, "slv_lineage": 5, "slv_research": 2,
                                                          "slv_audit": 24}),
              "fd_ref": ({"football_data", "reference"}, {"slv_football_data": 8, "slv_reference": 12,
                                                         "slv_football": 3, "slv_lineage": 4, "slv_audit": 24})}
    for name, (sources, counts) in expect.items():
        tenant = make_tenant(f"{PREFIX}_{name}", sources)
        work = root / name
        run_round(tenant, work, 1)
        code, out = dbt(tenant, work, ["build"])
        got = tables(conn, f"{tenant.id}_silver")
        by = {}
        for t in got:
            by[t.split("__")[0]] = by.get(t.split("__")[0], 0) + 1
        c.check(f"{name}: dbt build succeeds with two of the three sources", code == 0, out[-1500:])
        c.check(f"{name}: no three-source conformed model, exactly the models of its source sets", by == counts, by)
        conformed = {"slv_football__fixture_links", "slv_football__fixture_link_history", "slv_football__team_crosswalk",
                     "slv_lineage__football_contributors"}
        c.check(f"{name}: none of the three-source conformed models exists", not (conformed & got), sorted(conformed & got))
        c.check(f"{name}: three-source Gold is absent", not tables(conn, f"{tenant.id}_gold"))


def main() -> int:
    os.environ[KEY_ENV] = KEY
    c = Checks()
    conn = connect()
    conn.autocommit = True
    with tempfile.TemporaryDirectory(prefix="conformed-cases-") as tmp:
        root = Path(tmp)
        partial_tenants(c, conn, root)
        full = make_tenant(f"{PREFIX}_full", {"api_football", "football_data", "reference"})
        work = root / "full"
        s = f"{full.id}_silver"
        code, out = dbt(full, work, ["show", "--inline", "select current_setting('TimeZone') as tz"])
        c.check("dbt sessions of the case run in a time zone far from UTC", code == 0 and SESSION_TZ in out, out[-600:])
        for session, checks in ((1, checks_round1), (2, checks_round2), (3, checks_round3), (4, checks_round4)):
            run_round(full, work, session)
            code, out = dbt(full, work, ["build"])
            c.check(f"full R{session}: dbt build (models and tests) succeeds", code == 0, out[-3000:])
            if code == 0:
                checks(c, conn, s)
                g = f"{full.id}_gold.fct_fixture_outcome"
                counts = one(conn, f"select count(*), count(distinct fixture_key) from {g}")
                expected = one(conn, f"select count(*) from {s}.slv_football__fixtures")
                c.check(f"Gold R{session}: exactly one outcome candidate per fixture", counts == (expected[0], expected[0]), counts)
                bad = one(conn, f"select count(*) from {g} where not is_eligible and (total_goals is not null or outcome is not null)")
                c.check(f"Gold R{session}: held and excluded rows cannot become outcomes", bad == (0,), bad)
        before = snapshot_outputs(conn, s)
        code, out = dbt(full, work, ["build"])
        c.check("replay: a rebuild of unchanged Bronze succeeds and reproduces history, links and contributors exactly",
                code == 0 and snapshot_outputs(conn, s) == before, out[-1500:])
        unknown_check_case(c, conn, full, work)
        dagster_case(c, conn, root)
        evidence_case(c, conn, root)
        leak = one(conn, "select count(*) from information_schema.tables where table_schema like %s", PREFIX + "\\_%\\_gold")
        wrong_gold = one(conn, "select count(*) from information_schema.tables where table_schema like %s and table_name <> 'fct_fixture_outcome'", PREFIX + "\\_%\\_gold")
        c.check("three-source tenants have only the declared Gold outcome projection", leak[0] > 0 and wrong_gold == (0,), (leak, wrong_gold))
        from plumber_fixtures.gold_cases import run as gold_cases
        conn.autocommit = False
        count = gold_cases(conn, Path(os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform")) / "macros" / "plumber_gold.sql")
        c.check("Gold synthetic boundary cases pass on Postgres", count == 32, count)
    conn.close()
    print(f"\nconformed cases: {c.passed} passed, {len(c.failed)} failed")
    for name in c.failed:
        print(f"  failed: {name}")
    return 0 if not c.failed else 1


if __name__ == "__main__":
    sys.exit(main())
