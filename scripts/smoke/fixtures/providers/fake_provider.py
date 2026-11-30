"""Fake football data provider for the smoke stack: wholly synthetic CSV and JSON responses.

What: a stdlib HTTP server (port 8080) imitating the two provider APIs closely enough for the
    production source modules to run end to end:
      GET /football-data/mmz4281/<yyYY>/<division>.csv   a season CSV (12 synthetic matches)
      GET /api-football/status|leagues|teams|fixtures      API-Football-shaped JSON
      GET /_stats                                          request counts (for the smoke test)
      GET /_control/downgrade                              from now on, /status reports an
                                                           active but downgraded plan (100
                                                           requests a day), below the reserve
    Deterministic, with three deliberate quirks: the detail of one completed-season fixture is
    never returned (a gap the sources must record), one current-season fixture's score
    changes from its second detail request on (a correction that must become a new version),
    and one completed-season team list is empty the first time (a partial response that
    must be kept but fetched again). API requests without the expected key get a
    provider-style token error.
Why: the smoke test must exercise acquisition, the cache, the refresh guard and replay
    without contacting a real provider, using a real key or any real data
    (docs/adr/0015-test-isolation-and-empty-catalogue.md, docs/adr/0016-...).
Component: smoke stack only (service fake-provider in scripts/smoke/compose.smoke.yaml,
    image plumber-smoke:smoke). Shares no code with the services under test.
Used by: the smoke_beta fixture tenant (base_url settings); scripts/smoke/smoke_test.py (/_stats).
Uses: env var FAKE_API_KEY (the throwaway API_FOOTBALL_KEY from scripts/smoke/smoke.env).
"""

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

KEY = os.environ.get("FAKE_API_KEY", "")
TEAMS = 4
MISSING = {"league": 9002, "season": 2024, "n": 12}  # detail never returned
CORRECTED = {"league": 9001, "season": 2026, "n": 1}  # score changes from the 2nd request
EMPTY_ONCE = {"league": 9002, "season": 2024}  # first team list empty
LIMIT_DAY, DOWNGRADED_LIMIT_DAY = 7500, 100

lock = threading.Lock()
stats = {"football_data": 0, "api_football": 0, "other": 0}
detail_requests: dict[int, int] = {}
team_requests: dict[tuple[int, int], int] = {}
state = {"limit_day": LIMIT_DAY}


def pairs():
    return [(h, a) for h in range(1, TEAMS + 1) for a in range(1, TEAMS + 1) if h != a]


def fixture_id(league, season, n):
    return league * 10000 + (season % 100) * 100 + n


def fixture(league, season, n, detail=False, corrected=False):
    home, away = pairs()[n - 1]
    played = season < 2026 or n <= 6
    goals = {"home": (n + home) % 4, "away": (n * away) % 3} if played else {"home": None, "away": None}
    if corrected:
        goals = {"home": goals["home"] + 1, "away": goals["away"]}
    item = {
        "fixture": {"id": fixture_id(league, season, n), "referee": None, "timezone": "UTC",
                    "date": f"{season}-09-{n:02d}T15:00:00+00:00", "timestamp": 1_700_000_000 + n,
                    "status": {"short": "FT" if played else "NS", "elapsed": 90 if played else None}},
        "league": {"id": league, "name": f"Synthetic League {league}", "season": season,
                   "round": f"Round {n}"},
        "teams": {"home": {"id": league * 100 + home, "name": f"Team {league}-{home}"},
                  "away": {"id": league * 100 + away, "name": f"Team {league}-{away}"}},
        "goals": goals,
        "score": {"fulltime": goals},
    }
    if detail:
        item.update(
            events=[{"time": {"elapsed": 10}, "type": "Goal", "detail": "Normal Goal"}] if played else [],
            lineups=[{"team": {"id": league * 100 + home}, "startXI": [], "substitutes": []}],
            statistics=[{"team": {"id": league * 100 + home},
                         "statistics": [{"type": "Shots on Goal", "value": n % 5}]}] if played else [],
            players=[{"team": {"id": league * 100 + home},
                      "players": [{"player": {"id": 1, "name": "Synthetic Player"},
                                   "statistics": [{"passes": {"accuracy": "77"}}]}]}] if played else [],
        )
    return item


def envelope(get, params, response):
    return {"get": get, "parameters": params, "errors": [], "results": len(response),
            "paging": {"current": 1, "total": 1}, "response": response}


def api(path, q):
    params = {k: v[0] for k, v in q.items()}
    if path == "status":
        return {"get": "status", "parameters": [], "errors": [], "results": 1,
                "paging": {"current": 1, "total": 1},
                "response": {"account": {"firstname": "Synthetic"},
                             "subscription": {"plan": "Fake" if state["limit_day"] == LIMIT_DAY
                                              else "Fake Free", "end": "2099-01-01",
                                              "active": True},
                             "requests": {"current": 3, "limit_day": state["limit_day"]}}}
    if path == "leagues":
        league = int(params["id"])
        return envelope("leagues", params, [{
            "league": {"id": league, "name": f"Synthetic League {league}", "type": "League"},
            "country": {"name": "Nowhere"},
            "seasons": [{"year": y, "current": y == 2026, "coverage": {"fixtures": {"events": True}}}
                        for y in (2024, 2026)]}])
    if path == "teams":
        league, season = int(params["league"]), int(params["season"])
        with lock:
            team_requests[(league, season)] = team_requests.get((league, season), 0) + 1
            first = team_requests[(league, season)] == 1
        if first and {"league": league, "season": season} == EMPTY_ONCE:
            return envelope("teams", params, [])
        return envelope("teams", params, [
            {"team": {"id": league * 100 + k, "name": f"Team {league}-{k}"}, "venue": {"id": None}}
            for k in range(1, TEAMS + 1)])
    if path == "fixtures" and "ids" in params:
        items = []
        for raw in params["ids"].split("-"):
            fid = int(raw)
            league, rest = divmod(fid, 10000)
            season, n = 2000 + rest // 100, rest % 100
            if {"league": league, "season": season, "n": n} == MISSING:
                continue
            with lock:
                detail_requests[fid] = detail_requests.get(fid, 0) + 1
                seen = detail_requests[fid]
            corrected = {"league": league, "season": season, "n": n} == CORRECTED and seen >= 2
            items.append(fixture(league, season, n, detail=True, corrected=corrected))
        return envelope("fixtures", params, items)
    if path == "fixtures":
        league, season = int(params["league"]), int(params["season"])
        return envelope("fixtures", params,
                        [fixture(league, season, n) for n in range(1, len(pairs()) + 1)])
    return None


def season_csv(code, division):
    season = 2000 + int(code[:2])
    lines = ["Div,Date,Time,HomeTeam,AwayTeam,FTHG,FTAG,FTR,PSH,PSD,PSA"]
    for n, (h, a) in enumerate(pairs(), start=1):
        played = season < 2026 or n <= 6
        hg, ag = ((n + h) % 4, (n * a) % 3) if played else ("", "")
        result = ("H" if hg > ag else "A" if ag > hg else "D") if played else ""
        lines.append(f"{division},{n:02d}/09/{season},15:00,{division} Town {h},{division} Town {a},"
                     f"{hg},{ag},{result},2.10,3.40,3.50")
    lines.append(",,,,,,,,,,")  # trailing padding row, as real files sometimes have
    return ("\r\n".join(lines) + "\r\n").encode()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, status, body, ctype, headers=()):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in headers:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        parts = [p for p in url.path.split("/") if p]
        if parts == ["_control", "downgrade"]:
            with lock:
                state["limit_day"] = DOWNGRADED_LIMIT_DAY
            return self.send(200, b"{}", "application/json")
        if parts == ["_stats"]:
            with lock:
                body = json.dumps({**stats, "total": sum(stats.values())}).encode()
            return self.send(200, body, "application/json")
        if parts[:2] == ["football-data", "mmz4281"] and len(parts) == 4:
            with lock:
                stats["football_data"] += 1
            return self.send(200, season_csv(parts[2], parts[3].removesuffix(".csv")), "text/csv")
        if parts[:1] == ["api-football"] and len(parts) == 2:
            with lock:
                stats["api_football"] += 1
                remaining = max(0, state["limit_day"] - 3 - stats["api_football"])
            quota = [("x-ratelimit-requests-limit", str(state["limit_day"])),
                     ("x-ratelimit-requests-remaining", str(remaining))]
            if self.headers.get("x-apisports-key") != KEY or not KEY:
                body = {"get": parts[1], "parameters": [], "results": 0, "response": [],
                        "errors": {"token": "Error/Missing application key."}}
            else:
                body = api(parts[1], parse_qs(url.query))
            if body is not None:
                return self.send(200, json.dumps(body).encode(), "application/json", quota)
        with lock:
            stats["other"] += 1
        return self.send(404, b"not found", "text/plain")


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
