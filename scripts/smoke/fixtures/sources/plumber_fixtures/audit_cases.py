"""Synthetic persisted-audit cases (catalogue models 42-47) and SQL-vs-library equivalence, built
by real acquisition, replay and dbt on Postgres.

Every identifier, name, date and number here is invented and means nothing: no provider data,
no real tenant, no private register. The field registry rows are SYNTHETIC examples in the
register's generic schema (ids SYN-*).

What:
  1. One audit case tenant (`<random prefix>_au`, api_football + football_data + reference),
     three rounds: (1) all sources; (2) API only: a fixture detail changes (events reordered and
     edited), a fixture leaves the complete list; (3) API + reference: the fixture is back, a
     reviewed discrepancy is resolved. Checks: structural pairs on observed regular membership
     (four teams, one oriented pair missing, one repeated, a non-regular-only team not counted);
     the flagged cross-version event heuristic; the shot cohort markers; overlapping rules on one
     player observation and one person with two observations; known-0, zero and unknown
     denominators; eligible-but-not-evaluated; covered rules with no finding; no_rules vs an
     explicitly selected absent rule; literal informational categories; open vs reconstructed
     resolved history; current populations without old version ids; collision-safe record ids;
     freshness; research timing labels; entry lineage and model 41; inactive variants; rebuild
     idempotence (only build provenance changes).
  2. SQL-vs-library equivalence: every persisted audit set of every case tenant in the stack
     (this one, the participation and conformed case tenants) is re-computed with plumber.audit
     (AuditSet over the persisted populations with their explicit members, coverage and the
     logical entries) and compared row by row: rule impact, dataset impact for every persisted
     selection, affected-record membership (records, versions, entry ids, outcomes, handlings),
     scopes, grains, categories and resolutions. Rates are checked against the exact fraction.
  3. The library's own synthetic scenario (plumber_fixtures.audit: unknown coverage, several
     runs, no members, zero population, several tenants) is loaded into scratch tables and the
     SAME summary SQL (the dbt macros, compiled inline) is compared with the library rows.
  4. Coverage (model 45): every case tenant's persisted counts against a row-by-row recount of its
     assessments, and the production coverage macro over constructed rows (coverage_cases.py).
    Prints one line per check; exits 1 on any failure.
Why: docs/contracts/audit.md (persisted audit tables) and R-AUDIT-01..03, R-LIN-05: the
    library is the oracle; SQL never accepts or produces what the library would not.
Component: smoke stack only; `just smoke` runs `python -m plumber_fixtures.audit_cases` in the
    dagster-code container after the participation cases.
Used by: justfile (smoke).
Uses: plumber.audit, plumber.ingest, plumber.sources, plumber.tenants, plumber.transform; helpers
    of plumber_fixtures.silver_cases, conformed_cases, participation_cases, coverage_cases and audit.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

import httpx

from plumber.audit import (
    AuditCategory,
    AuditEntry,
    AuditRule,
    AuditScope,
    AuditSet,
    Population,
    Provenance,
    RecordRef,
    Resolution,
    RuleCoverage,
)
from plumber.ingest import ingest_source
from plumber.sources.acquire import acquire_source
from plumber.sources.cache import SourceCache
from plumber.tenants import PlatformDefaults, Tenant, build_tenant
from plumber.transform import dbt_command
from plumber_fixtures import audit as demo
from plumber_fixtures import coverage_cases
from plumber_fixtures.conformed_cases import API_BASE, FD_BASE, PREFIX, SESSION_TZ, csv_text, ts
from plumber_fixtures.coverage_cases import coverage_from_assessments
from plumber_fixtures.participation_cases import REG_COLS, evt, fixture_body, manifest, pl, register_files, slot, stat
from plumber_fixtures.silver_cases import KEY, KEY_ENV, REGISTRY, Checks, Clock, api_envelope, connect

LS, SEASON = 7301, 2026
A, B, C, D, E = 730101, 730102, 730103, 730104, 730105
P1, P2, Q1, Q2, R1, R2 = 83101, 83102, 83201, 83202, 83301, 83302
FUT = 7301099  # a scheduled fixture far ahead of every observation
SETS = ["ref", "api", "fd", "api_ref", "fd_ref", "api_fd_ref"]
COMPLETED = "FT"

# Regular double round robin over A, B, C, D (12 oriented pairs): (D, C) is never listed and
# (A, B) is listed twice (the second time alone in round 7); E only plays a non-regular final.
REGULAR = [(1, A, B), (1, C, D), (2, B, C), (2, D, A), (3, A, C), (3, B, D), (4, B, A),
           (5, C, B), (5, A, D), (6, C, A), (6, D, B), (7, A, B)]
FIXTURES = {7301000 + i: (rnd, h, a) for i, (rnd, h, a) in enumerate(REGULAR, start=1)}
F1, F2, F3, F5, F7 = 7301001, 7301002, 7301003, 7301005, 7301012  # A-B (rich detail), C-D, B-C, A-C, A-B again
# F1's API kickoff day per round: moved (r2, r3: the established FD link disagrees on the date,
# r3 also changes only FD evidence), back (r4: cleared by revalidation), moved again (r5: reopened)
F1_SHIFT_DAYS = {1: 0, 2: 1, 3: 1, 4: 0, 5: 2}
ABSENT_F2 = {2, 4}  # F2 leaves the complete list in r2 and r4 and returns in r3 and r5
# FINAL (non-regular) is linked to an FD row in r1; its API away team changes in r2 (identity
# counterevidence: held for review), is restored in r3 (positive revalidation) and changes again
# in r4/r5 (held again): an R-MATCH-09 hold closed by revalidation, then reopened
FINAL_AWAY = {1: E, 2: D, 3: E, 4: D, 5: D}
FINAL = 7301050


def shots_stats(team: int, total: int | None, on: int | None, off: int | None, blocked: int | None) -> dict:
    vals = {"Total Shots": total, "Shots on Goal": on, "Shots off Goal": off, "Blocked Shots": blocked,
            "Goalkeeper Saves": 1}
    return {"team": {"id": team, "name": f"T{team}"}, "statistics": [{"type": k, "value": v} for k, v in vals.items()]}


def f1_events(session: int) -> list[dict]:
    base = [evt(10, None, A, P1, "Goal", "Normal Goal"),
            evt(20, None, B, Q1, "Card", "Yellow Card"),
            evt(20, None, B, Q1, "Card", "Yellow Card"),   # an identical representation
            evt(60, None, A, P2, "subst", "Substitution 1", assist=P1),
            evt(80, None, B, Q1, "Card", "Red Card")]          # two yellows + red: second-yellow candidate
    if session == 1:
        return base
    # round 2: a new event in front (every ordinal shifts by one) and the goal edited (11')
    changed = [evt(5, None, B, Q2, "Card", "Yellow Card")] + base
    changed[1] = evt(11, None, A, P1, "Goal", "Normal Goal")
    return changed


def detail(fid: int, session: int) -> dict:
    rnd, home, away = FIXTURES.get(fid, (None, A, FINAL_AWAY[session]))
    kick = ts(2026, 9, 1, 15) + (rnd or 9) * 7 * 86400
    if fid == F1:
        kick += F1_SHIFT_DAYS[session] * 86400
    if fid == FINAL and session >= 2:
        kick += 3 * 3600  # a change of a non-regular-only fixture (structural lineage, no membership change)
    status = "NS" if fid == FUT else COMPLETED
    if fid == FUT:
        kick = ts(2026, 12, 20, 15)
    body = fixture_body(fid, LS, home, away, status, kick, detail=True, events=[])
    body["league"]["round"] = f"Regular Season - {rnd}" if rnd else "Final"
    if fid == F1:
        body.update(
            events=f1_events(session),
            lineups=[{"team": {"id": A, "name": "TA"}, "formation": "4-4-2", "coach": {"id": 0, "name": None},
                      "startXI": [slot(P1, "F"), slot(P2, "M")], "substitutes": []},
                     {"team": {"id": B, "name": "TB"}, "formation": "4-4-2", "coach": {"id": 0, "name": None},
                      "startXI": [slot(Q1, "M"), slot(Q2, "D")], "substitutes": []}],
            players=[{"team": {"id": A, "name": "TA"}, "players": [
                         pl(P1, "P1", stat(minutes=90, position="F", shots_total=4)),
                         pl(P2, "P2", stat(minutes=90, position="M", shots_total=3)),
                         pl(P2, "P2", stat(minutes=90, position="M", shots_total=3)),   # one person, two observations
                         pl(0, "Anon", stat(minutes=10, position="M", shots_total=0))]},  # id 0: several rules
                     {"team": {"id": B, "name": "TB"}, "players": [
                         pl(Q1, "Q1", stat(minutes=90, position="M", shots_total=5)),
                         pl(Q2, "Q2", stat(minutes=90, position="D", shots_total=3))]}],
            # A: players 4+3+3+0 = 10 = on 6 + off 4, total 12 -> team_on_plus_off
            # B: players 5+3 = 8 = total 8 = on 5 + off 3 (blocked 0) -> both
            statistics=[shots_stats(A, 12, 6, 4, 2), shots_stats(B, 8, 5, 3, 0)])
    if fid == F3:
        body.update(
            players=[{"team": {"id": B, "name": "TB"}, "players": [
                         pl(Q1, "Q1", stat(minutes=90, position="M", shots_total=7)),
                         pl(Q2, "Q2", stat(minutes=90, position="D", shots_total=5))]},
                     {"team": {"id": C, "name": "TC"}, "players": [
                         pl(R1, "R1", stat(minutes=90, position="M", shots_total=2)),
                         pl(R2, "R2", stat(minutes=90, position="M", shots_total=None))]}],
            # B: 7 + 5 = 12 = total 12, on 5 + off 4 = 9 -> team_total; C: a null component -> not comparable
            statistics=[shots_stats(B, 12, 5, 4, 3), shots_stats(C, 3, 1, 1, 1)])
    return body


def all_ids() -> list[int]:
    return [*FIXTURES, FINAL, FUT]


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
            body = api_envelope("leagues", qp, [{
                "league": {"id": LS, "name": "Audit League", "type": "League"}, "country": {"name": "Nowhere", "code": None},
                "seasons": [{"year": SEASON, "start": "2026-08-01", "end": "2027-05-30", "current": True,
                             "coverage": {"fixtures": {"events": True, "lineups": True, "statistics_fixtures": True,
                                                       "statistics_players": True}}}]}])
        elif path == "teams":
            body = api_envelope("teams", qp, [{"team": {"id": i, "name": f"T{i}", "code": None, "country": "Nowhere",
                                                        "founded": None, "national": False}, "venue": {"id": None}}
                                              for i in (A, B, C, D, E)])
        elif path == "fixtures" and "ids" in qp:
            want = {int(i) for i in qp["ids"].split("-")}
            body = api_envelope("fixtures", qp, [detail(i, session) for i in all_ids() if i in want])
        elif path == "fixtures":
            items = []
            for i in all_ids():
                if i == F2 and session in ABSENT_F2:
                    continue  # absent from the complete list in rounds 2 and 4, back in 3 and 5
                full = detail(i, session)
                items.append({k: v for k, v in full.items() if k not in ("events", "lineups", "statistics", "players")})
            body = api_envelope("fixtures", qp, items)
        else:
            return httpx.Response(404, text="not found")
        return httpx.Response(200, json=body, headers=headers)
    return httpx.MockTransport(handler)


FD_HEADER = ["Div", "Date", "Time", "HomeTeam", "AwayTeam", "FTHG", "FTAG", "FTR", "HS", "AS"]
# Keys that collide under naive normalisation (whitespace / separator stripping): kept apart.
FD_ROWS = [["ZA", "05/09/2026", "15:00", "Alpha Town", "Beta", "1", "0", "H", "3", "2"],
           ["ZA", "06/09/2026", "15:00", "AlphaTown", "Beta", "0", "0", "D", "1", "1"],
           ["ZA", "07/09/2026", "15:00", "Delta", "Eps Zeta", "2", "2", "D", "4", "4"],
           ["ZA", "08/09/2026", "15:00", "Delta Eps", "Zeta", "1", "2", "A", "5", ""],
           ["ZA", "20/12/2026", "15:00", "Delta", "Beta", "", "", "", "", ""],
           # FINAL (A-E, non-regular), linked through the reviewed scope map
           ["ZA", "03/11/2026", "15:00", f"T{A}", f"T{E}", "1", "1", "D", "2", "2"],
           # F1 (A-B), linked through the reviewed scope map; HS changes in r3 (FD evidence only)
           ["ZA", "08/09/2026", "15:00", f"T{A}", f"T{B}", "1", "0", "H", "3", "2"]]


def fd_rows(session: int) -> list[list[str]]:
    out = [list(r) for r in FD_ROWS]
    if session >= 3:
        out[-1][8] = "4"
    return out


def fd_transport(session: int = 1) -> httpx.MockTransport:
    text = ",".join(FD_HEADER) + "\r\n" + "".join(",".join(r) + "\r\n" for r in fd_rows(session))

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/2627/ZA.csv"):
            return httpx.Response(200, content=text.encode(), headers={"content-type": "text/csv"})
        return httpx.Response(404, text="not found")
    return httpx.MockTransport(handler)


API_PRED = "provider = 'api_football' AND source_record_type = 'fixture_detail'"
NUM = "zero|positive|negative|null|absent_key|cast_failed"


def reg_rows() -> list[list[Any]]:
    rows: list[list[Any]] = []

    def add(rid, path, unit, use, pred=API_PRED, provider="api_football", rtype="fixture_detail"):
        rows.append([rid, 2, provider, rtype, path, "none", "doc_only", "doc_only", "integer", unit, "measure", NUM,
                     "zero|positive", "provider_stated", use, pred, "", "syn", "syn", "synthetic example"])

    pp = "players[].players[].statistics[0]."
    add("SYN-A-01", pp + "games.minutes", "minutes", "standard")
    add("SYN-A-02", pp + "shots.total", "shots", "standard")
    # a predicate outside the grammar: the field's registry row is held, its eligibility unknown
    add("SYN-A-03", pp + "shots.on", "shots", "standard", API_PRED + " AND custom_rule(1)")
    tsp = "statistics[].statistics[type='{}'].value"
    for rid, t in [("SYN-A-11", "Total Shots"), ("SYN-A-12", "Shots on Goal"), ("SYN-A-13", "Shots off Goal"),
                   ("SYN-A-14", "Blocked Shots"), ("SYN-A-15", "Goalkeeper Saves")]:
        add(rid, tsp.format(t), "shots", "standard")
    add("SYN-A-21", "HS", "shots", "standard", "provider = 'football_data' AND source_record_type = 'match'",
        "football_data", "match")
    return rows


def audit_register_files(session: int) -> dict[str, str]:
    files = register_files(1)
    files["field_registry.csv"] = csv_text(REG_COLS, reg_rows())
    # F3: open (r1), resolved by review (r3), reopened (r4); F5: open (r1), then an unusable
    # 'resolution' value (r3): never a clearing of the open restriction
    f3 = {1: "open", 3: "resolved", 4: "open"}[session]
    f5 = {1: "open", 3: "closed", 4: "closed"}[session]

    files["fixture_discrepancies.csv"] = csv_text(
        ["fixture_id", "attribute", "flag", "evidence_source", "checked_at", "resolution", "reviewer"],
        [[F3, "venue", "attribute_disputed", "syn-src", "2026-11-01", f3, "reviewer_a"],
         [F5, "venue", "attribute_disputed", "syn-src", "2026-11-01", f5, "reviewer_a"]])
    files["competition_scopes.csv"] = csv_text(
        ["fd_scope_key", "fd_division", "fd_season_start", "competition_id", "season_year", "mapping_version",
         "status", "reviewer", "reviewed_at", "evidence_ref"],
        [["ZA/2026", "ZA", 2026, LS, SEASON, "1", "active", "reviewer_a", "2026-10-01", "syn-ev-s9"]])
    return files


def place_reference(root: Path, tenant: str, session: int) -> None:
    folder = root / tenant
    folder.mkdir(parents=True, exist_ok=True)
    for name, text in {"manifest.yaml": manifest(tenant), **audit_register_files(session)}.items():
        path = folder / name
        if path.exists():
            path.unlink()
        path.write_text(text, encoding="utf-8")


def make_tenant(tenant_id: str) -> Tenant:
    data = {"id": tenant_id, "name": f"Synthetic {tenant_id}", "sources": {
        "api_football": {"api_key_env": KEY_ENV, "leagues": [LS], "seasons": [SEASON], "current_season": SEASON,
                         "base_url": API_BASE},
        "football_data": {"divisions": ["ZA"], "seasons": [SEASON], "current_season": SEASON, "base_url": FD_BASE},
        "reference": {}}}
    return build_tenant(data, PlatformDefaults(), REGISTRY)


def run_round(tenant: Tenant, work: Path, session: int) -> None:
    cache = work / "cache"
    names = {1: ["football_data", "api_football", "reference"], 2: ["api_football"],
             3: ["football_data", "api_football", "reference"], 4: ["api_football", "reference"],
             5: ["api_football"]}[session]
    for name in names:
        config = tenant.enabled_sources[name]
        spec = REGISTRY.get(name)
        start = {"football_data": datetime(2026, 11, 3 * session, 9, tzinfo=UTC),
                 "api_football": datetime(2026, 11, 3 * session, 10, tzinfo=UTC),
                 "reference": datetime(2026, 11, 3 * session, 11, tzinfo=UTC)}[name]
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


def dbt_full(tenant: Tenant, work: Path, args: list[str]) -> tuple[int, str]:
    """`plumber dbt` with its own target/log folders; the whole stdout (inline compiles)."""
    full = [*args, "--target-path", str(work / "dbt-target"), "--log-path", str(work / "dbt-logs")]
    proc = subprocess.run(dbt_command(tenant, full), capture_output=True, text=True, check=False,
                          env={**os.environ, "PGTZ": SESSION_TZ})
    return proc.returncode, proc.stdout


def inline_sql(c: Checks, name: str, tenant: Tenant, work: Path, call: str) -> str:
    """The SQL dbt compiled for an inline macro call, checked as `name` ('' after a failed check).

    Read from dbt's compiled file: the console also carries log lines (such as deprecation
    warnings). dbt puts the file in a folder of its own choosing, so it is found by its node name.
    """
    folder = work / "dbt-target" / "compiled" / "plumber"
    for stale in list(folder.rglob("inline_query*")):
        stale.unlink()  # an earlier call's SQL must never stand in for this one's
    code, out = dbt_full(tenant, work, ["compile", "--inline", call])
    files = [f for f in folder.rglob("inline_query*") if f.is_file()] if code == 0 else []
    sql = files[0].read_text(encoding="utf-8").strip() if len(files) == 1 else ""
    c.check(name, bool(sql), f"dbt exit {code}, {len(files)} compiled files; {out[-1500:]}")
    return sql


def rows(conn, sql: str, *args) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(sql, args or None)
        names = [c.name for c in cur.description]
        return [dict(zip(names, r)) for r in cur.fetchall()]


def one(conn, sql: str, *args) -> Any:
    """The first column of the first row (None when there is no row)."""
    with conn.cursor() as cur:
        cur.execute(sql, args or None)
        row = cur.fetchone()
        return row[0] if row else None


def q(conn, sql: str, *args) -> None:
    with conn.cursor() as cur:
        cur.execute(sql, args or None)


def table_exists(conn, schema: str, table: str) -> bool:
    return bool(one(conn, "select count(*) from information_schema.tables where table_schema = %s and table_name = %s",
                    schema, table))


# --- SQL vs library ----------------------------------------------------------------------------

LIB_FIELDS_RULE = ["tenant", "dataset", "grain", "as_of", "segment", "rule_id", "rule_version", "category",
                   "resolution", "audit_entries", "affected_records", "population_records", "impact_status",
                   "coverage_declared", "eligible_records", "evaluated_records", "not_evaluable_records",
                   "unknown_evaluation_records", "evaluation_coverage_status", "affected_of_evaluated_status",
                   "outcomes", "handlings", "validation_runs", "first_validated_at", "last_validated_at",
                   "source_last_checked", "membership_checked"]
LIB_FIELDS_DATASET = ["tenant", "dataset", "grain", "as_of", "segment", "resolution", "rules", "rules_not_in_scope",
                      "rules_with_partial_or_unknown_coverage", "audit_entries", "affected_records",
                      "rule_affected_total", "records_with_multiple_rules", "population_records", "impact_status",
                      "source_last_checked", "membership_checked"]
RATES_RULE = [("impact_pct", "affected_records", "population_records"),
              ("evaluation_coverage_pct", "evaluated_records", "eligible_records"),
              ("affected_of_evaluated_pct", "affected_records", "evaluated_records")]


def norm(v: Any) -> Any:
    if isinstance(v, (list, tuple)):
        return [norm(x) for x in v]
    if isinstance(v, datetime):
        return v.astimezone(UTC)
    if hasattr(v, "value") and not isinstance(v, (str, int)):
        return v.value
    return v


def rate_ok(sql_value: Any, lib_value: Any, num: int | None, den: int | None) -> bool:
    """Both null, or both the exact fraction 100*num/den: the SQL numeric within 1e-12 of it
    (Postgres division scale), the library float the nearest double of it."""
    if sql_value is None or lib_value is None:
        return sql_value is None and lib_value is None
    exact = Fraction(100 * num, den)
    return abs(Fraction(Decimal(sql_value)) - exact) <= Fraction(1, 10**12) and lib_value == float(exact)


def compare_rows(label: str, sql_rows: list[dict], lib_rows: list[dict], key, fields, rates, c: Checks) -> bool:
    by_sql = {key(r): r for r in sql_rows}
    by_lib = {key(r): r for r in lib_rows}
    problems = []
    if set(by_sql) != set(by_lib):
        problems.append(f"keys differ: sql-only {sorted(set(by_sql) - set(by_lib))[:3]} "
                        f"lib-only {sorted(set(by_lib) - set(by_sql))[:3]}")
    for k in set(by_sql) & set(by_lib):
        s, lib = by_sql[k], by_lib[k]
        for f in fields:
            if norm(s[f]) != norm(lib[f]):
                problems.append(f"{k} {f}: sql={s[f]!r} lib={lib[f]!r}")
        for f, n, d in rates:
            if not rate_ok(s[f], lib[f], s[n] if n in s else lib[n], s[d] if d in s else lib[d]):
                problems.append(f"{k} {f}: sql={s[f]!r} lib={lib[f]!r}")
    return c.check(label, not problems and bool(by_sql), "; ".join(problems[:6]) or "no rows")


def segment_tuple(seg: dict) -> tuple:
    return tuple(sorted(seg.items()))


def set_equivalence(c: Checks, conn, schema: str, s: str) -> dict:
    """Re-compute one persisted audit set with plumber.audit and compare; returns a summary."""
    p = f"{schema}.slv_audit__{s}__"
    pops = rows(conn, f"select * from {p}populations")
    if not pops:
        return {}
    members = defaultdict(set)
    member_count = defaultdict(int)
    for m in rows(conn, f"select dataset, record_source, record_id, drill_segment from {p}population_members"):
        members[(m["dataset"], None)].add((m["record_source"], m["record_id"]))
        member_count[(m["dataset"], None)] += 1
        if m["drill_segment"] is not None:
            members[(m["dataset"], segment_tuple(m["drill_segment"]))].add((m["record_source"], m["record_id"]))
    cov = rows(conn, f"select * from {p}coverage")
    want = coverage_from_assessments(rows(conn, f"""
        select scope_family, dataset, record_source, record_id, drill_segment, field, rule_id, rule_version, category,
               is_eligible, is_evaluated, is_not_evaluable from {p}assessments"""))
    got = {(r["dataset"], r["scope_kind"], json.dumps(r["segment"], sort_keys=True), r["rule_id"], r["rule_version"],
            r["category"]): [r["eligible_records"], r["evaluated_records"], r["not_evaluable_records"]] for r in cov}
    # a declared rule without assessments has a known 0 in its whole / history scope only
    bad = [(k, v, want.get(k)) for k, v in got.items()
           if v != (want[k] if k in want else [0, 0, 0] if k[1] in ("whole", "history") else None)]
    c.check(f"EQ {schema}/{s}: every coverage count equals a row-by-row recount of the assessments",
            len(got) == len(cov) and not bad and set(want) <= set(got),
            f"differs {bad[:2]} missing {sorted(set(want) - set(got))[:2]}")
    ents = rows(conn, f"select * from {p}entries")
    sql_rule = rows(conn, f"select * from {p}rule_impact")
    sql_ds = rows(conn, f"select * from {p}dataset_impact")
    scopes, kind_of, pop_rows = {}, {}, {}
    count_ok = all(member_count[(d, None)] == len(members[(d, None)]) for d in {x["dataset"] for x in pops})
    for r in pops:
        scope = AuditScope(r["tenant"], r["dataset"], r["grain"], r["as_of"], segment_tuple(r["segment"]))
        scopes[r["scope_id"]] = scope
        kind_of[r["scope_id"]] = r["scope_kind"]
        key = (r["dataset"], segment_tuple(r["segment"]) if r["scope_kind"] == "drilldown" else None)
        mem = members.get(key, set())
        count_ok &= len(mem) == r["population_records"]
        pop_rows[r["scope_id"]] = Population(scope, r["population_records"], members=mem,
                                             source_last_checked=r["source_last_checked"])
    c.check(f"EQ {schema}/{s}: every population count equals its explicit member set", count_ok)
    by_scope = {(r["dataset"], r["scope_kind"], json.dumps(r["segment"], sort_keys=True)): sid
                for sid, r in ((r["scope_id"], r) for r in pops)}
    whole = {r["dataset"]: r["scope_id"] for r in pops if r["scope_kind"] == "whole"}
    history = {r["dataset"]: r["scope_id"] for r in pops if r["scope_kind"] == "history"}
    rule_cat = {}
    coverages = defaultdict(list)
    for r in cov:
        rule = AuditRule(r["rule_id"], r["rule_version"], AuditCategory(r["category"]))
        rule_cat[(r["rule_id"], r["rule_version"])] = rule
        coverages[kind_of[r["scope_id"]]].append(RuleCoverage(
            scopes[r["scope_id"]], rule, r["eligible_records"], r["evaluated_records"], r["not_evaluable_records"]))
    entries = defaultdict(list)
    sql_lineage = defaultdict(lambda: defaultdict(set))  # (scope_id, rule, resolution) -> record -> facets
    for e in ents:
        rule = rule_cat.get((e["rule_id"], e["rule_version"])) or AuditRule(e["rule_id"], e["rule_version"], e["category"])
        rec = RecordRef(e["record_source"], e["record_id"], e["record_version"])
        prov = Provenance(e["validation_run_id"], e["validated_at"])
        targets = []
        if e["scope_family"] == "history":
            targets = [(history[e["dataset"]], None)]
        else:
            targets.append((whole[e["dataset"]], None))
            if e["drill_segment"] is not None:
                targets.append((by_scope[(e["dataset"], "drilldown", json.dumps(e["drill_segment"], sort_keys=True))], None))
        for i, (facet, outcome, handling) in enumerate(e["facet_details"], start=1):
            lid = f"{e['entry_id']}#{i}"
            ts_ = list(targets)
            if e["facet_kind"] == "field" and e["scope_family"] == "current":
                ts_.append((by_scope[(e["dataset"], "field", json.dumps({"field": facet}))], None))
            for sid, _ in ts_:
                entries[kind_of[sid]].append(AuditEntry(lid, scopes[sid], rule, rec, outcome, handling,
                                                        Resolution(e["resolution"]), prov))
                sql_lineage[(sid, e["rule_id"], e["rule_version"], e["resolution"])][(e["record_source"], e["record_id"])].add(lid)
    lib_rule, lib_ds, lib_aff = [], [], []
    persisted = {sid: (["resolved"] if kind_of[sid] == "history" else ["open"]) for sid in scopes}
    sid_of = {scope: sid for sid, scope in scopes.items()}
    for kind in ("whole", "drilldown", "field", "history"):
        kind_pops = [pop for sid, pop in pop_rows.items() if kind_of[sid] == kind]
        if not kind_pops:
            continue
        audit = AuditSet(entries[kind], kind_pops, coverages[kind])
        for row in audit.rule_impact():
            sid = sid_of[AuditScope(row.tenant, row.dataset, row.grain, row.as_of, segment_tuple(row.segment))]
            if row.resolution.value in persisted[sid]:
                lib_rule.append({"scope_id": sid, **row.as_dict(), "first_validated_at": row.first_validated_at,
                                 "last_validated_at": row.last_validated_at, "source_last_checked": row.source_last_checked})
        selections = {}
        for r in sql_ds:
            selections.setdefault(r["rule_selection_id"], set()).add(r["dataset"])
        for sel, datasets in selections.items():
            if sel == "all_rules":
                calls = [(None, None, None)]
            elif sel == "exclude_inferred_and_source_changes":
                calls = [(None, ["identity_link", "missingness", "reconciliation", "representation"], None)]
            elif sel.startswith("category_"):
                calls = [(None, [sel[len("category_"):]], None)]
            else:  # declared_rules: the dataset's declared rules of the scope family
                calls = []
                for d in datasets:
                    sid = history.get(d) if kind == "history" else whole.get(d)
                    if sid is None:
                        continue
                    declared = sorted({(r["rule_id"], r["rule_version"]) for r in cov if r["scope_id"] == sid})
                    calls.append((declared, None, d))
            for rules_sel, cats, only in calls:
                for row in audit.dataset_impact(rules=rules_sel, categories=cats):
                    sid = sid_of[AuditScope(row.tenant, row.dataset, row.grain, row.as_of, segment_tuple(row.segment))]
                    if only is not None and row.dataset != only:
                        continue
                    if sel == "declared_rules" and only is None:
                        continue
                    if row.resolution.value in persisted[sid]:
                        lib_ds.append({"scope_id": sid, "rule_selection_id": sel, **row.as_dict(),
                                       "source_last_checked": row.source_last_checked})
        for a in audit.affected_records():
            sid = sid_of[AuditScope(a.tenant, a.dataset, a.grain, a.as_of, segment_tuple(a.segment))]
            lib_aff.append((sid, a.rule_id, a.rule_version, a.resolution.value, a.source, a.record_id,
                            tuple(sorted(a.entry_ids))))
    ok_rule = compare_rows(f"EQ {schema}/{s}: rule impact equals plumber.audit (every column, rates exact)",
                           sql_rule, lib_rule,
                           lambda r: (r["scope_id"], r["rule_id"], r["rule_version"], norm(r["resolution"])),
                           LIB_FIELDS_RULE, RATES_RULE, c)
    ok_ds = compare_rows(f"EQ {schema}/{s}: dataset impact equals plumber.audit for every persisted selection",
                         sql_ds, lib_ds,
                         lambda r: (r["scope_id"], r["rule_selection_id"], norm(r["resolution"])),
                         LIB_FIELDS_DATASET, [("impact_pct", "affected_records", "population_records")], c)
    sql_aff = {(k[0], k[1], k[2], k[3], rec[0], rec[1], tuple(sorted(ids)))
               for k, recs in sql_lineage.items() for rec, ids in recs.items()}
    c.check(f"EQ {schema}/{s}: affected-record membership (scope, rule, resolution, record, entry ids) equals the library",
            sql_aff == set(lib_aff), f"sql-only {sorted(sql_aff - set(lib_aff))[:2]} lib-only {sorted(set(lib_aff) - sql_aff)[:2]}")
    return {"rule_rows": len(sql_rule), "dataset_rows": len(sql_ds), "entries": len(ents), "ok": ok_rule and ok_ds}


def all_case_schemas(conn) -> list[str]:
    return [r["table_schema"] for r in rows(conn, """
        select distinct table_schema from information_schema.tables
        where table_name like 'slv\\_audit\\_\\_%\\_\\_rule\\_impact' and table_schema like '%\\_silver'
        order by 1""")]


def equivalence_all(c: Checks, conn) -> None:
    schemas = all_case_schemas(conn)
    c.check("EQ case tenants with persisted audits found (audit, participation, conformed)", len(schemas) >= 3, str(schemas))
    total = defaultdict(int)
    for schema in schemas:
        for s in SETS:
            if table_exists(conn, schema, f"slv_audit__{s}__rule_impact"):
                out = set_equivalence(c, conn, schema, s)
                for k in ("rule_rows", "dataset_rows", "entries"):
                    total[k] += out.get(k, 0)
    print(f"# equivalence compared {total['rule_rows']} rule rows, {total['dataset_rows']} dataset rows, "
          f"{total['entries']} entries")


# --- the library's own scenario through the same SQL --------------------------------------------

def demo_equivalence(c: Checks, conn, tenant: Tenant, work: Path) -> None:
    entries, populations, coverage = demo.scenario()
    sch = f"{PREFIX}_au_demo"
    q(conn, f"drop schema if exists {sch} cascade")
    q(conn, f"create schema {sch}")
    ids = {p.scope: f"s{i}" for i, p in enumerate(populations)}
    q(conn, f"""create table {sch}.pops (scope_id text, tenant text, dataset text, grain text, as_of text, segment jsonb,
                scope_family text, resolutions text[], population_records bigint, source_last_checked timestamptz,
                members_supplied boolean)""")
    for p in populations:
        q(conn, f"insert into {sch}.pops values (%s, %s, %s, %s, %s, %s, 'current', array['open', 'resolved'], %s, %s, %s)",
          ids[p.scope], p.scope.tenant, p.scope.dataset, p.scope.grain, p.scope.as_of, json.dumps(dict(p.scope.segment)),
          p.records, p.source_last_checked, p.members is not None)
    q(conn, f"""create table {sch}.cov (scope_id text, rule_id text, rule_version text, category text, eligible_records bigint,
                evaluated_records bigint, not_evaluable_records bigint, eligible_members_supplied boolean)""")
    for r in coverage:
        q(conn, f"insert into {sch}.cov values (%s, %s, %s, %s, %s, %s, %s, %s)", ids[r.scope], r.rule.rule_id,
          r.rule.version, r.rule.category.value, r.eligible, r.evaluated, r.not_evaluable, r.eligible_members is not None)
    q(conn, f"""create table {sch}.ents (scope_id text, entry_id text, rule_id text, rule_version text, category text,
                resolution text, record_source text, record_id text, record_version text, outcome text, handling text,
                run_id text, validated_at timestamptz, evidence_ref text)""")
    for e in entries:
        q(conn, f"insert into {sch}.ents values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
          ids[e.scope], e.entry_id, e.rule.rule_id, e.rule.version, e.rule.category.value, e.resolution.value,
          e.record.source, e.record.record_id, e.record.version, e.outcome, e.handling, e.provenance.run_id,
          e.provenance.validated_at, e.evidence_ref)
    q(conn, f"""create table {sch}.sel (selection_id text, dataset text, scope_family text, rules text[], categories text[])""")
    sels = {"all_rules": (None, None), "selected_two": (["syn.unresolved_ref@1", "syn.total_mismatch@1", "syn.absent_rule@9"], None),
            "inferred_only": (None, ["inferred_value"]), "missing_only": (None, ["missingness"]),
            "exclude_inferred_and_source_changes": (None, ["identity_link", "missingness", "reconciliation", "representation"])}
    for k, (rs, cs) in sels.items():
        q(conn, f"insert into {sch}.sel values (%s, null, null, %s, %s)", k, rs, cs)
    sql = {}
    for name, call in (("rule", f"{{{{ plumber_audit_rule_impact('{sch}.pops', '{sch}.cov', '{sch}.ents') }}}}"),
                       ("dataset", f"{{{{ plumber_audit_dataset_impact('{sch}.pops', '{sch}.cov', '{sch}.ents', '{sch}.sel') }}}}")):
        sql[name] = inline_sql(c, f"DEMO the {name} summary macro compiles inline", tenant, work, call)
    if not all(sql.values()):
        return
    audit = AuditSet(entries, populations, coverage)
    sid = {p.scope: ids[p.scope] for p in populations}
    lib_rule = [{"scope_id": sid[AuditScope(r.tenant, r.dataset, r.grain, r.as_of, segment_tuple(r.segment))], **r.as_dict(),
                 "first_validated_at": r.first_validated_at, "last_validated_at": r.last_validated_at,
                 "source_last_checked": r.source_last_checked} for r in audit.rule_impact()]
    compare_rows("DEMO SQL rule impact equals the library on its own scenario (unknown coverage, two runs, "
                 "no members, zero population, two tenants)", rows(conn, sql["rule"]), lib_rule,
                 lambda r: (r["scope_id"], r["rule_id"], r["rule_version"], norm(r["resolution"])),
                 LIB_FIELDS_RULE, RATES_RULE, c)
    lib_ds = []
    for k, (rs, cs) in sels.items():
        rules_sel = None if rs is None else [tuple(x.split("@")) for x in rs]
        for r in audit.dataset_impact(rules=rules_sel, categories=cs):
            lib_ds.append({"scope_id": sid[AuditScope(r.tenant, r.dataset, r.grain, r.as_of, segment_tuple(r.segment))],
                           "selection_id": k, **r.as_dict(), "source_last_checked": r.source_last_checked})
    sql_ds = rows(conn, sql["dataset"])
    compare_rows("DEMO SQL dataset impact equals the library for all/explicit-with-absent/category selections "
                 "(no_rules, rules_not_in_scope, membership_checked semantics)", sql_ds, lib_ds,
                 lambda r: (r["scope_id"], r["selection_id"], norm(r["resolution"])),
                 LIB_FIELDS_DATASET, [("impact_pct", "affected_records", "population_records")], c)
    absent = [r for r in sql_ds if r["selection_id"] == "selected_two" and r["scope_id"] == "s0" and r["resolution"] == "open"]
    c.check("DEMO an explicitly selected absent rule is listed in rules_not_in_scope (not silently 0)",
            bool(absent) and absent[0]["rules_not_in_scope"] == ["syn.absent_rule@9"], str(absent[:1]))
    nr = [r for r in sql_ds if r["selection_id"] == "missing_only" and r["scope_id"] == "s2"]
    c.check("DEMO a scope with no selected rule is no_rules with a null rate (never 0%)",
            bool(nr) and all(r["impact_status"] == "no_rules" and r["impact_pct"] is None for r in nr), str(nr[:1]))
    q(conn, f"drop schema {sch} cascade")


# --- discrepancy history: the actual builder over constructed register histories -----------------

DISC_COLS = ["fixture_id", "attribute", "flag", "evidence_source", "checked_at", "resolution", "reviewer"]
DECL = {"file": "fixture_discrepancies.csv", "schema_version": 1, "key": ["fixture_id", "attribute"],
        "columns": DISC_COLS, "complete": True}
DECL_OLD = {**DECL, "schema_version": 0}
DECL_NO_ATTR = {**DECL, "columns": [c for c in DISC_COLS if c != "attribute"]}


def disc_row(fid, attr, res, flag="attribute_disputed"):
    row = {"fixture_id": str(fid), "flag": flag, "resolution": res, "evidence_source": "syn", "checked_at": "2026-11-01",
           "reviewer": "reviewer_a"}
    if attr is not ...:
        row["attribute"] = attr
    return row


def t_(day: int) -> datetime:
    return datetime(2026, 1, day, 12, tzinfo=UTC)


# Each case is its own register timeline: ("manifest", day, declaration or None = register not
# declared) and ("read", day, declaration seen by the read or None = unknown, {key: row or None}).
# A read is complete: a key it lacks is absent from then on. Expected: (since day, cleared day) of
# every closed episode, or [] when no episode may be emitted.
DISC_CASES = {
    "valid_control": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                       ("read", 3, DECL, {"k": disc_row(1, "venue", "resolved")})], [(2, 3)]),
    "missing_attribute": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                           ("read", 3, DECL, {"k": disc_row(1, ..., "resolved")})], []),
    "null_attribute": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                        ("read", 3, DECL, {"k": disc_row(1, None, "resolved")})], []),
    "blank_attribute": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                         ("read", 3, DECL, {"k": disc_row(1, "  ", "resolved")})], []),
    "invalid_fixture_id": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                            ("read", 3, DECL, {"k": {**disc_row(1, "venue", "resolved"), "fixture_id": "x1"}})], []),
    "invalid_flag": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                      ("read", 3, DECL, {"k": disc_row(1, "venue", "resolved", flag="bogus")})], []),
    # a resolution read under an older declaration than the active manifest (stale/incompatible
    # read): unusable; the same unchanged values become usable only when a compatible read
    # observes them (day 5): the clearing time is that observation, not the value version (day 3)
    "incompatible_then_compatible_read": (
        [("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
         ("read", 3, DECL_OLD, {"k": disc_row(1, "venue", "resolved")}),
         ("read", 5, DECL, {"k": disc_row(1, "venue", "resolved")})], [(2, 5)]),
    # the same, made compatible by a later manifest (day 6) without a new read
    "manifest_makes_read_compatible": (
        [("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
         ("read", 3, DECL_OLD, {"k": disc_row(1, "venue", "resolved")}), ("manifest", 6, DECL_OLD)], [(2, 6)]),
    "unknown_read_declaration": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                                  ("read", 3, None, {"k": disc_row(1, "venue", "resolved")})], []),
    "register_removed_from_manifest": (
        [("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
         ("read", 3, DECL, {"k": disc_row(1, "venue", "open")}), ("manifest", 4, None)], []),
    "schema_without_required_column": (
        [("manifest", 1, DECL_NO_ATTR), ("read", 2, DECL_NO_ATTR, {"k": disc_row(1, "venue", "open")}),
         ("read", 3, DECL_NO_ATTR, {"k": disc_row(1, "venue", "resolved")})], []),
    "row_removed": ([("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
                     ("read", 3, DECL, {})], []),
    # closed (day 3), reopened (day 4), then the register's declaration changes (day 5, read
    # under the old one): the earlier closed episode is retained, nothing new closes
    "reopen_keeps_closed_episode": (
        [("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
         ("read", 3, DECL, {"k": disc_row(1, "venue", "resolved")}),
         ("read", 4, DECL, {"k": disc_row(1, "venue", "open")}), ("manifest", 5, DECL_OLD)], [(2, 3)]),
    # closed (day 3), later unusable (day 4: blank attribute) and resolved again usably (day 6)
    "closed_then_unusable_then_closed": (
        [("manifest", 1, DECL), ("read", 2, DECL, {"k": disc_row(1, "venue", "open")}),
         ("read", 3, DECL, {"k": disc_row(1, "venue", "resolved")}),
         ("read", 4, DECL, {"k": disc_row(1, " ", "resolved")}),
         ("read", 6, DECL, {"k": disc_row(1, "venue", "resolved")})], [(2, 3), (4, 6)]),
}


def load_disc_case(conn, sch: str, events: list) -> None:
    q(conn, f"drop schema if exists {sch} cascade")
    q(conn, f"create schema {sch}")
    q(conn, f"create table {sch}.snap (snapshot_id text, fetched_at timestamptz, logical_key text, valid boolean, params jsonb)")
    q(conn, f"create table {sch}.rec (snapshot_id text, record_type text, scope_key text, record_key text, payload_hash text)")
    q(conn, f"create table {sch}.pay (payload_hash text, payload jsonb)")
    q(conn, f"""create table {sch}.ver (record_type text, scope_key text, record_key text, version_id text,
                version_seq int, change text, observed_at timestamptz, payload_hash text)""")
    current: dict[tuple, tuple] = {}
    seqs: dict[tuple, int] = {}

    def version(rtype, scope, key, payload, at):
        ident = (rtype, scope, key)
        digest = None if payload is None else "h" + hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:24]
        if current.get(ident, (None,))[0] == digest and ident in current:
            return digest
        if payload is None and ident not in current:
            return None
        seqs[ident] = seqs.get(ident, 0) + 1
        change = "absent" if payload is None else ("new" if ident not in current else "changed")
        q(conn, f"insert into {sch}.ver values (%s, %s, %s, %s, %s, %s, %s, %s)", rtype, scope, key,
          f"v{sum(seqs.values())}", seqs[ident], change, at, digest)
        if digest:
            q(conn, f"insert into {sch}.pay select %s, %s::jsonb where not exists (select 1 from {sch}.pay where payload_hash = %s)",
              digest, json.dumps(payload), digest)
        current[ident] = (digest,)
        return digest

    for i, ev in enumerate(events):
        kind, day = ev[0], ev[1]
        sid = f"s{i}"
        if kind == "manifest":
            decl = ev[2]
            q(conn, f"insert into {sch}.snap values (%s, %s, 'manifest', true, '{{}}'::jsonb)", sid, t_(day))
            h = version("manifest", "manifest", "fixture_discrepancies", decl, t_(day))
            if decl is not None:
                q(conn, f"insert into {sch}.rec values (%s, 'manifest', 'manifest', 'fixture_discrepancies', %s)", sid, h)
        else:
            decl, members = ev[2], ev[3]
            params = {} if decl is None else {"declaration": json.dumps(decl, sort_keys=True)}
            q(conn, f"insert into {sch}.snap values (%s, %s, 'register/fixture_discrepancies', true, %s::jsonb)",
              sid, t_(day), json.dumps(params))
            for key in {k[2] for k in current if k[0] == "fixture_discrepancies"} | set(members):
                h = version("fixture_discrepancies", "fixture_discrepancies", key, members.get(key), t_(day))
                if key in members:
                    q(conn, f"insert into {sch}.rec values (%s, 'fixture_discrepancies', 'fixture_discrepancies', %s, %s)",
                      sid, key, h)


def discrepancy_history_cases(c: Checks, conn, tenant: Tenant, work: Path) -> None:
    sch = f"{PREFIX}_au_disc"
    call = (f"select fid, episode_id, since, resolved_at, evidence from "
            f"{{{{ football_audit_discrepancy_episodes('{sch}.snap', '{sch}.rec', '{sch}.pay', '{sch}.ver') }}}} as ep")
    sql = inline_sql(c, "DISC the actual discrepancy history builder compiles inline over constructed register tables",
                     tenant, work, call)
    if not sql:
        return
    for name, (events, expected) in DISC_CASES.items():
        load_disc_case(conn, sch, events)
        got = rows(conn, sql)
        bounds = sorted((g["since"], g["resolved_at"]) for g in got)
        want = sorted((t_(a), t_(b)) for a, b in expected)
        ok = bounds == want
        if ok and got:
            # every closed episode names its opening and clearing versions with the read that
            # observed them and the manifest declaration version of the clearing
            for g in got:
                roles = {e["role"]: e for e in g["evidence"]}
                ok &= {"episode_start", "episode_clearing", "episode_clearing_declaration"} <= set(roles)
                clear = roles.get("episode_clearing", {})
                dclr = roles.get("episode_clearing_declaration", {})
                read_at = one(conn, f"select fetched_at from {sch}.snap where snapshot_id = %s", clear.get("check_snapshot_id"))
                man_at = one(conn, f"select fetched_at from {sch}.snap where snapshot_id = %s and logical_key = 'manifest'",
                             dclr.get("check_snapshot_id"))
                known = one(conn, f"select count(*) from {sch}.ver where version_id = %s", clear.get("version_id"))
                decl = one(conn, f"select count(*) from {sch}.ver where record_type = 'manifest' and version_id = %s",
                           dclr.get("version_id"))
                # the clearing time is the observation that made the row usable: the later of the
                # read that observed the values and the manifest read that declared them compatible
                ok &= (read_at is not None and man_at is not None and g["resolved_at"] == max(read_at, man_at)
                       and known == 1 and decl == 1)
        c.check(f"DISC {name}: closed episodes exactly {expected or 'none'} (as of each observation, live usability "
                "contract; clearing = the observing read or manifest)", ok, f"got {bounds}")
    q(conn, f"drop schema {sch} cascade")


# --- scenario checks ---------------------------------------------------------------------------

def ri(conn, s: str, st: str, dataset: str, rule: str, kind: str = "whole", resolution: str = "open", seg=None) -> dict:
    cond = "" if seg is None else " and segment = %s::jsonb"
    args = [dataset, rule, kind, resolution] + ([json.dumps(seg)] if seg is not None else [])
    r = rows(conn, f"select * from {s}.slv_audit__{st}__rule_impact where dataset = %s and rule_id = %s "
                   f"and scope_kind = %s and resolution = %s{cond}", *args)
    return r[0] if r else {}


def di(conn, s: str, st: str, dataset: str, sel: str, kind: str = "whole", resolution: str = "open", seg=None) -> dict:
    cond = "" if seg is None else " and segment = %s::jsonb"
    args = [dataset, sel, kind, resolution] + ([json.dumps(seg)] if seg is not None else [])
    r = rows(conn, f"select * from {s}.slv_audit__{st}__dataset_impact where dataset = %s and rule_selection_id = %s "
                   f"and scope_kind = %s and resolution = %s{cond}", *args)
    return r[0] if r else {}


def checks_round1(c: Checks, conn, s: str) -> None:
    sp = rows(conn, f"select * from {s}.slv_football__structural_pairs where competition_id = %s", LS)
    sp = sp[0] if sp else {}
    c.check("SCOPE-05 four observed regular members (a non-regular-only team never inflates n), n(n-1) = 12 expected pairs",
            sp.get("regular_member_count") == 4 and sp.get("expected_pairs") == 12, str(sp)[:300])
    c.check("SCOPE-05 the missing oriented pair and the repeated pair are flagged exactly; nothing invented or reversed",
            sp.get("missing_pairs") == [[D, C]] and sp.get("repeated_pairs") == [[A, B, 2]]
            and sorted(sp.get("structure_flags") or []) == ["pair_missing", "pair_repeated"]
            and sp.get("evaluation_state") == "evaluated", str(sp)[:300])
    n_api = one(conn, f"select count(*) from {s}.slv_api_football__fixtures")
    n_cfx = one(conn, f"select count(*) from {s}.slv_football__fixtures")
    c.check("SCOPE-05 no conformed fixture is added for a missing pair", n_api == n_cfx == len(all_ids()), f"{n_api} {n_cfx}")
    e = rows(conn, f"select * from {s}.slv_audit__api_fd_ref__entries where rule_id = 'R-SCOPE-05'")
    c.check("SCOPE-05 audit: one competition-season record, two logical entries (pair_missing, pair_repeated)",
            len(e) == 1 and e[0]["logical_entry_count"] == 2 and e[0]["outcomes"] == ["pair_missing", "pair_repeated"]
            and e[0]["category"] == "reconciliation", str(e)[:300])
    r = ri(conn, s, "api_fd_ref", "slv_football__structural_pairs", "R-SCOPE-05")
    c.check("SCOPE-05 rule impact: 2 entries, 1 affected competition-season of 1", r.get("audit_entries") == 2
            and r.get("affected_records") == 1 and r.get("population_records") == 1, str(r)[:300])

    sc = {(x["fixture_id"], x["team_id"]): x for x in rows(conn, f"select * from {s}.slv_football__team_shot_cohorts")}
    c.check("SEM-06 player sum 10, on+off 10, total 12 -> team_on_plus_off; sum 8 = total = on+off (blocked 0) -> both; "
            "sum 12 = total only -> team_total",
            sc.get((F1, A), {}).get("cohort_outcome") == "team_on_plus_off" and sc.get((F1, A), {}).get("player_sum") == 10
            and sc.get((F1, B), {}).get("cohort_outcome") == "both"
            and sc.get((F3, B), {}).get("cohort_outcome") == "team_total",
            str({k: v.get("cohort_outcome") for k, v in sc.items()}))
    c.check("SEM-06 a null player component is never read as 0: not_comparable_components_incomplete, not evaluated",
            sc.get((F3, C), {}).get("cohort_outcome") == "not_comparable_components_incomplete"
            and sc.get((F3, C), {}).get("player_sum") is None, str(sc.get((F3, C)))[:200])
    r = ri(conn, s, "api_ref", "slv_football__team_shot_cohorts", "R-SEM-06")
    c.check("SEM-06 coverage: eligible 4, evaluated 3, not evaluable 1; 3 cohort markers recorded",
            r.get("eligible_records") == 4 and r.get("evaluated_records") == 3 and r.get("not_evaluable_records") == 1
            and r.get("affected_records") == 3, str(r)[:300])

    po = rows(conn, f"""select record_id, record_version from {s}.slv_audit__api_ref__population_members
                        where dataset = 'slv_api_football__player_observations'""")
    p2 = rows(conn, f"""select count(*) as n from {s}.slv_football__player_measurements where fixture_id = %s and player_ref = %s""", F1, P2)
    part = rows(conn, f"select * from {s}.slv_football__player_participation where fixture_id = %s and player_ref = %s", F1, P2)
    c.check("ID same person, two observations: two distinct population records, one participation unit (conflict kept)",
            p2[0]["n"] == 2 and len(part) == 1 and part[0]["stats_row_count"] == 2
            and len({x["record_id"] for x in po}) == len(po), str(part)[:200])
    anon = rows(conn, f"""select array_agg(distinct e.rule_id order by e.rule_id) as rules, e.record_id
                          from {s}.slv_audit__api_ref__entries as e
                          join {s}.slv_football__player_measurements as m
                            on e.record_id = 'po:' || m.fixture_id || '/' || m.version_id || '/' || m.team_block_ordinal || '/' || m.player_ordinal
                          where m.fixture_id = %s and m.player_ref is null and e.dataset = 'slv_api_football__player_observations'
                          group by e.record_id""", F1)
    c.check("OVERLAP the id-0 observation is hit by several rules (R-ID-02, R-ID-04, R-VAL-04)",
            bool(anon) and {"R-ID-02", "R-ID-04", "R-VAL-04"} <= set(anon[0]["rules"]), str(anon)[:300])
    d = di(conn, s, "api_ref", "slv_api_football__player_observations", "all_rules")
    c.check("OVERLAP dataset impact is the distinct union (affected < rule total; overlap counted once)",
            d and d["affected_records"] < d["rule_affected_total"] and d["records_with_multiple_rules"] >= 1
            and d["affected_records"] <= d["population_records"], str(d)[:300])

    field_cov = rows(conn, f"""select * from {s}.slv_audit__api_ref__coverage where dataset = 'slv_api_football__player_observations'
                               and rule_id = 'R-VAL-01' and scope_kind = 'field' and segment = '{{"field": "SYN-A-03"}}'::jsonb""")
    held_ri = ri(conn, s, "api_ref", "slv_api_football__player_observations", "R-VAL-01", "field", seg={"field": "SYN-A-03"})
    c.check("DENOM a field whose registry row is held (unsupported predicate) has UNKNOWN eligibility: null counts, "
            "unknown_denominator coverage status, never 0",
            bool(field_cov) and field_cov[0]["eligible_records"] is None
            and held_ri.get("evaluation_coverage_status") == "unknown_denominator" and held_ri.get("evaluation_coverage_pct") is None,
            str(field_cov)[:300])
    whole_cov = ri(conn, s, "api_ref", "slv_api_football__player_observations", "R-VAL-01")
    c.check("DENOM the same rule's whole-dataset scope stays separate and known (other fields eligible)",
            whole_cov.get("eligible_records") is not None and whole_cov.get("eligible_records") > 0, str(whole_cov)[:300])
    zero = ri(conn, s, "api_ref", "slv_research__null_zero_variants", "R-SEM-13")
    c.check("DENOM an empty population (inactive variants): impact null + zero_denominator, never 0%",
            zero.get("population_records") == 0 and zero.get("impact_pct") is None and zero.get("impact_status") == "zero_denominator",
            str(zero)[:300])
    k0 = ri(conn, s, "api_ref", "slv_research__event_count_variants", "R-EVENT-04")
    c.check("DENOM known 0 eligible (inactive research rule): coverage zero_denominator, impact computed 0 of a known population",
            k0.get("eligible_records") == 0 and k0.get("evaluation_coverage_status") == "zero_denominator"
            and k0.get("impact_status") == "computed" and k0.get("affected_records") == 0, str(k0)[:300])
    nev = ri(conn, s, "api_ref", "slv_football__team_shot_cohorts", "R-SEM-06")
    c.check("DENOM eligible but not evaluated is visible (not_evaluable > 0, coverage below 100%)",
            nev.get("not_evaluable_records", 0) > 0 and nev.get("evaluation_coverage_pct") is not None
            and Decimal(nev["evaluation_coverage_pct"]) < 100, str(nev)[:200])
    clean = ri(conn, s, "api_ref", "slv_api_football__player_observations", "R-ID-03")
    c.check("COVERED a rule covered with no finding has a row: 0 affected, computed 0% of its known population",
            clean.get("coverage_declared") is True and clean.get("affected_records") == 0
            and clean.get("impact_status") == "computed" and clean.get("eligible_records", 0) >= 1, str(clean)[:300])
    fld = di(conn, s, "api_ref", "slv_api_football__player_observations", "declared_rules", "field", seg={"field": "SYN-A-02"})
    c.check("SELECT an explicitly declared rule absent from a field scope is listed in rules_not_in_scope",
            bool(fld) and "R-ID-02@1" in fld["rules_not_in_scope"] and "R-VAL-01@1" in fld["rules"], str(fld)[:300])
    nr = di(conn, s, "api_ref", "slv_api_football__team_stats", "category_inferred_value")
    c.check("SELECT a category with no rule in the scope is no_rules (null rate), distinct from an absent explicit rule",
            nr.get("impact_status") == "no_rules" and nr.get("impact_pct") is None and nr.get("rules") == [], str(nr)[:200])
    inf = di(conn, s, "api_ref", "slv_football__card_candidates", "category_inferred_value")
    exc = di(conn, s, "api_ref", "slv_football__card_candidates", "exclude_inferred_and_source_changes")
    c.check("SELECT informational inferred entries stay in their literal category; the category filter drops them "
            "(no_rules), never relabelled as errors",
            inf.get("affected_records", 0) >= 1 and exc.get("impact_status") == "no_rules", f"{inf}\n{exc}"[:400])

    ids = rows(conn, f"select record_id from {s}.slv_audit__fd__population_members where dataset = 'slv_football_data__matches'")
    naive = {re.sub(r"[\s|]", "", r[3] + r[4]) for r in FD_ROWS}
    c.check("ID FD keys that collide under naive whitespace/separator normalisation keep distinct collision-safe ids",
            len(ids) == len(FD_ROWS) == len({x["record_id"] for x in ids}) and len(naive) < len(FD_ROWS)
            and all(x["record_id"].startswith("fdm:fp:") for x in ids), str(ids)[:300])
    xw = rows(conn, f"""select record_id from {s}.slv_audit__api_fd_ref__population_members where dataset = 'slv_football__team_crosswalk'""")
    c.check("ID crosswalk names differing only by whitespace are distinct records", len(xw) == len({x["record_id"] for x in xw})
            and len(xw) >= 6, str(len(xw)))

    tl = {(r["source_record_type"], r["fixture_id"]): r for r in rows(conn, f"""
          select source_record_type, fixture_id, observed_vs_kickoff, research_availability, kickoff_basis
          from {s}.slv_api_football__fixture_versions where is_current_version""")}
    c.check("TIME-04/05 a fixture observed after kickoff is retrospective_association / observed_after_kickoff",
            tl.get(("fixture", F1), {}).get("research_availability") == "retrospective_association"
            and tl.get(("fixture", F1), {}).get("observed_vs_kickoff") == "observed_after_kickoff", str(tl.get(("fixture", F1))))
    c.check("TIME-04/05 a scheduled fixture first observed before kickoff is verified_pre_decision against the API kickoff",
            tl.get(("fixture", FUT), {}).get("research_availability") == "verified_pre_decision"
            and tl.get(("fixture", FUT), {}).get("kickoff_basis") == "api_kickoff_utc_current", str(tl.get(("fixture", FUT))))
    fdl = {r["fd_record_key"]: r for r in rows(conn, f"select * from {s}.slv_football_data__matches")}
    c.check("TIME-04 an FD row before its ASSUMED-clock kickoff is never verified (unknown); after it, retrospective",
            fdl.get("Delta|Beta", {}).get("research_availability") == "unknown"
            and fdl.get("Delta|Beta", {}).get("observed_vs_kickoff") == "observed_before_kickoff"
            and fdl.get("Alpha Town|Beta", {}).get("research_availability") == "retrospective_association",
            str({k: v.get("research_availability") for k, v in fdl.items()}))

    fresh = rows(conn, f"""select p.dataset, p.source_last_checked, p.unknown_freshness_records,
                                  (select min(m.freshness_at) from {s}.slv_audit__api_ref__population_members as m where m.dataset = p.dataset) as oldest,
                                  (select count(*) from {s}.slv_audit__api_ref__population_members as m where m.dataset = p.dataset and m.freshness_at is null) as unknown
                           from {s}.slv_audit__api_ref__populations as p where p.scope_kind = 'whole'""")
    c.check("FRESH population freshness = oldest member contributor check; null (unknown) whenever any member is unknown",
            all(r["unknown"] == r["unknown_freshness_records"]
                and (r["source_last_checked"] is None if r["unknown"] > 0 else r["source_last_checked"] == r["oldest"])
                for r in fresh), str(fresh)[:400])
    c.check("FRESH a dataset with unknown contributor checks reports null, not the newest or a build time",
            any(r["dataset"] == "slv_research__event_count_variants" and r["source_last_checked"] is None for r in fresh))
    asof = rows(conn, f"""select distinct as_of from {s}.slv_audit__api_ref__populations""")
    snaps = one(conn, f"""select to_char(max(fetched_at) at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') from
                          (select fetched_at from {s.replace('_silver', '_bronze')}.api_football_snapshots where valid
                           union all select fetched_at from {s.replace('_silver', '_bronze')}.reference_snapshots where valid) as x""")
    c.check("CLOCK as_of = build_as_of = the latest valid Bronze snapshot of the set's sources (not a run or query time)",
            [x["as_of"] for x in asof] == [snaps], f"{asof} {snaps}")

    STATE["sp1"] = rows(conn, f"select * from {s}.slv_football__structural_pairs where competition_id = %s", LS)[0]
    lin = rows(conn, f"""select
        (select count(*) from {s}.slv_audit__api_ref__entries) as entries,
        (select count(*) from {s}.slv_audit__api_ref__entry_lineage) as lineage,
        (select count(*) from {s}.slv_audit__api_ref__entry_lineage as l
          left join {s}.slv_football__player_measurements as m on m.row_key = l.parent_row_key
          where l.parent_model = 'slv_football__player_measurements' and l.relation = 'derived_row' and m.row_key is null) as dangling""")
    c.check("LIN every entry has its exact parent relation; derived parents exist", lin[0]["entries"] == lin[0]["lineage"]
            and lin[0]["dangling"] == 0, str(lin))
    srcl = one(conn, f"""select count(*) from {s}.slv_audit__fd__entry_lineage as l
                         left join {s.replace('_silver', '_bronze')}.football_data_versions as v on v.version_id = l.version_id
                         where l.relation = 'source_version' and v.version_id is null""")
    c.check("LIN source-version parents are exact Bronze versions", srcl == 0, str(srcl))
    m41 = rows(conn, f"""select
        (select count(*) from {s}.slv_football__team_stat_comparisons as t where not exists (select 1 from {s}.slv_lineage__football_contributors as l where l.derived_model = 'slv_football__team_stat_comparisons' and l.row_key = t.row_key)) as tsc,
        (select count(*) from {s}.slv_football__structural_pairs as t where not exists (select 1 from {s}.slv_lineage__football_contributors as l where l.derived_model = 'slv_football__structural_pairs' and l.row_key = t.row_key)) as sp,
        (select count(*) from {s}.slv_football__team_shot_cohorts as t where not exists (select 1 from {s}.slv_lineage__player_contributors as l where l.derived_model = 'slv_football__team_shot_cohorts' and l.row_key = t.row_key)) as shc,
        (select count(*) from {s}.slv_football_data__match_checks as t where not exists (select 1 from {s}.slv_lineage__fd_contributors as l where l.derived_model = 'slv_football_data__match_checks' and l.row_key = t.row_key)) as mc,
        (select count(*) from {s}.slv_football__player_measurements as t where not exists (select 1 from {s}.slv_lineage__player_parents as l where l.row_key = t.row_key and l.relation = 'registry_field_set')) as pp,
        (select count(*) from {s}.slv_football__registry_field_sets as t where not exists (select 1 from {s}.slv_lineage__registry_parents as l where l.row_key = t.set_key and l.parent_row_key = t.member_row_key and l.parent_version_id = t.member_version_id)) as rp""")
    c.check("LIN model 41 covers the cross-provider comparisons, structural pairs, shot cohorts, FD checks, and the exact "
            "measurement -> registry field set -> member relations", all(v == 0 for v in m41[0].values()), str(m41))
    c.check("VARIANTS empirical null->0 variants stay inactive (no rows); research counts never published",
            one(conn, f"select count(*) from {s}.slv_research__null_zero_variants") == 0
            and one(conn, f"select count(*) from {s}.slv_research__event_count_variants where value is not null") == 0)
    owners = rows(conn, " union all ".join(
        f"select distinct dataset, '{st}' as audit_set from {s}.slv_audit__{st}__populations" for st in SETS))
    by_ds = defaultdict(set)
    for o in owners:
        by_ds[o["dataset"]].add(o["audit_set"])
    c.check("SETS every audit dataset belongs to exactly one audit set (a scope is never split across tables)",
            bool(by_ds) and all(len(v) == 1 for v in by_ds.values()), str({k: v for k, v in by_ds.items() if len(v) > 1}))
    c.check("RAW audit rows carry no payload or raw provider value",
            one(conn, f"select count(*) from {s}.slv_audit__api_ref__entries where payload_hash is not null") == 0)


STATE: dict[str, Any] = {}


def bronze(s: str) -> str:
    return s.replace("_silver", "_bronze")


def f2_list_versions(conn, s: str) -> list[dict]:
    return rows(conn, f"""select version_id, version_seq, change, observed_at, payload_hash
                          from {bronze(s)}.api_football_versions
                          where record_type = 'fixture' and record_key = %s order by version_seq""", str(F2))


def lin02_entries(conn, s: str, resolution: str) -> list[dict]:
    return rows(conn, f"""select * from {s}.slv_audit__api__entries where rule_id = 'R-LIN-02' and resolution = %s
                          and parent_record_type = 'fixture' and parent_record_key = %s""", resolution, str(F2))


def link_row_key(conn, s: str, fid: int = F1) -> str:
    return one(conn, f"select row_key from {s}.slv_football__fixture_links where fixture_id = %s", fid)


def match08(conn, s: str, resolution: str) -> list[dict]:
    return rows(conn, f"""select * from {s}.slv_audit__api_fd_ref__entries where rule_id = 'R-MATCH-08'
                          and resolution = %s and parent_row_key = %s""", resolution, link_row_key(conn, s))


def match09(conn, s: str, resolution: str) -> list[dict]:
    return rows(conn, f"""select * from {s}.slv_audit__api_fd_ref__entries where rule_id = 'R-MATCH-09'
                          and resolution = %s and parent_row_key = %s""", resolution, link_row_key(conn, s, FINAL))


def final_link(conn, s: str) -> dict:
    r = rows(conn, f"select link_state, revalidation_state, link_reason from {s}.slv_football__fixture_links where fixture_id = %s", FINAL)
    return r[0] if r else {}


def evidence(conn, s: str, st: str, entry_id: str) -> list[dict]:
    return rows(conn, f"""select * from {s}.slv_audit__{st}__entry_lineage where entry_id = %s
                          and role <> 'record' order by contributor_seq""", entry_id)


def scope06(conn, s: str, fid: int) -> list[dict]:
    return rows(conn, f"""select * from {s}.slv_audit__api_fd_ref__entries where rule_id = 'R-SCOPE-06'
                          and record_id = %s order by resolution""", f"cfx:{fid}")


def checks_round2(c: Checks, conn, s: str) -> None:
    m = {r["event_ordinal"]: r for r in rows(conn, f"select * from {s}.slv_api_football__event_version_matches where fixture_id = %s", F1)}
    cur = one(conn, f"select count(*) from {s}.slv_api_football__events where fixture_id = %s", F1)
    c.check("EVENT-13 Silver rebuilds from the current version: 6 current events with new ordinals, none patched",
            cur == 6 and len(m) == 6, f"{cur} {len(m)}")
    c.check("EVENT-13 identical copies match copy-for-copy by occurrence (k-th to k-th), shifted by one ordinal; flagged",
            m.get(2, {}).get("prior_event_ordinal") == 1 and m.get(3, {}).get("prior_event_ordinal") == 2
            and m.get(2, {}).get("ordinal_shift") == 1 and all(x["heuristic_flag"] == "heuristic_link_flagged" for x in m.values()),
            str({k: (v["match_state"], v["prior_event_ordinal"]) for k, v in m.items()}))
    c.check("EVENT-13 the new event and the edited goal are unmatched (never forced onto an earlier event)",
            m.get(0, {}).get("match_state") == "unmatched" and m.get(1, {}).get("match_state") == "unmatched", str(m.get(1))[:200])
    r = ri(conn, s, "api", "slv_api_football__event_version_matches", "R-EVENT-13")
    c.check("EVENT-13 audit: informational source_change entries for every flagged link and unmatched event",
            r.get("category") == "source_change" and r.get("affected_records") == 6, str(r)[:300])
    old = one(conn, f"""select count(*) from {s}.slv_audit__api_ref__population_members as p
                        where p.dataset = 'slv_api_football__events' and p.record_version not in
                        (select version_id from {s}.slv_api_football__events)""")
    c.check("ASOF the current event population holds only current-version observation ids (old ids fall outside)",
            old == 0, str(old))
    absent = rows(conn, f"""select e.* from {s}.slv_audit__api__entries as e
                            where e.rule_id = 'R-LIN-02' and e.resolution = 'open'
                              and 'record_absent_in_latest_complete' = any(e.outcomes)""")
    c.check("LIN-02 a record absent from the latest complete list is an open source-change entry",
            len(absent) >= 1 and absent[0]["category"] == "source_change", str(len(absent)))
    lk = rows(conn, f"select link_state, revalidation_state from {s}.slv_football__fixture_links where fixture_id = %s", F1)
    c.check("MATCH-08 the established link of a rescheduled fixture is kept, disagreeing on the date (open entry)",
            lk and lk[0]["link_state"] == "linked" and lk[0]["revalidation_state"] == "current_disagreement"
            and len(match08(conn, s, "open")) == 1 and not match08(conn, s, "resolved"), str(lk))
    sp = rows(conn, f"select * from {s}.slv_football__structural_pairs where competition_id = %s", LS)[0]
    old = STATE.get("sp1", {})
    final_v = one(conn, f"""select version_id from {s}.slv_api_football__fixture_versions where fixture_id = %s
                            and source_record_type = 'fixture' and is_current_version""", FINAL)
    in_lineage = one(conn, f"""select count(*) from {s}.slv_lineage__football_contributors
                               where derived_model = 'slv_football__structural_pairs' and row_key = %s and version_id = %s""",
                     sp["row_key"], final_v)
    c.check("SCOPE-05 lineage: a change of a non-regular-only fixture changes the structural row's input set and its "
            "contributors name the new version, while membership, pairs and flags are unchanged",
            sp["input_set_hash"] != old.get("input_set_hash") and in_lineage == 1
            and sp["regular_member_count"] == old.get("regular_member_count") == 4
            and sp["missing_pairs"] == old.get("missing_pairs") and sp["repeated_pairs"] == old.get("repeated_pairs")
            and sp["structure_flags"] == old.get("structure_flags"), f"{in_lineage} {sp['input_set_hash'][:8]}")


def checks_round3(c: Checks, conn, s: str) -> None:
    hist = rows(conn, f"""select e.* from {s}.slv_audit__api__entries as e where e.rule_id = 'R-LIN-02' and e.resolution = 'resolved'""")
    c.check("HIST the reappeared record's absence is a RESOLVED entry reconstructed from Bronze versions, with its interval",
            len(hist) >= 1 and hist[0]["history_basis"] == "reconstructed_from_versioned_inputs"
            and hist[0]["condition_since"] is not None and hist[0]["resolved_observed_at"] is not None, str(hist)[:300])
    open_absent = one(conn, f"""select count(*) from {s}.slv_audit__api__entries where rule_id = 'R-LIN-02' and resolution = 'open'
                                and 'record_absent_in_latest_complete' = any(outcomes)""")
    c.check("HIST the resolved absence is not also counted as open", open_absent == 0, str(open_absent))
    hr = ri(conn, s, "api", "slv_api_football__record_checks", "R-LIN-02", "history", "resolved")
    cr = ri(conn, s, "api", "slv_api_football__record_checks", "R-LIN-02", "whole", "open")
    c.check("HIST history scope: resolved row only, its own scope (segment history), current scope open only",
            hr.get("affected_records", 0) >= 1 and hr.get("affected_of_evaluated_status") == "not_applicable"
            and hr.get("segment") == {"history": "reconstructed"} and cr.get("resolution") == "open"
            and not ri(conn, s, "api", "slv_api_football__record_checks", "R-LIN-02", "whole", "resolved"), f"{hr}\n{cr}"[:400])
    nd = rows(conn, f"""select distinct history_availability from {s}.slv_audit__api_ref__coverage where scope_kind = 'whole'""")
    c.check("HIST rules without derivable history say not_derivable (no resolved row, never 'zero historical issues')",
            [x["history_availability"] for x in nd] == ["not_derivable"]
            and one(conn, f"select count(*) from {s}.slv_audit__api_ref__rule_impact where resolution = 'resolved'") == 0, str(nd))
    disc = rows(conn, f"""select * from {s}.slv_audit__api_fd_ref__entries where rule_id = 'R-SCOPE-06'
                          and record_id = %s""", f"cfx:{F3}")
    c.check("HIST a resolved reviewed discrepancy is a resolved R-SCOPE-06 entry and no longer an open one",
            {x["resolution"] for x in disc} == {"resolved"}, str([(x["resolution"], x["outcomes"]) for x in disc]))
    dis_rows = one(conn, f"""select count(*) from {s}.slv_football__fixture_link_history
                             where fixture_id = %s and revalidation_state = 'current_disagreement'""", F1)
    c.check("MATCH-08 an FD evidence-only change inside a disagreement is a new history row of the SAME open episode, "
            "never a resolution", dis_rows >= 2 and len(match08(conn, s, "open")) == 1 and not match08(conn, s, "resolved"),
            str(dis_rows))
    fl, m9 = final_link(conn, s), match09(conn, s, "resolved")
    c.check("MATCH-09 restored teams after a hold: positive revalidation closes one hold episode with exact bounds and "
            "its first/last hold and clearing rows", fl.get("link_state") == "linked" and len(m9) == 1
            and m9[0]["episode_count"] == 1 and not match09(conn, s, "open"), f"{fl} {len(m9)}")
    f5 = scope06(conn, s, F5)
    c.check("SCOPE-06 an unusable 'resolution' value never clears an open restriction (review unknown, no resolved episode)",
            [x["resolution"] for x in f5] == ["open"] and f5[0]["outcomes"] == ["review_unknown"], str([(x["resolution"], x["outcomes"]) for x in f5]))


def checks_round4(c: Checks, conn, s: str) -> None:
    op, rs = lin02_entries(conn, s, "open"), lin02_entries(conn, s, "resolved")
    vs = f2_list_versions(conn, s)
    absent = [v for v in vs if v["change"] == "absent"]
    c.check("REOPEN a record absent again keeps its earlier closed episode: an open absence AND one resolved episode coexist",
            len(op) == 1 and "record_absent_in_latest_complete" in op[0]["outcomes"] and len(rs) == 1
            and rs[0]["episode_count"] == 1 and len(absent) == 2, f"{len(op)} {[x['episode_count'] for x in rs]} {len(absent)}")
    if rs:
        ev = evidence(conn, s, "api", rs[0]["entry_id"])
        start = [x for x in ev if x["role"] == "episode_start"]
        clear = [x for x in ev if x["role"] == "episode_clearing"]
        nxt = [v for v in vs if v["version_seq"] > absent[0]["version_seq"]][0]
        c.check("LINEAGE the resolved absence names its exact past evidence: the absence version (no payload hash) and the "
                "next present version, with their first observations as bounds",
                len(start) == 1 and start[0]["version_id"] == absent[0]["version_id"] and start[0]["payload_hash"] is None
                and len(clear) == 1 and clear[0]["version_id"] == nxt["version_id"] and clear[0]["payload_hash"] == nxt["payload_hash"]
                and rs[0]["condition_since"] == absent[0]["observed_at"] and rs[0]["resolved_observed_at"] == nxt["observed_at"],
                str(ev)[:400])
    m_open, m_res = match08(conn, s, "open"), match08(conn, s, "resolved")
    h = rows(conn, f"""select row_key, history_seq, valid_from, link_state, revalidation_state
                       from {s}.slv_football__fixture_link_history where fixture_id = %s order by history_seq""", F1)
    dis = [x for x in h if x["revalidation_state"] == "current_disagreement"]
    clear_row = [x for x in h if x["history_seq"] > dis[-1]["history_seq"]][0] if dis else {}
    c.check("MATCH-08 a revalidated link closes ONE episode spanning the evidence-only boundary (no open entry left)",
            not m_open and len(m_res) == 1 and m_res[0]["episode_count"] == 1 and len(dis) >= 2
            and clear_row.get("revalidation_state") in ("revalidated", "cleared_after_revalidation"),
            f"{len(m_open)} {[x['episode_count'] for x in m_res]} {[(x['history_seq'], x['revalidation_state']) for x in h]}")
    if m_res and dis:
        ev = evidence(conn, s, "api_fd_ref", m_res[0]["entry_id"])
        roles = {x["role"]: x["parent_row_key"] for x in ev}
        closure = one(conn, f"""select count(distinct l.row_key) from {s}.slv_lineage__football_contributors as l
                                where l.derived_model = 'slv_football__fixture_link_history' and l.row_key in (%s, %s, %s)""",
                      roles.get("episode_start"), roles.get("episode_last_condition"), roles.get("episode_clearing"))
        c.check("LINEAGE the resolved disagreement names its first and last disagreement rows and the clearing row; each "
                "is a link-history row with its own contributors (transitive closure through model 41)",
                roles.get("episode_start") == dis[0]["row_key"] and roles.get("episode_last_condition") == dis[-1]["row_key"]
                and roles.get("episode_clearing") == clear_row["row_key"] and closure == 3
                and m_res[0]["condition_since"] == dis[0]["valid_from"] and m_res[0]["resolved_observed_at"] == clear_row["valid_from"],
                str(roles))
    f3 = scope06(conn, s, F3)
    c.check("REOPEN a reopened reviewed discrepancy is open again and its earlier resolved episode is retained",
            sorted(x["resolution"] for x in f3) == ["open", "resolved"], str([(x["resolution"], x["outcomes"]) for x in f3]))
    res = [x for x in f3 if x["resolution"] == "resolved"]
    if res:
        ev = evidence(conn, s, "api_fd_ref", res[0]["entry_id"])
        known = one(conn, f"""select count(*) from {bronze(s)}.reference_versions where record_type = 'fixture_discrepancies'
                              and version_id in (select version_id from {s}.slv_audit__api_fd_ref__entry_lineage
                                                 where entry_id = %s and role like 'episode%%')""", res[0]["entry_id"])
        decl_v = [x for x in ev if x["role"] == "episode_clearing_declaration"]
        decl_known = one(conn, f"""select count(*) from {bronze(s)}.reference_versions where record_type = 'manifest'
                                   and record_key = 'fixture_discrepancies' and version_id = %s""",
                         decl_v[0]["version_id"] if decl_v else None)
        c.check("LINEAGE the resolved discrepancy names the exact register versions that opened and cleared it, and the "
                "manifest declaration version under which the clearing was usable",
                {x["role"] for x in ev} == {"episode_start", "episode_clearing", "episode_clearing_declaration"}
                and known == 2 and decl_known == 1 and all(x["provider"] == "reference" for x in ev), str(ev)[:300])
    c.check("SCOPE-06 the unusable resolution still never produced a resolved episode",
            [x["resolution"] for x in scope06(conn, s, F5)] == ["open"])
    if res:
        ev = {x["role"]: x for x in evidence(conn, s, "api_fd_ref", res[0]["entry_id"])}
        snap = rows(conn, f"""select logical_key, fetched_at from {bronze(s)}.reference_snapshots where snapshot_id = %s""",
                    ev.get("episode_clearing", {}).get("check_snapshot_id"))
        decl = rows(conn, f"""select version_id from {bronze(s)}.reference_versions where record_type = 'manifest'
                              and record_key = 'fixture_discrepancies' and version_id = %s""",
                    ev.get("episode_clearing_declaration", {}).get("version_id"))
        c.check("LINEAGE the clearing names the register read that observed the usable resolution (its time is the "
                "clearing time) and the manifest declaration version that made it usable",
                snap and snap[0]["logical_key"] == "register/fixture_discrepancies"
                and snap[0]["fetched_at"] == res[0]["resolved_observed_at"] and len(decl) == 1,
                str({k: (v.get("check_snapshot_id"), v.get("version_id")) for k, v in ev.items()}))
    fl, m9o, m9r = final_link(conn, s), match09(conn, s, "open"), match09(conn, s, "resolved")
    c.check("MATCH-09 a new identity change holds the link again (open) and the earlier closed hold episode is retained",
            fl.get("link_state") == "held_for_review" and len(m9o) == 1 and len(m9r) == 1 and m9r[0]["episode_count"] == 1,
            f"{fl} {len(m9o)} {len(m9r)}")
    if m9r:
        ev = evidence(conn, s, "api_fd_ref", m9r[0]["entry_id"])
        roles = {x["role"]: x["parent_row_key"] for x in ev}
        h = rows(conn, f"""select row_key, valid_from, link_state, revalidation_state from {s}.slv_football__fixture_link_history
                           where fixture_id = %s order by history_seq""", FINAL)
        held = [x for x in h if x["link_state"] == "held_for_review"]
        c.check("LINEAGE the closed hold names its first hold row and the positive revalidation row; bounds are their times",
                held and roles.get("episode_start") == held[0]["row_key"]
                and m9r[0]["condition_since"] == held[0]["valid_from"]
                and any(x["row_key"] == roles.get("episode_clearing") and x["link_state"] == "linked"
                        and x["revalidation_state"] in ("revalidated", "cleared_after_revalidation") for x in h),
                str(roles))


def checks_round5(c: Checks, conn, s: str) -> None:
    op, rs = lin02_entries(conn, s, "open"), lin02_entries(conn, s, "resolved")
    vs = f2_list_versions(conn, s)
    absent = [v for v in vs if v["change"] == "absent"]
    expect = []
    for a in absent:
        nxt = [v for v in vs if v["version_seq"] > a["version_seq"]][0]
        expect.append((a["observed_at"], nxt["observed_at"]))
    got = sorted((datetime.fromisoformat(e["condition_since"]), datetime.fromisoformat(e["resolved_observed_at"]))
                 for e in (rs[0]["episodes"] if rs else []))
    c.check("EPISODES two closed absences are two episodes with their exact bounds (never one envelope across the "
            "present interval between them); entry-level bounds are not an envelope",
            not any("record_absent_in_latest_complete" in x["outcomes"] for x in op)
            and len(rs) == 1 and rs[0]["episode_count"] == 2 and rs[0]["logical_entry_count"] == 2
            and got == sorted(expect) and rs[0]["condition_since"] is None and rs[0]["resolved_observed_at"] is None
            and rs[0]["condition_since_basis"] == "see_episodes", f"{got} {expect}")
    hr = ri(conn, s, "api", "slv_api_football__record_checks", "R-LIN-02", "history", "resolved")
    c.check("EPISODES two episodes of one record are two entries but one affected record (no double counting)",
            hr.get("audit_entries", 0) >= 2 and hr.get("affected_records", 0) < hr.get("audit_entries", 0), str(hr)[:300])
    m_open, m_res = match08(conn, s, "open"), match08(conn, s, "resolved")
    c.check("REOPEN a link disagreeing again is open and its earlier resolved episode is retained",
            len(m_open) == 1 and len(m_res) == 1 and m_res[0]["episode_count"] == 1, f"{len(m_open)} {len(m_res)}")


def snapshot_audits(conn, s: str) -> str:
    parts = []
    for st in SETS:
        for t in ("population_members", "populations", "coverage", "entries", "entry_lineage", "rule_impact", "dataset_impact"):
            if not table_exists(conn, s, f"slv_audit__{st}__{t}"):
                continue
            cols = [r["column_name"] for r in rows(conn, """select column_name from information_schema.columns
                    where table_schema = %s and table_name = %s order by ordinal_position""", s, f"slv_audit__{st}__{t}")
                    if r["column_name"] not in ("build_run_id", "build_started_at", "validation_run_id", "validated_at",
                                                "validation_runs", "first_validated_at", "last_validated_at")]
            sel = ", ".join(f'"{x}"' for x in cols)
            parts.append(one(conn, f"select md5(coalesce(string_agg(t::text, '|' order by t::text), '')) from (select {sel} from {s}.slv_audit__{st}__{t}) as t"))
    return ",".join(parts)


def main() -> int:
    os.environ[KEY_ENV] = KEY
    c = Checks()
    conn = connect()
    conn.autocommit = True
    with tempfile.TemporaryDirectory(prefix="audit-cases-") as tmp:
        work = Path(tmp)
        tenant = make_tenant(f"{PREFIX}_au")
        s = f"{tenant.id}_silver"
        for session, checks in ((1, checks_round1), (2, checks_round2), (3, checks_round3), (4, checks_round4),
                                (5, checks_round5)):
            run_round(tenant, work, session)
            code, out = dbt_full(tenant, work, ["build"])
            c.check(f"AU R{session}: dbt build (models, audit tables and invariant tests) succeeds", code == 0, out[-3000:])
            if code == 0:
                checks(c, conn, s)
        before = snapshot_audits(conn, s)
        run_before = one(conn, f"select max(build_run_id) from {s}.slv_audit__api_ref__populations")
        code, out = dbt_full(tenant, work, ["build"])
        after = snapshot_audits(conn, s)
        run_after = one(conn, f"select max(build_run_id) from {s}.slv_audit__api_ref__populations")
        c.check("IDEMPOTENT a rebuild of unchanged Bronze reproduces every audit row; only build provenance changes",
                code == 0 and before == after and run_before != run_after, out[-1500:])
        equivalence_all(c, conn)
        demo_equivalence(c, conn, tenant, work)
        discrepancy_history_cases(c, conn, tenant, work)
        coverage_cases.run(c, conn, lambda call: inline_sql(c, f"COV {call} compiles inline", tenant, work, call))
    conn.close()
    print(f"\naudit cases: {c.passed} passed, {len(c.failed)} failed")
    for name in c.failed:
        print(f"  failed: {name}")
    return 0 if not c.failed else 1


if __name__ == "__main__":
    sys.exit(main())
