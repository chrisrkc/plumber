"""Adversarial synthetic cases for the audit coverage SQL (catalogue model 45).

Every row here is invented. Assessments and populations go into temporary tables; the actual
production macro plumber_audit_coverage is compiled by dbt (`compile --inline`) and only its two
parent relations are replaced by those tables. The declared rules are the real catalogue of
one audit set (as rows, from the same compile).

What: the expected rows come from coverage_from_assessments, a row-by-row Python reading of
    docs/contracts/audit.md that shares no logic with the SQL. Cases: every combination of the three
    flags, alone and paired on one record; records told apart by source and by id; repeated
    rows and several fields per record; fields whose record spans several drill-down segments;
    missing segments and fields; whole, history and empty scopes; Unicode and empty field text;
    rules told apart by version, category and scope family.
Why: the real case tenants hold few unknown flags and no record spanning segments, so the SQL's
    unknown-state and segment-spanning paths need constructed rows.
Component: smoke stack only.
Used by: plumber_fixtures.audit_cases.
Uses: nothing outside the standard library (the caller supplies the connection and dbt).
"""

from __future__ import annotations

import itertools
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Callable
from typing import Any

AUDIT_SET = "api_fd_ref"  # a set with both current and history rules
HISTORY = {"history": "reconstructed"}
COLUMNS = ("scope_family", "dataset", "grain", "record_source", "record_id", "drill_segment", "field", "rule_id",
           "rule_version", "category", "is_eligible", "is_evaluated", "is_not_evaluable")
FLAGS = (True, False, None)


def canonical(segment: Any) -> str:
    return json.dumps(segment, sort_keys=True)


def coverage_from_assessments(assessments: list[dict]) -> dict:
    """Coverage counts recomputed row by row from the assessments (no SQL aggregation):
    (dataset, scope kind, segment, rule, version, category) -> [eligible, evaluated, not evaluable]."""
    # scope x rule -> record -> (seen eligible, eligibility unknown, and of eligible rows: evaluated,
    # evaluation unknown, not evaluable)
    flags = defaultdict(lambda: defaultdict(lambda: [False] * 5))
    for a in assessments:
        history = a["scope_family"] == "history"
        targets = [("history", HISTORY) if history else ("whole", {})]
        if a["scope_family"] == "current":
            if a["drill_segment"] is not None:
                targets.append(("drilldown", a["drill_segment"]))
            if a["field"] is not None:
                targets.append(("field", {"field": a["field"]}))
        e, v, n = a["is_eligible"], a["is_evaluated"], a["is_not_evaluable"]
        seen = (e is True, e is None, e is True and v is True, e is True and v is None, e is True and n is True)
        for kind, segment in targets:
            key = (a["dataset"], kind, canonical(segment), a["rule_id"], a["rule_version"], a["category"])
            state = flags[key][(a["record_source"], a["record_id"])]
            for i, value in enumerate(seen):
                state[i] = state[i] or value
    out = {}
    for key, records in flags.items():
        states = list(records.values())
        unknown = any(eu and not e for e, eu, v, vu, n in states)
        out[key] = [None if unknown else sum(e for e, eu, v, vu, n in states),
                    None if unknown or any(e and not v and vu for e, eu, v, vu, n in states)
                    else sum(v for e, eu, v, vu, n in states),
                    None if unknown else sum(e and not v and n for e, eu, v, vu, n in states)]
    return out


class Catalogue:
    """The datasets and rules the cases use, chosen from the real declared catalogue."""

    def __init__(self, declared: list[dict]) -> None:
        self.rules = [(r["dataset"], r["scope_family"], r["rule_id"], r["rule_version"], r["category"]) for r in declared]
        datasets = sorted({r[0] for r in self.rules})
        self.with_history = [d for d in datasets if any(r[0] == d and r[1] == "history" for r in self.rules)]
        # main has history, plain has none, empty has history and never gets an assessment
        self.main, self.empty = self.with_history[:2]
        self.plain = next(d for d in datasets if d not in self.with_history)

    def of(self, dataset: str, family: str = "current") -> list[tuple]:
        return sorted({r[2:] for r in self.rules if r[0] == dataset and r[1] == family})


def scenarios(cat: Catalogue) -> dict[str, list[dict]]:
    first, second = cat.of(cat.main)[:2]
    past = cat.of(cat.main, "history")[0]
    plain = cat.of(cat.plain)[0]
    outside = ("SYN-OUTSIDE", "9", "missingness")  # assessed but not declared

    def row(field=None, *, dataset=cat.main, source="s1", record="r1", drill="1", rule=first, family="current",
            e=True, v=True, n=False) -> dict:
        return dict(zip(COLUMNS, (family, dataset, "synthetic_grain", source, record,
                                  None if drill is None else {"c": drill}, field, *rule, e, v, n), strict=True))

    states = list(itertools.product(FLAGS, repeat=3))
    out: dict[str, list[dict]] = {"no assessment at all": []}
    out["every flag combination alone"] = [row(f"t{i}", dataset=cat.plain, rule=plain, record=f"r{i}", drill=str(i), e=e, v=v, n=n)
                                           for i, (e, v, n) in enumerate(states)]
    for i, (e, v, n) in enumerate(states):
        # the pair is read in its own field and drill scope; the second row is repeated
        out[f"flag combination {i} paired with every other on one record"] = [r for j, (e2, v2, n2) in enumerate(states) for r in (
            row(f"t{j}", record=f"r{j}", drill=str(j), e=e, v=v, n=n),
            *[row(f"t{j}", record=f"r{j}", drill=str(j), e=e2, v=v2, n=n2)] * 2)]
    out["a known true dominates an unknown"] = [row("f1", e=None), row("f2", v=None), row("f2")]
    out["unknown only"] = [row("f1", e=None), row("f1", record="r2"), row("f2", record="r3", e=False)]
    out["several fields, repeated rows, one id in two sources"] = [row(f) for f in ("f1", "f2", "f1", None)] + [
        row("f1", source="s2"), row("f1", record="r2", e=False), row("f1", record="r1 "), row("f1", source="S1")]
    out["missing segments and fields"] = [row(drill=None), row("f1", drill=None, record="r2"), row(record="r3"),
                                          row("f1", drill=None), row("f1")]
    out["one field of a record in several segments"] = [
        row("f1", drill="1", v=None), row("f1", drill="2"), row("f1", drill=None, e=False),
        row("f2", drill="2", v=False, n=True), row("f1", record="r2", e=False)]
    out["segments disagree about eligibility"] = [row("f1", drill="1", e=None), row("f1", drill="2"), row("f1", record="r2", drill="1")]
    out["a record without fields in several segments"] = [row(drill="1"), row(drill="2", v=None)]
    out["history apart from current"] = [
        row("f1", family="history", rule=past), row("f1", family="history", rule=past, record="r2", v=None),
        row("f1", family="history", rule=past, record="r3", drill="2"), row("f1"), row("f1", rule=second, e=None)]
    # one rule id and version in the current and the history family, on the same record
    out["the same rule in both families"] = [row("f1", rule=past), row("f1", rule=past, family="history", e=False)]
    out["rules, versions and categories apart"] = [
        row("f1"), row("f1", rule=second, e=False), row("f1", rule=(first[0], "99", "source_change"), v=False, n=True),
        row("f1", rule=outside), row(rule=outside, record="r2")]
    out["Unicode and empty text"] = [row("é:x"), row("é:x", record="R1"), row("", record=" r1"),
                                     row("Z", record="ré", source="sß"), row("中", v=None)]
    for seed in range(12):
        rng = random.Random(seed)
        unknown_rate, spans = (0.0, 0.02, 0.2)[seed % 3], seed % 2 == 1

        def flag(rng=rng, rate=unknown_rate) -> bool | None:
            return None if rng.random() < rate else rng.random() < 0.6

        batch = []
        for _ in range(250):
            n, history = rng.randrange(20), rng.random() < 0.2
            batch.append(row(rng.choice([None, "f1", "f2", "é:x"]), source=rng.choice(["s1", "s2"]), record=f"r{n}",
                             drill=rng.choice([None, "1", "2"]) if spans else (None, "1", "2")[n % 3],
                             rule=past if history else rng.choice([first, second]), family="history" if history else "current",
                             e=flag(), v=flag(), n=flag()))
        out[f"random rows {seed} ({'records span segments' if spans else 'one segment per record'})"] = batch
    return out


def populations(cat: Catalogue, rows: list[dict]) -> list[tuple]:
    """Scopes (scope_id, dataset, kind, segment): every dataset's whole and history scope, the rows'
    segments and fields (but not f2, a field without a scope), and one unused segment and field."""
    scopes = [(d, "whole", {}) for d in (cat.main, cat.plain, cat.empty)] + [(d, "history", HISTORY) for d in (cat.main, cat.empty)]
    for d in (cat.main, cat.plain):
        mine = [r for r in rows if r["dataset"] == d]
        drills = {canonical(r["drill_segment"]) for r in mine if r["drill_segment"] is not None} | {canonical({"c": "unused"})}
        fields = {r["field"] for r in mine if r["field"] is not None} - {"f2"} | {"unused"}
        scopes += [(d, "drilldown", json.loads(x)) for x in sorted(drills)] + [(d, "field", {"field": f}) for f in sorted(fields)]
    return [(f"scope{i}", d, kind, seg) for i, (d, kind, seg) in enumerate(scopes)]


def expected_rows(cat: Catalogue, rows: list[dict], scopes: list[tuple]) -> Counter:
    """(scope, rule, version, category, eligible, evaluated, not evaluable): declared rules of whole
    and history scopes (a known 0 without assessments) plus every rule assessed in the scope."""
    counts, want = coverage_from_assessments(rows), Counter()
    for scope_id, dataset, kind, segment in scopes:
        declared = cat.of(dataset, "history" if kind == "history" else "current") if kind in ("whole", "history") else []
        prefix = (dataset, kind, canonical(segment))
        for rule in set(declared) | {k[3:] for k in counts if k[:3] == prefix}:
            want[(scope_id, *rule, *counts.get((*prefix, *rule), [0, 0, 0]))] += 1
    return want


def compiled(compile_inline: Callable[[str], str], call: str) -> str:
    """The compiled SQL of a macro call, its parents replaced by the temporary tables."""
    sql = compile_inline(call)
    for parent in ("assessments", "populations"):
        sql = re.sub(rf'"[^"]+"\."[^"]+"\."slv_audit__{AUDIT_SET}__{parent}"', f"pg_temp.syn_{parent}", sql)
    return sql


def run(c, conn, compile_inline: Callable[[str], str]) -> None:
    """All cases. compile_inline returns a macro call's compiled SQL ('' when it fails)."""
    sql = compiled(compile_inline, f"{{{{ plumber_audit_coverage('{AUDIT_SET}') }}}}")
    declared_sql = compile_inline(f"{{{{ plumber_audit_catalogue_values('{AUDIT_SET}') }}}}")
    ok = bool(declared_sql) and "pg_temp.syn_assessments" in sql and "pg_temp.syn_populations" in sql and "slv_audit__" not in sql
    c.check("COV the production coverage macro compiles over synthetic parents only", ok, sql[:500])
    if not ok:
        return
    with conn.cursor() as cur:
        cur.execute("drop table if exists pg_temp.syn_assessments, pg_temp.syn_populations")
        cur.execute("""create temp table syn_assessments (scope_family text, dataset text, grain text, record_source text,
            record_id text, drill_segment jsonb, field text, rule_id text, rule_version text, category text,
            is_eligible boolean, is_evaluated boolean, is_not_evaluable boolean)""")
        cur.execute("""create temp table syn_populations (scope_id text, dataset text, scope_kind text, segment jsonb,
            tenant text default 'synthetic', grain text default 'synthetic_grain', as_of text default 'synthetic',
            build_as_of text default 'synthetic', build_run_id text default 'synthetic', build_started_at timestamptz)""")
        cur.execute(declared_sql)
        names = [d[0] for d in cur.description]
        cat = Catalogue([dict(zip(names, r, strict=True)) for r in cur.fetchall()])
        for name, rows in scenarios(cat).items():
            scopes = populations(cat, rows)
            cur.execute("truncate syn_assessments, syn_populations")
            cur.executemany(f"insert into syn_assessments values ({', '.join(['%s'] * len(COLUMNS))})", [
                tuple(json.dumps(r[k]) if k == "drill_segment" and r[k] is not None else r[k] for k in COLUMNS) for r in rows])
            cur.executemany("insert into syn_populations (scope_id, dataset, scope_kind, segment) values (%s, %s, %s, %s)",
                            [(*s[:3], json.dumps(s[3])) for s in scopes])
            cur.execute("select scope_id, rule_id, rule_version, category, eligible_records, evaluated_records, "
                        f"not_evaluable_records from ({sql}) as coverage")
            got, want = Counter(cur.fetchall()), expected_rows(cat, rows, scopes)
            c.check(f"COV {name}: coverage equals the row-by-row contract reading", got == want,
                    f"sql only {list((got - want).items())[:2]} contract only {list((want - got).items())[:2]}")
        cur.execute("drop table pg_temp.syn_assessments, pg_temp.syn_populations")
