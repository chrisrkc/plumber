"""Synthetic SQL regressions against the production Gold macro on isolated Postgres.

No provider, cache or tenant config is read. The caller supplies only an isolated
connection. Fixture tables are transaction-local temporary tables.
"""

from pathlib import Path

from jinja2 import Environment, StrictUndefined
from psycopg2.extras import RealDictCursor


def run(conn, macro_path: Path, *, publish: bool = False, publish_silver: bool = False) -> int:
    checks = 0

    def check(name, condition):
        nonlocal checks
        if not condition:
            raise AssertionError(name)
        checks += 1
        print(f"PASS {name}")

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            create temporary table case_fixtures (
                fixture_id bigint, competition_id bigint default 7001, season_year int default 2026,
                home_team_id bigint default 101, away_team_id bigint default 102,
                home_team_name text default 'Synthetic home', away_team_name text default 'Synthetic away',
                kickoff_utc timestamptz default '2026-01-01T12:00:00Z', row_key text,
                input_observation_fingerprint text default 'fixture-input',
                regular_comparison_state text default 'included_regular',
                status_class text default 'completed_regulation', home_away_use text default 'usable',
                oldest_contributor_last_checked_at timestamptz default '2026-01-02T00:00:00Z'
            );
            create temporary table case_scores (
                fixture_id bigint, row_key text, score_period text default 'regulation',
                input_observation_fingerprint text default 'score-input',
                played_value_use text default 'usable', outcome_use_state text default 'usable',
                counts_as_goals boolean default true, unit text default 'goals',
                score_home numeric default 2, score_away numeric default 1, outcome text default 'home_win',
                oldest_contributor_last_checked_at timestamptz default '2026-01-03T00:00:00Z'
            );
            insert into case_fixtures (fixture_id, row_key)
                select n, 'fixture:' || n from generate_series(1, 15) as n;
            insert into case_scores (fixture_id, row_key)
                select n, 'score:' || n from generate_series(1, 14) as n;
            update case_scores set score_home=0, score_away=0, outcome='draw' where fixture_id=2;
            update case_scores set score_home=0, score_away=3, outcome='away_win' where fixture_id=3;
            update case_fixtures set regular_comparison_state='held_round_unknown' where fixture_id=4;
            update case_fixtures set status_class='scheduled' where fixture_id=5;
            update case_fixtures set status_class='awarded' where fixture_id=6;
            update case_fixtures set home_away_use='held' where fixture_id=7;
            update case_scores set played_value_use='held_cross_provider' where fixture_id=8;
            update case_scores set outcome_use_state='held_source' where fixture_id=9;
            update case_scores set unit='shootout_penalties', counts_as_goals=false where fixture_id=10;
            update case_scores set score_home=null where fixture_id=11;
            update case_scores set score_home=-1 where fixture_id=12;
            update case_scores set outcome=null where fixture_id=13;
            update case_scores set oldest_contributor_last_checked_at=null where fixture_id=14;
            insert into case_scores (fixture_id, row_key, score_period, score_home, score_away)
                values (1, 'halftime:1', 'halftime', 99, 99);
        """)
        module = Environment(undefined=StrictUndefined).from_string(macro_path.read_text()).module
        sql = module.plumber_fixture_outcome("case_fixtures", "case_scores")
        cur.execute("create temporary view case_gold as " + sql)
        cur.execute("select * from case_gold order by fixture_key")
        rows = {r["fixture_key"]: r for r in cur.fetchall()}
        get = lambda n: rows[f"api_football:fixture:{n}"]
        check("one evaluated row per fixture; halftime cannot fan out", len(rows) == 15)
        check("eligible home outcome and regulation goals", get(1)["outcome"] == "home_win" and get(1)["total_goals"] == 3)
        check("observed zero is a draw with zero goals", get(2)["outcome"] == "draw" and get(2)["total_goals"] == 0)
        check("away orientation preserved", get(3)["outcome"] == "away_win" and get(3)["away_goals"] == 3)
        reasons = {4: "scope_not_eligible", 5: "not_completed_regulation", 6: "not_completed_regulation",
                   7: "orientation_not_usable", 8: "played_score_not_usable", 9: "outcome_not_usable",
                   10: "not_goal_measurement", 11: "invalid_goal_value", 12: "invalid_goal_value",
                   13: "unknown_outcome", 15: "missing_regulation_score"}
        for n, reason in reasons.items():
            row = get(n)
            check(f"fixture {n} excluded with explicit {reason}", row["eligibility_state"] == reason and not row["is_eligible"])
            check(f"fixture {n} does not promote held/unknown values", all(row[k] is None for k in ("home_goals", "away_goals", "total_goals", "outcome")))
        check("unknown contributor age is not replaced with the other parent's age", get(14)["evidence_oldest_checked_at"] is None)
        check("current evidence is not labelled immutable or predictive", all(r["projection_kind"] == "current_rebuild" and r["analysis_kind"] == "retrospective" for r in rows.values()))
        old_evidence = get(1)["evidence_id"]
        cur.execute("update case_scores set input_observation_fingerprint='correction' where fixture_id=1 and score_period='regulation'")
        cur.execute("select evidence_id from case_gold where fixture_key='api_football:fixture:1'")
        check("correction changes current evidence identity", cur.fetchone()["evidence_id"] != old_evidence)
        cur.execute("select count(*) as evaluated, count(*) filter(where is_eligible) as eligible, sum(total_goals) as goals from case_gold")
        totals = cur.fetchone()
        check("independent denominator and eligible goal totals", tuple(totals.values()) == (15, 4, 9))
        cur.execute("select sum(total_goals) as goals from case_gold where not is_eligible")
        check("no eligible values yields unknown sum, not zero", cur.fetchone()["goals"] is None)
        if publish:
            cur.execute("""
                create schema case_tenant_gold;
                create table case_tenant_gold.fct_fixture_outcome as select * from case_gold;
                create role cube_reader login;
                grant usage on schema case_tenant_gold to cube_reader;
                grant select on case_tenant_gold.fct_fixture_outcome to cube_reader;
                create schema case_tenant_silver;
                create table case_tenant_silver.private_fixture (id int);
            """)
        if publish_silver:
            cur.execute("""
                create table case_tenant_silver.slv_football__fixtures as select * from case_fixtures;
                create table case_tenant_silver.slv_football__played_scores as select * from case_scores;
            """)
        cur.execute("insert into case_scores select * from case_scores where fixture_id=1 and score_period='regulation'")
        cur.execute("select outcome_key from case_gold group by outcome_key having count(*) > 1")
        check("duplicate upstream rows remain detectable by key tests", len(cur.fetchall()) == 1)
    if publish or publish_silver:
        conn.commit()
    else:
        conn.rollback()
    return checks


if __name__ == "__main__":
    import os
    import psycopg2

    with psycopg2.connect(host="127.0.0.1", user="postgres", dbname="postgres") as connection:
        count = run(connection, Path(os.environ["GOLD_MACRO_PATH"]),
                    publish=os.environ.get("PUBLISH_SYNTHETIC_GOLD") == "1",
                    publish_silver=os.environ.get("PUBLISH_SYNTHETIC_SILVER") == "1")
        print(f"{count} Gold SQL checks passed")
