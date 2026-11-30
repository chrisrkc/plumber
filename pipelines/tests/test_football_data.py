"""The Football-Data source on synthetic CSVs (no real file, no network).

What: season codes; parse keeps original headers and string values, skips blank padding
    rows, decodes cp1252, flags duplicate headers, ragged rows and wrong divisions, rejects
    HTML; identity is HomeTeam|AwayTeam so a rescheduled date is a changed version of the same
    match; acquisition fetches each configured file once per session (completed seasons only
    once ever), records 404s as gaps and keeps to the provider guard (Tue/Fri ticks with
    launch jitter still both acquire; a larger offset defers); a header-only file is kept but
    not complete; config can't loosen the provider limits.
Why: docs/contracts/football-data.md, ADRs 0016 and 0017.
Component: unit tests in the pipelines-test container.
Used by: `just test`.
Uses: plumber.sources.football_data; conftest helpers.
"""

from datetime import UTC, datetime

import pytest
from conftest import FakeTime, Script, tenant_with
from pydantic import ValidationError

from plumber.ingest import ingest_source
from plumber.sources import SourceRegistry
from plumber.sources.acquire import acquire_source
from plumber.sources.cache import SourceCache
from plumber.sources.cached import ResponseMeta, derive_versions
from plumber.sources.football_data import (
    SOURCE,
    FootballDataConfig,
    logical_key,
    parse,
    season_code,
)

HEADER = "Div,Date,Time,HomeTeam,AwayTeam,FTHG,FTAG,PSH"
META = ResponseMeta("season_csv", {}, {"division": "XA", "season": "2024"}, "csv/2425/XA")
CONFIG = {"divisions": ["XA", "XB"], "seasons": [2024, 2026], "current_season": 2026,
          "base_url": "https://fd.invalid/mmz4281"}


def csv(*rows, header=HEADER):
    return ("\r\n".join([header, *rows]) + "\r\n").encode()


def test_season_code_and_logical_key():
    assert season_code(2021) == "2122" and season_code(2099) == "9900"
    assert logical_key("E0", 2026) == "csv/2627/E0"


def test_parse_keeps_original_strings_and_skips_padding():
    body = b"\xef\xbb\xbf" + csv("XA,01/09/2024,15:00,North,South,1,0,1.90", ",,,,,,,")
    parsed = parse(META, body)
    assert parsed.valid and parsed.envelope["blank_rows"] == 1
    [rec] = parsed.records
    assert rec.record_key == "North|South" and rec.scope_key == "XA/2024"
    assert rec.payload == {"Div": "XA", "Date": "01/09/2024", "Time": "15:00",
                           "HomeTeam": "North", "AwayTeam": "South", "FTHG": "1", "FTAG": "0",
                           "PSH": "1.90"}
    assert parsed.envelope["header"][0] == "Div"  # BOM removed by decoding, not by cleaning
    assert parsed.covers == [("match", "XA/2024")]


def test_parse_reports_drift_without_dropping_data():
    body = csv("XA,01/09/2024,15:00,North,South,1,0,1.90,extra",
               "XB,02/09/2024,15:00,West,East,0,0,2.0",
               header=HEADER + ",PSH")
    parsed = parse(META, body)
    assert parsed.valid
    issues = " ".join(parsed.issues)
    assert "duplicate header 'PSH'" in issues
    assert "1 rows with a different column count" in issues
    assert "1 rows whose Div is not XA" in issues
    assert parsed.records[0].payload["PSH__8"] == "extra"


def test_parse_handles_cp1252_and_rejects_html():
    body = csv("XA,01/09/2024,15:00,Nîmes,Saint-Étienne,1,0,1.90").decode().encode("cp1252")
    parsed = parse(META, body)
    assert parsed.envelope["encoding"] == "cp1252"
    assert parsed.records[0].record_key == "Nîmes|Saint-Étienne"
    assert not parse(META, b"<html>blocked</html>").valid
    assert not parse(META, b"").valid


def test_rescheduled_match_is_a_new_version_of_the_same_record():
    from plumber.sources.cached import _Snap, cover_id, payload_hash

    first = parse(META, csv("XA,01/09/2024,15:00,North,South,,,1.90")).records[0]
    moved = parse(META, csv("XA,20/09/2024,19:45,North,South,,,1.90")).records[0]
    assert first.record_key == moved.record_key
    cid = cover_id("match", "XA/2024")
    snaps = [_Snap(f"s{i}", datetime(2024, 8, i + 1, tzinfo=UTC), {}, {cid},
                   {cid: {r.record_key: payload_hash(r.payload)}})
             for i, r in enumerate((first, moved))]
    assert [v["change"] for v in derive_versions("football_data", snaps)] == ["new", "changed"]


def script():
    s = Script()
    for code in ("2425", "2627"):
        for div in ("XA", "XB"):
            s.items(f"mmz4281/{code}/{div}.csv", (200, csv(f"{div},01/09/20{code[:2]},15:00,N,S,1,0,2"), {}))
    return s


def acquire(cache_dir, s, clock, config=CONFIG):
    t = tenant_with(SourceRegistry([SOURCE]), {"football_data": config})
    cache = SourceCache(cache_dir, t.id, "football_data")
    return acquire_source(SOURCE, t.sources["football_data"], t.id, cache,
                          transport=s.transport, **clock.kwargs()), t


def test_acquire_reuses_completed_seasons_and_respects_the_guard(cache_dir):
    s = script()
    first, _ = acquire(cache_dir, s, FakeTime(datetime(2026, 11, 30, 10, tzinfo=UTC)))
    assert first["status"] == "complete" and first["requests"] == 4
    soon, _ = acquire(cache_dir, s, FakeTime(datetime(2026, 12, 1, 18, tzinfo=UTC)))
    assert soon["status"] == "blocked" and soon["requests"] == 0
    later, _ = acquire(cache_dir, s, FakeTime(datetime(2026, 12, 4, 18, tzinfo=UTC)))
    # Only the current season (2026/27) is fetched again.
    assert later["requests"] == 2 and later["scopes"]["reused"] == 2
    assert [r.url.path for r in s.requests][-2:] == ["/mmz4281/2627/XA.csv",
                                                      "/mmz4281/2627/XB.csv"]


def test_missing_file_is_a_gap_and_replay_reports_it(cache_dir, duckdb_destination, tmp_path):
    s = script()
    del s.responses["mmz4281/2627/XB.csv"]  # the scripted transport answers 404
    receipt, t = acquire(cache_dir, s, FakeTime())
    assert receipt["status"] == "complete_with_gaps"
    assert receipt["missing"] == [{"key": "csv/2627/XB", "reason": "HTTP 404"}]
    result = ingest_source(t, SOURCE, t.sources["football_data"], duckdb_destination,
                           str(tmp_path / "dlt"))
    assert result.receipt["missing_scope_list"] == ["match|XB/2026"]
    assert result.totals["football_data_records"] == 3


def test_header_only_file_is_kept_but_not_complete(cache_dir):
    parsed = parse(META, csv())
    assert parsed.valid and not parsed.complete and parsed.covers == []
    assert "no rows; not treated as complete" in parsed.issues
    s = script()
    s.items("mmz4281/2425/XA.csv", (200, csv(), {}))  # a completed season, empty
    first, _ = acquire(cache_dir, s, FakeTime(datetime(2026, 11, 30, 10, tzinfo=UTC)))
    assert first["status"] == "complete_with_gaps"
    assert [m["key"] for m in first["missing"]] == ["csv/2425/XA"]
    later, _ = acquire(cache_dir, s, FakeTime(datetime(2026, 12, 4, 18, tzinfo=UTC)))
    assert "/mmz4281/2425/XA.csv" in [r.url.path for r in s.requests][-3:]  # tried again


def test_tuesday_friday_ticks_survive_launch_jitter(cache_dir):
    s = script()
    # Tue 18:00 tick, run started 30 s late; Fri 18:00 tick, run starts 2 s late: Friday
    # waits 28 s for the full 72 h instead of being deferred to the next week.
    tue, _ = acquire(cache_dir, s, FakeTime(datetime(2026, 12, 8, 18, 0, 30, tzinfo=UTC)))
    fri_clock = FakeTime(datetime(2026, 12, 11, 18, 0, 2, tzinfo=UTC))
    fri, _ = acquire(cache_dir, s, fri_clock)
    assert tue["status"] == "complete" and fri["status"] == "complete"
    assert fri["guard_wait_seconds"] == 28.0 and fri["session_started_at"].startswith(
        "2026-12-11T18:00:30")
    # More than the 10-minute wait before the session is due: deferred, not waited for.
    acquire(cache_dir, s, FakeTime(datetime(2026, 12, 15, 18, 0, 30, tzinfo=UTC)))
    early = FakeTime(datetime(2026, 12, 18, 17, 45, tzinfo=UTC))
    deferred, _ = acquire(cache_dir, s, early)
    assert deferred["status"] == "blocked" and deferred["requests"] == 0
    assert early.sleeps == []


@pytest.mark.parametrize("override", [{"max_sessions_per_week": 3}, {"min_hours_between_sessions": 24},
                                      {"min_request_interval_seconds": 0.2},
                                      {"divisions": ["XA", "XA"]}, {"divisions": ["e0"]}])
def test_config_cannot_loosen_provider_limits(override):
    with pytest.raises(ValidationError):
        FootballDataConfig.model_validate({**CONFIG, **override})
