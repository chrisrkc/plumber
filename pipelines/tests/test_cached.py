"""Replaying the cache into versioned Bronze tables (DuckDB stands in for Postgres).

What: acquires toy responses through a scripted transport, then replays with ingest_source:
    A -> B -> A gives three versions (new, changed, changed back) and keeps chronology;
    an unchanged fetch and a repeated replay add no version, payload or record row; a record
    missing from a later complete snapshot gets an `absent` version and `reappeared` when it
    returns; duplicate identities in one snapshot are kept and flagged; the same record key
    in two scopes is two members, not merged; a partial response is replayed as evidence and
    a record first seen in one can later become absent; version ids are stable across
    replays; a corrupted blob or torn ledger line is reported, not loaded; a stopped
    acquisition still replays, then reports a failure; replay makes no network call (a build
    that tries is stopped) and needs no secret.
Why: docs/adr/0017-bronze-record-versions.md, docs/adr/0016-source-acquisition-cache-and-replay.md.
Component: unit tests in the pipelines-test container (dev dependency dlt[duckdb]).
Used by: `just test`.
Uses: plumber.ingest, plumber.sources.cached; conftest helpers.
"""

from datetime import UTC, datetime, timedelta

import dlt
import httpx
import pytest
from conftest import TOY, FakeTime, Script, tenant_with

from plumber.ingest import ingest_source
from plumber.sources import SourceRegistry, SourceSpec
from plumber.sources.acquire import acquire_source
from plumber.sources.cache import SourceCache
from plumber.sources.cached import TABLES, derive_versions
from plumber.sources.network import OfflineError

REGISTRY = SourceRegistry([TOY])


def tenant(keys=("a",)):
    return tenant_with(REGISTRY, {"toy": {"keys": list(keys)}})


def acquire_sequence(cache_dir, bodies, keys=("a",)):
    """One acquisition per body, a day apart."""
    t = tenant(keys)
    cache = SourceCache(cache_dir, t.id, "toy")
    for day, body in enumerate(bodies):
        script = Script()
        for key in keys:
            if isinstance(body, dict):  # {"partial": items}: a valid but incomplete response
                script.items(key, (200, {"items": body["partial"], "partial": True}, {}))
            else:
                script.items(key, body)
        clock = FakeTime(datetime(2026, 11, 1, tzinfo=UTC) + timedelta(days=day))
        acquire_source(TOY, t.sources["toy"], t.id, cache, transport=script.transport,
                       **clock.kwargs())
    return t


def replay(t, destination, tmp_path):
    return ingest_source(t, TOY, t.sources["toy"], destination, str(tmp_path / "dlt"))


def query(destination, tmp_path, sql):
    pipeline = dlt.pipeline("test_tenant_toy", destination=destination,
                            dataset_name="test_tenant_bronze", pipelines_dir=str(tmp_path / "dlt"))
    with pipeline.sql_client() as client:
        return client.execute_sql(sql)


A, B = {"id": 1, "v": "A"}, {"id": 1, "v": "B"}
OTHER = {"id": 2, "v": "x"}


def test_a_b_a_keeps_every_version_in_order(cache_dir, duckdb_destination, tmp_path):
    t = acquire_sequence(cache_dir, [[A, OTHER], [B, OTHER], [A, OTHER]])
    result = replay(t, duckdb_destination, tmp_path)
    rows = query(duckdb_destination, tmp_path,
                 "select version_seq, change, payload_hash, is_current from "
                 "test_tenant_bronze.toy_versions where record_key = '1' order by version_seq")
    assert [r[1] for r in rows] == ["new", "changed", "changed"]
    assert rows[0][2] == rows[2][2] != rows[1][2]  # back to A, as a new version
    assert [r[3] for r in rows] == [False, False, True]
    assert result.totals["toy_payloads"] == 3  # A, B, OTHER: A stored once
    assert result.totals["toy_records"] == 6  # every snapshot's membership
    assert result.receipt["missing_scopes"] == 0 and not result.errors


def test_unchanged_fetch_and_repeated_replay_add_nothing(cache_dir, duckdb_destination, tmp_path):
    t = acquire_sequence(cache_dir, [[A, OTHER], [A, OTHER]])
    first = replay(t, duckdb_destination, tmp_path)
    assert first.totals["toy_versions"] == 2  # unchanged second fetch: no new version
    assert first.totals["toy_snapshots"] == 2
    ids = query(duckdb_destination, tmp_path,
                "select version_id from test_tenant_bronze.toy_versions order by 1")
    second = replay(t, duckdb_destination, tmp_path)
    assert second.totals == first.totals
    assert second.loaded["toy_payloads"] == 0  # already loaded payloads aren't re-sent
    assert query(duckdb_destination, tmp_path,
                 "select version_id from test_tenant_bronze.toy_versions order by 1") == ids


def test_absent_then_reappeared(cache_dir, duckdb_destination, tmp_path):
    t = acquire_sequence(cache_dir, [[A, OTHER], [OTHER], [A, OTHER]])
    replay(t, duckdb_destination, tmp_path)
    rows = query(duckdb_destination, tmp_path,
                 "select change, payload_hash is null from test_tenant_bronze.toy_versions "
                 "where record_key = '1' order by version_seq")
    assert rows == [("new", False), ("absent", True), ("reappeared", False)]


def test_duplicate_identity_is_flagged_not_merged(cache_dir, duckdb_destination, tmp_path):
    t = acquire_sequence(cache_dir, [[A, {"id": 1, "v": "dup"}]])
    result = replay(t, duckdb_destination, tmp_path)
    rows = query(duckdb_destination, tmp_path,
                 "select record_key, key_collision from test_tenant_bronze.toy_records "
                 "order by ordinal")
    assert rows == [("1", True), ("1#2", True)]
    assert result.receipt["key_collisions"] == 2


def test_failed_fetches_are_kept_as_receipts(cache_dir, duckdb_destination, tmp_path):
    t = tenant(["a", "b"])
    script = Script().items("a", [A]).items("b", (404, {}, {}))
    acquire_source(TOY, t.sources["toy"], t.id, SourceCache(cache_dir, t.id, "toy"),
                   transport=script.transport, **FakeTime().kwargs())
    result = replay(t, duckdb_destination, tmp_path)
    outcomes = query(duckdb_destination, tmp_path,
                     "select logical_key, outcome, http_status from "
                     "test_tenant_bronze.toy_fetches order by fetch_id")
    assert outcomes == [("a", "ok", 200), ("b", "http_error", 404)]
    assert result.receipt["missing_scope_list"] == ["item|b"]


def test_corrupted_blob_and_torn_ledger_are_reported(cache_dir, duckdb_destination, tmp_path):
    t = acquire_sequence(cache_dir, [[A]])
    cache = SourceCache(cache_dir, t.id, "toy")
    entry = cache.read_ledger()[0][0]
    cache.blob_path(entry["sha256"]).write_bytes(b'{"items": [{"id": 1, "v": "tampered"}]}')
    ledger = next((cache.dir / "ledger").glob("*.jsonl"))
    with open(ledger, "a", encoding="utf-8") as fh:
        fh.write('{"truncated": ')
    result = replay(t, duckdb_destination, tmp_path)
    assert any("SHA-256" in e for e in result.errors)
    assert any("ledger" in e for e in result.errors)
    assert result.totals["toy_records"] == 0 and result.totals["toy_snapshots"] == 1
    valid = query(duckdb_destination, tmp_path,
                  "select valid from test_tenant_bronze.toy_snapshots")
    assert valid == [(False,)]


def test_replay_is_offline_and_needs_no_secret(cache_dir, duckdb_destination, tmp_path,
                                               monkeypatch):
    t = acquire_sequence(cache_dir, [[A]])
    monkeypatch.delenv("API_FOOTBALL_KEY", raising=False)
    assert not replay(t, duckdb_destination, tmp_path).errors

    def sneaky_build(config, context):
        httpx.get("http://provider.invalid/")  # a replay must never do this

    sneaky = SourceSpec(name="toy", description="t", config_model=TOY.config_model,
                        tables=TABLES, build=sneaky_build, acquisition=TOY.acquisition)
    with pytest.raises(OfflineError):
        ingest_source(t, sneaky, t.sources["toy"], duckdb_destination, str(tmp_path / "d2"))


def test_partial_scope_does_not_imply_absence():
    from plumber.sources.cached import _Snap

    when = datetime(2026, 1, 1, tzinfo=UTC)
    full = _Snap("s1", when, {}, {"item|x"}, {"item|x": {"1": "h1", "2": "h2"}})
    partial = _Snap("s2", when + timedelta(days=1), {}, set(), {"item|x": {"1": "h1"}})
    rows = derive_versions("toy", [full, partial])
    assert [r["change"] for r in rows] == ["new", "new"]


def test_record_first_seen_in_a_partial_view_can_become_absent():
    from plumber.sources.cached import _Snap

    when = datetime(2026, 1, 1, tzinfo=UTC)
    snaps = [
        _Snap("s1", when, {}, {"item|x"}, {"item|x": {"1": "h1"}}),
        _Snap("s2", when + timedelta(days=1), {}, set(), {"item|x": {"1": "h1", "2": "h2"}}),
        _Snap("s3", when + timedelta(days=2), {}, {"item|x"}, {"item|x": {"1": "h1"}}),
    ]
    rows = derive_versions("toy", snaps)
    assert [(r["record_key"], r["change"]) for r in rows] == [
        ("1", "new"), ("2", "new"), ("2", "absent")]
    assert derive_versions("toy", snaps) == rows  # deterministic: same ids on replay


def test_partial_snapshot_is_replayed_as_evidence(cache_dir, duckdb_destination, tmp_path):
    t = acquire_sequence(cache_dir, [[A, OTHER], {"partial": [{"id": 3, "v": "p"}]},
                                     [A]])
    result = replay(t, duckdb_destination, tmp_path)
    snaps = query(duckdb_destination, tmp_path,
                  "select valid, covers from test_tenant_bronze.toy_snapshots "
                  "order by fetched_at")
    assert [s[0] for s in snaps] == [True, True, True]
    rows = query(duckdb_destination, tmp_path,
                 "select record_key, change from test_tenant_bronze.toy_versions "
                 "order by observed_at, record_key, version_seq")
    # 3 appears only in the partial view, then is absent from the next complete one; so is 2.
    assert rows == [("1", "new"), ("2", "new"), ("3", "new"), ("2", "absent"), ("3", "absent")]
    assert not result.errors


def test_same_record_key_in_two_scopes_is_two_members(cache_dir, duckdb_destination, tmp_path):
    t = acquire_sequence(cache_dir, [[{"id": 1, "scope": "x", "v": 1},
                                      {"id": 1, "scope": "y", "v": 2}]])
    result = replay(t, duckdb_destination, tmp_path)
    rows = query(duckdb_destination, tmp_path,
                 "select scope_key, record_key, key_collision from "
                 "test_tenant_bronze.toy_records order by scope_key")
    assert rows == [("x", "1", False), ("y", "1", False)]
    assert result.totals["toy_versions"] == 2 and result.receipt["key_collisions"] == 0
    assert replay(t, duckdb_destination, tmp_path).totals == result.totals


def test_stopped_acquisition_replays_then_fails(cache_dir, duckdb_destination, tmp_path):
    from plumber.ingest import refresh_source
    from plumber.sources.acquire import AcquisitionFailed

    t = tenant_with(REGISTRY, {"toy": {"keys": ["a", "b"], "cap": 1}})
    script = Script().items("a", [A]).items("b", [OTHER])
    result = refresh_source(t, TOY, t.sources["toy"], duckdb_destination,
                            str(tmp_path / "dlt"), transport=script.transport)
    assert result.acquisition["status"] == "stopped"
    assert isinstance(result.error, AcquisitionFailed) and "cap 1" in str(result.error)
    assert result.ingest.totals["toy_records"] == 1  # what was cached is loaded first
