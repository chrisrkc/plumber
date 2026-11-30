"""Acquisition into the private cache: pacing, retries, quota, refresh guard, resume, lock.

What: drives plumber.sources.acquire with the toy cached source (conftest.TOY), a scripted
    httpx transport and a fake clock: requests are paced; 429/403 are retried a bounded
    number of times honouring Retry-After, then recorded as a gap; the quota reserve and
    header-reported remaining requests stop a session; the per-session cap counts every
    attempt across resumed runs; session ids stay distinct within one second; the
    provider-wide guard allows at most N sessions per ISO week and a minimum gap between
    actual starts (a backdated slot can't bypass it; a short wait absorbs scheduler jitter,
    a larger delay defers); an interrupted session is resumed under the same id and plan
    (not counted again, no new work) only under the config it started with (a changed config,
    or a legacy session without a config fingerprint, is refused before any request and the
    session left untouched); a redirect is recorded as a gap, never followed (one attempt, no
    request or key to the other origin); stopped/interrupted are failures, blocked and gaps
    aren't; a torn ledger line stays apart from the next append and is reported; a partial
    response is kept but not reused as complete; the provider lock (flock) admits one
    holder among many, is released when its holder is killed, is never deleted, and fails
    closed where locking doesn't work; credentials never reach the cache.
Why: docs/adr/0016-source-acquisition-cache-and-replay.md; docs/contracts/source-integration.md.
Component: unit tests in the pipelines-test container; no network.
Used by: `just test`.
Uses: plumber.sources.acquire, plumber.sources.cache; conftest helpers.
"""

import errno
import json
import signal
import subprocess
import sys
import threading
from datetime import UTC, datetime, timedelta

import pytest
from conftest import TOY, TOY_SECRET, FakeTime, Script, ToyConfig

import plumber.sources.cache as cache_module
from plumber.sources.acquire import acquire_source, failure, next_due, summary
from plumber.sources.cache import CacheBusyError, CacheError, CacheLock, SourceCache, iso
from plumber.sources.contract import AcquisitionPolicy


def run(cache_dir, script, clock, slot=None, tenant="test_tenant", **cfg):
    config = ToyConfig(**{"keys": ["a", "b"], **cfg})
    cache = SourceCache(cache_dir, tenant, "toy")
    return acquire_source(TOY, config, tenant, cache, slot=slot, transport=script.transport,
                          **clock.kwargs())


def ledger(cache_dir, tenant="test_tenant"):
    return SourceCache(cache_dir, tenant, "toy").read_ledger()[0]


def test_paced_fetch_stores_blobs_and_ledger(cache_dir):
    clock = FakeTime()
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    receipt = run(cache_dir, script, clock)
    assert receipt["status"] == "complete" and receipt["requests"] == 2
    assert clock.sleeps == [1.0]  # second request waits for the 1 s minimum interval
    entries = ledger(cache_dir)
    assert [e["outcome"] for e in entries] == ["ok", "ok"]
    assert entries[0]["covers"] == ["item|a"] and entries[0]["params"] == {"k": "a"}
    blob = SourceCache(cache_dir, "test_tenant", "toy").read_blob(entries[0]["sha256"])
    assert json.loads(blob) == {"items": [{"id": 1}]}
    assert receipt["receipt_path"].endswith("-acquire.json")


def test_retry_after_is_honoured_then_succeeds(cache_dir):
    clock = FakeTime()
    script = Script().items("a", (429, {"e": 1}, {"Retry-After": "7"}), [{"id": 1}])
    receipt = run(cache_dir, script, clock, keys=["a"])
    assert receipt["status"] == "complete"
    assert 7.0 in clock.sleeps
    assert [e["outcome"] for e in ledger(cache_dir)] == ["retry", "ok"]


def test_bounded_retries_then_a_recorded_gap(cache_dir):
    clock = FakeTime()
    script = Script().items("a", (403, {"e": 1}, {})).items("b", [{"id": 2}])
    receipt = run(cache_dir, script, clock)
    assert receipt["status"] == "complete_with_gaps"
    assert [m["key"] for m in receipt["missing"]] == ["a"]
    outcomes = [e["outcome"] for e in ledger(cache_dir) if e["logical_key"] == "a"]
    assert outcomes == ["retry", "retry", "http_error"]  # 3 attempts, no more
    assert len([r for r in script.requests if r.url.path == "/a"]) == 3


def test_retry_after_beyond_the_limit_is_not_waited_for(cache_dir):
    clock = FakeTime()
    script = Script().items("a", (429, {}, {"Retry-After": "3600"}))
    receipt = run(cache_dir, script, clock, keys=["a"], retry_wait_max=60)
    assert receipt["status"] == "complete_with_gaps" and receipt["requests"] == 1
    assert 3600 not in clock.sleeps


def test_network_errors_are_retried_and_recorded(cache_dir):
    import httpx

    script = Script().items("a", (0, httpx.ConnectError("down"), {}), [{"id": 1}])
    receipt = run(cache_dir, script, FakeTime(), keys=["a"])
    assert receipt["status"] == "complete"
    first = ledger(cache_dir)[0]
    assert first["outcome"] == "retry" and "ConnectError" in first["reason"]


def test_quota_header_stops_at_the_reserve(cache_dir):
    headers = {"x-ratelimit-requests-remaining": "10"}
    script = Script().items("a", (200, {"items": [{"id": 1}]}, headers)).items("b", [{"id": 2}])
    receipt = run(cache_dir, script, FakeTime(), reserve=10)
    # The header said 10 left (= reserve): stop before spending one more.
    assert receipt["status"] == "stopped" and "reserve" in receipt["reason"]
    assert receipt["requests"] == 1 and receipt["quota_remaining"] == 10


def test_per_session_cap(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    receipt = run(cache_dir, script, FakeTime(), cap=1)
    assert receipt["status"] == "stopped" and receipt["requests"] == 1


def test_parser_stop_ends_the_session(cache_dir):
    script = Script().items("a", (200, {"stop": "provider says quota used"}, {}))
    receipt = run(cache_dir, script, FakeTime())
    assert receipt["status"] == "stopped" and receipt["requests"] == 1
    assert [e["outcome"] for e in ledger(cache_dir)] == ["invalid"]


def test_credentials_never_reach_the_cache(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", (500, {}, {}))
    run(cache_dir, script, FakeTime())
    assert all(r.headers["x-toy-key"] == TOY_SECRET for r in script.requests)
    assert "Plumber/" in script.requests[0].headers["user-agent"]
    for path in cache_dir.rglob("*"):
        if path.is_file():
            assert TOY_SECRET.encode() not in path.read_bytes(), path


def test_completed_scopes_are_reused_not_refetched(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    run(cache_dir, script, FakeTime(), completed=["a"])
    later = FakeTime(datetime(2026, 12, 1, tzinfo=UTC))
    receipt = run(cache_dir, script, later, completed=["a"])
    assert receipt["scopes"]["reused"] == 1 and receipt["requests"] == 1
    assert [r.url.path for r in script.requests] == ["/a", "/b", "/b"]


# --- refresh guard ------------------------------------------------------------------------

GUARD = {"max_sessions_per_week": 2, "min_hours": 72}


def at(day, hour):
    return FakeTime(datetime(2026, 11, day, hour, tzinfo=UTC))


def test_guard_two_sessions_per_week_and_72_hours(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    # Monday backfill, then the Tuesday tick is too soon, Friday is allowed.
    assert run(cache_dir, script, at(30, 10), **GUARD)["status"] == "complete"  # Mon 30 Nov
    tue = run(cache_dir, script, FakeTime(datetime(2026, 12, 1, 18, tzinfo=UTC)), **GUARD)
    assert tue["status"] == "blocked" and tue["requests"] == 0
    assert tue["next_due"] == "2026-12-03T10:00:00.000Z"
    fri = run(cache_dir, script, FakeTime(datetime(2026, 12, 4, 18, tzinfo=UTC)), **GUARD)
    assert fri["status"] == "complete"
    # Week full: next due is 72 h after Friday, in the next ISO week.
    assert fri["next_due"] == "2026-12-07T18:00:00.000Z"
    sat = run(cache_dir, script, FakeTime(datetime(2026, 12, 5, 9, tzinfo=UTC)), **GUARD)
    assert sat["status"] == "blocked"
    assert len(SourceCache(cache_dir, "x", "toy").sessions()) == 2


def test_guard_is_provider_wide_across_tenants(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    run(cache_dir, script, at(30, 10), tenant="tenant_one", **GUARD)
    other = run(cache_dir, script, at(30, 12), tenant="tenant_two", **GUARD)
    assert other["status"] == "blocked"


def test_interrupted_session_resumes_without_counting_again(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", (0, RuntimeError("crash"), {}))
    with pytest.raises(RuntimeError):
        run(cache_dir, script, at(30, 10), **GUARD)
    cache = SourceCache(cache_dir, "test_tenant", "toy")
    [session] = cache.sessions()
    assert session["status"] == "interrupted" and session["plan"] == ["a", "b"]

    script.items("b", [{"id": 2}])
    resumed = run(cache_dir, script, at(30, 11), **GUARD)  # inside 72 h: only a resume may run
    assert resumed["status"] == "complete" and resumed["resumed"]
    assert resumed["session_id"] == session["session_id"] and resumed["requests"] == 1
    assert len(cache.sessions()) == 1  # the guard still counts one session


def test_resumed_session_refuses_new_work(cache_dir):
    # Same config, but the source now wants a key outside the session's recorded plan.
    script = Script().items("a", (0, RuntimeError("crash"), {}))
    with pytest.raises(RuntimeError):
        run(cache_dir, script, at(30, 10), keys=["a", "c"], **GUARD)
    cache = SourceCache(cache_dir, "test_tenant", "toy")
    [session] = cache.sessions()
    cache.save_session({**session, "plan": ["a"]})
    script.items("a", [{"id": 1}]).items("c", [{"id": 3}])
    receipt = run(cache_dir, script, at(30, 11), keys=["a", "c"], **GUARD)
    assert receipt["status"] == "stopped" and "plan" in receipt["reason"]
    assert [r.url.path for r in script.requests].count("/c") == 0


def test_resume_under_a_changed_config_sends_nothing(cache_dir):
    script = Script().items("a", (0, RuntimeError("crash"), {}))
    with pytest.raises(RuntimeError):
        run(cache_dir, script, at(30, 10), keys=["a"], **GUARD)
    cache = SourceCache(cache_dir, "test_tenant", "toy")
    [before] = cache.sessions()
    assert before["config_fingerprint"].startswith("sha256:")
    sent = len(script.requests)
    script.items("a", [{"id": 1}]).items("c", [{"id": 3}])
    for changed in ({"keys": ["a", "c"]}, {"keys": ["a"], "cap": 500}):
        receipt = run(cache_dir, script, at(30, 11), **changed, **GUARD)
        assert receipt["status"] == "stopped" and "config changed" in receipt["reason"]
        assert receipt["requests"] == 0 and not receipt["resumed"]
        assert failure(receipt) is not None
    assert len(script.requests) == sent
    assert cache.sessions() == [before]  # not closed, not widened, no new session counted
    resumed = run(cache_dir, script, at(30, 12), keys=["a"], **GUARD)
    assert resumed["status"] == "complete" and resumed["resumed"]
    assert resumed["session_id"] == before["session_id"]


def test_legacy_open_session_without_fingerprint_fails_closed(cache_dir):
    script = Script().items("a", (0, RuntimeError("crash"), {}))
    with pytest.raises(RuntimeError):
        run(cache_dir, script, at(30, 10), keys=["a"])
    cache = SourceCache(cache_dir, "test_tenant", "toy")
    [session] = cache.sessions()
    legacy = {k: v for k, v in session.items() if k != "config_fingerprint"}
    cache.save_session(legacy)
    sent = len(script.requests)
    script.items("a", [{"id": 1}])
    receipt = run(cache_dir, script, at(30, 11), keys=["a"])
    assert receipt["status"] == "stopped" and "no config fingerprint" in receipt["reason"]
    assert len(script.requests) == sent and cache.sessions() == [legacy]
    # After its resume window, a new session starts normally.
    later = run(cache_dir, script, FakeTime(datetime(2026, 12, 1, 11, tzinfo=UTC)), keys=["a"])
    assert later["status"] == "complete" and not later["resumed"]


def test_redirect_is_a_gap_not_followed(cache_dir):
    elsewhere = {"Location": "https://elsewhere.invalid/steal"}
    script = Script().items("a", (302, b"", elsewhere)).items("steal", [{"id": 9}])
    receipt = run(cache_dir, script, FakeTime(), keys=["a"])
    assert receipt["status"] == "complete_with_gaps" and receipt["requests"] == 1
    assert [(r.url.host, r.url.path) for r in script.requests] == [("toy.invalid", "/a")]
    [entry] = ledger(cache_dir)
    assert entry["outcome"] == "http_error" and entry["http_status"] == 302
    assert entry["reason"] == "HTTP 302 redirect not followed"


def test_request_cap_counts_the_whole_session_across_resumes(cache_dir):
    # a and b answered, c sent but the run crashed: 3 attempts in the session.
    script = (Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
              .items("c", (0, RuntimeError("crash"), {})))
    with pytest.raises(RuntimeError):
        run(cache_dir, script, at(30, 10), keys=["a", "b", "c", "d"], cap=3, **GUARD)
    [session] = SourceCache(cache_dir, "x", "toy").sessions()
    assert session["requests_sent"] == 3
    script.items("c", [{"id": 3}]).items("d", [{"id": 4}])
    sent = len(script.requests)
    resumed = run(cache_dir, script, at(30, 11), keys=["a", "b", "c", "d"], cap=3, **GUARD)
    # The cap is per session, not per invocation: the resume may not send anything.
    assert resumed["status"] == "stopped" and "cap 3" in resumed["reason"]
    assert resumed["resumed"] and resumed["requests"] == 0
    assert resumed["session_requests"] == 3 and len(script.requests) == sent


def test_resume_counts_attempts_from_the_ledger_and_reports_both(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", (0, RuntimeError("crash"), {}))
    with pytest.raises(RuntimeError):
        run(cache_dir, script, at(30, 10), **GUARD)
    script.items("b", [{"id": 2}])
    resumed = run(cache_dir, script, at(30, 11), **GUARD)
    assert resumed["status"] == "complete" and resumed["requests"] == 1
    assert resumed["session_requests"] == 3  # a, the crashed b, the resumed b
    assert "session total 3" in summary(resumed)


def test_sessions_in_the_same_second_get_distinct_ids(cache_dir):
    # Two independent acquisitions with an identical clock: no shared session, ledger file
    # or fetch id, and both histories are kept in full.
    for _ in range(2):
        run(cache_dir, Script().items("a", [{"id": 1}]).items("b", [{"id": 2}]), FakeTime())
    cache = SourceCache(cache_dir, "test_tenant", "toy")
    sessions = cache.sessions()
    assert len({s["session_id"] for s in sessions}) == 2
    assert sessions[0]["started_at"] == sessions[1]["started_at"]
    entries = ledger(cache_dir)
    assert len(entries) == 4 and len({e["fetch_id"] for e in entries}) == 4
    assert len(list((cache.dir / "ledger").glob("*.jsonl"))) == 2
    assert len(list((cache.dir / "receipts").glob("*-acquire.json"))) == 2


# --- refresh guard: actual start times, bounded wait for jitter --------------------------


def test_guard_measures_actual_start_not_the_slot(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    tue = datetime(2026, 12, 8, 18, tzinfo=UTC)
    assert run(cache_dir, script, FakeTime(tue), **GUARD)["status"] == "complete"
    # A backdated slot (claiming the tick was long before) can't bypass the gap: the
    # session would actually start 70 h after the last one.
    early = FakeTime(tue + timedelta(hours=70))
    receipt = run(cache_dir, script, early, slot=tue - timedelta(hours=2), **GUARD)
    assert receipt["status"] == "blocked" and receipt["requests"] == 0
    assert receipt["next_due"] == "2026-12-11T18:00:00.000Z"


def test_guard_waits_out_scheduler_jitter(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    tue = datetime(2026, 12, 8, 18, 0, 40, tzinfo=UTC)  # Tuesday's run started 40 s late
    run(cache_dir, script, FakeTime(tue), guard_wait=600, **GUARD)
    fri_tick = datetime(2026, 12, 11, 18, 0, 5, tzinfo=UTC)  # Friday's starts 5 s late
    clock = FakeTime(fri_tick)
    fri = run(cache_dir, script, clock, slot=fri_tick, guard_wait=600, **GUARD)
    assert fri["status"] == "complete" and fri["guard_wait_seconds"] == 35.0
    assert clock.sleeps[0] == 35.0
    starts = [s["started_at"] for s in SourceCache(cache_dir, "x", "toy").sessions()]
    assert starts == ["2026-12-08T18:00:40.000Z", "2026-12-11T18:00:40.000Z"]  # 72 h exactly


def test_guard_defers_a_materially_delayed_session(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    tue = datetime(2026, 12, 8, 18, 40, tzinfo=UTC)  # Tuesday's run started 40 min late
    run(cache_dir, script, FakeTime(tue), guard_wait=600, **GUARD)
    clock = FakeTime(datetime(2026, 12, 11, 18, tzinfo=UTC))
    fri = run(cache_dir, script, clock, guard_wait=600, **GUARD)
    assert fri["status"] == "blocked" and fri["requests"] == 0 and clock.sleeps == []
    assert fri["next_due"] == "2026-12-11T18:40:00.000Z"
    assert failure(fri) is None  # a deferral is normal, not a failure


def test_next_due_uses_started_at():
    policy = AcquisitionPolicy(min_interval_seconds=1, max_sessions_per_iso_week=2,
                               min_hours_between_sessions=72)
    tue = datetime(2026, 12, 8, 18, tzinfo=UTC)
    sessions = [{"started_at": iso(tue), "slot_at": iso(tue - timedelta(days=30))}]
    assert next_due(sessions, policy, tue + timedelta(hours=71)) == tue + timedelta(hours=72)
    assert next_due(sessions, policy, tue + timedelta(hours=73)) == tue + timedelta(hours=73)


# --- failures are visible -----------------------------------------------------------------


def test_status_classification():
    assert failure({"status": "stopped", "reason": "provider quota reserve reached"})
    assert failure({"status": "interrupted", "reason": "RuntimeError"})
    for ok in ("complete", "complete_with_gaps", "blocked"):
        assert failure({"status": ok}) is None
    assert failure(None) is None


# --- ledger -------------------------------------------------------------------------------


def test_append_after_a_torn_line_keeps_both_apart(cache_dir):
    cache = SourceCache(cache_dir, "test_tenant", "toy")
    good = {"fetch_id": "s-000001", "session_id": "s", "fetched_at": "2026-11-30T10:00:00.000Z"}
    cache.append_ledger("s", good)
    path = cache.ledger_path("s")
    with open(path, "ab") as fh:
        fh.write(b'{"fetch_id": "s-000002", "trunc')  # a crash mid-line, no newline
    later = {**good, "fetch_id": "s-000003", "fetched_at": "2026-11-30T10:00:02.000Z"}
    cache.append_ledger("s", later)
    entries, torn = cache.read_ledger()
    assert [e["fetch_id"] for e in entries] == ["s-000001", "s-000003"] and torn == 1
    raw = path.read_bytes().split(b"\n")
    assert raw[1] == b'{"fetch_id": "s-000002", "trunc'  # the fragment is kept as it was
    assert cache.session_attempts("s") == 3


def test_torn_ledger_is_reported_by_the_next_acquisition(cache_dir):
    run(cache_dir, Script().items("a", [{"id": 1}]), FakeTime(), keys=["a"])
    path = next((cache_dir / "tenants" / "test_tenant" / "toy" / "ledger").glob("*.jsonl"))
    with open(path, "ab") as fh:
        fh.write(b'{"torn": ')
    receipt = run(cache_dir, Script().items("a", [{"id": 1}]), at(30, 12), keys=["a"])
    assert receipt["torn_ledger_lines"] == 1 and receipt["status"] == "complete"
    assert "unreadable ledger line" in summary(receipt)


# --- partial responses ------------------------------------------------------------------


def test_partial_response_is_kept_but_not_reused_as_complete(cache_dir):
    script = Script().items("a", (200, {"items": [{"id": 1}], "partial": True}, {}))
    first = run(cache_dir, script, FakeTime(), keys=["a"], completed=["a"])
    assert first["status"] == "complete_with_gaps" and first["outcomes"] == {"partial": 1}
    [entry] = ledger(cache_dir)
    assert entry["outcome"] == "partial" and entry["sha256"] and entry["covers"] == []
    # A completed key with only a partial response is fetched again next time.
    script.items("a", [{"id": 1}, {"id": 2}])
    second = run(cache_dir, script, at(30, 12), keys=["a"], completed=["a"])
    assert second["status"] == "complete" and second["requests"] == 1
    third = run(cache_dir, script, at(30, 14), keys=["a"], completed=["a"])
    assert third["requests"] == 0 and third["scopes"]["reused"] == 1


# --- lock ---------------------------------------------------------------------------------


def test_concurrent_acquisition_is_refused(cache_dir):
    script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
    cache = SourceCache(cache_dir, "other_tenant", "toy")
    with cache.lock(), pytest.raises(CacheBusyError):
        run(cache_dir, script, FakeTime())
    assert script.requests == []


def test_exactly_one_of_many_contenders_gets_the_lock(cache_dir):
    contenders = 8
    start, tried = threading.Barrier(contenders), threading.Barrier(contenders)
    won, busy = [], []

    def contend(i):
        lock = CacheLock(cache_dir / "providers" / "toy" / "acquire.lock", f"t{i}")
        start.wait()
        try:
            lock.acquire()
            won.append(i)
        except CacheBusyError:
            busy.append(i)
        tried.wait()  # nobody releases before everyone has tried
        lock.release()

    threads = [threading.Thread(target=contend, args=(i,)) for i in range(contenders)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert len(won) == 1 and len(busy) == contenders - 1


def test_a_released_owner_cannot_release_the_next_owner(cache_dir):
    path = cache_dir / "providers" / "toy" / "acquire.lock"
    first = CacheLock(path, "one")
    first.acquire()
    first.release()
    second = CacheLock(path, "two")
    second.acquire()
    first.release()  # a late or repeated release by the old owner is a no-op
    with pytest.raises(CacheBusyError):
        CacheLock(path, "three").acquire()
    assert json.loads(path.read_text())["tenant"] == "two"
    second.release()
    assert path.exists()  # the lock file is never removed


def test_leftover_lock_file_without_a_holder_does_not_block(cache_dir):
    lock = cache_dir / "providers" / "toy" / "acquire.lock"
    lock.parent.mkdir(parents=True)
    lock.write_text('{"pid": 1, "note": "left by an older run"}')
    receipt = run(cache_dir, Script().items("a", [{"id": 1}]).items("b", [{"id": 2}]),
                  FakeTime())
    assert receipt["status"] == "complete" and lock.exists()


HOLDER = """
import sys, time
from plumber.sources.cache import SourceCache
with SourceCache(sys.argv[1], "holder", "toy").lock():
    print("held", flush=True)
    time.sleep(120)
"""


def test_killed_holder_releases_the_lock_and_a_live_one_blocks(cache_dir):
    proc = subprocess.Popen([sys.executable, "-c", HOLDER, str(cache_dir)],
                            stdout=subprocess.PIPE, text=True)
    try:
        assert proc.stdout.readline().strip() == "held"
        script = Script().items("a", [{"id": 1}]).items("b", [{"id": 2}])
        with pytest.raises(CacheBusyError):  # a live holder in another process blocks
            run(cache_dir, script, FakeTime())
        assert script.requests == []
    finally:
        proc.send_signal(signal.SIGKILL)  # no cleanup code runs in the holder
        proc.wait(10)
    receipt = run(cache_dir, Script().items("a", [{"id": 1}]).items("b", [{"id": 2}]),
                  FakeTime())
    assert receipt["status"] == "complete"


def test_filesystem_without_locks_fails_closed(cache_dir, monkeypatch):
    def no_locks(fd, op):
        raise OSError(errno.ENOLCK, "No locks available")

    monkeypatch.setattr(cache_module.fcntl, "flock", no_locks)
    script = Script().items("a", [{"id": 1}])
    with pytest.raises(CacheError, match="no working locks"):
        run(cache_dir, script, FakeTime(), keys=["a"])
    assert script.requests == []


def test_non_exclusive_locks_fail_closed(cache_dir, monkeypatch):
    monkeypatch.setattr(cache_module.fcntl, "flock", lambda fd, op: None)  # a silent no-op
    script = Script().items("a", [{"id": 1}])
    with pytest.raises(CacheError, match="not exclusive"):
        run(cache_dir, script, FakeTime(), keys=["a"])
    assert script.requests == []
