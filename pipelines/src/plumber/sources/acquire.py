"""Acquisition: download provider responses into the private cache, politely and resumably.

What: acquire_source() runs one source's Acquisition for one tenant under the provider lock:
    it opens (or resumes) a session, gives the source an AcquireContext, and writes a receipt.
    AcquireContext.fetch() is the only way a source talks to its provider: it paces requests,
    retries 403/429/5xx and network errors a bounded number of times (honouring Retry-After),
    stops at the quota reserve or the per-session request cap (counted over every attempt of
    the session, across resumed runs), stores 200 bodies as blobs, validates them with the
    source's parser and records every attempt in the ledger as ok, partial (valid but
    incomplete: kept, not reused as complete), invalid, retry or http_error
    (no credentials: secret headers are sent, never stored).
    The refresh guard (AcquisitionPolicy.max_sessions_per_iso_week and
    min_hours_between_sessions) counts sessions provider-wide by their actual start time; a
    session starts at its first request, and an unfinished one is resumed (same id and plan)
    rather than counted again. A session is bound to the validated config it started with (a
    hash of the config, which holds env var names, never secret values): a resume under a
    changed config is refused before any request, and an open session without that hash
    (started before it existed) is not resumed at all. Redirects are never followed: a 3xx
    is recorded as an http_error gap, so every request is paced, counted and logged and a
    credential header never reaches another origin. If the next allowed start is at most
    max_guard_wait_seconds away (scheduler jitter), acquisition waits for it; otherwise it is
    blocked (a normal deferral). A session that ends stopped or interrupted is a failure
    (FAILED_STATUSES): callers replay the cache, then report it as failed.
    A `local` acquisition (Acquisition.kind, docs/adr/0019-local-reference-acquisition.md)
    has no HTTP client at all and runs under the offline guard: it reads the run tenant's
    private files only through AcquireContext.read_local (plumber.sources.local), which
    stores each file's bytes as a blob and records the read in the same ledger (ok, partial,
    invalid, or local_error when the file is missing or refused), with the same sessions,
    lock and receipts. fetch() refuses to run for it, and read_local() for a provider one.
Why: docs/adr/0016-source-acquisition-cache-and-replay.md; docs/contracts/source-integration.md.
Component: dlt ingestion, in the plumber-pipelines image (dagster-code and pipelines).
Used by: plumber/ingest.py (acquire_tenant_source), source modules' Acquisition.run.
Uses: httpx; plumber.sources.cache; plumber.sources.cached (Parsed, ResponseMeta);
    plumber.sources.local and plumber.sources.network (local acquisitions).
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx
from pydantic import BaseModel

from plumber.sources.cache import SourceCache, iso, parse_iso, unique_suffix, utc_now
from plumber.sources.cached import (
    RECEIPT_LIST_CAP,
    VALID_OUTCOMES,
    Parsed,
    ResponseMeta,
    cover_id,
)
from plumber.sources.contract import AcquisitionPolicy, SourceContractError, SourceSpec
from plumber.sources.local import LocalInputError, TenantFolder, reference_root
from plumber.sources.network import offline

# Honest client identification; no browser disguise (docs/contracts/source-integration.md).
USER_AGENT = "Plumber/0.1 (self-hosted private research data pipeline; polite, cached fetches)"
# Session states. Open or interrupted sessions inside the resume window are resumed.
RESUMABLE = ("open", "interrupted")
# Acquisition outcomes (receipt `status`). complete_with_gaps is a reported partial success
# (an expected provider gap); blocked is the refresh guard deferring, which is normal.
# These two are failures: the run replays the cache, then fails visibly.
FAILED_STATUSES = ("stopped", "interrupted")
# Ledger outcome of a local read that produced no body (file missing, refused or too large).
LOCAL_ERROR = "local_error"


class GuardBlocked(Exception):
    """The provider refresh guard does not allow a new session yet."""

    def __init__(self, reason: str, next_due: datetime) -> None:
        super().__init__(reason)
        self.next_due = next_due


class AcquisitionStopped(Exception):
    """A limit was reached (quota reserve, session cap, provider error); stop fetching."""


class ResumeRefused(AcquisitionStopped):
    """An unfinished session can't be resumed under this config; nothing was sent."""


class AcquisitionFailed(RuntimeError):
    """An acquisition ended stopped or interrupted; raised after the cache was replayed."""


def failure(receipt: dict[str, Any] | None) -> AcquisitionFailed | None:
    """The error to report for a receipt whose status is a failure, else None."""
    if receipt is None or receipt.get("status") not in FAILED_STATUSES:
        return None
    reason = receipt.get("reason") or "no reason recorded"
    return AcquisitionFailed(f"acquisition {receipt['status']}: {reason}")


@dataclass(frozen=True)
class Request:
    """One provider request. params are recorded in the ledger; secret_headers never are.
    store=False keeps the body out of the cache (e.g. an account status call), parse=None
    uses the source's parser."""

    endpoint: str
    url: str
    logical_key: str
    params: dict[str, str] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)
    secret_headers: dict[str, str] = field(default_factory=dict, repr=False)
    store: bool = True
    parse: Callable[[ResponseMeta, bytes], Parsed] | None = field(default=None, repr=False)


@dataclass(frozen=True)
class LocalRead:
    """One file read by a local acquisition from the run tenant's reference folder. `name`
    is a plain file name in that folder (plumber.sources.local.FILE_NAME_PATTERN); it is
    recorded as `url` `local:<name>`, never as a host path. A file over max_bytes is refused,
    not truncated. params and labels are recorded in the ledger like a request's."""

    endpoint: str
    name: str
    logical_key: str
    max_bytes: int
    params: dict[str, str] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)
    parse: Callable[[ResponseMeta, bytes], Parsed] | None = field(default=None, repr=False)


@dataclass
class Fetched:
    ok: bool
    entry: dict[str, Any]
    parsed: Parsed | None = None
    body: bytes | None = field(default=None, repr=False)


def config_fingerprint(spec: SourceSpec, config: Any) -> str:
    """A stable hash of a source's validated config. Config holds secret env var *names*
    only (SecretEnvName), never values, so neither the hash nor its input contains a secret."""
    dump = config.model_dump(mode="json") if isinstance(config, BaseModel) else config
    canonical = json.dumps({"source": spec.name, "config": dump}, sort_keys=True,
                           separators=(",", ":"), default=str)
    return "sha256:" + hashlib.sha256(canonical.encode()).hexdigest()


# --- refresh guard --------------------------------------------------------------------------


def _week_start(ts: datetime) -> datetime:
    day = ts.astimezone(UTC).date()
    monday = day - timedelta(days=day.isoweekday() - 1)
    return datetime(monday.year, monday.month, monday.day, tzinfo=UTC)


def next_due(sessions: list[dict[str, Any]], policy: AcquisitionPolicy, at: datetime) -> datetime:
    """Earliest time >= at when a new session may start: at least min_hours after the last
    session's actual start, in an ISO week (UTC) with fewer than max_sessions_per_iso_week
    sessions. Scheduled slots don't count: a delayed or backdated tick can't shorten it."""
    starts = [parse_iso(s["started_at"]) for s in sessions]
    due = at
    for _ in range(60):
        if policy.min_hours_between_sessions is not None and starts:
            due = max(due, max(starts) + timedelta(hours=policy.min_hours_between_sessions))
        if policy.max_sessions_per_iso_week is not None:
            week = _week_start(due)
            in_week = [s for s in starts if week <= s < week + timedelta(days=7)]
            if len(in_week) >= policy.max_sessions_per_iso_week:
                due = week + timedelta(days=7)
                continue
        return due
    return due


def guard_limits(policy: AcquisitionPolicy) -> bool:
    return (policy.max_sessions_per_iso_week is not None
            or policy.min_hours_between_sessions is not None)


# --- the context a source acquires through --------------------------------------------------


class AcquireContext:
    """What Acquisition.run uses: fetch(), cache lookups and scope reporting."""

    def __init__(
        self,
        spec: SourceSpec,
        config: Any,
        tenant_id: str,
        cache: SourceCache,
        policy: AcquisitionPolicy,
        parse: Callable[[ResponseMeta, bytes], Parsed],
        client: httpx.Client | None,
        slot: datetime,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], datetime] = utc_now,
        reference_dir: str | Path | None = None,
    ) -> None:
        self.spec, self.config, self.tenant_id = spec, config, tenant_id
        self.cache, self.policy, self._parse, self.client = cache, policy, parse, client
        # provider: HTTP through fetch() only; local: files through read_local() only.
        self.kind = spec.acquisition.kind if spec.acquisition else "provider"
        self.reference_dir = reference_dir  # None: PLUMBER_REFERENCE_DIR, resolved per read
        self.local_reads = 0  # files read by this invocation (local acquisitions)
        self.slot = slot  # the scheduled time, recorded only; the guard uses real start times
        self._clock, self._sleep, self._now = clock, sleep, now
        self._last_request: float | None = None
        self.requests = 0  # HTTP requests sent by this invocation (retries included)
        self.session_requests = 0  # every attempt of the session, across resumed invocations
        self.guard_wait = 0.0  # seconds waited for the refresh guard (scheduler jitter)
        self.quota_remaining: int | None = None
        self.quota_headers: dict[str, str] = {}
        self.scopes: dict[str, list[Any]] = {"expected": [], "fetched": [], "reused": [],
                                             "missing": []}
        self.outcomes: dict[str, int] = {}
        self.notes: dict[str, Any] = {}
        self._plan: list[str] | None = None
        self.fingerprint = config_fingerprint(spec, config)
        history, self.torn_lines = cache.read_ledger()
        # Only a complete response (outcome ok) is reused as the answer to its request;
        # coverage counts from partial ones too (e.g. the details a short batch did return).
        self._ok_keys = {e["logical_key"] for e in history if e["outcome"] == "ok"}
        self._covered = {c for e in history if e["outcome"] in VALID_OUTCOMES
                         for c in e.get("covers", [])}
        self._latest_ok: dict[str, dict[str, Any]] = {}
        for e in history:
            if e["outcome"] == "ok" and e.get("sha256"):
                self._latest_ok[e["logical_key"]] = e
        self.session: dict[str, Any] | None = self._resumable()
        self.resumed = self.session is not None
        self._resume_noted = False
        self._seq = 0
        if self.session:
            sid = self.session["session_id"]
            ids = [e["seq"] for e in history if e["session_id"] == sid]
            self._seq = max(ids, default=0)
            # Persisted counts only: the ledger (one line per attempt) and the counter saved
            # before each request, whichever is higher (a killed run may not have logged its
            # last attempt).
            self.session_requests = max(cache.session_attempts(sid),
                                        int(self.session.get("requests_sent", 0)))
        self._session_ok = {e["logical_key"] for e in history if e["outcome"] == "ok"
                            and self.session and e["session_id"] == self.session["session_id"]}
        self._session_covered = {c for e in history if e["outcome"] in VALID_OUTCOMES
                                 and self.session and e["session_id"] == self.session["session_id"]
                                 for c in e.get("covers", [])}

    # --- cache lookups ------------------------------------------------------------------

    def has_success(self, logical_key: str) -> bool:
        """A complete, validated response for this key exists in the cache (any session).
        A partial one (missing pages, empty list, missing ids) doesn't count."""
        return logical_key in self._ok_keys

    def covered(self, record_type: str, scope_key: str, in_session: bool = False) -> bool:
        """A successful response covered this record scope (in this session, if asked)."""
        cid = cover_id(record_type, scope_key)
        return cid in (self._session_covered if in_session else self._covered)

    def fetched_in_session(self, logical_key: str) -> bool:
        return logical_key in self._session_ok

    def latest_body(self, logical_key: str) -> bytes | None:
        """Bytes of the latest successful response for this key, hash-verified."""
        entry = self._latest_ok.get(logical_key)
        return self.cache.read_blob(entry["sha256"]) if entry else None

    def latest_meta(self, logical_key: str) -> ResponseMeta | None:
        entry = self._latest_ok.get(logical_key)
        return ResponseMeta.from_entry(entry) if entry else None

    # --- scope reporting (for the receipt) ----------------------------------------------

    def scope(self, state: str, key: str, reason: str = "") -> None:
        """Report a scope as expected, fetched, reused (cached) or missing (with a reason)."""
        self.scopes[state].append({"key": key, "reason": reason} if state == "missing" else key)

    def plan(self, keys: list[str]) -> None:
        """Declare the logical keys this run intends to fetch. A resumed session only fetches
        keys from its original plan, so a resume can't become arbitrary new work."""
        self._plan = list(keys)

    def observe_quota(self, remaining: int) -> None:
        self.quota_remaining = remaining

    def note(self, key: str, value: Any) -> None:
        """Add a safe, source-specific fact to this run's receipt (and to its session file),
        e.g. a sanitized account summary. Never a secret or account detail."""
        self.notes[key] = value
        if self.session is not None:
            self.session.setdefault("notes", {})[key] = value
            self.cache.save_session(self.session)

    # --- sessions -----------------------------------------------------------------------

    def _resumable(self) -> dict[str, Any] | None:
        now = self._now()
        for s in reversed(self.cache.sessions()):
            if s["tenant"] != self.tenant_id:
                continue
            started = parse_iso(s["started_at"])
            if (s["status"] in RESUMABLE
                    and now - started < timedelta(hours=self.policy.resume_window_hours)):
                return s
            return None
        return None

    def check_resume(self) -> None:
        """Refuse to resume a session under a config other than the one it started with
        (added leagues, seasons, base URL, caps, ...), before any request. Work discovered
        inside the original scope (e.g. fixture ids from its lists) stays allowed. The
        session is left exactly as it was, so the original config can still resume it."""
        if self.session is None:
            return
        sid, bound = self.session["session_id"], self.session.get("config_fingerprint")
        if bound == self.fingerprint:
            return
        self.session, self.resumed = None, False  # not resumed, not closed, nothing counted
        if bound is None:
            raise ResumeRefused(
                f"unfinished session {sid} has no config fingerprint (it predates them), so "
                "its scope can't be verified; not resuming it. Acquisition can start a new "
                f"session once its {self.policy.resume_window_hours:g} h resume window ends")
        raise ResumeRefused(
            f"config changed since unfinished session {sid} started; refusing to resume it "
            "under a different scope. Restore the original source config to resume it, or "
            f"wait until its {self.policy.resume_window_hours:g} h resume window ends")

    def _ensure_session(self, logical_key: str) -> None:
        if self.session is not None:
            plan = self.session.get("plan")
            if self.resumed and plan is not None and logical_key not in plan:
                raise AcquisitionStopped(
                    f"resumed session {self.session['session_id']} has no {logical_key} in its plan")
            if self.resumed and not self._resume_noted:
                self._resume_noted = True
                self.session["resumes"].append(iso(self._now()))
                self.session["status"] = "open"
                self.cache.save_session(self.session)
            return
        if guard_limits(self.policy):
            sessions = self.cache.sessions()
            now = self._now()
            due = next_due(sessions, self.policy, now)
            wait = (due - now).total_seconds()
            if wait > self.policy.max_guard_wait_seconds:
                raise GuardBlocked(f"provider refresh guard: next session due {iso(due)}", due)
            if wait > 0:  # scheduler jitter: wait the few seconds until it is really due
                self._sleep(wait)
                self.guard_wait = wait
            # Checked again against the actual start: the wait must have reached it.
            now = self._now()
            due = next_due(self.cache.sessions(), self.policy, now)
            if due > now:
                raise GuardBlocked(f"provider refresh guard: next session due {iso(due)}", due)
        now = self._now()
        # Time for readability, a random suffix so two sessions in one second never share
        # an id (and so a ledger file or fetch ids).
        sid = f"{now.strftime('%Y%m%dT%H%M%SZ')}-{self.tenant_id}-{unique_suffix()}"
        while self.cache.session_path(sid).exists():
            sid = f"{now.strftime('%Y%m%dT%H%M%SZ')}-{self.tenant_id}-{unique_suffix()}"
        self.session = {"session_id": sid, "source": self.spec.name, "tenant": self.tenant_id,
                        "started_at": iso(now), "slot_at": iso(self.slot), "status": "open",
                        "plan": self._plan, "config_fingerprint": self.fingerprint,
                        "resumes": [], "requests_sent": 0}
        self.cache.save_session(self.session)

    def close_session(self, status: str, reason: str = "") -> None:
        if self.session is None:
            return
        self.session.update(status=status, reason=reason, finished_at=iso(self._now()),
                            requests_sent=self.session_requests)
        self.cache.save_session(self.session)

    # --- fetch --------------------------------------------------------------------------

    def _budget(self) -> None:
        cap = self.policy.max_requests_per_session
        if cap is not None and self.session_requests >= cap:
            raise AcquisitionStopped(
                f"per-session request cap {cap} reached ({self.session_requests} sent "
                "in this session)")
        if self.quota_remaining is not None and self.quota_remaining <= self.policy.quota_reserve:
            raise AcquisitionStopped(
                f"provider quota reserve reached (remaining {self.quota_remaining}, "
                f"reserve {self.policy.quota_reserve})")

    def _pace(self) -> None:
        if self._last_request is not None:
            wait = self.policy.min_interval_seconds - (self._clock() - self._last_request)
            if wait > 0:
                self._sleep(wait)
        self._last_request = self._clock()

    def _retry_after(self, response: httpx.Response | None, attempt: int) -> float:
        if response is not None and (value := response.headers.get("retry-after")):
            try:
                return max(0.0, float(value))
            except ValueError:
                try:
                    return max(0.0, (parsedate_to_datetime(value) - self._now()).total_seconds())
                except (TypeError, ValueError):
                    pass
        return min(2.0 ** attempt, self.policy.max_retry_wait_seconds)

    def _quota(self, response: httpx.Response) -> dict[str, str]:
        quota = {k.lower(): v for k, v in response.headers.items()
                 if k.lower().startswith("x-ratelimit") or k.lower() == "retry-after"}
        if quota:
            self.quota_headers = quota
        name = (self.policy.quota_remaining_header or "").lower()
        if name and name in quota:
            try:
                self.quota_remaining = int(quota[name])
            except ValueError:
                pass
        return quota

    def _record(self, request: Request, attempt: int, **fields: Any) -> dict[str, Any]:
        assert self.session is not None
        self._seq += 1
        entry = {
            "fetch_id": f"{self.session['session_id']}-{self._seq:06d}",
            "session_id": self.session["session_id"], "seq": self._seq,
            "tenant": self.tenant_id, "source": self.spec.name,
            "endpoint": request.endpoint, "url": request.url, "params": request.params,
            "logical_key": request.logical_key, "labels": request.labels, "attempt": attempt,
            "fetched_at": iso(self._now()), "http_status": None, "outcome": None, "reason": "",
            "sha256": None, "bytes": None, "content_type": None, "quota": {}, "covers": [],
            "issues": [], "duration_ms": None, "summary": None,
        }
        entry.update(fields)
        self.cache.append_ledger(self.session["session_id"], entry)
        self.outcomes[entry["outcome"]] = self.outcomes.get(entry["outcome"], 0) + 1
        return entry

    def fetch(self, request: Request) -> Fetched:
        """Send one request (with bounded retries) and record every attempt."""
        if self.kind != "provider" or self.client is None:
            raise SourceContractError(
                f"{self.spec.name}: a local acquisition cannot send HTTP requests; it reads "
                "files only through read_local")
        self._ensure_session(request.logical_key)
        parse = request.parse or self._parse
        headers = {"User-Agent": USER_AGENT, **request.secret_headers}
        for attempt in range(1, self.policy.max_attempts + 1):
            self._budget()
            self._pace()
            # Counted and saved before sending, so a run killed mid-request still counts it.
            assert self.session is not None
            self.session_requests += 1
            self.session["requests_sent"] = self.session_requests
            self.cache.save_session(self.session)
            self.requests += 1
            started = self._clock()
            response: httpx.Response | None = None
            error = ""
            try:
                response = self.client.get(request.url, params=request.params or None,
                                           headers=headers)
            except httpx.TransportError as exc:
                error = exc.__class__.__name__
            took = int((self._clock() - started) * 1000)
            status = response.status_code if response is not None else None
            quota = self._quota(response) if response is not None else {}
            common = {"http_status": status, "quota": quota, "duration_ms": took,
                      "content_type": response.headers.get("content-type") if response else None}

            retryable = response is None or status in self.policy.retry_statuses
            if retryable:
                wait = self._retry_after(response, attempt)
                last = attempt >= self.policy.max_attempts or wait > self.policy.max_retry_wait_seconds
                reason = error or f"HTTP {status}"
                entry = self._record(request, attempt, outcome="http_error" if last else "retry",
                                     reason=reason if last else f"{reason}; retry in {wait:.0f}s",
                                     **common)
                if last:
                    return Fetched(False, entry)
                self._sleep(wait)
                continue
            assert response is not None
            body = response.content
            if status != 200:
                # Redirects are not followed (see acquire_source); a 3xx is a plain gap.
                reason = (f"HTTP {status} redirect not followed" if response.is_redirect
                          else f"HTTP {status}")
                entry = self._record(request, attempt, outcome="http_error",
                                     reason=reason, bytes=len(body), **common)
                return Fetched(False, entry)
            return self._accept(request, attempt, body, parse, common)
        raise AssertionError("unreachable")

    def _accept(self, request: Request, attempt: int, body: bytes,
                parse: Callable[[ResponseMeta, bytes], Parsed],
                common: dict[str, Any]) -> Fetched:
        """Parse, store and record a body (an HTTP 200 response or a local file)."""
        meta = ResponseMeta(endpoint=request.endpoint, params=request.params,
                            labels=request.labels, logical_key=request.logical_key)
        try:
            parsed = parse(meta, body)
        except Exception as exc:  # a malformed body is an invalid response, not a crash
            parsed = Parsed(valid=False, issues=[f"parse error: {exc.__class__.__name__}"])
        digest = self.cache.put_blob(body) if request.store else None
        outcome = ("invalid" if not parsed.valid
                   else "ok" if parsed.complete else "partial")
        entry = self._record(
            request, attempt, outcome=outcome,
            reason="" if outcome == "ok" else ("; ".join(parsed.issues)[:500]
                                               or "incomplete response"),
            sha256=digest, bytes=len(body),
            covers=[cover_id(t, s) for t, s in parsed.covers] if parsed.valid else [],
            issues=parsed.issues[:50],
            # An uncached body (e.g. account status) leaves only the parser's summary.
            summary=None if request.store else parsed.envelope, **common)
        if parsed.valid:
            self._covered.update(entry["covers"])
            self._session_covered.update(entry["covers"])
        if outcome == "ok":
            self._ok_keys.add(request.logical_key)
            self._session_ok.add(request.logical_key)
            if digest:
                self._latest_ok[request.logical_key] = entry
        if parsed.stop:
            raise AcquisitionStopped(parsed.stop)
        # ok means valid and complete; a partial body is kept but is not a success.
        return Fetched(outcome == "ok", entry, parsed, body)

    # --- local files (Acquisition.kind == "local") --------------------------------------

    def read_local(self, read: LocalRead) -> Fetched:
        """Read one file from the run tenant's reference folder (plumber.sources.local),
        store its bytes as a blob and record the read in the ledger, like a fetched body:
        ok, partial or invalid by the parser's verdict, or local_error (no body) when the
        file is missing, refused or too large. No network, no HTTP counters or pacing: a
        local read is not a provider request."""
        if self.kind != "local":
            raise SourceContractError(
                f"{self.spec.name}: a provider acquisition talks to its provider only "
                "through fetch; read_local is for local acquisitions")
        self._ensure_session(read.logical_key)
        request = Request(endpoint=read.endpoint, url=f"local:{read.name}",
                          logical_key=read.logical_key, params=read.params,
                          labels=read.labels, parse=read.parse)
        self.local_reads += 1
        started = self._clock()
        try:
            folder = TenantFolder(reference_root(self.reference_dir), self.tenant_id)
            body = folder.read(read.name, read.max_bytes)
        except LocalInputError as exc:
            entry = self._record(request, 1, outcome=LOCAL_ERROR, reason=str(exc)[:500],
                                 duration_ms=int((self._clock() - started) * 1000))
            return Fetched(False, entry)
        common = {"http_status": None, "quota": {}, "content_type": None,
                  "duration_ms": int((self._clock() - started) * 1000)}
        return self._accept(request, 1, body, read.parse or self._parse, common)


# --- running one source ---------------------------------------------------------------------


def acquire_source(
    spec: SourceSpec,
    config: Any,
    tenant_id: str,
    cache: SourceCache,
    slot: datetime | None = None,
    transport: httpx.BaseTransport | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], datetime] = utc_now,
    reference_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Run spec.acquisition for one tenant and return the receipt (also saved in the cache).

    Raises CacheBusyError if another acquisition of this provider is running (CacheError if
    the cache filesystem can't lock), and re-raises unexpected errors after recording the
    session as interrupted. A stopped session is returned as a receipt; the caller decides
    when to fail (failure()), normally after replaying the cache.
    A local acquisition gets no HTTP client (transport is ignored) and runs under the offline
    guard; reference_dir overrides PLUMBER_REFERENCE_DIR (tests).
    """
    assert spec.acquisition is not None
    local = spec.acquisition.kind == "local"
    policy = spec.acquisition.policy(config)
    started = now()
    slot = slot or started
    receipt: dict[str, Any] = {"kind": "acquire", "tenant": tenant_id, "source": spec.name,
                               "acquisition_kind": spec.acquisition.kind,
                               "started_at": iso(started), "slot_at": iso(slot)}
    # follow_redirects=False: a followed hop would be an extra request outside pacing, the
    # caps and the ledger, and httpx would forward custom credential headers (e.g.
    # x-apisports-key) to whatever origin the Location names. Any future redirect support
    # must fetch each hop through AcquireContext.fetch and drop credentials across origins.
    def http_client() -> Any:  # created only once the lock is held, as before
        return nullcontext(None) if local else httpx.Client(
            transport=transport, timeout=policy.timeout_seconds, follow_redirects=False)

    with cache.lock(), http_client() as client:
        ctx = AcquireContext(spec, config, tenant_id, cache, policy, spec.acquisition.parse,
                             client, slot, clock=clock, sleep=sleep, now=now,
                             reference_dir=reference_dir)
        status, reason, error = "complete", "", None
        try:
            ctx.check_resume()  # before run: a refused resume sends nothing
            # A local acquisition may not reach the network at all (socket connects and DNS
            # lookups raise OfflineError, recorded as interrupted).
            with offline() if local else nullcontext():
                spec.acquisition.run(config, ctx)
            if ctx.scopes["missing"]:
                status = "complete_with_gaps"
        except GuardBlocked as exc:
            status, reason = "blocked", str(exc)
            receipt["next_due"] = iso(exc.next_due)
        except AcquisitionStopped as exc:
            status, reason = "stopped", str(exc)
        except Exception as exc:  # recorded, then re-raised
            status, reason, error = "interrupted", exc.__class__.__name__, exc
        ctx.close_session(status, reason)
        if guard_limits(policy) and "next_due" not in receipt:
            receipt["next_due"] = iso(next_due(cache.sessions(), policy, now()))
        receipt.update(
            status=status, reason=reason, finished_at=iso(now()),
            session_id=ctx.session["session_id"] if ctx.session else None,
            session_started_at=ctx.session["started_at"] if ctx.session else None,
            resumed=ctx.resumed, guard_wait_seconds=round(ctx.guard_wait, 3),
            requests=ctx.requests, session_requests=ctx.session_requests,
            local_reads=ctx.local_reads, outcomes=ctx.outcomes, quota_remaining=ctx.quota_remaining,
            quota_headers=ctx.quota_headers, torn_ledger_lines=ctx.torn_lines,
            scopes={k: len(v) for k, v in ctx.scopes.items()},
            missing=ctx.scopes["missing"][:RECEIPT_LIST_CAP], notes=ctx.notes,
        )
        receipt["receipt_path"] = str(cache.write_receipt("acquire", receipt))
    if error is not None:
        raise error
    return receipt


def summary(receipt: dict[str, Any]) -> str:
    """One line for logs: status, requests and scope counts; no payloads, no secrets."""
    s = receipt.get("scopes", {})
    requests = f"requests {receipt['requests']}"
    if receipt.get("resumed"):
        requests += f" (session total {receipt.get('session_requests')})"
    if receipt.get("acquisition_kind") == "local":
        requests += f", local reads {receipt.get('local_reads', 0)}"
    parts = [f"status {receipt['status']}", requests,
             f"expected {s.get('expected', 0)}", f"fetched {s.get('fetched', 0)}",
             f"reused {s.get('reused', 0)}", f"missing {s.get('missing', 0)}"]
    if receipt.get("quota_remaining") is not None:
        parts.append(f"quota remaining {receipt['quota_remaining']}")
    if receipt.get("guard_wait_seconds"):
        parts.append(f"waited {receipt['guard_wait_seconds']:.0f}s for the refresh guard")
    if receipt.get("next_due"):
        parts.append(f"next due {receipt['next_due']}")
    if receipt.get("torn_ledger_lines"):
        parts.append(f"{receipt['torn_ledger_lines']} unreadable ledger line(s)")
    if receipt.get("reason"):
        parts.append(f"({receipt['reason']})")
    return ", ".join(parts)
