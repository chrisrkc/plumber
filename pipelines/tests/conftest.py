"""Shared test fixtures for the pipelines package: synthetic, isolated, never production data.

What: pytest fixtures for the synthetic source registry, the platform defaults, the fixture
    tenant folder and a throwaway DuckDB destination; the paths of the fixture files the
    test image provides; and acquisition helpers (TOY, a toy cached source; FakeTime; Script,
    a scripted httpx transport) so no test ever reaches a real provider.
Why: tests run on the synthetic fixtures from scripts/smoke/fixtures/ only, never on
    production tenants or demo data, and build their own SourceRegistry so the production
    registry (empty in Phase 0) is never touched
    (docs/adr/0015-test-isolation-and-empty-catalogue.md).
Component: unit tests in the pipelines-test container (`test` stage of pipelines/Dockerfile).
Used by: every test module in pipelines/tests/.
Uses: the test image layout (pipelines/Dockerfile, `test` stage):
    /opt/plumber/config/               config/defaults.yaml and config/tenant.template.yaml
    /opt/plumber/fixtures/sources/     the plumber_fixtures package (on PYTHONPATH)
    /opt/plumber/fixtures/tenants/     scripts/smoke/fixtures/tenants/*.yaml
    /opt/plumber/fixture-transform/    transform/ plus the fixture dbt models, parsed
    /opt/plumber/transform/            the production dbt project (no models), parsed
Each can be moved with an environment variable (see below) to run the tests elsewhere.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dlt
import httpx
import pytest

from plumber.sources import (
    BUILTIN_SOURCE_MODULES,
    Acquisition,
    AcquisitionPolicy,
    SourceConfig,
    SourceRegistry,
    registry_from_modules,
)
from plumber.sources.acquire import Request
from plumber.sources.cached import Parsed, Record, ResponseMeta, cached_source, cover_id
from plumber.tenants import PlatformDefaults, build_tenant, load_defaults

CONFIG_DIR = Path(os.environ.get("PLUMBER_CONFIG_DIR", "/opt/plumber/config"))
FIXTURES_DIR = Path(os.environ.get("PLUMBER_FIXTURES_DIR", "/opt/plumber/fixtures"))
FIXTURE_TENANTS_DIR = FIXTURES_DIR / "tenants"
FIXTURE_TRANSFORM_DIR = Path(
    os.environ.get("PLUMBER_FIXTURE_TRANSFORM_DIR", "/opt/plumber/fixture-transform")
)
PRODUCTION_TRANSFORM_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform"))


@pytest.fixture
def synthetic_registry() -> SourceRegistry:
    """The synthetic fixture source plus the production sources (the smoke_beta fixture
    tenant also enables the provider sources, pointed at the smoke stack's fake provider)."""
    from plumber_fixtures.synthetic import SOURCE

    return SourceRegistry([SOURCE, *registry_from_modules(BUILTIN_SOURCE_MODULES).specs()])


# --- acquisition test helpers: a toy cached source, a fake clock and scripted HTTP ---------


class ToyConfig(SourceConfig):
    keys: list[str]
    completed: list[str] = []  # keys fetched once, then reused from the cache
    max_sessions_per_week: int | None = None
    min_hours: float | None = None
    reserve: int = 0
    cap: int | None = None
    retry_wait_max: float = 120.0
    guard_wait: float = 0.0


TOY_SECRET = "toy-secret-value-must-never-be-stored"


def toy_parse(meta: ResponseMeta, body: bytes) -> Parsed:
    """{"items": [...]} covers the scope named by the logical key; "partial": true makes it a
    valid but incomplete view (records kept, no coverage); an item's own "scope" puts it in
    another scope (covered as well)."""
    data = json.loads(body)
    if "items" not in data:
        return Parsed(valid=False, issues=["no items"], stop=data.get("stop"))
    records = [Record("item", i.get("scope", meta.logical_key), str(i["id"]), i)
               for i in data["items"]]
    if data.get("partial"):
        return Parsed(valid=True, records=records, issues=["partial"], complete=False)
    scopes = sorted({meta.logical_key} | {r.scope_key for r in records})
    return Parsed(valid=True, records=records, covers=[("item", s) for s in scopes],
                  envelope={"n": len(records)})


def toy_acquire(config: ToyConfig, ctx) -> None:
    todo = []
    for key in config.keys:
        ctx.scope("expected", key)
        if (key in config.completed and ctx.has_success(key)) or ctx.fetched_in_session(key):
            ctx.scope("reused", key)
        else:
            todo.append(key)
    ctx.plan(todo)
    for key in todo:
        result = ctx.fetch(Request("items", f"https://toy.invalid/{key}", key,
                                   params={"k": key}, labels={"k": key},
                                   secret_headers={"x-toy-key": TOY_SECRET}))
        ctx.scope("fetched" if result.ok else "missing", key, result.entry["reason"])


def toy_policy(config: ToyConfig) -> AcquisitionPolicy:
    return AcquisitionPolicy(
        min_interval_seconds=1.0, max_requests_per_session=config.cap,
        quota_remaining_header="x-ratelimit-requests-remaining", quota_reserve=config.reserve,
        max_sessions_per_iso_week=config.max_sessions_per_week,
        min_hours_between_sessions=config.min_hours, max_retry_wait_seconds=config.retry_wait_max,
        max_guard_wait_seconds=config.guard_wait,
    )


TOY = cached_source(
    "toy", "Toy cached source (tests only)", ToyConfig,
    Acquisition(run=toy_acquire, policy=toy_policy, parse=toy_parse), parser="toy/1",
    expected=lambda config, latest: [cover_id("item", k) for k in config.keys],
)


class FakeTime:
    """Monotonic clock, sleep and UTC now that only move when slept."""

    def __init__(self, start: datetime = datetime(2026, 11, 30, 10, tzinfo=UTC)) -> None:
        self.start, self.t, self.sleeps = start, 0.0, []

    def clock(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds

    def now(self) -> datetime:
        return self.start + timedelta(seconds=self.t)

    def kwargs(self) -> dict:
        return {"clock": self.clock, "sleep": self.sleep, "now": self.now}


class Script:
    """An httpx MockTransport answering by URL path from queued responses. A queue's last
    response repeats. Records every request (method, path, query, headers)."""

    def __init__(self, responses: dict[str, list] | None = None) -> None:
        self.responses = responses or {}
        self.requests: list[httpx.Request] = []

    def items(self, path: str, *bodies: list[dict] | tuple) -> Script:
        queue = []
        for body in bodies:
            queue.append(body if isinstance(body, tuple) else (200, {"items": body}, {}))
        self.responses[path] = queue
        return self

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        queue = self.responses.get(request.url.path.lstrip("/"))
        if not queue:
            return httpx.Response(404, text="not found")
        status, body, headers = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(body, Exception):
            raise body
        content = body if isinstance(body, bytes) else json.dumps(body).encode()
        return httpx.Response(status, content=content, headers=headers)

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)


def tenant_with(registry: SourceRegistry, sources: dict, tenant_id: str = "test_tenant"):
    return build_tenant({"id": tenant_id, "name": tenant_id, "sources": sources},
                        PlatformDefaults(), registry)


@pytest.fixture
def empty_registry() -> SourceRegistry:
    """What production has in Phase 0: no sources."""
    return SourceRegistry()


@pytest.fixture
def defaults(synthetic_registry) -> PlatformDefaults:
    """The committed platform defaults (config/defaults.yaml)."""
    return load_defaults(CONFIG_DIR / "defaults.yaml", registry=synthetic_registry)


@pytest.fixture
def duckdb_destination(tmp_path):
    """A throwaway DuckDB file standing in for the Postgres warehouse."""
    return dlt.destinations.duckdb(str(tmp_path / "warehouse.duckdb"))


@pytest.fixture
def cache_dir(tmp_path, monkeypatch) -> Path:
    """A private, empty acquisition cache for one test (never the real one)."""
    path = tmp_path / "cache"
    path.mkdir()
    monkeypatch.setenv("PLUMBER_CACHE_DIR", str(path))
    return path
