"""The source contract: what a source module declares so the platform can run it.

What: the types a source module uses to describe itself to the platform:
    - SourceConfig: base class for a source's typed settings in a tenant file (unknown keys are
      rejected; `enabled` switches the source off without deleting its settings).
    - SecretEnvName: the only way a setting may refer to a secret: the *name* of an
      environment variable, never its value. resolve_secret() reads it at run time.
    - TableSpec: one Bronze table the source loads (name, primary key, description).
    - SourceContext: what the platform tells the source at run time (tenant id, timezone).
    - SourceSpec: the whole declaration: name, description, config model, tables and the
      `build` function that returns the dlt source.
    - Acquisition / AcquisitionPolicy: an optional step that downloads provider responses
      (kind `provider`) or reads the tenant's private local files (kind `local`) into a
      private cache, separate from `build`, which then replays the cache
      (docs/adr/0016-source-acquisition-cache-and-replay.md,
      docs/adr/0019-local-reference-acquisition.md).
Why: a new source is a module plus tenant config, with no edits to the CLI, the ingest code or
    the Dagster asset code (docs/adr/0014-source-contract.md).
    Names are validated here, independently of tenant ids, because they become Postgres
    identifiers (`<tenant>_bronze.<source>_<table>`) and Dagster asset keys.
Component: dlt ingestion, inside the plumber-pipelines image.
Used by: plumber/sources/registry.py (holds SourceSpec objects), plumber/tenants.py (validates
    each tenant's `sources.<name>` block against the spec's config model), plumber/ingest.py
    (builds and runs the dlt source, checks its resources match the declared tables),
    plumber/definitions.py (one Dagster multi-asset per spec, one asset per TableSpec), and
    source modules (none ship in production yet; the test fixture is
    scripts/smoke/fixtures/sources/plumber_fixtures/synthetic.py).
Uses: pydantic, dlt (type of the object `build` returns).
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, StringConstraints

# Source names: lowercase slug, 2-24 characters. Kept short so `<source>_<table>` fits in a
# Postgres identifier (63 bytes) with a generous table name. Independent of the tenant id rule.
SOURCE_NAME_PATTERN = r"^[a-z][a-z0-9_]{1,23}$"
# Table names inside a source (the part after `<source>_`). The full Bronze table name is
# checked against Postgres' 63-byte limit in TableSpec.
TABLE_NAME_PATTERN = r"^[a-z][a-z0-9_]{0,37}$"
# Postgres' maximum identifier length (NAMEDATALEN - 1).
MAX_IDENTIFIER = 63
# Prefixes that belong to other tools: dlt's bookkeeping tables (_dlt_*) and Postgres (pg_).
RESERVED_PREFIXES = ("pg_", "dlt_")
# Environment variable names that may hold a secret: upper case, digits, underscores.
ENV_NAME_PATTERN = r"^[A-Z][A-Z0-9_]{0,63}$"

# A setting that names an environment variable holding a secret (e.g. `api_key_env:
# PROVIDER_API_KEY`). A pasted secret value almost never matches this pattern, so it fails
# validation; tenants.py reports the failure without echoing the value.
SecretEnvName = Annotated[str, StringConstraints(pattern=ENV_NAME_PATTERN)]


class SourceContractError(ValueError):
    """A source module broke the contract (bad name, undeclared table, ...)."""


class SourceSecretError(RuntimeError):
    """A secret named in a tenant file is not set in the environment."""


def check_name(kind: str, value: str, pattern: str) -> str:
    """Validate a source or table name; raises SourceContractError."""
    if not re.match(pattern, value) or value.startswith(RESERVED_PREFIXES):
        raise SourceContractError(
            f"{kind} name {value!r} must match {pattern} and not start with "
            f"{' or '.join(RESERVED_PREFIXES)}"
        )
    return value


class SourceConfig(BaseModel):
    """Base class for a source's settings in a tenant file.

    Subclass it with typed fields. Unknown keys are errors, so a typo (or a secret pasted
    under a new key) is refused rather than ignored. Secrets are fields of type SecretEnvName.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    # false keeps the settings in the file but loads nothing for this source.
    enabled: bool = True


@dataclass(frozen=True)
class SourceContext:
    """What the platform passes to a source's build function at run time.

    cache_root, receipt and loaded_keys are for sources with an acquisition step (ADR 0016):
    the private cache to replay from, a dict the replay fills with its counts, and a lookup
    of key values already in a Bronze table (so content-addressed rows aren't re-sent).
    """

    tenant_id: str
    timezone: str
    cache_root: Path | None = None
    receipt: dict[str, Any] = field(default_factory=dict)
    loaded_keys: Callable[[str, str], set[str]] | None = field(default=None, repr=False)


@dataclass(frozen=True)
class AcquisitionPolicy:
    """Pacing, retry, quota and refresh-guard limits for one source's provider requests.

    max_sessions_per_iso_week / min_hours_between_sessions limit acquisition sessions
    provider-wide (every tenant, CLI and Dagster alike), measured between actual session
    start times; None means no such limit. If the next allowed start is at most
    max_guard_wait_seconds away, acquisition waits for it instead of deferring (absorbs
    scheduler jitter between equally spaced ticks; it never shortens the gap).
    max_requests_per_session counts every attempt of a session, resumed runs included.
    quota_remaining_header names a response header with the provider's remaining daily
    allowance; acquisition stops when it reaches quota_reserve.
    """

    min_interval_seconds: float
    max_attempts: int = 3
    max_retry_wait_seconds: float = 120.0
    retry_statuses: tuple[int, ...] = (403, 429, 500, 502, 503, 504)
    max_requests_per_session: int | None = None
    quota_remaining_header: str | None = None
    quota_reserve: int = 0
    max_sessions_per_iso_week: int | None = None
    min_hours_between_sessions: float | None = None
    max_guard_wait_seconds: float = 0.0
    resume_window_hours: float = 24.0
    timeout_seconds: float = 60.0


# Acquisition kinds (docs/adr/0019-local-reference-acquisition.md). A `provider` acquisition
# talks to a provider over HTTP, only through AcquireContext.fetch; a `local` one reads
# private files from the run tenant's own folder under the reference root, only through
# AcquireContext.read_local, and may not use the network at all. Neither can use the other's
# method.
ACQUISITION_KINDS = ("provider", "local")


@dataclass(frozen=True)
class Acquisition:
    """The optional acquisition step of a source: download provider responses (or read the
    tenant's private local files) into the private cache. `run(config, ctx)` plans and
    fetches through ctx (plumber.sources.acquire.AcquireContext); `policy(config)` gives its
    limits; `parse(meta, body)` validates a response and splits it into records
    (plumber.sources.cached.Parsed), both when it is fetched and when the cache is replayed.
    Replay (`build`) never calls `run`. `kind` is `provider` (HTTP through ctx.fetch, the
    default) or `local` (files through ctx.read_local, no network)."""

    run: Callable[[Any, Any], None] = field(repr=False)
    policy: Callable[[Any], AcquisitionPolicy] = field(repr=False)
    parse: Callable[[Any, bytes], Any] = field(repr=False)
    kind: str = "provider"

    def __post_init__(self) -> None:
        if self.kind not in ACQUISITION_KINDS:
            raise SourceContractError(
                f"acquisition kind {self.kind!r} must be one of {', '.join(ACQUISITION_KINDS)}")


@dataclass(frozen=True)
class TableSpec:
    """One Bronze table loaded by a source. `name` is the short name (the dbt source table
    name and the last part of the Dagster asset key); the warehouse table is
    `<source>_<name>` in `<tenant>_bronze`."""

    name: str
    primary_key: tuple[str, ...]
    description: str = ""

    def __post_init__(self) -> None:
        check_name("table", self.name, TABLE_NAME_PATTERN)
        if not self.primary_key:
            raise SourceContractError(f"table {self.name!r} needs a primary key")


@dataclass(frozen=True)
class SourceSpec:
    """Everything the platform needs to know about one source.

    build(config, context) returns a dlt source whose resources are named exactly
    `<name>_<table>` for each TableSpec, so the platform can name, count and check them.
    acquisition, if set, downloads provider data into the private cache; build then only
    replays that cache and must make no provider request (ADR 0016).
    """

    name: str
    description: str
    config_model: type[SourceConfig]
    tables: tuple[TableSpec, ...]
    build: Callable[[Any, SourceContext], Any] = field(repr=False)
    acquisition: Acquisition | None = None

    def __post_init__(self) -> None:
        check_name("source", self.name, SOURCE_NAME_PATTERN)
        if not issubclass(self.config_model, SourceConfig):
            raise SourceContractError(f"{self.name}: config_model must subclass SourceConfig")
        if not self.tables:
            raise SourceContractError(f"{self.name}: declare at least one table")
        names = [t.name for t in self.tables]
        if len(set(names)) != len(names):
            raise SourceContractError(f"{self.name}: duplicate table names {names}")
        for table in names:
            if len(self.bronze_table(table)) > MAX_IDENTIFIER:
                raise SourceContractError(
                    f"{self.name}: table name {self.bronze_table(table)!r} is longer than "
                    f"{MAX_IDENTIFIER} characters"
                )

    def bronze_table(self, table: str) -> str:
        """Warehouse table name for one of this source's tables, e.g. synthetic_items."""
        return f"{self.name}_{table}"

    def bronze_tables(self) -> list[str]:
        return [self.bronze_table(t.name) for t in self.tables]


def resolve_secret(env_name: str) -> str:
    """The value of a secret named in a tenant file. Call it inside `build`, at run time.

    The error names the variable, never a value.
    """
    value = os.environ.get(env_name)
    if not value:
        raise SourceSecretError(f"environment variable {env_name} is not set")
    return value
