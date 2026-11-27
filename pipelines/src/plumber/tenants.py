"""Tenant configuration: one YAML file per tenant in the tenants folder.

The tenant id ends up in Postgres schema names, so it is validated strictly here,
before anything else sees it.

What: pydantic models for a tenant file (Tenant, SourcesConfig, DummySourceConfig) and the
    loaders load_tenant_file / load_tenants / load_tenant, which read `<id>.yaml` files from
    the tenants folder and fail with TenantConfigError on anything invalid.
Why: a tenant is added by configuration alone: one YAML file plus its own schemas
    `<id>_raw`, `<id>_staging`, `<id>_intermediate`, `<id>_marts`
    (docs/adr/0005-multi-tenancy.md). Strict validation (unknown keys rejected, id pattern,
    no `pg_` prefix) keeps bad ids out of SQL identifiers and secrets out of tenant files.
Component: tenant config for dlt ingestion, dbt runs and Dagster partitions. Runs inside the
    plumber-pipelines image (dagster-code, pipelines, pipelines-test containers), reading the
    folder compose.yaml mounts read-only at /opt/plumber/tenants.
Used by: plumber/cli.py (`just tenants`, and tenant selection for ingest/dbt/pipeline);
    plumber/definitions.py (one partition per tenant at import time; load_tenant per run);
    plumber/ingest.py (Tenant, Tenant.schema("raw")); plumber/transform.py (Tenant);
    plumber/sources/dummy.py (DummySourceConfig); pipelines/tests/ (all four test modules).
Uses: tenants/*.yaml (e.g. tenants/demo_alpha.yaml; field reference in tenants/README.md);
    env var PLUMBER_TENANTS_DIR (set in compose.yaml; default /opt/plumber/tenants).
    The same id rule is repeated, independently, in transform/macros/generate_schema_name.sql,
    semantic/cube.js and scripts/smoke/smoke_test.py; keep them in step.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from typing import ClassVar, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# Lowercase letter, then 1-30 of [a-z0-9_]: 2 to 31 characters, safe as part of an unquoted
# Postgres identifier such as <id>_intermediate.
# The source of truth. Copies live in transform/macros/generate_schema_name.sql,
# semantic/cube.js, serving/src/plumber_mcp/config.py and scripts/smoke/smoke_test.py (other
# languages and processes); tests/test_tenant_id_rule.py fails if any of them differs.
TENANT_ID_PATTERN = r"^[a-z][a-z0-9_]{1,30}$"
# Where compose.yaml mounts the tenants folder in the plumber-pipelines containers.
DEFAULT_TENANTS_DIR = "/opt/plumber/tenants"

# The schema layers of one tenant (see Tenant.schema).
Layer = Literal["raw", "staging", "intermediate", "marts"]


class TenantConfigError(ValueError):
    """A tenant file is missing, unreadable or invalid."""


class _Strict(BaseModel):
    """Base for all config models: unknown keys are errors (catches typos and stops secrets
    being added to tenant files), and instances are immutable."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class DummySourceConfig(_Strict):
    """Settings for the dummy source (fake data, see plumber.sources.dummy)."""

    seed: int
    customers: int = Field(ge=1, le=10_000)
    start_date: date
    end_date: date

    # Despite its name, this checks more than order: the range must be at least 60 days,
    # leaving room for the generator (e.g. customers are created up to 30 days before
    # end_date).
    @model_validator(mode="after")
    def _dates_in_order(self) -> DummySourceConfig:
        if (self.end_date - self.start_date).days < 60:
            raise ValueError("end_date must be at least 60 days after start_date")
        return self


class SourcesConfig(_Strict):
    """Which sources a tenant loads. One optional field per source module in
    plumber/sources/; None (absent) means the source is not loaded for that tenant."""

    dummy: DummySourceConfig | None = None


class Tenant(_Strict):
    """One tenant file.

    `timezone` sets when the tenant's daily schedule runs (06:00 local time; definitions.py).
    `currency` must be EUR for now: the marts, the Cube metric (unit EUR) and the MCP answers
    all assume it, so another currency would be mislabelled rather than converted
    (docs/adr/0011-tenant-timezone-and-currency.md).
    """

    id: str = Field(pattern=TENANT_ID_PATTERN)
    name: str = Field(min_length=1)
    timezone: str
    currency: str = Field(default="EUR", pattern=r"^[A-Z]{3}$")
    sources: SourcesConfig = SourcesConfig()

    # Currencies the platform can report. Widen this only when amounts carry their currency
    # end to end (marts, the Cube measure's unit, the MCP result).
    SUPPORTED_CURRENCIES: ClassVar[frozenset[str]] = frozenset({"EUR"})

    @field_validator("id")
    @classmethod
    def _not_reserved(cls, value: str) -> str:
        if value.startswith("pg_"):
            raise ValueError("tenant id must not start with 'pg_' (reserved by Postgres)")
        return value

    @field_validator("timezone")
    @classmethod
    def _known_timezone(cls, value: str) -> str:
        # Must be an IANA name known to zoneinfo, e.g. Europe/Dublin.
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(f"unknown timezone {value!r}") from exc
        return value

    @field_validator("currency")
    @classmethod
    def _supported_currency(cls, value: str) -> str:
        # Runs after the ISO 4217 shape check (three capitals) above.
        if value not in cls.SUPPORTED_CURRENCIES:
            supported = ", ".join(sorted(cls.SUPPORTED_CURRENCIES))
            raise ValueError(
                f"currency {value!r} is not supported yet (supported: {supported}); "
                "amounts are reported as EUR everywhere"
            )
        return value

    def schema(self, layer: Layer) -> str:
        """Postgres schema for one layer of this tenant, e.g. demo_alpha_raw."""
        # dlt uses the "raw" schema (ingest.py). dbt builds the other layers itself with the
        # same naming rule (transform/macros/generate_schema_name.sql).
        return f"{self.id}_{layer}"


def tenants_dir() -> Path:
    """The tenants folder: PLUMBER_TENANTS_DIR, or /opt/plumber/tenants by default."""
    return Path(os.environ.get("PLUMBER_TENANTS_DIR", DEFAULT_TENANTS_DIR))


def load_tenant_file(path: Path) -> Tenant:
    """Parse and validate one `<id>.yaml`. Every failure becomes a TenantConfigError that
    names the file."""
    try:
        # safe_load: plain data only, no arbitrary Python objects from YAML tags.
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise TenantConfigError(f"{path.name}: cannot read: {exc}") from exc
    if not isinstance(data, dict):
        raise TenantConfigError(f"{path.name}: expected a mapping at the top level")
    try:
        tenant = Tenant.model_validate(data)
    except ValueError as exc:
        # pydantic's ValidationError is a ValueError; its message names the bad field.
        raise TenantConfigError(f"{path.name}: {exc}") from exc
    # File name and id must agree: Cube and the smoke test identify tenants by file name
    # alone, without parsing the YAML.
    if path.stem != tenant.id:
        raise TenantConfigError(
            f"{path.name}: file name must match the tenant id ({tenant.id}.yaml)"
        )
    return tenant


def load_tenants(directory: Path | None = None) -> dict[str, Tenant]:
    """All tenants in the folder, keyed by id, sorted. Fails on the first invalid file."""
    directory = directory or tenants_dir()
    if not directory.is_dir():
        raise TenantConfigError(f"tenants folder not found: {directory}")
    # Only *.yaml (not *.yml); README.md and other files in the folder are ignored.
    paths = sorted(directory.glob("*.yaml"))
    if not paths:
        raise TenantConfigError(f"no tenant files (*.yaml) in {directory}")
    tenants = [load_tenant_file(p) for p in paths]
    return {t.id: t for t in tenants}


def load_tenant(tenant_id: str, directory: Path | None = None) -> Tenant:
    """One tenant by id. Loads (and validates) the whole folder, so an invalid file
    elsewhere also fails this call."""
    tenants = load_tenants(directory)
    if tenant_id not in tenants:
        known = ", ".join(tenants) or "none"
        raise TenantConfigError(f"unknown tenant {tenant_id!r} (known: {known})")
    return tenants[tenant_id]
