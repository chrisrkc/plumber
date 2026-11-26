"""Tenant configuration: one YAML file per tenant in the tenants folder.

The tenant id ends up in Postgres schema names, so it is validated strictly here,
before anything else sees it.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

TENANT_ID_PATTERN = r"^[a-z][a-z0-9_]{1,30}$"
DEFAULT_TENANTS_DIR = "/opt/plumber/tenants"

Layer = Literal["raw", "staging", "intermediate", "marts"]


class TenantConfigError(ValueError):
    """A tenant file is missing, unreadable or invalid."""


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DummySourceConfig(_Strict):
    """Settings for the dummy source (fake data, see plumber.sources.dummy)."""

    seed: int
    customers: int = Field(ge=1, le=10_000)
    start_date: date
    end_date: date

    @model_validator(mode="after")
    def _dates_in_order(self) -> DummySourceConfig:
        if (self.end_date - self.start_date).days < 60:
            raise ValueError("end_date must be at least 60 days after start_date")
        return self


class SourcesConfig(_Strict):
    dummy: DummySourceConfig | None = None


class Tenant(_Strict):
    id: str = Field(pattern=TENANT_ID_PATTERN)
    name: str = Field(min_length=1)
    timezone: str
    currency: str = Field(default="EUR", pattern=r"^[A-Z]{3}$")
    sources: SourcesConfig = SourcesConfig()

    @field_validator("id")
    @classmethod
    def _not_reserved(cls, value: str) -> str:
        if value.startswith("pg_"):
            raise ValueError("tenant id must not start with 'pg_' (reserved by Postgres)")
        return value

    @field_validator("timezone")
    @classmethod
    def _known_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(f"unknown timezone {value!r}") from exc
        return value

    def schema(self, layer: Layer) -> str:
        """Postgres schema for one layer of this tenant, e.g. demo_alpha_raw."""
        return f"{self.id}_{layer}"


def tenants_dir() -> Path:
    return Path(os.environ.get("PLUMBER_TENANTS_DIR", DEFAULT_TENANTS_DIR))


def load_tenant_file(path: Path) -> Tenant:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise TenantConfigError(f"{path.name}: cannot read: {exc}") from exc
    if not isinstance(data, dict):
        raise TenantConfigError(f"{path.name}: expected a mapping at the top level")
    try:
        tenant = Tenant.model_validate(data)
    except ValueError as exc:
        raise TenantConfigError(f"{path.name}: {exc}") from exc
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
    paths = sorted(directory.glob("*.yaml"))
    if not paths:
        raise TenantConfigError(f"no tenant files (*.yaml) in {directory}")
    tenants = [load_tenant_file(p) for p in paths]
    return {t.id: t for t in tenants}


def load_tenant(tenant_id: str, directory: Path | None = None) -> Tenant:
    tenants = load_tenants(directory)
    if tenant_id not in tenants:
        known = ", ".join(tenants) or "none"
        raise TenantConfigError(f"unknown tenant {tenant_id!r} (known: {known})")
    return tenants[tenant_id]
