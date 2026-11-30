"""Tenant configuration: committed platform defaults plus one private YAML file per tenant.

The tenant id ends up in Postgres schema names, so it is validated strictly here, before
anything else sees it.

What: pydantic models for the platform defaults (PlatformDefaults) and a tenant (Tenant), the
    merge of the two, and the loaders load_defaults / load_tenant_file / load_tenants /
    load_tenant. Every failure is a TenantConfigError that names the file and the setting but
    never echoes a value, so a secret pasted into a tenant file can't leak into logs.
Why: a tenant is added by configuration alone: one YAML file in a private folder (TENANTS_DIR,
    outside this public repo) that holds only what differs from the committed defaults
    (config/defaults.yaml), plus its own schemas `<id>_bronze`, `<id>_silver`, `<id>_gold`
    (docs/adr/0012-medallion-schemas.md, docs/adr/0013-tenant-defaults-and-onboarding.md).
    Precedence: built-in field defaults < config/defaults.yaml < the tenant file. Mappings
    merge key by key; lists and scalars from the tenant file replace the default.
    Source settings are typed by each source module (plumber.sources), so an unknown source
    or setting is refused, and secrets can only be named (an env var name), never stored.
    An empty tenants folder is valid: the platform then runs with no tenants.
Component: tenant config for dlt ingestion, dbt runs and Dagster partitions. Runs inside the
    plumber-pipelines image (dagster-code, pipelines, pipelines-test containers), reading the
    folder compose.yaml mounts read-only at /opt/plumber/tenants and the defaults file baked
    into the image at /opt/plumber/config/defaults.yaml.
Used by: plumber/cli.py (`just tenants`, tenant selection for ingest/dbt/pipeline);
    plumber/definitions.py (one partition per tenant at import time; load_tenant per run);
    plumber/ingest.py (Tenant.schema("bronze"), Tenant.enabled_sources);
    plumber/transform.py (Tenant); pipelines/tests/.
Uses: env vars PLUMBER_TENANTS_DIR (default /opt/plumber/tenants) and PLUMBER_DEFAULTS_FILE
    (default /opt/plumber/config/defaults.yaml); plumber.sources (registry and contract).
    The id rule is repeated, independently, in transform/macros/generate_schema_name.sql,
    semantic/cube.js, serving/src/plumber_mcp/config.py and scripts/smoke/smoke_test.py;
    pipelines/tests/test_tenant_id_rule.py keeps them in step.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, ClassVar, Literal, get_args
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from plumber.sources import SourceConfig, SourceRegistry, default_registry
from plumber.sources.contract import SOURCE_NAME_PATTERN

# Lowercase letter, then 1-30 of [a-z0-9_]: 2 to 31 characters, safe as part of an unquoted
# Postgres identifier such as <id>_bronze_staging (dlt's scratch schema).
# The source of truth. Copies live in transform/macros/generate_schema_name.sql,
# semantic/cube.js, serving/src/plumber_mcp/config.py and scripts/smoke/smoke_test.py (other
# languages and processes); tests/test_tenant_id_rule.py fails if any of them differs.
TENANT_ID_PATTERN = r"^[a-z][a-z0-9_]{1,30}$"
# A 5-field cron expression (minute hour day-of-month month day-of-week); Dagster checks it
# fully when it builds the schedule.
CRON_PATTERN = r"^[0-9A-Za-z*/,\-]+( [0-9A-Za-z*/,\-]+){4}$"
# Where compose.yaml mounts the tenants folder in the plumber-pipelines containers.
DEFAULT_TENANTS_DIR = "/opt/plumber/tenants"
# Where pipelines/Dockerfile copies config/defaults.yaml.
DEFAULT_DEFAULTS_FILE = "/opt/plumber/config/defaults.yaml"

# The medallion layers of one tenant (docs/adr/0012-medallion-schemas.md): dlt writes Bronze,
# dbt builds Silver and Gold, Cube reads Gold only. The dbt macro allows the same dbt-built
# layers (silver, gold); tests/test_tenant_id_rule.py checks they agree.
Layer = Literal["bronze", "silver", "gold"]
LAYERS: tuple[str, ...] = get_args(Layer)


class TenantConfigError(ValueError):
    """A tenant or defaults file is missing, unreadable or invalid."""


class _Strict(BaseModel):
    """Base for config models: unknown keys are errors (catches typos and stops secrets being
    added under new keys), and instances are immutable."""

    model_config = ConfigDict(extra="forbid", frozen=True)


def _check_timezone(value: str) -> str:
    # Must be an IANA name known to zoneinfo, e.g. Europe/Dublin. The value is not echoed.
    try:
        ZoneInfo(value)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError("not a known IANA timezone name (e.g. Europe/Dublin)") from exc
    return value


# Currencies the platform can report. Widen only when amounts carry their currency end to
# end (Gold models, the Cube measure's unit, the MCP result); ADR 0011.
SUPPORTED_CURRENCIES: frozenset[str] = frozenset({"EUR"})


def _check_currency(value: str) -> str:
    # Runs after the ISO 4217 shape check (three capitals).
    if value not in SUPPORTED_CURRENCIES:
        supported = ", ".join(sorted(SUPPORTED_CURRENCIES))
        raise ValueError(f"not supported yet (supported: {supported})")
    return value


class ScheduleConfig(_Strict):
    """When the tenant's pipeline runs: a 5-field cron in the tenant's timezone, and whether
    the Dagster schedule starts switched on (docs/adr/0018-tenant-schedules-and-source-assets.md)."""

    cron: str = Field(default="0 6 * * *", pattern=CRON_PATTERN)
    enabled: bool = False


class PlatformDefaults(_Strict):
    """config/defaults.yaml: what every tenant gets unless its own file says otherwise.

    `source_defaults.<source>` is merged under a tenant's `sources.<source>` block, only for
    sources the tenant lists; it never enables a source by itself.
    """

    timezone: str = "UTC"
    currency: str = Field(default="EUR", pattern=r"^[A-Z]{3}$")
    schedule: ScheduleConfig = ScheduleConfig()
    source_defaults: dict[str, dict[str, Any]] = {}

    @field_validator("timezone")
    @classmethod
    def _known_timezone(cls, value: str) -> str:
        return _check_timezone(value)

    @field_validator("currency")
    @classmethod
    def _supported_currency(cls, value: str) -> str:
        return _check_currency(value)


class Tenant(_Strict):
    """One tenant, after merging its file over the platform defaults.

    `timezone` is the timezone of the tenant's `schedule` cron (definitions.py).
    `currency` must be EUR for now (docs/adr/0011-tenant-timezone-and-currency.md).
    `sources` maps a registered source name to its validated settings (a SourceConfig
    subclass from that source's module).
    """

    id: str = Field(pattern=TENANT_ID_PATTERN)
    name: str = Field(min_length=1)
    timezone: str
    currency: str = Field(default="EUR", pattern=r"^[A-Z]{3}$")
    schedule: ScheduleConfig = ScheduleConfig()
    sources: dict[str, SourceConfig] = {}

    SUPPORTED_CURRENCIES: ClassVar[frozenset[str]] = SUPPORTED_CURRENCIES

    @field_validator("id")
    @classmethod
    def _not_reserved(cls, value: str) -> str:
        if value.startswith("pg_"):
            raise ValueError("must not start with 'pg_' (reserved by Postgres)")
        return value

    @field_validator("timezone")
    @classmethod
    def _known_timezone(cls, value: str) -> str:
        return _check_timezone(value)

    @field_validator("currency")
    @classmethod
    def _supported_currency(cls, value: str) -> str:
        return _check_currency(value)

    @property
    def enabled_sources(self) -> dict[str, SourceConfig]:
        """Sources to load, in name order: listed in the file and not `enabled: false`."""
        return {n: c for n, c in sorted(self.sources.items()) if c.enabled}

    def schema(self, layer: Layer) -> str:
        """Postgres schema for one layer of this tenant, e.g. football_research_bronze."""
        # dlt writes "bronze" (ingest.py). dbt builds silver and gold itself with the same
        # rule (transform/macros/generate_schema_name.sql).
        if layer not in LAYERS:
            raise ValueError(f"unknown layer {layer!r} (layers: {', '.join(LAYERS)})")
        return f"{self.id}_{layer}"


# --- merging and error reporting -----------------------------------------------------------


def deep_merge(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    """`override` on top of `base`. Mappings merge key by key; anything else (lists, scalars,
    null) in `override` replaces the base value."""
    merged: dict[str, Any] = dict(base)
    for key, value in override.items():
        if isinstance(value, Mapping) and isinstance(merged.get(key), Mapping):
            merged[key] = deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def describe_errors(exc: ValidationError, prefix: tuple[str | int, ...] = ()) -> str:
    """One line per pydantic error: `location: message`, without the offending value.

    pydantic's own str(exc) includes `input_value=...`, which would print a pasted secret.
    """
    parts = []
    for err in exc.errors(include_url=False, include_input=False, include_context=False):
        loc = ".".join(str(p) for p in (*prefix, *err["loc"])) or "(top level)"
        parts.append(f"{loc}: {err['msg']}")
    return "; ".join(parts)


def _read_yaml(path: Path) -> Any:
    """Parse a YAML file without echoing its contents in errors (PyYAML's messages quote
    the offending line, which could hold a secret)."""
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise TenantConfigError(f"{path.name}: cannot read ({exc.__class__.__name__})") from None
    try:
        # safe_load: plain data only, no arbitrary Python objects from YAML tags.
        return yaml.safe_load(text)
    except yaml.MarkedYAMLError as exc:
        mark = exc.problem_mark
        where = f"line {mark.line + 1}, column {mark.column + 1}" if mark else "unknown position"
        raise TenantConfigError(f"{path.name}: invalid YAML at {where}") from None
    except yaml.YAMLError:
        raise TenantConfigError(f"{path.name}: invalid YAML") from None


# --- loaders ---------------------------------------------------------------------------------


def tenants_dir() -> Path:
    """The tenants folder: PLUMBER_TENANTS_DIR, or /opt/plumber/tenants by default."""
    return Path(os.environ.get("PLUMBER_TENANTS_DIR", DEFAULT_TENANTS_DIR))


def defaults_file() -> Path:
    """The platform defaults file: PLUMBER_DEFAULTS_FILE, or the copy baked into the image."""
    return Path(os.environ.get("PLUMBER_DEFAULTS_FILE", DEFAULT_DEFAULTS_FILE))


def load_defaults(
    path: Path | None = None, registry: SourceRegistry | None = None
) -> PlatformDefaults:
    """Parse and validate the platform defaults file."""
    path = path or defaults_file()
    registry = registry if registry is not None else default_registry()
    if not path.is_file():
        raise TenantConfigError(f"platform defaults file not found: {path}")
    data = _read_yaml(path)
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise TenantConfigError(f"{path.name}: expected a mapping at the top level")
    try:
        defaults = PlatformDefaults.model_validate(data)
    except ValidationError as exc:
        raise TenantConfigError(f"{path.name}: {describe_errors(exc)}") from None
    unknown = [n for n in defaults.source_defaults if registry.get(n) is None]
    if unknown:
        raise TenantConfigError(
            f"{path.name}: source_defaults for unregistered source(s) {sorted(unknown)} "
            f"(registered: {', '.join(registry.names()) or 'none'})"
        )
    return defaults


def build_tenant(
    data: Mapping[str, Any],
    defaults: PlatformDefaults,
    registry: SourceRegistry,
    origin: str = "tenant",
) -> Tenant:
    """Merge one tenant's settings over the defaults and validate them. `origin` names the
    file in error messages."""
    merged = deep_merge({"timezone": defaults.timezone, "currency": defaults.currency,
                         "schedule": defaults.schedule.model_dump()}, data)

    raw_sources = merged.get("sources")
    if raw_sources is None:
        raw_sources = {}
    if not isinstance(raw_sources, Mapping):
        raise TenantConfigError(f"{origin}: sources: expected a mapping of source name to settings")
    sources: dict[str, SourceConfig] = {}
    for name, settings in raw_sources.items():
        if not isinstance(name, str) or not re.match(SOURCE_NAME_PATTERN, name):
            raise TenantConfigError(f"{origin}: sources: invalid source name")
        spec = registry.get(name)
        if spec is None:
            raise TenantConfigError(
                f"{origin}: sources.{name}: no source module is registered with this name "
                f"(registered: {', '.join(registry.names()) or 'none'})"
            )
        if settings is None:
            settings = {}
        if not isinstance(settings, Mapping):
            raise TenantConfigError(f"{origin}: sources.{name}: expected a mapping of settings")
        combined = deep_merge(defaults.source_defaults.get(name, {}), settings)
        try:
            sources[name] = spec.config_model.model_validate(combined)
        except ValidationError as exc:
            raise TenantConfigError(
                f"{origin}: {describe_errors(exc, ('sources', name))}"
            ) from None

    try:
        return Tenant.model_validate({**merged, "sources": sources})
    except ValidationError as exc:
        raise TenantConfigError(f"{origin}: {describe_errors(exc)}") from None


def load_tenant_file(
    path: Path,
    defaults: PlatformDefaults | None = None,
    registry: SourceRegistry | None = None,
) -> Tenant:
    """Parse and validate one `<id>.yaml`."""
    registry = registry if registry is not None else default_registry()
    defaults = defaults if defaults is not None else load_defaults(registry=registry)
    data = _read_yaml(path)
    if not isinstance(data, dict):
        raise TenantConfigError(f"{path.name}: expected a mapping at the top level")
    tenant = build_tenant(data, defaults, registry, origin=path.name)
    # File name and id must agree: Cube and the smoke test identify tenants by file name
    # alone, without parsing the YAML.
    if path.stem != tenant.id:
        raise TenantConfigError(f"{path.name}: file name must match the tenant id ({tenant.id}.yaml)")
    return tenant


def load_tenants(
    directory: Path | None = None,
    defaults: PlatformDefaults | None = None,
    registry: SourceRegistry | None = None,
) -> dict[str, Tenant]:
    """All tenants in the folder, keyed by id, sorted. An empty folder gives {}; the first
    invalid file fails the whole call."""
    directory = directory or tenants_dir()
    registry = registry if registry is not None else default_registry()
    if not directory.is_dir():
        raise TenantConfigError(f"tenants folder not found: {directory}")
    defaults = defaults if defaults is not None else load_defaults(registry=registry)
    # Only *.yaml (not *.yml); README.md and other files in the folder are ignored.
    paths = sorted(directory.glob("*.yaml"))
    tenants = [load_tenant_file(p, defaults, registry) for p in paths]
    return {t.id: t for t in tenants}


def load_tenant(
    tenant_id: str,
    directory: Path | None = None,
    defaults: PlatformDefaults | None = None,
    registry: SourceRegistry | None = None,
) -> Tenant:
    """One tenant by id. Loads (and validates) the whole folder, so an invalid file
    elsewhere also fails this call."""
    tenants = load_tenants(directory, defaults, registry)
    if tenant_id not in tenants:
        known = ", ".join(tenants) or "none"
        raise TenantConfigError(f"unknown tenant {tenant_id!r} (known: {known})")
    return tenants[tenant_id]
