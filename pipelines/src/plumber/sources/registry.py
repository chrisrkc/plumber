"""Which source modules the platform knows about.

What: SourceRegistry, a name -> SourceSpec map, and default_registry(), which builds one from
    the modules listed in BUILTIN_SOURCE_MODULES plus any listed in the environment variable
    PLUMBER_EXTRA_SOURCE_MODULES. Each listed module must define a module-level `SOURCE`
    (a SourceSpec); importing it has no other effect.
Why: adding a source is a new module plus one line here, never an edit to the CLI, ingest or
    Dagster code (docs/adr/0014-source-contract.md). An explicit
    list, not package scanning or entry points: what runs is visible in one place.
    Production ships Football-Data and API-Football (Phase 1) and the private reference
    registers (`reference`, a local acquisition, ADR 0019); a tenant uses one only by
    listing it under `sources`.
Component: dlt ingestion and Dagster, inside the plumber-pipelines image.
Used by: plumber/tenants.py (validates `sources.<name>` blocks), plumber/ingest.py,
    plumber/definitions.py, plumber/cli.py (`plumber tenants` lists registered sources).
    Tests build their own SourceRegistry from the synthetic fixture, so they never touch the
    default one.
Uses: plumber.sources.contract; env var PLUMBER_EXTRA_SOURCE_MODULES (unset in production;
    the smoke test image sets it to the synthetic fixture module, see the `smoke` stage of
    pipelines/Dockerfile).
"""

from __future__ import annotations

import importlib
import os
import re
from collections.abc import Iterable
from functools import cache

from plumber.sources.contract import SourceContractError, SourceSpec

# Production source modules, by import path. Registering a source adds nothing to a
# deployment until a tenant enables it (definitions.py builds assets for enabled sources only).
BUILTIN_SOURCE_MODULES: tuple[str, ...] = (
    "plumber.sources.api_football",
    "plumber.sources.football_data",
    "plumber.sources.reference",
)

# Extra modules (comma-separated import paths) for test images only.
EXTRA_MODULES_ENV = "PLUMBER_EXTRA_SOURCE_MODULES"
_MODULE_PATH = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")


class SourceRegistry:
    """Registered sources by name. Registering the same name twice is an error."""

    def __init__(self, specs: Iterable[SourceSpec] = ()) -> None:
        self._specs: dict[str, SourceSpec] = {}
        for spec in specs:
            self.register(spec)

    def register(self, spec: SourceSpec) -> None:
        if not isinstance(spec, SourceSpec):
            raise SourceContractError(f"not a SourceSpec: {type(spec).__name__}")
        if spec.name in self._specs:
            raise SourceContractError(f"source {spec.name!r} is registered twice")
        self._specs[spec.name] = spec

    def get(self, name: str) -> SourceSpec | None:
        return self._specs.get(name)

    def names(self) -> list[str]:
        return sorted(self._specs)

    def specs(self) -> list[SourceSpec]:
        return [self._specs[n] for n in self.names()]

    def __len__(self) -> int:
        return len(self._specs)


def module_paths(env: dict[str, str] | None = None) -> list[str]:
    """BUILTIN_SOURCE_MODULES plus the extra modules named in the environment."""
    env = os.environ if env is None else env
    extra = [m.strip() for m in env.get(EXTRA_MODULES_ENV, "").split(",") if m.strip()]
    for path in extra:
        if not _MODULE_PATH.match(path):
            raise SourceContractError(f"{EXTRA_MODULES_ENV}: invalid module path {path!r}")
    return [*BUILTIN_SOURCE_MODULES, *extra]


def registry_from_modules(paths: Iterable[str]) -> SourceRegistry:
    """Import each module and register its module-level SOURCE."""
    registry = SourceRegistry()
    for path in paths:
        module = importlib.import_module(path)
        spec = getattr(module, "SOURCE", None)
        if spec is None:
            raise SourceContractError(f"{path} has no module-level SOURCE")
        registry.register(spec)
    return registry


@cache
def default_registry() -> SourceRegistry:
    """The process-wide registry, built once from module_paths()."""
    return registry_from_modules(module_paths())
