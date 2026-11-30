"""dlt sources: the source contract, the registry, and (from Phase 1) the source modules.

What: re-exports the public names of contract.py and registry.py, so a source module writes
    `from plumber.sources import SourceConfig, SourceSpec, TableSpec, SecretEnvName`.
Why: each source lives in its own module and describes itself with a SourceSpec (typed
    config, Bronze tables, build function); the platform runs it into `<tenant>_bronze`
    without source-specific code anywhere else
    (docs/adr/0014-source-contract.md). No source module ships in
    Phase 0; the synthetic test source lives in scripts/smoke/fixtures/sources/.
Component: dlt ingestion, inside the plumber-pipelines image (dagster-code, pipelines and
    pipelines-test containers).
Used by: plumber/tenants.py, plumber/ingest.py, plumber/definitions.py, plumber/cli.py, source
    modules and pipelines/tests/.
Uses: plumber.sources.contract, plumber.sources.registry.
"""

from plumber.sources.contract import (
    SecretEnvName,
    SourceConfig,
    SourceContext,
    SourceContractError,
    SourceSecretError,
    SourceSpec,
    TableSpec,
    resolve_secret,
)
from plumber.sources.registry import (
    BUILTIN_SOURCE_MODULES,
    SourceRegistry,
    default_registry,
    registry_from_modules,
)

__all__ = [
    "BUILTIN_SOURCE_MODULES",
    "SecretEnvName",
    "SourceConfig",
    "SourceContext",
    "SourceContractError",
    "SourceRegistry",
    "SourceSecretError",
    "SourceSpec",
    "TableSpec",
    "default_registry",
    "registry_from_modules",
    "resolve_secret",
]
