"""dlt sources: the source contract, the registry, the acquisition cache and the source modules.

What: re-exports the public names of contract.py and registry.py, so a source module writes
    `from plumber.sources import SourceConfig, SourceSpec, TableSpec, SecretEnvName`.
Why: each source lives in its own module and describes itself with a SourceSpec (typed
    config, Bronze tables, build function); the platform runs it into `<tenant>_bronze`
    without source-specific code anywhere else
    (docs/adr/0014-source-contract.md). Sources with an acquisition step download into a
    private cache (cache.py, acquire.py) and replay it into versioned Bronze tables
    (cached.py; ADRs 0016, 0017). Modules: football_data.py, api_football.py (providers) and
    reference.py (tenant-owned private CSV registers read locally from the tenant's folder,
    local.py; ADR 0019). The synthetic test source lives in scripts/smoke/fixtures/sources/.
Component: dlt ingestion, inside the plumber-pipelines image (dagster-code, pipelines and
    pipelines-test containers).
Used by: plumber/tenants.py, plumber/ingest.py, plumber/definitions.py, plumber/cli.py, source
    modules and pipelines/tests/.
Uses: plumber.sources.contract, plumber.sources.registry.
"""

from plumber.sources.contract import (
    Acquisition,
    AcquisitionPolicy,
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
    "Acquisition",
    "AcquisitionPolicy",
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
