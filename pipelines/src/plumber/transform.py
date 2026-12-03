"""Run dbt for one tenant, and decide which dbt models apply to a tenant.

What: builds the dbt command line for a tenant (`dbt <args> --vars '{"tenant": "<id>",
    "plumber_sources": [...]}'`) and runs it as a subprocess. The vars carry the tenant id and
    the names of the tenant's enabled sources; transform/macros/plumber_applicability.sql
    enables a model only when every source it declares (`plumber_model(requires_sources=...)`)
    is in that list. The same declaration is in the static manifest (`meta.plumber.
    requires_sources`), which model_requirements / applicable_models read, so Dagster knows
    without running dbt which models apply to which tenant.
Why: the same dbt project in transform/ serves every tenant; only the vars change, and
    transform/macros/generate_schema_name.sql turns the tenant into `<tenant>_silver` and
    `<tenant>_gold` (docs/adr/0012-medallion-schemas.md). A tenant has Bronze tables only for
    the sources it enables, so models of other sources must not run, query or create anything
    for it (docs/adr/0020-model-applicability.md). Nothing here knows any source by name.
Component: dbt. Runs at run time inside the plumber-pipelines image, in the one-off `pipelines`
    service (`just dbt`) or, via dbt_vars and applicable_models, in dagster-code (asset
    `dbt_models`).
Used by: plumber/cli.py (`plumber dbt`: dbt_command, run_dbt); plumber/definitions.py (dbt_vars,
    model_requirements, applicable_models); pipelines/tests/test_transform.py and
    test_model_applicability.py.
Uses: plumber.tenants (Tenant); the `dbt` executable in /opt/venv/bin; env vars
    DBT_PROJECT_DIR and DBT_PROFILES_DIR (set in pipelines/Dockerfile, both
    /opt/plumber/transform) so dbt finds transform/dbt_project.yml and transform/profiles.yml;
    WAREHOUSE_* and DBT_ENV_SECRET_WAREHOUSE_PASSWORD, read by transform/profiles.yml.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from plumber.tenants import Tenant

# The value of the plumber_sources var for the static manifest built at image build: every
# model enabled (pipelines/Dockerfile).
ALL_SOURCES = "*"


def dbt_vars(tenant: Tenant) -> str:
    """The --vars value, e.g. '{"tenant": "acme", "plumber_sources": ["a", "b"]}'. JSON is
    valid YAML, which dbt expects here. Read in dbt as var('tenant') and var('plumber_sources').
    """
    return json.dumps({"tenant": tenant.id, "plumber_sources": sorted(tenant.enabled_sources)})


def dbt_command(tenant: Tenant, args: list[str] | None = None) -> list[str]:
    """`dbt <args> --vars {...}`. Defaults to `dbt build`."""
    # --vars goes last, after any user-supplied command and flags.
    return ["dbt", *(args or ["build"]), "--vars", dbt_vars(tenant)]


def run_dbt(tenant: Tenant, args: list[str] | None = None) -> int:
    """Run dbt in the project from DBT_PROJECT_DIR; returns dbt's exit code."""
    # An argument list, no shell, so nothing in args is shell-interpreted. dbt's output goes
    # straight to this process's stdout/stderr.
    return subprocess.run(dbt_command(tenant, args), check=False).returncode


# --- applicability -----------------------------------------------------------------------


class ModelDeclarationError(ValueError):
    """A model in the manifest lacks a valid `plumber_model(requires_sources=...)`."""


def load_manifest(manifest_path: str | Path) -> dict[str, Any]:
    return json.loads(Path(manifest_path).read_text(encoding="utf-8"))


def model_requirements(manifest: Mapping[str, Any]) -> dict[str, frozenset[str]]:
    """Model unique id -> the source names it requires (from meta.plumber.requires_sources).

    Every model must declare it (an empty list is allowed: the model reads no source). A model
    without the declaration is an error, not "applies everywhere": dbt would build it for
    every tenant, including ones without its Bronze tables."""
    out: dict[str, frozenset[str]] = {}
    for uid, node in manifest.get("nodes", {}).items():
        if node.get("resource_type") != "model":
            continue
        plumber = (node.get("config", {}).get("meta") or {}).get("plumber") or {}
        required = plumber.get("requires_sources")
        if not isinstance(required, list) or not all(isinstance(s, str) for s in required):
            raise ModelDeclarationError(
                f"model {node.get('name')} has no plumber_model(requires_sources=[...])")
        out[uid] = frozenset(required)
    return out


def applicable_models(requirements: Mapping[str, frozenset[str]],
                      enabled_sources: Iterable[str]) -> set[str]:
    """The model unique ids whose required sources are all enabled."""
    enabled = set(enabled_sources)
    return {uid for uid, required in requirements.items() if required <= enabled}
