"""Run dbt for one tenant. The tenant becomes a dbt var; dbt builds <tenant>_<layer> schemas."""

from __future__ import annotations

import json
import subprocess

from plumber.tenants import Tenant


def dbt_vars(tenant: Tenant) -> str:
    return json.dumps({"tenant": tenant.id})


def dbt_command(tenant: Tenant, args: list[str] | None = None) -> list[str]:
    """`dbt <args> --vars {"tenant": ...}`. Defaults to `dbt build`."""
    return ["dbt", *(args or ["build"]), "--vars", dbt_vars(tenant)]


def run_dbt(tenant: Tenant, args: list[str] | None = None) -> int:
    """Run dbt in the project from DBT_PROJECT_DIR; returns dbt's exit code."""
    return subprocess.run(dbt_command(tenant, args), check=False).returncode
