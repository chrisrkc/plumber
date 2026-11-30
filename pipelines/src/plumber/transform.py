"""Run dbt for one tenant. The tenant becomes a dbt var; dbt builds <tenant>_silver/_gold.

What: builds the dbt command line for a tenant (`dbt <args> --vars '{"tenant": "<id>"}'`) and
    runs it as a subprocess.
Why: the same dbt project in transform/ serves every tenant; only the `tenant` var changes, and
    transform/macros/generate_schema_name.sql turns it into `<tenant>_silver` and
    `<tenant>_gold` (docs/adr/0012-medallion-schemas.md). AGENTS.md: run dbt through
    `plumber dbt` / `just dbt`, which sets the tenant var. With no models (Phase 0) a build
    is a no-op that still runs the on-run-end grant hook.
Component: dbt. Runs at run time inside the plumber-pipelines image, in the one-off `pipelines`
    service (`just dbt`) or, via dbt_vars only, in dagster-code (asset `dbt_models`).
Used by: plumber/cli.py (`plumber dbt`: dbt_command, run_dbt); plumber/definitions.py (dbt_vars,
    passed to dagster-dbt's `dbt build`); pipelines/tests/test_transform.py (dbt_command).
Uses: plumber.tenants (Tenant); the `dbt` executable in /opt/venv/bin; env vars
    DBT_PROJECT_DIR and DBT_PROFILES_DIR (set in pipelines/Dockerfile, both
    /opt/plumber/transform) so dbt finds transform/dbt_project.yml and transform/profiles.yml;
    WAREHOUSE_* and DBT_ENV_SECRET_WAREHOUSE_PASSWORD, read by transform/profiles.yml.
"""

from __future__ import annotations

import json
import subprocess

from plumber.tenants import Tenant


def dbt_vars(tenant: Tenant) -> str:
    """The --vars value, e.g. '{"tenant": "football_research"}'. JSON is valid YAML, which dbt
    expects here. Read in dbt as var('tenant')."""
    return json.dumps({"tenant": tenant.id})


def dbt_command(tenant: Tenant, args: list[str] | None = None) -> list[str]:
    """`dbt <args> --vars {"tenant": ...}`. Defaults to `dbt build`."""
    # --vars goes last, after any user-supplied command and flags.
    return ["dbt", *(args or ["build"]), "--vars", dbt_vars(tenant)]


def run_dbt(tenant: Tenant, args: list[str] | None = None) -> int:
    """Run dbt in the project from DBT_PROJECT_DIR; returns dbt's exit code."""
    # An argument list, no shell, so nothing in args is shell-interpreted. dbt's output goes
    # straight to this process's stdout/stderr.
    return subprocess.run(dbt_command(tenant, args), check=False).returncode
